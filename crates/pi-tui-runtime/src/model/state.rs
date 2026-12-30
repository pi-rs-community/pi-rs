//! Interactive TUI application state, event reduction, and session-rebind lifecycle transitions.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::ports::{AuthPort, AuthProviderInfo, NoopAuthPort};
use pi_core::{Message, ModelSpec, ToolCallId};
use pi_plugin::CommandSpec;
use pi_session::{
    CacheMissTracker, QueueSnapshot, SessionRuntimeInventory, StartupResourceDiagnostic,
    StartupResourceEntry,
};
use ratatui::layout::{Position, Rect};

// Removed legacy crate::commands::auth and crate::modes imports
use crate::ACTIVITY_FRAME_COUNT;
use crate::components::{ComposerInput, SelectionList};
use crate::layout_cache::TranscriptLayoutCache;
use crate::message::AppMessage;
use crate::session_catalog::{SessionChoice, SessionEntryChoice};
use crate::terminal::{ScrollInputNormalizer, TerminalAppearance};
use crate::text_selection::ScreenSelection;
use crate::transcript::{
    EditPreviewJob, ToolEditPreviewEntry, TranscriptItem, TranscriptMetaStore, TranscriptStore,
    compute_tool_edit_preview,
};
use crate::{extensions, keybindings, settings_view, theme};

pub use super::host_sync::{
    app_for_session, app_for_session_with_initial_settings, app_for_session_with_ports,
};
pub use super::input_history::InputHistory;
pub use super::modal_stack::{
    AuthOperation, AuthRequest, CtrlCAction, ModalFrame, ModalStack, ResumeSortMode, SelectorState,
    THINKING_CHOICES, ThinkingChoice, TrustPromptState,
};
pub use super::reducer::MAX_LIVE_SHELL_PREVIEW_BYTES;
pub use super::scroll::TranscriptScroll;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RegisteredPluginInventory {
    pub js_extensions: Vec<String>,
    pub rust_plugins: Vec<String>,
    pub context_files: Vec<StartupResourceEntry>,
    pub skills: Vec<StartupResourceEntry>,
    pub prompts: Vec<StartupResourceEntry>,
    pub diagnostics: Vec<StartupResourceDiagnostic>,
}

impl RegisteredPluginInventory {
    pub fn from_runtime(inventory: &SessionRuntimeInventory) -> Self {
        Self {
            js_extensions: inventory.js_extensions().to_vec(),
            rust_plugins: inventory
                .configured_native_plugins()
                .iter()
                .map(ToString::to_string)
                .collect(),
            context_files: inventory.context_files().to_vec(),
            skills: inventory.skills().to_vec(),
            prompts: inventory.prompts().to_vec(),
            diagnostics: inventory.diagnostics().to_vec(),
        }
    }

    pub fn has_resources(&self) -> bool {
        !self.context_files.is_empty()
            || !self.skills.is_empty()
            || !self.prompts.is_empty()
            || !self.js_extensions.is_empty()
            || !self.rust_plugins.is_empty()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LastClickState {
    pub timestamp: Instant,
    pub count: u8,
    pub row: u16,
    pub word_start: u16,
    pub word_end: u16,
}

pub const FLASH_TOAST_DURATION: Duration = Duration::from_millis(1000);
pub const DOUBLE_CLICK_INTERVAL: Duration = Duration::from_millis(500);
pub const SELECTION_AUTO_SCROLL_INTERVAL: Duration = Duration::from_millis(50);

/// Explicit state-preservation policy when rebinding `App` to a session snapshot.
pub enum SessionRebindScope {
    /// Complete session or generation replacement (`/new`, `/resume`, `/reload`, `/fork`, `/clone`).
    Replacement {
        epoch: u64,
        status_override: Option<String>,
    },
    /// Broadcast channel lagged behind; preserve active composer, history, scroll, and trust prompt.
    LagRecovery,
    /// In-session branch navigation (`/tree`); rebuild transcript while keeping epoch and status.
    TranscriptRefresh,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct SystemThemeCacheKey {
    appearance: TerminalAppearance,
    has_terminal_background: bool,
    terminal_colors: crate::system_theme::TerminalColors,
    quantize_256: bool,
}

#[derive(Default)]
pub struct ThemeCache {
    system: Option<(SystemThemeCacheKey, Arc<theme::Theme>)>,
    derived_override: Option<(Arc<theme::Theme>, bool, bool, Arc<theme::Theme>)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StartupHeaderCacheKey {
    pub width: usize,
    pub quiet_startup: pi_settings::QuietStartupSetting,
    pub tools_expanded: bool,
    pub quantize_256: bool,
    pub keybindings_fingerprint: u64,
    pub styles: [ratatui::style::Style; 7],
    pub registered_plugins: RegisteredPluginInventory,
}

#[derive(Default)]
pub struct StartupHeaderCache {
    pub entry: Option<(
        StartupHeaderCacheKey,
        Arc<Vec<ratatui::text::Line<'static>>>,
    )>,
}

pub struct WorkspaceFilesCache {
    pub cwd: String,
    pub include_hidden: bool,
    pub captured_at: Instant,
    /// Cached `(relative_path, lowercased_relative_path, is_dir)` entries for `@file` completion.
    pub entries: Arc<Vec<(String, String, bool)>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SuggestionsCacheKey {
    pub input_revision: u64,
    pub input_text: Arc<str>,
    pub cwd: String,
    pub dismissed_completion: Option<String>,
    pub enable_skill_commands: bool,
    pub provider: String,
    pub model: String,
    pub epoch: u64,
    pub catalog_fingerprint: u64,
}

pub struct SuggestionsCacheEntry {
    pub key: SuggestionsCacheKey,
    pub captured_at: Instant,
    pub is_file_query: bool,
    pub suggestions: Arc<Vec<crate::slash_commands::CommandSuggestion>>,
}

/// Async completion emitted by non-blocking filesystem scans (`/resume` session discovery and
/// `@file` workspace inventory walks) running on Tokio's blocking thread pool.
#[derive(Debug)]
pub enum BackgroundScanResult {
    SessionChoices {
        request_id: u64,
        epoch: u64,
        choices: Vec<SessionChoice>,
    },
    WorkspaceFiles {
        request_id: u64,
        cwd: String,
        include_hidden: bool,
        entries: Arc<Vec<(String, String, bool)>>,
    },
}

/// Mirrored snapshot of the live `Session` and its registered catalogs.
///
/// Replaced wholesale when rebinding to a new session generation.
pub struct SessionMirror {
    pub queue: QueueSnapshot,
    pub pending_recovery: Option<pi_session::PendingRecoverySummary>,
    pub is_suspending: bool,
    pub suspended: Option<pi_core::SuspendReason>,
    pub command_specs: Vec<CommandSpec>,
    pub command_catalog: Vec<pi_plugin::CommandCatalogEntry>,
    pub command_completions: Vec<pi_plugin::CommandCompletions>,
    pub model_specs: Vec<ModelSpec>,
    pub registered_plugins: RegisteredPluginInventory,
    pub session_choices: Vec<SessionChoice>,
    pub session_choices_source: Option<(PathBuf, PathBuf)>,
    pub active_workspace_preset: Option<String>,
    pub tree_choices: Vec<SessionEntryChoice>,
    pub fork_choices: Vec<SessionEntryChoice>,
    pub login_providers: Vec<AuthProviderInfo>,
    pub logout_providers: Vec<AuthProviderInfo>,
    pub provider: String,
    pub provider_is_subscription: bool,
    pub model: String,
    pub thinking: String,
    pub cwd: String,
    pub session_name: Option<String>,
    pub session_tokens: u64,
    pub session_usage: pi_core::Usage,
    pub latest_cache_hit_rate: Option<f64>,
    pub cache_miss_tracker: CacheMissTracker,
    pub last_cache_warming_notice: Option<(usize, f64, Option<String>)>,
    pub git_branch: Option<String>,
    pub git_branch_dirty: bool,
    pub last_git_branch_refresh: Option<Instant>,
    pub context_tokens: Option<u64>,
    pub last_context_messages: Option<Arc<Vec<Message>>>,
    pub is_running: bool,
    pub active_run_id: Option<String>,
    pub compacting: bool,
    pub activities: crate::presentation::ActivityState,
    pub runtime_env: pi_core::Environment,
    pub epoch: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct ToolDeltaThrottleEntry {
    pub last_sampled_at: Instant,
    pub last_sampled_len: usize,
    pub has_summary: bool,
}

/// Transcript entries, streaming state, expansion overrides, and live edit previews.
pub struct TranscriptModel {
    pub items: TranscriptStore,
    pub meta: TranscriptMetaStore,
    pub show_startup_header: bool,
    pub streaming_assistant: Option<usize>,
    pub awaiting_assistant: bool,
    pub working_started_at: Option<Instant>,
    pub tool_started_at: HashMap<ToolCallId, Instant>,
    pub tool_delta_throttle: HashMap<ToolCallId, ToolDeltaThrottleEntry>,
    pub bash_line: Option<usize>,
    pub tools_expanded: bool,
    pub hide_thinking_block: bool,
    pub item_expanded_overrides: HashMap<usize, bool>,
    pub tool_scroll_offsets: HashMap<u64, usize>,
    pub overrides_revision: u64,
    pub tool_edit_previews: HashMap<ToolCallId, ToolEditPreviewEntry>,
    pub pending_edit_preview_jobs: Vec<EditPreviewJob>,
    pub async_edit_previews: bool,
    pub tool_preview_provider: Option<Arc<dyn crate::ToolPreviewProvider>>,
}

/// Interactive composer draft, input history, and completion palette state.
#[derive(Default)]
pub struct ComposerState {
    pub input: ComposerInput,
    pub history: InputHistory,
    pub command_palette: RefCell<SelectionList>,
    pub dismissed_completion: Option<String>,
    pub had_wide_glyphs: Cell<bool>,
}

/// Terminal viewport geometry, scroll/selection/search interaction, and appearance state.
pub struct ViewportState {
    pub fullscreen: bool,
    pub last_transcript_area: Cell<Rect>,
    pub last_transcript_budget_height: Cell<u16>,
    pub jump_to_latest_rect: Cell<Option<Rect>>,
    pub transcript_scroll: Cell<TranscriptScroll>,
    pub scroll_input: ScrollInputNormalizer,
    pub scrollbar_interaction: crate::components::scrollbar::ScrollbarInteraction,
    pub screen_selection: Option<ScreenSelection>,
    pub selection_auto_scroll: Option<(i8, Position)>,
    pub last_click: Option<LastClickState>,
    pub suppress_next_left_mouse_up: bool,
    pub search: crate::search::TranscriptSearchState,
    pub appearance: Cell<TerminalAppearance>,
    pub has_terminal_background: Cell<bool>,
    pub terminal_colors: Cell<crate::system_theme::TerminalColors>,
    pub quantize_256: bool,
    pub animation_frame: usize,
    pub flash_toast: Option<(String, Instant)>,
}

/// Plugin/extension UI bridge, theme/keybinding/settings state, and background scan channels.
pub struct HostUiState {
    pub extension_surface: extensions::ExtensionSurface,
    pub auth_port: Arc<dyn AuthPort>,
    pub presenters: Arc<pi_plugin::PresentationRegistry>,
    pub tui_registry: Arc<pi_tui_sdk::TuiRegistry>,
    pub plugin_overlay: Option<Box<dyn pi_tui_sdk::ErasedTuiOverlay>>,
    pub plugin_overlay_signal: Option<pi_core::AbortSignal>,
    pub hovered_tui_spot: Option<(pi_tui_sdk::TuiSpotKey, pi_tui_sdk::TuiCursor)>,
    pub hovered_pointer_shape: crate::terminal::PointerShape,
    /// Bumped only when plugin/host state affecting transcript rendering changes.
    pub transcript_ui_revision: u64,
    /// Bumped when chrome/region/popover/overlay state changes without touching transcript layout.
    pub chrome_ui_revision: u64,
    pub tui_next_repaint_at: Cell<Option<Instant>>,
    pub tui_effect_repaint_at: Option<Instant>,
    pub pending_tui_effects: Vec<pi_tui_sdk::TuiEffect>,
    pub pending_tui_commands: Vec<String>,
    pub last_tui_region_areas: RefCell<Vec<(pi_tui_sdk::TuiRegionPlacement, String, Rect)>>,
    pub last_plugin_popover_area: Cell<Rect>,
    pub last_plugin_bottom_pane_area: Cell<Rect>,
    pub pending_host_op: Option<pi_plugin::UiHostOperation>,
    pub agent_dir: Option<PathBuf>,
    pub theme_override: Option<Arc<theme::Theme>>,
    pub theme_file_stamp: Option<theme::ThemeFileStamp>,
    pub theme_revision: u64,
    pub available_themes: Vec<String>,
    pub keybindings: keybindings::KeybindingsManager,
    pub ui_settings: settings_view::UiSettingsState,
    pub background_scan_tx: Option<tokio::sync::mpsc::UnboundedSender<BackgroundScanResult>>,
    pub session_scan_request_id: Cell<u64>,
    pub session_scan_loading: bool,
    pub workspace_scan_request_id: Cell<u64>,
    pub workspace_scan_in_flight: RefCell<Option<(String, bool, u64)>>,
}

/// Ephemeral `RefCell`-backed render, Markdown, theme, file-scan, and image caches.
#[derive(Default)]
pub struct RenderCaches {
    pub transcript_layout: RefCell<TranscriptLayoutCache>,
    pub streaming_markdown: RefCell<HashMap<String, crate::markdown::StreamingMarkdownCache>>,
    pub theme: RefCell<ThemeCache>,
    pub startup_header: RefCell<StartupHeaderCache>,
    pub workspace_files: RefCell<Option<WorkspaceFilesCache>>,
    pub suggestions: RefCell<Option<SuggestionsCacheEntry>>,
    pub images: super::image_cache::InlineImageCache,
    /// Version-keyed cache of pre-parsed [`pi_tui_sdk::SharedToolArgs`] so rendering never
    /// re-runs `serde_json::from_str` per frame on settled tool arguments.
    pub parsed_tool_args: RefCell<HashMap<u64, Option<pi_tui_sdk::SharedToolArgs>>>,
}

pub struct App {
    pub session: SessionMirror,
    pub transcript: TranscriptModel,
    pub composer: ComposerState,
    pub modal: ModalStack,
    pub viewport: ViewportState,
    pub host: HostUiState,
    pub caches: RenderCaches,
    pub status: String,
    pub quit: bool,
}

impl App {
    /// Constructs a blank deterministic [`App`] for unit tests and performance benchmarks so
    /// fixtures do not duplicate full struct literals across test modules.
    pub fn for_test() -> Self {
        Self {
            session: SessionMirror {
                queue: QueueSnapshot::default(),
                pending_recovery: None,
                is_suspending: false,
                suspended: None,
                command_specs: Vec::new(),
                command_catalog: Vec::new(),
                command_completions: Vec::new(),
                model_specs: Vec::new(),
                registered_plugins: RegisteredPluginInventory::default(),
                session_choices: Vec::new(),
                session_choices_source: None,
                active_workspace_preset: None,
                tree_choices: Vec::new(),
                fork_choices: Vec::new(),
                login_providers: Vec::new(),
                logout_providers: Vec::new(),
                provider: "openai-compatible".to_string(),
                provider_is_subscription: false,
                model: "gpt-4o-mini".to_string(),
                thinking: "off".to_string(),
                cwd: "/workspace/project".to_string(),
                session_name: None,
                session_tokens: 0,
                session_usage: pi_core::Usage::default(),
                latest_cache_hit_rate: None,
                cache_miss_tracker: CacheMissTracker::default(),
                last_cache_warming_notice: None,
                git_branch: Some("main".to_string()),
                git_branch_dirty: false,
                last_git_branch_refresh: None,
                context_tokens: None,
                last_context_messages: None,
                is_running: false,
                active_run_id: None,
                compacting: false,
                activities: crate::presentation::ActivityState::default(),
                runtime_env: pi_core::Environment::empty(),
                epoch: 1,
            },
            transcript: TranscriptModel {
                items: TranscriptStore::new(),
                meta: TranscriptMetaStore::default(),
                show_startup_header: false,
                streaming_assistant: None,
                awaiting_assistant: false,
                working_started_at: None,
                tool_started_at: HashMap::new(),
                tool_delta_throttle: HashMap::new(),
                bash_line: None,
                tools_expanded: false,
                hide_thinking_block: false,
                item_expanded_overrides: HashMap::new(),
                tool_scroll_offsets: HashMap::new(),
                overrides_revision: 0,
                tool_edit_previews: HashMap::new(),
                pending_edit_preview_jobs: Vec::new(),
                async_edit_previews: false,
                tool_preview_provider: None,
            },
            composer: ComposerState::default(),
            modal: ModalStack::default(),
            viewport: ViewportState {
                fullscreen: true,
                last_transcript_area: Cell::new(Rect::default()),
                last_transcript_budget_height: Cell::new(0),
                jump_to_latest_rect: Cell::new(None),
                transcript_scroll: Cell::new(TranscriptScroll::new()),
                scroll_input: ScrollInputNormalizer::with_events_per_tick(1),
                scrollbar_interaction: crate::components::scrollbar::ScrollbarInteraction::default(
                ),
                screen_selection: None,
                selection_auto_scroll: None,
                last_click: None,
                suppress_next_left_mouse_up: false,
                search: crate::search::TranscriptSearchState::default(),
                appearance: Cell::new(TerminalAppearance::Dark),
                has_terminal_background: Cell::new(true),
                terminal_colors: Cell::new(crate::system_theme::TerminalColors::default()),
                quantize_256: false,
                animation_frame: 0,
                flash_toast: None,
            },
            host: HostUiState {
                extension_surface: extensions::ExtensionSurface::default(),
                auth_port: Arc::new(NoopAuthPort),
                presenters: Arc::new(pi_plugin::PresentationRegistry::default()),
                tui_registry: Arc::new(pi_tui_sdk::TuiRegistry::default()),
                plugin_overlay: None,
                plugin_overlay_signal: None,
                hovered_tui_spot: None,
                hovered_pointer_shape: crate::terminal::PointerShape::Default,
                transcript_ui_revision: 0,
                chrome_ui_revision: 0,
                tui_next_repaint_at: Cell::new(None),
                tui_effect_repaint_at: None,
                pending_tui_effects: Vec::new(),
                pending_tui_commands: Vec::new(),
                last_tui_region_areas: RefCell::new(Vec::new()),
                last_plugin_popover_area: Cell::new(Rect::default()),
                last_plugin_bottom_pane_area: Cell::new(Rect::default()),
                pending_host_op: None,
                agent_dir: None,
                theme_override: None,
                theme_file_stamp: None,
                theme_revision: 0,
                available_themes: theme::builtin_theme_names(),
                keybindings: keybindings::KeybindingsManager::default(),
                ui_settings: settings_view::UiSettingsState::default(),
                background_scan_tx: None,
                session_scan_request_id: Cell::new(0),
                session_scan_loading: false,
                workspace_scan_request_id: Cell::new(0),
                workspace_scan_in_flight: RefCell::new(None),
            },
            caches: RenderCaches::default(),
            status: "Ready".to_string(),
            quit: false,
        }
    }

    pub fn flash(&mut self, message: impl Into<String>) {
        self.viewport.flash_toast = Some((message.into(), Instant::now() + FLASH_TOAST_DURATION));
    }

    /// Resolve a `data:image/...;base64,...` URI or local image path (relative to `self.session.cwd`)
    /// into `(mime_type, base64_data)` for inline terminal graphics using the non-blocking 32 MiB
    /// background LRU cache (zero UI-thread `std::fs::read`).
    pub fn resolve_inline_image(&self, url: &str) -> Option<(String, String)> {
        self.caches.images.resolve(url, &self.session.cwd)
    }

    pub fn active_flash(&self, now: Instant) -> Option<&str> {
        self.viewport
            .flash_toast
            .as_ref()
            .and_then(|(message, until)| (now < *until).then_some(message.as_str()))
    }

    pub fn ui_timer_deadline(&self) -> Option<Instant> {
        let mut earliest: Option<Instant> = None;
        if let Some(until) = self.host.tui_next_repaint_at.get() {
            earliest = Some(earliest.map_or(until, |current| current.min(until)));
        }
        if let Some(until) = self.host.tui_effect_repaint_at {
            earliest = Some(earliest.map_or(until, |current| current.min(until)));
        }
        if let Some((_, until)) = &self.viewport.flash_toast {
            earliest = Some(earliest.map_or(*until, |current| current.min(*until)));
        }
        if !self.viewport.scrollbar_interaction.is_active()
            && let Some(until) = self.viewport.scrollbar_interaction.transient_visible_until
        {
            earliest = Some(earliest.map_or(until, |current| current.min(until)));
        }
        earliest
    }

    pub fn expire_ui_timers(&mut self, now: Instant) -> bool {
        let mut changed = false;
        if let Some(until) = self.host.tui_next_repaint_at.get()
            && now >= until
        {
            self.host.tui_next_repaint_at.set(None);
            self.host.transcript_ui_revision = self.host.transcript_ui_revision.wrapping_add(1);
            changed = true;
        }
        if let Some(until) = self.host.tui_effect_repaint_at
            && now >= until
        {
            self.host.tui_effect_repaint_at = None;
            self.host.transcript_ui_revision = self.host.transcript_ui_revision.wrapping_add(1);
            changed = true;
        }
        if self
            .viewport
            .flash_toast
            .as_ref()
            .is_some_and(|(_, until)| now >= *until)
        {
            self.viewport.flash_toast = None;
            changed = true;
        }
        if self.viewport.scrollbar_interaction.expire(now) {
            changed = true;
        }
        changed
    }

    pub fn has_active_plugin_popover(&self) -> bool {
        self.host.plugin_overlay.as_ref().is_some_and(|overlay| {
            matches!(
                overlay.placement(),
                pi_tui_sdk::TuiOverlayPlacement::Popover { .. }
            )
        })
    }

    pub fn close_plugin_popover(&mut self, cancel: bool) -> bool {
        if !self.has_active_plugin_popover() {
            return false;
        }
        if let Some(mut overlay) = self.host.plugin_overlay.take()
            && cancel
        {
            overlay.cancel();
        }
        self.host.plugin_overlay_signal = None;
        self.host.last_plugin_popover_area.set(Rect::default());
        self.host.chrome_ui_revision = self.host.chrome_ui_revision.wrapping_add(1);
        true
    }

    /// Renders streaming Markdown via the app's incremental [`crate::markdown::StreamingMarkdownCache`].
    pub fn render_streaming_markdown(
        &self,
        cache_key: &str,
        source: &str,
        theme: crate::markdown::MarkdownTheme,
        options: crate::markdown::MarkdownRenderOptions<'_>,
    ) -> crate::markdown::render::RenderedMarkdown {
        let mut map = self.caches.streaming_markdown.borrow_mut();
        if !map.contains_key(cache_key) && map.len() >= 8 {
            map.clear();
        }
        let cache = map.entry(cache_key.to_string()).or_default();
        crate::markdown::render_streaming_cached(cache, source, theme, options)
    }

    pub fn active_theme(&self, appearance: TerminalAppearance) -> Arc<theme::Theme> {
        if let Some(theme) = &self.host.theme_override {
            let strip_surfaces = !self.host.ui_settings.theme_background;
            if !self.viewport.quantize_256 && !strip_surfaces {
                return Arc::clone(theme);
            }
            if let Some((source, quantized, stripped, derived)) =
                self.caches.theme.borrow().derived_override.as_ref()
                && Arc::ptr_eq(source, theme)
                && *quantized == self.viewport.quantize_256
                && *stripped == strip_surfaces
            {
                return Arc::clone(derived);
            }
            let mut next = if self.viewport.quantize_256 {
                theme.quantized_256()
            } else {
                (**theme).clone()
            };
            if strip_surfaces {
                next.clear_surface_backgrounds();
            }
            let derived = Arc::new(next);
            self.caches.theme.borrow_mut().derived_override = Some((
                Arc::clone(theme),
                self.viewport.quantize_256,
                strip_surfaces,
                Arc::clone(&derived),
            ));
            return derived;
        }
        let key = SystemThemeCacheKey {
            appearance,
            has_terminal_background: self.viewport.has_terminal_background.get(),
            terminal_colors: self.viewport.terminal_colors.get(),
            quantize_256: self.viewport.quantize_256,
        };
        if let Some((cached_key, cached_theme)) = self.caches.theme.borrow().system.as_ref()
            && *cached_key == key
        {
            return Arc::clone(cached_theme);
        }
        let base = if !key.has_terminal_background {
            Arc::new(theme::Theme::system_ansi(appearance))
        } else if key.terminal_colors.background.is_some() {
            let input = crate::system_theme::SystemThemeInput::from_terminal_colors(
                &key.terminal_colors,
                appearance,
            );
            Arc::new(crate::system_theme::generate_system_theme(&input))
        } else {
            Arc::new(theme::Theme::system(appearance))
        };
        let resolved = if key.quantize_256 {
            Arc::new(base.quantized_256())
        } else {
            base
        };
        self.caches.theme.borrow_mut().system = Some((key, Arc::clone(&resolved)));
        resolved
    }

    pub fn effective_appearance(&self) -> TerminalAppearance {
        self.host
            .theme_override
            .as_ref()
            .map_or_else(|| self.viewport.appearance.get(), |theme| theme.appearance)
    }

    pub fn effective_markdown_appearance(
        &self,
        fallback_appearance: TerminalAppearance,
    ) -> crate::markdown::Appearance {
        if let Some(theme) = &self.host.theme_override {
            return match theme.appearance {
                TerminalAppearance::Light => crate::markdown::Appearance::Light,
                TerminalAppearance::Dark => crate::markdown::Appearance::Dark,
            };
        }
        if !self.viewport.has_terminal_background.get() {
            return crate::markdown::Appearance::Ansi;
        }
        match fallback_appearance {
            TerminalAppearance::Light => crate::markdown::Appearance::Light,
            TerminalAppearance::Dark => crate::markdown::Appearance::Dark,
        }
    }

    pub fn set_theme_by_name(&mut self, name: &str, appearance: TerminalAppearance) {
        let trimmed = name.trim();
        let cwd_path = PathBuf::from(&self.session.cwd);
        if trimmed.is_empty() || trimmed.eq_ignore_ascii_case(theme::SYSTEM_THEME_NAME) {
            self.host.theme_override = None;
            self.host.theme_file_stamp = None;
            self.host.ui_settings.theme_name = theme::SYSTEM_THEME_NAME.to_string();
        } else {
            let is_auto_pair = theme::parse_auto_theme_setting(trimmed).is_some();
            let resolved = theme::Theme::resolve(
                Some(trimmed),
                appearance,
                self.host.agent_dir.as_deref(),
                Some(&cwd_path),
                self.host.ui_settings.project_trusted,
                &self.host.ui_settings.extra_themes,
            );
            self.host.theme_file_stamp = resolved
                .source_path
                .as_deref()
                .and_then(theme::ThemeFileStamp::capture);
            self.host.ui_settings.theme_name = if is_auto_pair {
                trimmed.to_string()
            } else {
                resolved.name.clone()
            };
            self.host.theme_override =
                if resolved.name.eq_ignore_ascii_case(theme::SYSTEM_THEME_NAME) && !is_auto_pair {
                    None
                } else {
                    Some(Arc::new(resolved))
                };
        }
        self.host.theme_revision = self.host.theme_revision.wrapping_add(1);
    }

    /// Re-apply live terminal color/appearance changes (e.g. DEC mode 2031 or late OSC replies).
    pub fn on_terminal_colors_changed(
        &mut self,
        colors: crate::system_theme::TerminalColors,
        appearance: TerminalAppearance,
    ) {
        self.viewport.terminal_colors.set(colors);
        self.viewport
            .has_terminal_background
            .set(colors.background.is_some());
        self.viewport.appearance.set(appearance);
        if theme::parse_auto_theme_setting(&self.host.ui_settings.theme_name).is_some() {
            let pair = self.host.ui_settings.theme_name.clone();
            self.set_theme_by_name(&pair, appearance);
        } else {
            self.host.theme_revision = self.host.theme_revision.wrapping_add(1);
        }
    }

    pub fn expand_key_hint(&self) -> String {
        self.host
            .keybindings
            .key_text(keybindings::AppAction::ToolsExpand)
    }

    pub fn interrupt_key_hint(&self) -> String {
        self.host
            .keybindings
            .key_text(keybindings::AppAction::Interrupt)
    }

    pub fn item_expanded(&self, index: usize) -> bool {
        self.transcript
            .item_expanded_overrides
            .get(&index)
            .copied()
            .unwrap_or(self.transcript.tools_expanded)
    }

    pub fn thinking_hidden(&self, index: usize) -> bool {
        self.transcript
            .item_expanded_overrides
            .get(&index)
            .map(|expanded| !expanded)
            .unwrap_or(self.transcript.hide_thinking_block)
    }

    pub(super) fn is_inline_diff_tool(&self, tool_name: &str) -> bool {
        self.transcript
            .tool_preview_provider
            .as_deref()
            .is_some_and(|provider| provider.supports_tool(tool_name))
    }

    pub fn is_item_expandable_card(&self, index: usize) -> bool {
        let Some(item) = self.transcript.items.get(index) else {
            return false;
        };
        match item {
            TranscriptItem::Tool { name, .. } => !self.is_inline_diff_tool(name),
            TranscriptItem::Shell { .. }
            | TranscriptItem::CompactionSummary { .. }
            | TranscriptItem::BranchSummary { .. }
            | TranscriptItem::SkillInvocation { .. } => true,
            TranscriptItem::Custom {
                entry,
                message: true,
                ..
            } => self.host.presenters.is_custom_message_collapsible(
                entry
                    .get("customType")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or(""),
                entry,
            ),
            _ => false,
        }
    }

    pub fn is_assistant_thinking_row_expandable(
        &self,
        index: usize,
        rel_line: usize,
        has_tui_spots: bool,
    ) -> bool {
        if has_tui_spots {
            return false;
        }
        let Some(TranscriptItem::Assistant { thinking, text, .. }) =
            self.transcript.items.get(index)
        else {
            return false;
        };
        if thinking.trim().is_empty() {
            return false;
        }
        text.trim().is_empty() || (self.thinking_hidden(index) && rel_line == 0)
    }

    pub fn toggle_item_expansion(&mut self, index: usize) -> bool {
        let Some(item) = self.transcript.items.get(index) else {
            return false;
        };
        let next = match item {
            TranscriptItem::Assistant { thinking, .. } if !thinking.trim().is_empty() => {
                self.thinking_hidden(index)
            }
            TranscriptItem::Tool { name, .. } if !self.is_inline_diff_tool(name) => {
                !self.item_expanded(index)
            }
            TranscriptItem::Shell { .. }
            | TranscriptItem::CompactionSummary { .. }
            | TranscriptItem::BranchSummary { .. }
            | TranscriptItem::SkillInvocation { .. } => !self.item_expanded(index),
            TranscriptItem::Custom {
                entry,
                message: true,
                ..
            } if self.host.presenters.is_custom_message_collapsible(
                entry
                    .get("customType")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or(""),
                entry,
            ) =>
            {
                !self.item_expanded(index)
            }
            _ => return false,
        };
        self.transcript.item_expanded_overrides.insert(index, next);
        if !next {
            self.transcript.tool_scroll_offsets.remove(&(index as u64));
        }
        self.transcript.meta.bump_version_at(index);
        true
    }

    pub fn effective_expanded_tool_max_lines(&self) -> Option<usize> {
        let budget = self.viewport.last_transcript_budget_height.get();
        let height = if budget > 0 {
            budget
        } else {
            self.viewport.last_transcript_area.get().height
        };
        self.host
            .ui_settings
            .effective_expanded_tool_max_lines(height)
    }

    pub fn tool_scroll_offset(&self, key: u64) -> usize {
        self.transcript
            .tool_scroll_offsets
            .get(&key)
            .copied()
            .unwrap_or(0)
    }

    pub fn scroll_tool_region(
        &mut self,
        region: &pi_tui_sdk::TuiScrollRegion,
        delta_lines: isize,
    ) -> bool {
        if delta_lines == 0 {
            return false;
        }
        let visible = region.line_end.saturating_sub(region.line_start);
        let max_offset = region.total_lines.saturating_sub(visible);
        let current = region.offset.min(max_offset);
        let next = if delta_lines < 0 {
            current.saturating_sub(delta_lines.unsigned_abs())
        } else {
            current.saturating_add(delta_lines as usize).min(max_offset)
        };
        if next == current {
            return false;
        }
        if next == 0 {
            self.transcript.tool_scroll_offsets.remove(&region.key);
        } else {
            self.transcript.tool_scroll_offsets.insert(region.key, next);
        }
        self.host.transcript_ui_revision = self.host.transcript_ui_revision.wrapping_add(1);
        true
    }

    pub fn reset_tool_scroll(&mut self, key: u64) {
        if self.transcript.tool_scroll_offsets.remove(&key).is_some() {
            self.host.transcript_ui_revision = self.host.transcript_ui_revision.wrapping_add(1);
        }
    }

    pub(super) fn bump_tool_meta_version(&mut self, id: &ToolCallId) {
        if let Some(index) =
            self.transcript
                .items
                .iter()
                .enumerate()
                .rev()
                .find_map(|(index, item)| match item {
                    TranscriptItem::Tool { id: item_id, .. } if item_id == id => Some(index),
                    _ => None,
                })
        {
            self.transcript.meta.bump_version_at(index);
        } else {
            self.transcript.overrides_revision = self.transcript.overrides_revision.wrapping_add(1);
        }
    }

    pub(super) fn record_usage_delta(&mut self, usage: &pi_core::Usage) {
        self.session.session_usage.input =
            self.session.session_usage.input.saturating_add(usage.input);
        self.session.session_usage.output = self
            .session
            .session_usage
            .output
            .saturating_add(usage.output);
        self.session.session_usage.cache_read = self
            .session
            .session_usage
            .cache_read
            .saturating_add(usage.cache_read);
        self.session.session_usage.cache_write = self
            .session
            .session_usage
            .cache_write
            .saturating_add(usage.cache_write);
        self.session.session_usage.total_tokens = self
            .session
            .session_usage
            .input
            .saturating_add(self.session.session_usage.output)
            .saturating_add(self.session.session_usage.cache_read)
            .saturating_add(self.session.session_usage.cache_write);
        self.session.session_usage.cost.input += usage.cost.input;
        self.session.session_usage.cost.output += usage.cost.output;
        self.session.session_usage.cost.cache_read += usage.cost.cache_read;
        self.session.session_usage.cost.cache_write += usage.cost.cache_write;
        self.session.session_usage.cost.total += usage.cost.total;
    }

    pub(super) fn maybe_compute_edit_preview(
        &mut self,
        id: &ToolCallId,
        tool_name: &str,
        args: &serde_json::Value,
    ) {
        let Some(provider) = self.transcript.tool_preview_provider.as_deref() else {
            return;
        };
        if !provider.supports_tool(tool_name) {
            return;
        }
        let args_key = serde_json::to_string(args).unwrap_or_default();
        if self
            .transcript
            .tool_edit_previews
            .get(id)
            .is_some_and(|entry| entry.args_key == args_key)
        {
            return;
        }
        if self.transcript.async_edit_previews {
            let cleared_previous = self
                .transcript
                .tool_edit_previews
                .insert(
                    id.clone(),
                    ToolEditPreviewEntry {
                        args_key: args_key.clone(),
                        preview: None,
                    },
                )
                .and_then(|previous| previous.preview)
                .is_some();
            if cleared_previous {
                self.bump_tool_meta_version(id);
            }
            self.transcript
                .pending_edit_preview_jobs
                .push(EditPreviewJob {
                    epoch: self.session.epoch,
                    tool_call_id: id.clone(),
                    tool_name: tool_name.to_owned(),
                    cwd: PathBuf::from(&self.session.cwd),
                    args: args.clone(),
                    args_key,
                });
            return;
        }
        let cwd = Path::new(&self.session.cwd);
        if let Some(preview) = compute_tool_edit_preview(Some(provider), tool_name, cwd, args) {
            self.transcript.tool_edit_previews.insert(
                id.clone(),
                ToolEditPreviewEntry {
                    args_key,
                    preview: Some(preview),
                },
            );
            self.bump_tool_meta_version(id);
        }
    }

    /// Reduce one semantic UI message into application state.
    ///
    /// Terminal input is routed by the controller; runtime notifications enter
    /// through this message seam so the event loop does not mutate view state
    /// field-by-field.
    pub fn update(&mut self, message: AppMessage) {
        match message {
            AppMessage::EffectCompleted(done) if done.epoch == self.session.epoch => {
                self.transcript.awaiting_assistant = false;
                match done.status {
                    Ok(status) if status.contains('\n') => {
                        self.transcript.items.push(TranscriptItem::Notice(status));
                        self.status = "Ready".to_string();
                    }
                    Ok(status) => self.status = status,
                    Err(error) => self.status = format!("Error: {error}"),
                }
            }
            AppMessage::EffectCompleted(_) => {}
            AppMessage::EditPreviewCompleted(done) if done.epoch == self.session.epoch => {
                match done.preview {
                    Some(preview) => {
                        if let Some(entry) = self
                            .transcript
                            .tool_edit_previews
                            .get_mut(&done.tool_call_id)
                            && entry.args_key == done.args_key
                        {
                            entry.preview = Some(preview);
                            self.bump_tool_meta_version(&done.tool_call_id);
                        }
                    }
                    None => {
                        if self
                            .transcript
                            .tool_edit_previews
                            .get(&done.tool_call_id)
                            .is_some_and(|entry| {
                                entry.args_key == done.args_key && entry.preview.is_none()
                            })
                        {
                            self.transcript
                                .tool_edit_previews
                                .remove(&done.tool_call_id);
                        }
                    }
                }
            }
            AppMessage::EditPreviewCompleted(_) => {}
            AppMessage::ClipboardCopyCompleted(done) => match done.result {
                Ok(Some(feedback)) => {
                    if let Some(flash) = feedback.flash {
                        self.flash(flash);
                    }
                    self.status = feedback.status;
                }
                Ok(None) => {}
                Err(error) => {
                    self.status = format!("Copy failed: {error}");
                }
            },
            AppMessage::TrustRequested(request) => {
                self.viewport.screen_selection = None;
                self.modal.trust_prompt = Some(request.into());
                self.status = "Choose project trust".to_string();
            }
            AppMessage::AnimationTick => self.advance_animation(),
            AppMessage::Quit => self.quit = true,
        }
    }

    pub fn clear_transcript(&mut self) {
        self.transcript.items.clear();
        self.transcript.meta.clear();
        self.caches.streaming_markdown.borrow_mut().clear();
        self.host.hovered_tui_spot = None;
        self.host.hovered_pointer_shape = crate::terminal::PointerShape::Default;
        self.host.tui_next_repaint_at.set(None);
        if self.host.tui_registry.has_tui_event_listeners() {
            let effects = self.host.tui_registry.dispatch_tui_event(
                pi_tui_sdk::TuiLifecycleEvent::Reset(pi_tui_sdk::TuiResetReason::Clear),
                pi_core::time::unix_timestamp_ms(),
            );
            self.host.pending_tui_effects.extend(effects);
        }
        self.host.transcript_ui_revision = self.host.transcript_ui_revision.wrapping_add(1);
        self.transcript.item_expanded_overrides.clear();
        self.transcript.tool_scroll_offsets.clear();
        self.transcript.tool_edit_previews.clear();
        self.transcript.pending_edit_preview_jobs.clear();
        self.transcript.tool_delta_throttle.clear();
        self.transcript.overrides_revision = self.transcript.overrides_revision.wrapping_add(1);
        self.transcript.streaming_assistant = None;
        self.transcript.awaiting_assistant = false;
        self.transcript.working_started_at = None;
        self.transcript.bash_line = None;
        self.viewport.transcript_scroll.set(TranscriptScroll::new());
        self.viewport.screen_selection = None;
    }

    pub fn has_active_animation(&self) -> bool {
        self.viewport.screen_selection.is_none()
            && (self.transcript.working_started_at.is_some()
                || self.transcript.awaiting_assistant
                || self.session.activities.has_spinning()
                || self.host.extension_surface.has_spinning_presentation()
                || self
                    .modal
                    .login_dialog
                    .as_ref()
                    .is_some_and(|d| matches!(d.step, crate::login_dialog::LoginStep::Waiting(_)))
                || self.transcript.streaming_assistant.is_some_and(|index| {
                    matches!(
                        self.transcript.items.get(index),
                        Some(TranscriptItem::Assistant {
                            streaming: true,
                            ..
                        })
                    )
                }))
    }

    pub fn advance_animation(&mut self) {
        self.viewport.animation_frame = (self.viewport.animation_frame + 1) % ACTIVITY_FRAME_COUNT;
    }

    pub fn working_elapsed_seconds(&self) -> u64 {
        self.transcript
            .working_started_at
            .map_or(0, |started_at| started_at.elapsed().as_secs())
    }
}
