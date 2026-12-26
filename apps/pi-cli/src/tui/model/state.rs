//! Interactive TUI application state, event reduction, and session-rebind lifecycle transitions.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use pi_coding::{ProjectTrustOption, ProjectTrustPromptRequest};
use pi_core::{AgentEvent, Message, ModelSpec, StopReason, StreamEvent, ThinkingLevel, ToolCallId};
use pi_plugin::CommandSpec;
use pi_session::{
    AgentSessionEvent, AgentSessionSnapshot, CacheMissTracker, QueueSnapshot, Session,
    SessionEntry, SessionRuntimeInventory, StartupResourceDiagnostic, StartupResourceEntry,
    aggregate_document_usage, current_session_context_tokens, format_cache_miss_notice,
    format_cache_warming_usage, should_notify_cache_miss,
};
use ratatui::layout::{Position, Rect};

use crate::commands::auth::{self, AuthProviderInfo};
use crate::modes::assistant_text;
use crate::tui::ACTIVITY_FRAME_COUNT;
use crate::tui::bottom_pane::BottomPaneView;
use crate::tui::components::{ComposerInput, SelectionList};
use crate::tui::layout_cache::TranscriptLayoutCache;
use crate::tui::message::AppMessage;
use crate::tui::session_catalog::{
    SessionChoice, SessionEntryChoice, discover_session_choices_for_workspace,
    session_entry_choices,
};
use crate::tui::terminal::{ScrollInputNormalizer, TerminalAppearance};
use crate::tui::text_selection::ScreenSelection;
use crate::tui::transcript::{
    AssistantSegment, EditPreviewJob, RunReplayContext, ShellState, ToolEditPreviewEntry,
    ToolState, TranscriptItem, TranscriptItemMeta, TranscriptMetaStore, TranscriptStore,
    assistant_context_usage, assistant_error, assistant_meta, assistant_segments,
    compute_tool_edit_preview, format_tool_input, format_tool_result, latest_context_usage,
    parse_skill_block, push_history_record_with_meta_in_runs, session_entry_token_usage,
    summarize_tool_args, thinking_text, tool_result_text, user_text,
};
use crate::tui::{extensions, footer, keybindings, settings_view, theme};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct InputHistory {
    pub(crate) entries: Vec<String>,
    cursor: Option<usize>,
    draft: String,
}

impl InputHistory {
    pub(in crate::tui) fn from_transcript(transcript: &[TranscriptItem]) -> Self {
        let mut history = Self::default();
        for item in transcript {
            if let TranscriptItem::User(input) = item {
                history.record(input);
            }
        }
        history
    }

    pub(crate) fn record(&mut self, input: &str) {
        let input = input.trim();
        if input.is_empty() {
            return;
        }
        if self.entries.last().is_none_or(|previous| previous != input) {
            self.entries.push(input.to_string());
        }
        self.reset_navigation();
    }

    pub(crate) fn older(&mut self, current: &str) -> Option<String> {
        if self.entries.is_empty() {
            return None;
        }
        let index = match self.cursor {
            Some(index) => index.saturating_sub(1),
            None => {
                self.draft = current.to_string();
                self.entries.len() - 1
            }
        };
        self.cursor = Some(index);
        Some(self.entries[index].clone())
    }

    pub(crate) fn newer(&mut self) -> Option<String> {
        let index = self.cursor?;
        if index + 1 < self.entries.len() {
            let next = index + 1;
            self.cursor = Some(next);
            Some(self.entries[next].clone())
        } else {
            self.cursor = None;
            Some(std::mem::take(&mut self.draft))
        }
    }

    pub(crate) fn reset_navigation(&mut self) {
        self.cursor = None;
        self.draft.clear();
    }

    pub(in crate::tui) fn is_browsing(&self) -> bool {
        self.cursor.is_some()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::tui) enum AuthOperation {
    Login,
    Logout,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::tui) struct AuthRequest {
    pub(in crate::tui) operation: AuthOperation,
    pub(in crate::tui) provider: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::tui) enum CtrlCAction {
    ClearComposer,
    Interrupt,
    Quit,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::tui) struct ThinkingChoice {
    pub(in crate::tui) level: ThinkingLevel,
    pub(in crate::tui) description: &'static str,
}

pub(in crate::tui) const THINKING_CHOICES: [ThinkingChoice; 7] = [
    ThinkingChoice {
        level: ThinkingLevel::Off,
        description: "No reasoning",
    },
    ThinkingChoice {
        level: ThinkingLevel::Minimal,
        description: "Very brief reasoning (~1k tokens)",
    },
    ThinkingChoice {
        level: ThinkingLevel::Low,
        description: "Light reasoning (~2k tokens)",
    },
    ThinkingChoice {
        level: ThinkingLevel::Medium,
        description: "Moderate reasoning (~8k tokens)",
    },
    ThinkingChoice {
        level: ThinkingLevel::High,
        description: "Deep reasoning (~16k tokens)",
    },
    ThinkingChoice {
        level: ThinkingLevel::XHigh,
        description: "Extra-high reasoning (~32k tokens)",
    },
    ThinkingChoice {
        level: ThinkingLevel::Max,
        description: "Maximum reasoning",
    },
];

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(in crate::tui) struct RegisteredPluginInventory {
    pub(in crate::tui) js_extensions: Vec<String>,
    pub(in crate::tui) rust_plugins: Vec<String>,
    pub(in crate::tui) context_files: Vec<StartupResourceEntry>,
    pub(in crate::tui) skills: Vec<StartupResourceEntry>,
    pub(in crate::tui) prompts: Vec<StartupResourceEntry>,
    pub(in crate::tui) diagnostics: Vec<StartupResourceDiagnostic>,
}

impl RegisteredPluginInventory {
    pub(in crate::tui) fn from_runtime(inventory: &SessionRuntimeInventory) -> Self {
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

    pub(in crate::tui) fn has_resources(&self) -> bool {
        !self.context_files.is_empty()
            || !self.skills.is_empty()
            || !self.prompts.is_empty()
            || !self.js_extensions.is_empty()
            || !self.rust_plugins.is_empty()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::tui) struct LastClickState {
    pub(in crate::tui) timestamp: Instant,
    pub(in crate::tui) count: u8,
    pub(in crate::tui) row: u16,
    pub(in crate::tui) word_start: u16,
    pub(in crate::tui) word_end: u16,
}

pub(in crate::tui) const FLASH_TOAST_DURATION: Duration = Duration::from_millis(1000);
pub(in crate::tui) const DOUBLE_CLICK_INTERVAL: Duration = Duration::from_millis(500);
pub(in crate::tui) const SELECTION_AUTO_SCROLL_INTERVAL: Duration = Duration::from_millis(50);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(in crate::tui) enum ResumeSortMode {
    #[default]
    Threaded,
    Recent,
    Fuzzy,
}

impl ResumeSortMode {
    pub(in crate::tui) fn label(self) -> &'static str {
        match self {
            Self::Threaded => "Threaded",
            Self::Recent => "Recent",
            Self::Fuzzy => "Fuzzy",
        }
    }

    pub(in crate::tui) fn next(self) -> Self {
        match self {
            Self::Threaded => Self::Recent,
            Self::Recent => Self::Fuzzy,
            Self::Fuzzy => Self::Threaded,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(in crate::tui) struct SelectorState {
    pub(in crate::tui) query: String,
    pub(in crate::tui) model_scope_all: bool,
    pub(in crate::tui) resume_all_folders: bool,
    pub(in crate::tui) resume_named_only: bool,
    pub(in crate::tui) resume_sort: ResumeSortMode,
    pub(in crate::tui) resume_show_path: bool,
    pub(in crate::tui) resume_confirm_delete: Option<PathBuf>,
    pub(in crate::tui) resume_renaming: Option<(PathBuf, String)>,
    pub(in crate::tui) tree_filter: pi_settings::TreeFilterModeSetting,
    pub(in crate::tui) tree_folded: HashSet<String>,
    pub(in crate::tui) tree_h_scroll: usize,
    pub(in crate::tui) tree_editing_label: Option<(String, String)>,
}

impl SelectorState {
    pub(in crate::tui) fn reset_transient(&mut self) {
        self.query.clear();
        self.resume_confirm_delete = None;
        self.resume_renaming = None;
        self.tree_editing_label = None;
        self.tree_h_scroll = 0;
    }

    fn copy_persistent_prefs_from(&mut self, other: &Self) {
        self.model_scope_all = other.model_scope_all;
        self.resume_all_folders = other.resume_all_folders;
        self.resume_named_only = other.resume_named_only;
        self.resume_sort = other.resume_sort;
        self.resume_show_path = other.resume_show_path;
        self.tree_filter = other.tree_filter;
        self.tree_folded = other.tree_folded.clone();
    }
}

/// One pushed modal frame on [`ModalStack`], preserving its own selection/scroll and filter query
/// independently when nested modals (for example `Settings -> Theme`) are pushed and popped.
pub(in crate::tui) struct ModalFrame {
    pub(in crate::tui) view: BottomPaneView,
    pub(in crate::tui) selection: RefCell<SelectionList>,
    pub(in crate::tui) selector: SelectorState,
}

/// Stacked bottom-pane modal state plus trust/auth dialogs.
#[derive(Default)]
pub(in crate::tui) struct ModalStack {
    frames: Vec<ModalFrame>,
    default_selector: SelectorState,
    fallback_selection: RefCell<SelectionList>,
    pub(in crate::tui) scoped_models_picker: settings_view::ScopedModelsPicker,
    pub(in crate::tui) trust_prompt: Option<TrustPromptState>,
    pub(in crate::tui) pending_auth: Option<AuthRequest>,
    pub(in crate::tui) login_dialog: Option<crate::tui::login_dialog::LoginDialogState>,
    pub(in crate::tui) theme_preview_backup: Option<String>,
}

impl ModalStack {
    pub(in crate::tui) fn active_view(&self) -> Option<BottomPaneView> {
        self.frames.last().map(|frame| frame.view)
    }

    pub(in crate::tui) fn push(&mut self, view: BottomPaneView) {
        let mut selector = self.default_selector.clone();
        selector.reset_transient();
        self.frames.push(ModalFrame {
            view,
            selection: RefCell::new(SelectionList::default()),
            selector,
        });
    }

    pub(in crate::tui) fn pop(&mut self) -> Option<BottomPaneView> {
        let frame = self.frames.pop()?;
        self.default_selector
            .copy_persistent_prefs_from(&frame.selector);
        Some(frame.view)
    }

    pub(in crate::tui) fn selection(&self) -> &RefCell<SelectionList> {
        self.frames
            .last()
            .map_or(&self.fallback_selection, |frame| &frame.selection)
    }

    pub(in crate::tui) fn selection_mut(&mut self) -> &mut SelectionList {
        self.frames.last_mut().map_or_else(
            || self.fallback_selection.get_mut(),
            |frame| frame.selection.get_mut(),
        )
    }

    pub(in crate::tui) fn selector(&self) -> &SelectorState {
        self.frames
            .last()
            .map_or(&self.default_selector, |frame| &frame.selector)
    }

    pub(in crate::tui) fn selector_mut(&mut self) -> &mut SelectorState {
        self.frames
            .last_mut()
            .map_or(&mut self.default_selector, |frame| &mut frame.selector)
    }
}

pub(in crate::tui) struct TrustPromptState {
    pub(in crate::tui) cwd: PathBuf,
    pub(in crate::tui) options: Vec<ProjectTrustOption>,
    pub(in crate::tui) selected: usize,
    pub(in crate::tui) response: Option<tokio::sync::oneshot::Sender<Option<usize>>>,
}

impl From<ProjectTrustPromptRequest> for TrustPromptState {
    fn from(request: ProjectTrustPromptRequest) -> Self {
        Self {
            cwd: request.cwd,
            options: request.options,
            selected: 0,
            response: Some(request.response),
        }
    }
}

/// Explicit state-preservation policy when rebinding `App` to a session snapshot.
pub(in crate::tui) enum SessionRebindScope {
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
struct SystemThemeCacheKey {
    appearance: TerminalAppearance,
    has_terminal_background: bool,
    terminal_colors: crate::tui::system_theme::TerminalColors,
    quantize_256: bool,
}

#[derive(Default)]
pub(in crate::tui) struct ThemeCache {
    system: Option<(SystemThemeCacheKey, Arc<theme::Theme>)>,
    derived_override: Option<(Arc<theme::Theme>, bool, bool, Arc<theme::Theme>)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::tui) struct StartupHeaderCacheKey {
    pub(in crate::tui) width: usize,
    pub(in crate::tui) quiet_startup: pi_settings::QuietStartupSetting,
    pub(in crate::tui) tools_expanded: bool,
    pub(in crate::tui) quantize_256: bool,
    pub(in crate::tui) keybindings_fingerprint: u64,
    pub(in crate::tui) styles: [ratatui::style::Style; 7],
    pub(in crate::tui) registered_plugins: RegisteredPluginInventory,
}

#[derive(Default)]
pub(in crate::tui) struct StartupHeaderCache {
    pub(in crate::tui) entry: Option<(
        StartupHeaderCacheKey,
        Arc<Vec<ratatui::text::Line<'static>>>,
    )>,
}

pub(in crate::tui) struct WorkspaceFilesCache {
    pub(in crate::tui) cwd: String,
    pub(in crate::tui) include_hidden: bool,
    pub(in crate::tui) captured_at: Instant,
    /// Cached `(relative_path, lowercased_relative_path, is_dir)` entries for `@file` completion.
    pub(in crate::tui) entries: Arc<Vec<(String, String, bool)>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::tui) struct SuggestionsCacheKey {
    pub(in crate::tui) input_revision: u64,
    pub(in crate::tui) input_text: Arc<str>,
    pub(in crate::tui) cwd: String,
    pub(in crate::tui) dismissed_completion: Option<String>,
    pub(in crate::tui) enable_skill_commands: bool,
    pub(in crate::tui) provider: String,
    pub(in crate::tui) model: String,
    pub(in crate::tui) epoch: u64,
    pub(in crate::tui) catalog_fingerprint: u64,
}

pub(in crate::tui) struct SuggestionsCacheEntry {
    pub(in crate::tui) key: SuggestionsCacheKey,
    pub(in crate::tui) captured_at: Instant,
    pub(in crate::tui) is_file_query: bool,
    pub(in crate::tui) suggestions: Arc<Vec<crate::tui::slash_commands::CommandSuggestion>>,
}

const CLICK_EXPAND_MIN_REVEAL_ROWS: usize = 6;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ClickExpandAnchor {
    old_scroll: usize,
    clicked_line: usize,
    viewport_height: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TranscriptScrollAnchor {
    /// Pinned to the bottom of the transcript (`scroll_top == max_scroll`).
    FollowingEnd,
    /// Pinned to a specific top row offset (`0..=max_scroll`).
    Top {
        row: usize,
        /// Keep `FollowingEnd` disabled even when `row == max_scroll`
        /// (matches legacy `ScrollView.followSuppressedAtEnd`).
        suppress_follow_at_end: bool,
    },
    /// Scroll-up offset applied before the first layout measurement; resolved into
    /// `Top` as soon as `max_scroll` is known.
    PendingFromBottom(usize),
}

/// Fullscreen transcript scroll state matching Pi's `ScrollView` (`scrollTop` + `followingEnd`).
///
/// Once scrolled away from the bottom, the viewport stays anchored to its top row (`scroll_top`)
/// so streaming appends or expanding/collapsing content below never shift earlier history into
/// view. When `following_end` is true, layout growth tracks the new bottom automatically unless a
/// click-triggered expansion would push the clicked row off the top of the viewport.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::tui) struct TranscriptScroll {
    anchor: TranscriptScrollAnchor,
    last_max_scroll: Option<usize>,
    click_expand_anchor: Option<ClickExpandAnchor>,
}

impl TranscriptScroll {
    pub(in crate::tui) const fn new() -> Self {
        Self {
            anchor: TranscriptScrollAnchor::FollowingEnd,
            last_max_scroll: None,
            click_expand_anchor: None,
        }
    }

    pub(in crate::tui) const fn last_max_scroll(self) -> Option<usize> {
        self.last_max_scroll
    }

    pub(in crate::tui) const fn is_following_end(self) -> bool {
        matches!(self.anchor, TranscriptScrollAnchor::FollowingEnd)
    }

    pub(in crate::tui) fn clear_layout_bounds(&mut self) {
        self.last_max_scroll = None;
    }

    pub(in crate::tui) fn resolve_scroll_top(self, max_scroll: usize) -> usize {
        match self.anchor {
            TranscriptScrollAnchor::FollowingEnd => max_scroll,
            TranscriptScrollAnchor::Top { row, .. } => row.min(max_scroll),
            TranscriptScrollAnchor::PendingFromBottom(from_bottom) => {
                max_scroll.saturating_sub(from_bottom.min(max_scroll))
            }
        }
    }

    #[cfg(test)]
    pub(in crate::tui) fn offset_from_bottom(self) -> usize {
        match (self.anchor, self.last_max_scroll) {
            (TranscriptScrollAnchor::FollowingEnd, _) => 0,
            (TranscriptScrollAnchor::PendingFromBottom(off), None) => off,
            (TranscriptScrollAnchor::PendingFromBottom(off), Some(max)) => off.min(max),
            (TranscriptScrollAnchor::Top { row, .. }, Some(max)) => {
                max.saturating_sub(row.min(max))
            }
            (TranscriptScrollAnchor::Top { .. }, None) => 0,
        }
    }

    pub(in crate::tui) fn sync_layout(&mut self, max_scroll: usize) -> usize {
        self.last_max_scroll = Some(max_scroll);
        let click_anchor = self.click_expand_anchor.take();
        match self.anchor {
            TranscriptScrollAnchor::FollowingEnd => {
                if let Some(anchor) = click_anchor
                    && max_scroll > anchor.clicked_line
                {
                    let min_top_for_reveal = anchor
                        .clicked_line
                        .saturating_add(CLICK_EXPAND_MIN_REVEAL_ROWS)
                        .saturating_sub(anchor.viewport_height.saturating_sub(1));
                    let row = anchor
                        .old_scroll
                        .max(min_top_for_reveal)
                        .min(anchor.clicked_line)
                        .min(max_scroll);
                    self.anchor = if row >= max_scroll {
                        TranscriptScrollAnchor::FollowingEnd
                    } else {
                        TranscriptScrollAnchor::Top {
                            row,
                            suppress_follow_at_end: false,
                        }
                    };
                    return row;
                }
                max_scroll
            }
            TranscriptScrollAnchor::PendingFromBottom(from_bottom) => {
                let row = max_scroll.saturating_sub(from_bottom.min(max_scroll));
                if row >= max_scroll {
                    self.anchor = TranscriptScrollAnchor::FollowingEnd;
                } else {
                    self.anchor = TranscriptScrollAnchor::Top {
                        row,
                        suppress_follow_at_end: false,
                    };
                }
                row
            }
            TranscriptScrollAnchor::Top {
                row,
                mut suppress_follow_at_end,
            } => {
                let clamped = row.min(max_scroll);
                if clamped < max_scroll {
                    suppress_follow_at_end = false;
                }
                if clamped >= max_scroll && !suppress_follow_at_end {
                    self.anchor = TranscriptScrollAnchor::FollowingEnd;
                } else {
                    self.anchor = TranscriptScrollAnchor::Top {
                        row: clamped,
                        suppress_follow_at_end,
                    };
                }
                clamped
            }
        }
    }

    pub(in crate::tui) fn scroll_up(&mut self, lines: usize) -> bool {
        self.click_expand_anchor = None;
        if lines == 0 {
            return false;
        }
        if let Some(max_scroll) = self.last_max_scroll {
            let start = self.resolve_scroll_top(max_scroll);
            let next = start.saturating_sub(lines);
            let was_following = self.is_following_end();
            let next_following = next >= max_scroll;
            self.anchor = if next_following {
                TranscriptScrollAnchor::FollowingEnd
            } else {
                TranscriptScrollAnchor::Top {
                    row: next,
                    suppress_follow_at_end: false,
                }
            };
            next != start || next_following != was_following
        } else {
            let before = self.anchor;
            self.anchor = match self.anchor {
                TranscriptScrollAnchor::FollowingEnd => {
                    TranscriptScrollAnchor::PendingFromBottom(lines)
                }
                TranscriptScrollAnchor::PendingFromBottom(off) => {
                    TranscriptScrollAnchor::PendingFromBottom(off.saturating_add(lines))
                }
                TranscriptScrollAnchor::Top { row, .. } => TranscriptScrollAnchor::Top {
                    row: row.saturating_sub(lines),
                    suppress_follow_at_end: false,
                },
            };
            self.anchor != before
        }
    }

    pub(in crate::tui) fn scroll_down(&mut self, lines: usize) -> bool {
        self.click_expand_anchor = None;
        if lines == 0 {
            return false;
        }
        if let Some(max_scroll) = self.last_max_scroll {
            let start = self.resolve_scroll_top(max_scroll);
            let next = start.saturating_add(lines).min(max_scroll);
            let was_following = self.is_following_end();
            let next_following = next >= max_scroll;
            self.anchor = if next_following {
                TranscriptScrollAnchor::FollowingEnd
            } else {
                TranscriptScrollAnchor::Top {
                    row: next,
                    suppress_follow_at_end: false,
                }
            };
            next != start || next_following != was_following
        } else {
            let before = self.anchor;
            self.anchor = match self.anchor {
                TranscriptScrollAnchor::FollowingEnd => TranscriptScrollAnchor::FollowingEnd,
                TranscriptScrollAnchor::PendingFromBottom(off) => {
                    let next = off.saturating_sub(lines);
                    if next == 0 {
                        TranscriptScrollAnchor::FollowingEnd
                    } else {
                        TranscriptScrollAnchor::PendingFromBottom(next)
                    }
                }
                TranscriptScrollAnchor::Top { row, .. } => TranscriptScrollAnchor::Top {
                    row: row.saturating_add(lines),
                    suppress_follow_at_end: false,
                },
            };
            self.anchor != before
        }
    }

    pub(in crate::tui) fn scroll_to(
        &mut self,
        target_top: usize,
        max_scroll: usize,
        disable_follow: bool,
    ) -> bool {
        self.click_expand_anchor = None;
        self.last_max_scroll = Some(max_scroll);
        let before = self.anchor;
        let clamped = target_top.min(max_scroll);
        let suppress = disable_follow && clamped >= max_scroll;
        self.anchor = if !suppress && clamped >= max_scroll {
            TranscriptScrollAnchor::FollowingEnd
        } else {
            TranscriptScrollAnchor::Top {
                row: clamped,
                suppress_follow_at_end: suppress,
            }
        };
        self.anchor != before
    }

    pub(in crate::tui) fn scroll_to_end(&mut self) {
        self.click_expand_anchor = None;
        self.anchor = TranscriptScrollAnchor::FollowingEnd;
    }

    pub(in crate::tui) fn note_click_expand_anchor(
        &mut self,
        old_scroll: usize,
        clicked_line: usize,
        viewport_height: usize,
    ) {
        if self.is_following_end() {
            self.click_expand_anchor = Some(ClickExpandAnchor {
                old_scroll,
                clicked_line,
                viewport_height,
            });
        }
    }
}

/// Async completion emitted by non-blocking filesystem scans (`/resume` session discovery and
/// `@file` workspace inventory walks) running on Tokio's blocking thread pool.
#[derive(Debug)]
pub(in crate::tui) enum BackgroundScanResult {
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
pub(in crate::tui) struct SessionMirror {
    pub(in crate::tui) queue: QueueSnapshot,
    pub(in crate::tui) pending_recovery: Option<pi_session::PendingRecoverySummary>,
    pub(in crate::tui) is_suspending: bool,
    pub(in crate::tui) suspended: Option<pi_core::SuspendReason>,
    pub(in crate::tui) command_specs: Vec<CommandSpec>,
    pub(in crate::tui) command_catalog: Vec<pi_plugin::CommandCatalogEntry>,
    pub(in crate::tui) command_completions: Vec<pi_plugin::CommandCompletions>,
    pub(in crate::tui) model_specs: Vec<ModelSpec>,
    pub(in crate::tui) registered_plugins: RegisteredPluginInventory,
    pub(in crate::tui) session_choices: Vec<SessionChoice>,
    pub(in crate::tui) session_choices_source: Option<(PathBuf, PathBuf)>,
    pub(in crate::tui) active_workspace_preset: Option<String>,
    pub(in crate::tui) tree_choices: Vec<SessionEntryChoice>,
    pub(in crate::tui) fork_choices: Vec<SessionEntryChoice>,
    pub(in crate::tui) login_providers: Vec<AuthProviderInfo>,
    pub(in crate::tui) logout_providers: Vec<AuthProviderInfo>,
    pub(in crate::tui) provider: String,
    pub(in crate::tui) provider_is_subscription: bool,
    pub(in crate::tui) model: String,
    pub(in crate::tui) thinking: String,
    pub(in crate::tui) cwd: String,
    pub(in crate::tui) session_name: Option<String>,
    pub(in crate::tui) session_tokens: u64,
    pub(in crate::tui) session_usage: pi_core::Usage,
    pub(in crate::tui) latest_cache_hit_rate: Option<f64>,
    pub(in crate::tui) cache_miss_tracker: CacheMissTracker,
    pub(in crate::tui) last_cache_warming_notice: Option<(usize, f64, Option<String>)>,
    pub(in crate::tui) git_branch: Option<String>,
    pub(in crate::tui) last_git_branch_refresh: Option<Instant>,
    pub(in crate::tui) context_tokens: Option<u64>,
    pub(in crate::tui) last_context_messages: Option<Arc<Vec<Message>>>,
    pub(in crate::tui) is_running: bool,
    pub(in crate::tui) active_run_id: Option<String>,
    pub(in crate::tui) compacting: bool,
    pub(in crate::tui) activities: crate::tui::presentation::ActivityState,
    pub(in crate::tui) runtime_env: pi_core::Environment,
    pub(in crate::tui) epoch: u64,
}

#[derive(Clone, Copy, Debug)]
pub(in crate::tui) struct ToolDeltaThrottleEntry {
    pub(in crate::tui) last_sampled_at: Instant,
    pub(in crate::tui) last_sampled_len: usize,
    pub(in crate::tui) has_summary: bool,
}

/// Transcript entries, streaming state, expansion overrides, and live edit previews.
pub(in crate::tui) struct TranscriptModel {
    pub(in crate::tui) items: TranscriptStore,
    pub(in crate::tui) meta: TranscriptMetaStore,
    pub(in crate::tui) show_startup_header: bool,
    pub(in crate::tui) streaming_assistant: Option<usize>,
    pub(in crate::tui) awaiting_assistant: bool,
    pub(in crate::tui) working_started_at: Option<Instant>,
    pub(in crate::tui) tool_started_at: HashMap<ToolCallId, Instant>,
    pub(in crate::tui) tool_delta_throttle: HashMap<ToolCallId, ToolDeltaThrottleEntry>,
    pub(in crate::tui) bash_line: Option<usize>,
    pub(in crate::tui) tools_expanded: bool,
    pub(in crate::tui) hide_thinking_block: bool,
    pub(in crate::tui) item_expanded_overrides: HashMap<usize, bool>,
    pub(in crate::tui) tool_scroll_offsets: HashMap<u64, usize>,
    pub(in crate::tui) overrides_revision: u64,
    pub(in crate::tui) tool_edit_previews: HashMap<ToolCallId, ToolEditPreviewEntry>,
    pub(in crate::tui) pending_edit_preview_jobs: Vec<EditPreviewJob>,
    pub(in crate::tui) async_edit_previews: bool,
    pub(in crate::tui) tool_preview_provider: Option<Arc<dyn crate::tui::ToolPreviewProvider>>,
}

/// Interactive composer draft, input history, and completion palette state.
#[derive(Default)]
pub(in crate::tui) struct ComposerState {
    pub(in crate::tui) input: ComposerInput,
    pub(in crate::tui) history: InputHistory,
    pub(in crate::tui) command_palette: RefCell<SelectionList>,
    pub(in crate::tui) dismissed_completion: Option<String>,
    pub(in crate::tui) had_wide_glyphs: Cell<bool>,
}

/// Terminal viewport geometry, scroll/selection/search interaction, and appearance state.
pub(in crate::tui) struct ViewportState {
    pub(in crate::tui) fullscreen: bool,
    pub(in crate::tui) last_transcript_area: Cell<Rect>,
    pub(in crate::tui) last_transcript_budget_height: Cell<u16>,
    pub(in crate::tui) jump_to_latest_rect: Cell<Option<Rect>>,
    pub(in crate::tui) transcript_scroll: Cell<TranscriptScroll>,
    pub(in crate::tui) scroll_input: ScrollInputNormalizer,
    pub(in crate::tui) scrollbar_interaction:
        crate::tui::components::scrollbar::ScrollbarInteraction,
    pub(in crate::tui) screen_selection: Option<ScreenSelection>,
    pub(in crate::tui) selection_auto_scroll: Option<(i8, Position)>,
    pub(in crate::tui) last_click: Option<LastClickState>,
    pub(in crate::tui) suppress_next_left_mouse_up: bool,
    pub(in crate::tui) search: crate::tui::search::TranscriptSearchState,
    pub(in crate::tui) appearance: Cell<TerminalAppearance>,
    pub(in crate::tui) has_terminal_background: Cell<bool>,
    pub(in crate::tui) terminal_colors: Cell<crate::tui::system_theme::TerminalColors>,
    pub(in crate::tui) quantize_256: bool,
    pub(in crate::tui) animation_frame: usize,
    pub(in crate::tui) flash_toast: Option<(String, Instant)>,
}

/// Plugin/extension UI bridge, theme/keybinding/settings state, and background scan channels.
pub(in crate::tui) struct HostUiState {
    pub(in crate::tui) extension_surface: extensions::ExtensionSurface,
    pub(in crate::tui) presenters: Arc<pi_plugin::PresentationRegistry>,
    pub(in crate::tui) tui_registry: Arc<pi_plugin::ratatui::TuiRegistry>,
    pub(in crate::tui) plugin_overlay: Option<Box<dyn pi_plugin::ratatui::ErasedTuiOverlay>>,
    pub(in crate::tui) plugin_overlay_signal: Option<pi_core::AbortSignal>,
    pub(in crate::tui) hovered_tui_spot: Option<(
        pi_plugin::ratatui::TuiSpotKey,
        pi_plugin::ratatui::TuiCursor,
    )>,
    pub(in crate::tui) hovered_pointer_shape: crate::tui::terminal::PointerShape,
    /// Bumped only when plugin/host state affecting transcript rendering changes.
    pub(in crate::tui) transcript_ui_revision: u64,
    /// Bumped when chrome/region/popover/overlay state changes without touching transcript layout.
    pub(in crate::tui) chrome_ui_revision: u64,
    pub(in crate::tui) tui_next_repaint_at: Cell<Option<Instant>>,
    pub(in crate::tui) tui_effect_repaint_at: Option<Instant>,
    pub(in crate::tui) pending_tui_effects: Vec<pi_plugin::ratatui::TuiEffect>,
    pub(in crate::tui) pending_tui_commands: Vec<String>,
    pub(in crate::tui) last_tui_region_areas:
        RefCell<Vec<(pi_plugin::ratatui::TuiRegionPlacement, String, Rect)>>,
    pub(in crate::tui) last_plugin_popover_area: Cell<Rect>,
    pub(in crate::tui) last_plugin_bottom_pane_area: Cell<Rect>,
    pub(in crate::tui) pending_host_op: Option<pi_plugin::UiHostOperation>,
    pub(in crate::tui) agent_dir: Option<PathBuf>,
    pub(in crate::tui) theme_override: Option<Arc<theme::Theme>>,
    pub(in crate::tui) theme_file_stamp: Option<theme::ThemeFileStamp>,
    pub(in crate::tui) theme_revision: u64,
    pub(in crate::tui) available_themes: Vec<String>,
    pub(in crate::tui) keybindings: keybindings::KeybindingsManager,
    pub(in crate::tui) ui_settings: settings_view::UiSettingsState,
    pub(in crate::tui) background_scan_tx:
        Option<tokio::sync::mpsc::UnboundedSender<BackgroundScanResult>>,
    pub(in crate::tui) session_scan_request_id: Cell<u64>,
    pub(in crate::tui) session_scan_loading: bool,
    pub(in crate::tui) workspace_scan_request_id: Cell<u64>,
    pub(in crate::tui) workspace_scan_in_flight: RefCell<Option<(String, bool, u64)>>,
}

/// Ephemeral `RefCell`-backed render, Markdown, theme, file-scan, and image caches.
#[derive(Default)]
pub(in crate::tui) struct RenderCaches {
    pub(in crate::tui) transcript_layout: RefCell<TranscriptLayoutCache>,
    pub(in crate::tui) streaming_markdown:
        RefCell<HashMap<String, crate::markdown::StreamingMarkdownCache>>,
    pub(in crate::tui) theme: RefCell<ThemeCache>,
    pub(in crate::tui) startup_header: RefCell<StartupHeaderCache>,
    pub(in crate::tui) workspace_files: RefCell<Option<WorkspaceFilesCache>>,
    pub(in crate::tui) suggestions: RefCell<Option<SuggestionsCacheEntry>>,
    pub(in crate::tui) images: RefCell<HashMap<String, Option<(String, String)>>>,
}

pub(in crate::tui) struct App {
    pub(in crate::tui) session: SessionMirror,
    pub(in crate::tui) transcript: TranscriptModel,
    pub(in crate::tui) composer: ComposerState,
    pub(in crate::tui) modal: ModalStack,
    pub(in crate::tui) viewport: ViewportState,
    pub(in crate::tui) host: HostUiState,
    pub(in crate::tui) caches: RenderCaches,
    pub(in crate::tui) status: String,
    pub(in crate::tui) quit: bool,
}

impl App {
    pub(in crate::tui) fn new(session: &Session, snapshot: &AgentSessionSnapshot) -> Self {
        let mut transcript = Vec::new();
        let mut transcript_meta = HashMap::new();
        let presenters = session.catalog().presenters();
        let tui_registry = session.catalog().registries().tui_registry();
        let runtime_env = session.catalog().env().clone();
        let activities =
            crate::tui::presentation::ActivityState::from_snapshots(&snapshot.activities);
        let mut loaded_session_views = Vec::new();
        let mut loaded_runs = Vec::new();
        let active_run_id = session.active_run_id();
        let mut session_tokens = 0;
        let mut session_usage = pi_core::Usage::default();
        let mut latest_cache_hit_rate = None;
        let mut cache_miss_tracker = CacheMissTracker::default();
        let mut context_tokens = Some(latest_context_usage(&snapshot.agent.messages).tokens);
        if let Ok(document) = session.history().load()
            && let Ok(branch) = document.branch()
        {
            loaded_runs = crate::tui::ratatui_host::summarize_transcript_runs(&document);
            let run_ctx = RunReplayContext::from_runs(&loaded_runs);
            for record in &branch {
                push_history_record_with_meta_in_runs(
                    &mut transcript,
                    &mut transcript_meta,
                    record,
                    Some(&run_ctx),
                    None,
                );
                if tui_registry.has_tui_event_listeners()
                    && let Some(view) =
                        crate::tui::ratatui_host::session_record_to_entry_view(record)
                {
                    loaded_session_views.push(view);
                }
            }
            for record in &document.entries {
                if let SessionEntry::Message(entry) = record.entry.as_ref()
                    && let Some(Message::Assistant(assistant)) = entry.message.as_standard()
                {
                    let prompt_tokens = assistant.usage.input
                        + assistant.usage.cache_read
                        + assistant.usage.cache_write;
                    latest_cache_hit_rate = (prompt_tokens > 0).then(|| {
                        (assistant.usage.cache_read as f64 / prompt_tokens as f64) * 100.0
                    });
                }
            }
            session_usage = aggregate_document_usage(&document);
            session_tokens = session_usage.total_tokens;
            cache_miss_tracker = CacheMissTracker::from_document(&document);
            let messages = snapshot
                .agent
                .messages
                .iter()
                .cloned()
                .map(|message| {
                    pi_session::AgentMessage::from_message(message)
                        .expect("runtime messages fit the session wire format")
                })
                .collect::<Vec<_>>();
            let branch = branch
                .iter()
                .map(|record| Arc::clone(*record))
                .collect::<Vec<_>>();
            context_tokens = current_session_context_tokens(&branch, &messages)
                .ok()
                .flatten()
                .map(|estimate| estimate.tokens);
        }
        let streaming_assistant = snapshot
            .agent
            .streaming_message
            .as_ref()
            .and_then(|stream| stream.snapshot())
            .and_then(|message| {
                let thinking = thinking_text(&message.content);
                let segments = assistant_segments(&message.content);
                let mut item_meta = assistant_meta(&message);
                let text = assistant_text(&Message::Assistant(Arc::new(message)))?;
                if text.is_empty() && thinking.is_empty() {
                    return None;
                }
                let idx = transcript.len();
                item_meta.run_id = active_run_id.clone();
                transcript.push(TranscriptItem::Assistant {
                    thinking,
                    text,
                    segments,
                    streaming: true,
                    error: None,
                });
                transcript_meta.insert(idx, item_meta);
                Some(idx)
            });
        let bash_line = snapshot.bash.as_ref().map(|bash| {
            transcript.push(TranscriptItem::Shell {
                command: bash.command.clone(),
                output: bash.output.clone(),
                excluded_from_context: bash.exclude_from_context,
                state: ShellState::Running,
            });
            transcript.len() - 1
        });
        let compacting = snapshot.compaction.is_some();
        let status = if compacting {
            "Compacting context…"
        } else if bash_line.is_some() {
            "Shell running… Esc cancels"
        } else if snapshot.is_suspending {
            "Pausing after current step…"
        } else if snapshot.agent.is_running {
            "Agent running… Esc stops"
        } else if snapshot.suspended.is_some() {
            "Paused · /continue to resume"
        } else {
            "Ready"
        };
        let awaiting_assistant = snapshot.agent.is_running
            && streaming_assistant.is_none()
            && snapshot.agent.pending_tool_calls.is_empty()
            && bash_line.is_none()
            && !compacting;
        let cwd_path = crate::tui::event_loop::session_cwd(session);
        let (active_workspace_preset, _) = pi_coding::parse_workspace_preset_metadata(
            session.history().header().metadata.as_deref(),
        );
        let session_choices_source = session
            .location()
            .file_path()
            .map(Path::to_path_buf)
            .or_else(|| {
                use pi_coding::CodingContextExt;
                session
                    .catalog()
                    .env()
                    .agent_dir()
                    .map(|agent_dir| agent_dir.join("sessions/ephemeral.jsonl"))
            })
            .map(|path| (path, cwd_path.clone()));
        let (tree_choices, fork_choices) = session_entry_choices(session);
        let input_history = InputHistory::from_transcript(&transcript);
        let registered_plugins =
            RegisteredPluginInventory::from_runtime(&session.runtime_inventory());
        let git_branch = footer::detect_git_branch(&cwd_path);
        let mut app = Self {
            session: SessionMirror {
                queue: snapshot.queue.clone(),
                pending_recovery: snapshot.pending_recovery.clone(),
                is_suspending: snapshot.is_suspending,
                suspended: snapshot.suspended.clone(),
                command_specs: session.catalog().command_specs(),
                command_catalog: session.catalog().command_catalog(),
                command_completions: session.catalog().command_completions(),
                model_specs: session.catalog().available_models(),
                registered_plugins,
                session_choices: Vec::new(),
                session_choices_source,
                active_workspace_preset,
                tree_choices,
                fork_choices,
                login_providers: Vec::new(),
                logout_providers: Vec::new(),
                provider: snapshot.agent.provider_id.to_string(),
                provider_is_subscription: false,
                model: snapshot.agent.model_id.to_string(),
                thinking: snapshot.agent.thinking_level.as_str().to_string(),
                cwd: cwd_path.display().to_string(),
                session_name: snapshot.name.clone(),
                session_tokens,
                session_usage,
                latest_cache_hit_rate,
                cache_miss_tracker,
                last_cache_warming_notice: None,
                git_branch,
                last_git_branch_refresh: None,
                context_tokens,
                last_context_messages: Some(Arc::clone(&snapshot.agent.messages)),
                is_running: snapshot.agent.is_running,
                active_run_id,
                compacting,
                activities,
                runtime_env,
                epoch: 1,
            },
            transcript: TranscriptModel {
                items: TranscriptStore::from_vec(transcript),
                meta: TranscriptMetaStore::from_map(transcript_meta),
                show_startup_header: true,
                streaming_assistant,
                awaiting_assistant,
                working_started_at: snapshot.agent.is_running.then(Instant::now),
                tool_started_at: HashMap::new(),
                tool_delta_throttle: HashMap::new(),
                bash_line,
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
            composer: ComposerState {
                history: input_history,
                ..ComposerState::default()
            },
            modal: ModalStack::default(),
            viewport: ViewportState {
                fullscreen: true,
                last_transcript_area: Cell::new(Rect::default()),
                last_transcript_budget_height: Cell::new(0),
                jump_to_latest_rect: Cell::new(None),
                transcript_scroll: Cell::new(TranscriptScroll::new()),
                scroll_input: ScrollInputNormalizer::for_terminal(),
                scrollbar_interaction:
                    crate::tui::components::scrollbar::ScrollbarInteraction::default(),
                screen_selection: None,
                selection_auto_scroll: None,
                last_click: None,
                suppress_next_left_mouse_up: false,
                search: crate::tui::search::TranscriptSearchState::default(),
                appearance: Cell::new(TerminalAppearance::Dark),
                has_terminal_background: Cell::new(true),
                terminal_colors: Cell::new(crate::tui::system_theme::TerminalColors::default()),
                quantize_256: false,
                animation_frame: 0,
                flash_toast: None,
            },
            host: HostUiState {
                extension_surface: extensions::ExtensionSurface::default(),
                presenters,
                tui_registry,
                plugin_overlay: None,
                plugin_overlay_signal: None,
                hovered_tui_spot: None,
                hovered_pointer_shape: crate::tui::terminal::PointerShape::Default,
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
            status: status.to_string(),
            quit: false,
        };
        if app.host.tui_registry.has_tui_event_listeners() {
            let entries = crate::tui::ratatui_host::build_transcript_entries(&app);
            let now_ms = chrono::Utc::now().timestamp_millis();
            let effects = app.host.tui_registry.dispatch_tui_event(
                pi_plugin::ratatui::TuiLifecycleEvent::SessionLoaded {
                    session_entries: &loaded_session_views,
                    runs: &loaded_runs,
                    entries: &entries,
                },
                now_ms,
            );
            app.host.pending_tui_effects.extend(effects);
        }
        app
    }

    /// Constructs a blank deterministic [`App`] for unit tests and performance benchmarks so
    /// fixtures do not duplicate full struct literals across test modules.
    pub(in crate::tui) fn for_test() -> Self {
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
                last_git_branch_refresh: None,
                context_tokens: None,
                last_context_messages: None,
                is_running: false,
                active_run_id: None,
                compacting: false,
                activities: crate::tui::presentation::ActivityState::default(),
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
                scrollbar_interaction:
                    crate::tui::components::scrollbar::ScrollbarInteraction::default(),
                screen_selection: None,
                selection_auto_scroll: None,
                last_click: None,
                suppress_next_left_mouse_up: false,
                search: crate::tui::search::TranscriptSearchState::default(),
                appearance: Cell::new(TerminalAppearance::Dark),
                has_terminal_background: Cell::new(true),
                terminal_colors: Cell::new(crate::tui::system_theme::TerminalColors::default()),
                quantize_256: false,
                animation_frame: 0,
                flash_toast: None,
            },
            host: HostUiState {
                extension_surface: extensions::ExtensionSurface::default(),
                presenters: Arc::new(pi_coding::builtin_tool_presenters()),
                tui_registry: Arc::new(pi_plugin::ratatui::TuiRegistry::default()),
                plugin_overlay: None,
                plugin_overlay_signal: None,
                hovered_tui_spot: None,
                hovered_pointer_shape: crate::tui::terminal::PointerShape::Default,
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

    pub(in crate::tui) fn rebind_session(
        &mut self,
        session: &Session,
        snapshot: &AgentSessionSnapshot,
        agent_dir: &Path,
        project_trusted: bool,
        terminal_appearance: TerminalAppearance,
        scope: SessionRebindScope,
    ) {
        let extension_surface = std::mem::take(&mut self.host.extension_surface);
        let background_scan_tx = self.host.background_scan_tx.clone();
        let tool_preview_provider = self.transcript.tool_preview_provider.clone();
        let tools_expanded = self.transcript.tools_expanded;
        let fullscreen = self.viewport.fullscreen;
        let has_terminal_background = self.viewport.has_terminal_background.get();
        let terminal_colors = self.viewport.terminal_colors.get();
        let mut next = app_for_session(
            session,
            snapshot,
            agent_dir,
            project_trusted,
            terminal_appearance,
        );
        next.host.extension_surface = extension_surface;
        next.host.background_scan_tx = background_scan_tx;
        next.transcript.tool_preview_provider = tool_preview_provider;
        next.transcript.async_edit_previews = true;
        next.transcript.tools_expanded = tools_expanded;
        next.viewport.fullscreen = fullscreen;
        next.viewport
            .has_terminal_background
            .set(has_terminal_background);
        next.viewport.terminal_colors.set(terminal_colors);

        match scope {
            SessionRebindScope::Replacement {
                epoch,
                status_override,
            } => {
                next.session.epoch = epoch;
                next.status =
                    status_override.unwrap_or_else(|| "Session generation replaced".to_string());
            }
            SessionRebindScope::LagRecovery => {
                next.composer = std::mem::take(&mut self.composer);
                next.session.epoch = self.session.epoch;
                next.viewport.animation_frame = self.viewport.animation_frame;
                next.viewport
                    .transcript_scroll
                    .set(self.viewport.transcript_scroll.get());
                next.modal.trust_prompt = self.modal.trust_prompt.take();
                next.status = "Caught up after UI lag".to_string();
            }
            SessionRebindScope::TranscriptRefresh => {
                next.session.epoch = self.session.epoch;
                next.status = self.status.clone();
            }
        }

        *self = next;
    }

    pub(in crate::tui) fn persist_ui_setting(&self, update: pi_settings::UiSettingUpdate) {
        if let Some(agent_dir) = self.host.agent_dir.as_deref() {
            let _ = pi_settings::SettingsManager::new(agent_dir).set_ui_setting(update);
        }
    }

    pub(in crate::tui) fn flash(&mut self, message: impl Into<String>) {
        self.viewport.flash_toast = Some((message.into(), Instant::now() + FLASH_TOAST_DURATION));
    }

    /// Resolve a `data:image/...;base64,...` URI or local image path (relative to `self.session.cwd`)
    /// into `(mime_type, base64_data)` for inline terminal graphics, caching the result per URL.
    pub(in crate::tui) fn resolve_inline_image(&self, url: &str) -> Option<(String, String)> {
        if let Some(cached) = self.caches.images.borrow().get(url) {
            return cached.clone();
        }
        let resolved = load_inline_image(url, &self.session.cwd);
        self.caches
            .images
            .borrow_mut()
            .insert(url.to_string(), resolved.clone());
        resolved
    }

    pub(in crate::tui) fn active_flash(&self, now: Instant) -> Option<&str> {
        self.viewport
            .flash_toast
            .as_ref()
            .and_then(|(message, until)| (now < *until).then_some(message.as_str()))
    }

    pub(in crate::tui) fn ui_timer_deadline(&self) -> Option<Instant> {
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

    pub(in crate::tui) fn expire_ui_timers(&mut self, now: Instant) -> bool {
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

    pub(in crate::tui) fn has_active_plugin_popover(&self) -> bool {
        self.host.plugin_overlay.as_ref().is_some_and(|overlay| {
            matches!(
                overlay.placement(),
                pi_plugin::ratatui::TuiOverlayPlacement::Popover { .. }
            )
        })
    }

    pub(in crate::tui) fn close_plugin_popover(&mut self, cancel: bool) -> bool {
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
    pub(in crate::tui) fn render_streaming_markdown(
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

    pub(crate) fn active_theme(&self, appearance: TerminalAppearance) -> Arc<theme::Theme> {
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
            let input = crate::tui::system_theme::SystemThemeInput::from_terminal_colors(
                &key.terminal_colors,
                appearance,
            );
            Arc::new(crate::tui::system_theme::generate_system_theme(&input))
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

    pub(crate) fn effective_appearance(&self) -> TerminalAppearance {
        self.host
            .theme_override
            .as_ref()
            .map_or_else(|| self.viewport.appearance.get(), |theme| theme.appearance)
    }

    pub(crate) fn effective_markdown_appearance(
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

    pub(crate) fn set_theme_by_name(&mut self, name: &str, appearance: TerminalAppearance) {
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
    pub(crate) fn on_terminal_colors_changed(
        &mut self,
        colors: crate::tui::system_theme::TerminalColors,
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

    /// Hot-reload active custom theme JSON if its on-disk stamp changed.
    pub(crate) fn poll_theme_file_reload(&mut self) -> bool {
        let Some(stamp) = &self.host.theme_file_stamp else {
            return false;
        };
        let Some(current) = theme::ThemeFileStamp::capture(&stamp.path) else {
            return false;
        };
        if current == *stamp {
            return false;
        }
        let name = self.host.ui_settings.theme_name.clone();
        self.set_theme_by_name(&name, self.viewport.appearance.get());
        true
    }

    pub(crate) fn refresh_available_themes(&mut self) {
        let cwd_path = PathBuf::from(&self.session.cwd);
        self.host.available_themes = theme::available_theme_names(
            self.host.agent_dir.as_deref(),
            Some(&cwd_path),
            self.host.ui_settings.project_trusted,
            &self.host.ui_settings.extra_themes,
        );
    }

    pub(crate) fn expand_key_hint(&self) -> String {
        self.host
            .keybindings
            .key_text(keybindings::AppAction::ToolsExpand)
    }

    pub(crate) fn interrupt_key_hint(&self) -> String {
        self.host
            .keybindings
            .key_text(keybindings::AppAction::Interrupt)
    }

    pub(crate) fn item_expanded(&self, index: usize) -> bool {
        self.transcript
            .item_expanded_overrides
            .get(&index)
            .copied()
            .unwrap_or(self.transcript.tools_expanded)
    }

    pub(crate) fn thinking_hidden(&self, index: usize) -> bool {
        self.transcript
            .item_expanded_overrides
            .get(&index)
            .map(|expanded| !expanded)
            .unwrap_or(self.transcript.hide_thinking_block)
    }

    fn is_inline_diff_tool(&self, tool_name: &str) -> bool {
        self.transcript
            .tool_preview_provider
            .as_deref()
            .is_some_and(|provider| provider.supports_tool(tool_name))
    }

    pub(in crate::tui) fn is_item_expandable_card(&self, index: usize) -> bool {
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

    pub(in crate::tui) fn is_assistant_thinking_row_expandable(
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

    pub(crate) fn toggle_item_expansion(&mut self, index: usize) -> bool {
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

    pub(in crate::tui) fn effective_expanded_tool_max_lines(&self) -> Option<usize> {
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

    pub(in crate::tui) fn tool_scroll_offset(&self, key: u64) -> usize {
        self.transcript
            .tool_scroll_offsets
            .get(&key)
            .copied()
            .unwrap_or(0)
    }

    pub(in crate::tui) fn scroll_tool_region(
        &mut self,
        region: &pi_plugin::ratatui::TuiScrollRegion,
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

    pub(in crate::tui) fn reset_tool_scroll(&mut self, key: u64) {
        if self.transcript.tool_scroll_offsets.remove(&key).is_some() {
            self.host.transcript_ui_revision = self.host.transcript_ui_revision.wrapping_add(1);
        }
    }

    fn bump_tool_meta_version(&mut self, id: &ToolCallId) {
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

    fn record_usage_delta(&mut self, usage: &pi_core::Usage) {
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

    fn maybe_compute_edit_preview(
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
    pub(in crate::tui) fn update(&mut self, message: AppMessage) {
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
            AppMessage::TrustRequested(request) => {
                self.viewport.screen_selection = None;
                self.modal.trust_prompt = Some(request.into());
                self.status = "Choose project trust".to_string();
            }
            AppMessage::AnimationTick => self.advance_animation(),
            AppMessage::Quit => self.quit = true,
        }
    }

    pub(in crate::tui) fn set_background_scan_tx(
        &mut self,
        tx: tokio::sync::mpsc::UnboundedSender<BackgroundScanResult>,
    ) {
        self.host.background_scan_tx = Some(tx);
    }

    pub(in crate::tui) fn ensure_session_choices(&mut self) {
        if self.session.session_choices.is_empty() && !self.host.session_scan_loading {
            self.refresh_session_choices(false);
        }
    }

    pub(in crate::tui) fn refresh_session_choices(&mut self, all_folders: bool) {
        let Some((path, cwd)) = self.session.session_choices_source.clone() else {
            return;
        };
        let preset = self.session.active_workspace_preset.clone();
        if let Some(tx) = self.host.background_scan_tx.clone() {
            let request_id = self
                .host
                .session_scan_request_id
                .get()
                .wrapping_add(1)
                .max(1);
            self.host.session_scan_request_id.set(request_id);
            self.host.session_scan_loading = true;
            let epoch = self.session.epoch;
            if let Ok(rt) = tokio::runtime::Handle::try_current() {
                rt.spawn_blocking(move || {
                    let choices = discover_session_choices_for_workspace(
                        &path,
                        &cwd,
                        preset.as_deref(),
                        all_folders,
                    );
                    let _ = tx.send(BackgroundScanResult::SessionChoices {
                        request_id,
                        epoch,
                        choices,
                    });
                });
                return;
            }
        }
        self.host.session_scan_loading = false;
        self.session.session_choices =
            discover_session_choices_for_workspace(&path, &cwd, preset.as_deref(), all_folders);
    }

    pub(in crate::tui) fn apply_background_scan(&mut self, result: BackgroundScanResult) -> bool {
        match result {
            BackgroundScanResult::SessionChoices {
                request_id,
                epoch,
                choices,
            } => {
                if epoch != self.session.epoch
                    || request_id != self.host.session_scan_request_id.get()
                {
                    return false;
                }
                self.session.session_choices = choices;
                self.host.session_scan_loading = false;
                self.caches.suggestions.borrow_mut().take();
                if self.active_bottom_view() == Some(BottomPaneView::Resume) {
                    let count = BottomPaneView::Resume.item_count(self);
                    self.modal.selection_mut().reconcile_len(count);
                }
                true
            }
            BackgroundScanResult::WorkspaceFiles {
                request_id,
                cwd,
                include_hidden,
                entries,
            } => {
                if cwd != self.session.cwd
                    || request_id != self.host.workspace_scan_request_id.get()
                {
                    return false;
                }
                *self.host.workspace_scan_in_flight.borrow_mut() = None;
                *self.caches.workspace_files.borrow_mut() = Some(WorkspaceFilesCache {
                    cwd,
                    include_hidden,
                    captured_at: Instant::now(),
                    entries,
                });
                self.caches.suggestions.borrow_mut().take();
                self.composer.command_palette.get_mut().reset();
                true
            }
        }
    }

    pub(in crate::tui) fn sync_snapshot(&mut self, snapshot: &AgentSessionSnapshot) {
        self.session.queue = snapshot.queue.clone();
        self.session.pending_recovery = snapshot.pending_recovery.clone();
        self.session.is_suspending = snapshot.is_suspending;
        self.session.suspended = snapshot.suspended.clone();
        let next_provider = snapshot.agent.provider_id.as_str();
        if self.session.provider != next_provider {
            self.session.provider = next_provider.to_string();
            self.session.provider_is_subscription = auth::is_oauth_authenticated(
                self.host.agent_dir.as_deref(),
                &self.session.provider,
            );
        }
        self.session.model = snapshot.agent.model_id.to_string();
        self.session.thinking = snapshot.agent.thinking_level.as_str().to_string();
        self.session.session_name = snapshot.name.clone();
        if self.session.context_tokens.is_some()
            && !self
                .session
                .last_context_messages
                .as_ref()
                .is_some_and(|previous| Arc::ptr_eq(previous, &snapshot.agent.messages))
        {
            let estimate = latest_context_usage(&snapshot.agent.messages);
            self.session.context_tokens = Some(estimate.tokens);
            self.session.last_context_messages = Some(Arc::clone(&snapshot.agent.messages));
        }
        self.session.is_running = snapshot.agent.is_running;
        self.session.compacting = snapshot.compaction.is_some();
        self.session
            .activities
            .sync_from_snapshot(&snapshot.activities);
        if !self.session.is_running {
            self.transcript.awaiting_assistant = false;
            self.transcript.working_started_at = None;
        }
    }

    pub(in crate::tui) fn clear_transcript(&mut self) {
        self.transcript.items.clear();
        self.transcript.meta.clear();
        self.caches.streaming_markdown.borrow_mut().clear();
        self.host.hovered_tui_spot = None;
        self.host.hovered_pointer_shape = crate::tui::terminal::PointerShape::Default;
        self.host.tui_next_repaint_at.set(None);
        if self.host.tui_registry.has_tui_event_listeners() {
            let effects = self.host.tui_registry.dispatch_tui_event(
                pi_plugin::ratatui::TuiLifecycleEvent::Reset(
                    pi_plugin::ratatui::TuiResetReason::Clear,
                ),
                chrono::Utc::now().timestamp_millis(),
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

    pub(in crate::tui) fn transcript_scroll_max(&self) -> Option<usize> {
        self.viewport.transcript_scroll.get().last_max_scroll()
    }

    pub(in crate::tui) fn transcript_scroll_top(&self, max_scroll: usize) -> usize {
        self.viewport
            .transcript_scroll
            .get()
            .resolve_scroll_top(max_scroll)
    }

    pub(in crate::tui) fn sync_transcript_scroll(&self, max_scroll: usize) -> usize {
        let mut scroll = self.viewport.transcript_scroll.get();
        let top = scroll.sync_layout(max_scroll);
        self.viewport.transcript_scroll.set(scroll);
        top
    }

    pub(in crate::tui) fn clear_transcript_scroll_bounds(&self) {
        let mut scroll = self.viewport.transcript_scroll.get();
        scroll.clear_layout_bounds();
        self.viewport.transcript_scroll.set(scroll);
    }

    pub(in crate::tui) fn scroll_transcript_up(&mut self, lines: usize) -> bool {
        let mut scroll = self.viewport.transcript_scroll.get();
        let changed = scroll.scroll_up(lines);
        self.viewport.transcript_scroll.set(scroll);
        changed
    }

    pub(in crate::tui) fn scroll_transcript_down(&mut self, lines: usize) -> bool {
        let mut scroll = self.viewport.transcript_scroll.get();
        let changed = scroll.scroll_down(lines);
        self.viewport.transcript_scroll.set(scroll);
        changed
    }

    pub(in crate::tui) fn scroll_transcript_to(
        &mut self,
        target_top: usize,
        max_scroll: usize,
        disable_follow: bool,
    ) -> bool {
        let mut scroll = self.viewport.transcript_scroll.get();
        let changed = scroll.scroll_to(target_top, max_scroll, disable_follow);
        self.viewport.transcript_scroll.set(scroll);
        changed
    }

    pub(in crate::tui) fn scroll_transcript_to_end(&mut self) {
        let mut scroll = self.viewport.transcript_scroll.get();
        scroll.scroll_to_end();
        self.viewport.transcript_scroll.set(scroll);
    }

    pub(in crate::tui) fn note_transcript_click_anchor(
        &mut self,
        old_scroll: usize,
        clicked_line: usize,
        viewport_height: usize,
    ) {
        let mut scroll = self.viewport.transcript_scroll.get();
        scroll.note_click_expand_anchor(old_scroll, clicked_line, viewport_height);
        self.viewport.transcript_scroll.set(scroll);
    }

    #[cfg(test)]
    pub(in crate::tui) fn is_transcript_following_end(&self) -> bool {
        self.viewport.transcript_scroll.get().is_following_end()
    }

    #[cfg(test)]
    pub(in crate::tui) fn transcript_scroll_from_bottom(&self) -> usize {
        self.viewport.transcript_scroll.get().offset_from_bottom()
    }

    pub(in crate::tui) fn active_bottom_view(&self) -> Option<BottomPaneView> {
        self.modal.active_view()
    }

    pub(in crate::tui) fn thinking_choices(&self) -> Vec<ThinkingChoice> {
        let Some(model) = self.session.model_specs.iter().find(|model| {
            model.provider.as_str() == self.session.provider
                && model.id.as_str() == self.session.model
        }) else {
            return THINKING_CHOICES.to_vec();
        };
        if !model.reasoning {
            return vec![THINKING_CHOICES[0]];
        }
        THINKING_CHOICES
            .iter()
            .copied()
            .filter(|choice| model.supports_thinking_level(choice.level))
            .collect()
    }

    pub(in crate::tui) fn push_bottom_view(&mut self, view: BottomPaneView) {
        self.modal.push(view);
    }

    pub(in crate::tui) fn pop_bottom_view(&mut self) {
        self.modal.pop();
    }

    pub(in crate::tui) fn refresh_auth_choices(&mut self, agent_dir: &Path) -> Result<(), String> {
        self.session.login_providers = auth::login_provider_catalog(agent_dir)?;
        self.session.logout_providers = auth::logout_provider_catalog(agent_dir)?;
        self.session.provider_is_subscription =
            auth::is_oauth_authenticated(Some(agent_dir), &self.session.provider);
        Ok(())
    }

    pub(in crate::tui) fn has_active_animation(&self) -> bool {
        self.viewport.screen_selection.is_none()
            && (self.transcript.working_started_at.is_some()
                || self.transcript.awaiting_assistant
                || self.session.activities.has_spinning()
                || self.host.extension_surface.has_spinning_presentation()
                || self.modal.login_dialog.as_ref().is_some_and(|d| {
                    matches!(d.step, crate::tui::login_dialog::LoginStep::Waiting(_))
                })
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

    pub(in crate::tui) fn advance_animation(&mut self) {
        self.viewport.animation_frame = (self.viewport.animation_frame + 1) % ACTIVITY_FRAME_COUNT;
    }

    pub(in crate::tui) fn working_elapsed_seconds(&self) -> u64 {
        self.transcript
            .working_started_at
            .map_or(0, |started_at| started_at.elapsed().as_secs())
    }

    #[cfg(test)]
    pub(in crate::tui) fn apply_session_event(&mut self, event: AgentSessionEvent) {
        self.apply_session_event_with_runs(event, None, None);
    }

    pub(in crate::tui) fn apply_session_event_with_runs(
        &mut self,
        event: AgentSessionEvent,
        event_run_id: Option<String>,
        synced_runs: Option<Vec<pi_plugin::ratatui::TranscriptRunSummary>>,
    ) {
        match event {
            AgentSessionEvent::Agent(event) => {
                if matches!(event.as_ref(), AgentEvent::AgentStart) {
                    self.session.active_run_id = event_run_id;
                } else if let Some(rid) = event_run_id {
                    self.session.active_run_id = Some(rid);
                }
                if self.host.tui_registry.has_tui_event_listeners() {
                    let now_ms = chrono::Utc::now().timestamp_millis();
                    let effects = self.host.tui_registry.dispatch_tui_event(
                        pi_plugin::ratatui::TuiLifecycleEvent::Agent(event.as_ref()),
                        now_ms,
                    );
                    self.host.pending_tui_effects.extend(effects);
                }
                self.apply_agent_event(*event);
            }
            AgentSessionEvent::AgentEnd { messages, .. } => {
                if self.session.active_run_id.is_none()
                    && let Some(rid) = event_run_id
                {
                    self.session.active_run_id = Some(rid);
                }
                let agent_event = AgentEvent::AgentEnd { messages };
                if self.host.tui_registry.has_tui_event_listeners() {
                    let now_ms = chrono::Utc::now().timestamp_millis();
                    let effects = self.host.tui_registry.dispatch_tui_event(
                        pi_plugin::ratatui::TuiLifecycleEvent::Agent(&agent_event),
                        now_ms,
                    );
                    self.host.pending_tui_effects.extend(effects);
                }
                self.apply_agent_event(agent_event);
            }
            AgentSessionEvent::AgentSettled { aborted } => {
                let now_ms = chrono::Utc::now().timestamp_millis();
                self.transcript.awaiting_assistant = false;
                self.transcript.working_started_at = None;
                if let Some(index) = self.transcript.streaming_assistant.take()
                    && let Some(TranscriptItem::Assistant { streaming, .. }) =
                        self.transcript.items.get_mut(index)
                {
                    *streaming = false;
                }
                self.session.is_running = false;
                self.session.is_suspending = false;
                let settled_run_id = event_run_id.or(self.session.active_run_id.take());
                let settled_run = settled_run_id.as_deref().and_then(|rid| {
                    synced_runs
                        .as_deref()?
                        .iter()
                        .rev()
                        .find(|run| run.run_id == rid)
                });
                if let Some(run) = settled_run {
                    let entry_set: std::collections::HashSet<&str> =
                        run.entry_ids.iter().map(String::as_str).collect();
                    for idx in (0..self.transcript.items.len()).rev() {
                        let matches_entry = self
                            .transcript
                            .meta
                            .get(&idx)
                            .and_then(|m| m.entry_id.as_deref())
                            .is_some_and(|eid| entry_set.contains(eid));
                        let tool_start = match &self.transcript.items[idx] {
                            TranscriptItem::Tool { id, .. } => {
                                run.tool_start_times.get(id.as_str()).copied()
                            }
                            _ => None,
                        };
                        if matches_entry || tool_start.is_some() {
                            self.transcript.meta.update_if_changed(idx, |m| {
                                if matches_entry && m.run_id.as_deref() != Some(run.run_id.as_str())
                                {
                                    m.run_id = Some(run.run_id.clone());
                                }
                                if let Some(start_ms) = tool_start {
                                    m.tool_started_at_ms = Some(start_ms);
                                    if m.run_id.is_none() {
                                        m.run_id = Some(run.run_id.clone());
                                    }
                                }
                            });
                        }
                    }
                }
                if self.host.tui_registry.has_tui_event_listeners() {
                    let effects =
                        crate::tui::layout_cache::with_synced_mw_entries(self, |entries| {
                            self.host.tui_registry.dispatch_tui_event(
                                pi_plugin::ratatui::TuiLifecycleEvent::AgentSettled {
                                    aborted,
                                    run_id: settled_run_id.as_deref(),
                                    run: settled_run,
                                    entries,
                                },
                                now_ms,
                            )
                        });
                    self.host.pending_tui_effects.extend(effects);
                }
                self.status = if self.session.suspended.is_some() {
                    "Paused · /continue to resume".to_string()
                } else if aborted {
                    "Stopped".to_string()
                } else {
                    "Ready".to_string()
                };
            }
            AgentSessionEvent::SuspendRequested { .. } => {
                self.session.is_suspending = true;
                self.status = "Pausing after current step...".to_string();
            }
            AgentSessionEvent::SessionSuspended { reason } => {
                self.session.is_suspending = false;
                self.session.suspended = Some(reason);
            }
            AgentSessionEvent::QueueUpdate {
                steering,
                follow_up,
                items,
                ..
            } => {
                self.session.queue = QueueSnapshot {
                    steering,
                    follow_up,
                    items,
                };
            }
            AgentSessionEvent::CompactionStart { .. } => {
                self.transcript.awaiting_assistant = false;
                self.session.compacting = true;
                self.status = "Compacting context…".to_string();
            }
            AgentSessionEvent::CompactionEnd {
                result,
                aborted,
                error_message,
                ..
            } => {
                self.session.compacting = false;
                if result.is_some() && !aborted {
                    self.session.context_tokens = None;
                }
                self.status = error_message.unwrap_or_else(|| "Compaction complete".to_string());
            }
            AgentSessionEvent::EntryAppended { entry, .. } => {
                let effective_run_id = event_run_id
                    .as_deref()
                    .or(self.session.active_run_id.as_deref());
                let entry_id = (!entry.id.is_empty()).then(|| entry.id.clone());
                let is_custom_role_message = matches!(
                    entry.entry.as_ref(),
                    SessionEntry::Message(msg) if msg.message.role() == "custom"
                );
                if is_custom_role_message
                    || matches!(
                        entry.entry.as_ref(),
                        SessionEntry::Custom(_)
                            | SessionEntry::CustomMessage(_)
                            | SessionEntry::Compaction(_)
                            | SessionEntry::BranchSummary(_)
                    )
                {
                    self.transcript.items.push_history_record_with_run_meta(
                        &mut self.transcript.meta,
                        &entry,
                        effective_run_id,
                    );
                }
                if let SessionEntry::Message(msg_entry) = entry.entry.as_ref() {
                    let mut spliced_skill_user = false;
                    if let Some(display) = msg_entry.message.display_text()
                        && let Some(Message::User(user)) = msg_entry.message.as_standard()
                        && let Some((name, content, user_message)) =
                            parse_skill_block(&user_text(&user.content))
                        && let Some(pos) = self.transcript.items.iter().rposition(
                            |item| matches!(item, TranscriptItem::User(text) if text == display),
                        )
                    {
                        spliced_skill_user = true;
                        let had_user = user_message.is_some();
                        let ts = (user.timestamp_ms > 0)
                            .then_some(user.timestamp_ms)
                            .or_else(|| (entry.timestamp_ms > 0).then_some(entry.timestamp_ms));
                        let mut replacement =
                            vec![TranscriptItem::SkillInvocation { name, content }];
                        if let Some(msg) = user_message {
                            replacement.push(TranscriptItem::User(msg));
                        }
                        let shift = replacement.len().saturating_sub(1);
                        self.transcript.items.splice_replace(pos, replacement);
                        self.transcript.meta.shift_keys_above(pos, shift);
                        self.transcript.meta.insert(
                            pos,
                            TranscriptItemMeta {
                                timestamp_ms: ts,
                                skill_has_trailing_user: had_user,
                                entry_id: entry_id.clone(),
                                run_id: effective_run_id.map(str::to_string),
                                ..Default::default()
                            },
                        );
                        if had_user {
                            self.transcript.meta.insert(
                                pos + 1,
                                TranscriptItemMeta {
                                    timestamp_ms: ts,
                                    entry_id: entry_id.clone(),
                                    run_id: effective_run_id.map(str::to_string),
                                    ..Default::default()
                                },
                            );
                        }
                        self.transcript.overrides_revision =
                            self.transcript.overrides_revision.wrapping_add(1);
                    }
                    if let Some(standard) = msg_entry.message.as_standard() {
                        match standard {
                            Message::User(_) if !spliced_skill_user => {
                                if let Some(pos) =
                                    (0..self.transcript.items.len()).rev().find(|&idx| {
                                        matches!(
                                            self.transcript.items[idx],
                                            TranscriptItem::User(_)
                                        ) && self
                                            .transcript
                                            .meta
                                            .get(&idx)
                                            .is_none_or(|m| m.entry_id.is_none())
                                    })
                                {
                                    self.transcript.meta.update_if_changed(pos, |m| {
                                        m.entry_id = entry_id.clone();
                                        if m.run_id.is_none() {
                                            m.run_id = effective_run_id.map(str::to_string);
                                        }
                                    });
                                }
                            }
                            Message::Assistant(assistant) => {
                                let prompt_tokens = assistant.usage.input
                                    + assistant.usage.cache_read
                                    + assistant.usage.cache_write;
                                self.session.latest_cache_hit_rate =
                                    (prompt_tokens > 0).then(|| {
                                        (assistant.usage.cache_read as f64 / prompt_tokens as f64)
                                            * 100.0
                                    });
                                if let Some(pos) =
                                    (0..self.transcript.items.len()).rev().find(|&idx| {
                                        matches!(
                                            self.transcript.items[idx],
                                            TranscriptItem::Assistant { .. }
                                        ) && self
                                            .transcript
                                            .meta
                                            .get(&idx)
                                            .is_none_or(|m| m.entry_id.is_none())
                                    })
                                {
                                    self.transcript.meta.update_if_changed(pos, |m| {
                                        m.entry_id = entry_id.clone();
                                        if m.run_id.is_none() {
                                            m.run_id = effective_run_id.map(str::to_string);
                                        }
                                    });
                                }
                                for call in assistant.tool_calls() {
                                    if let Some(pos) =
                                        (0..self.transcript.items.len()).rev().find(|&idx| {
                                            matches!(
                                                &self.transcript.items[idx],
                                                TranscriptItem::Tool { id, .. } if id == &call.id
                                            )
                                        })
                                    {
                                        self.transcript.meta.update_if_changed(pos, |m| {
                                            if m.entry_id.is_none() {
                                                m.entry_id = entry_id.clone();
                                            }
                                            if m.run_id.is_none() {
                                                m.run_id = effective_run_id.map(str::to_string);
                                            }
                                        });
                                    }
                                }
                            }
                            Message::ToolResult(result) => {
                                if let Some(pos) =
                                    (0..self.transcript.items.len()).rev().find(|&idx| {
                                        matches!(
                                            &self.transcript.items[idx],
                                            TranscriptItem::Tool { id, .. }
                                                if id == &result.tool_call_id
                                        )
                                    })
                                {
                                    let finish_ts = (result.timestamp_ms > 0)
                                        .then_some(result.timestamp_ms)
                                        .or_else(|| {
                                            (entry.timestamp_ms > 0).then_some(entry.timestamp_ms)
                                        });
                                    self.transcript.meta.update_if_changed(pos, |m| {
                                        if m.entry_id.is_none() {
                                            m.entry_id = entry_id.clone();
                                        }
                                        if m.run_id.is_none() {
                                            m.run_id = effective_run_id.map(str::to_string);
                                        }
                                        if finish_ts.is_some() {
                                            m.timestamp_ms = finish_ts;
                                        }
                                        m.is_error = result.is_error;
                                        m.duration_ms =
                                            result.duration_ms.or(m.duration_ms).or_else(|| {
                                                m.tool_started_at_ms.zip(m.timestamp_ms).and_then(
                                                    |(s, e)| (e >= s).then_some((e - s) as u64),
                                                )
                                            });
                                    });
                                }
                            }
                            _ => {}
                        }
                    }
                }
                if let Some(usage) = pi_session::session_entry_usage(&entry.entry) {
                    self.record_usage_delta(usage);
                }
                if let Some(miss) = self.session.cache_miss_tracker.observe_entry(
                    entry.entry.as_ref(),
                    |provider, model| {
                        self.session
                            .model_specs
                            .iter()
                            .find(|spec| {
                                spec.provider.as_str() == provider && spec.id.as_str() == model
                            })
                            .map(|spec| spec.cost.cache_read)
                    },
                ) && self.host.ui_settings.notices.cache_misses
                    && should_notify_cache_miss(&miss)
                {
                    let notice = format_cache_miss_notice(&miss);
                    self.transcript.items.push(TranscriptItem::Notice(notice));
                }
                self.session.session_tokens = self
                    .session
                    .session_tokens
                    .saturating_add(session_entry_token_usage(&entry.entry));
                if self.host.tui_registry.has_tui_event_listeners()
                    && let Some(view) =
                        crate::tui::ratatui_host::session_record_to_entry_view(&entry)
                {
                    let now_ms = chrono::Utc::now().timestamp_millis();
                    let effects =
                        crate::tui::layout_cache::with_synced_mw_entries(self, |entries| {
                            self.host.tui_registry.dispatch_tui_event(
                                pi_plugin::ratatui::TuiLifecycleEvent::EntryAppended {
                                    entry: &view,
                                    entries,
                                },
                                now_ms,
                            )
                        });
                    self.host.pending_tui_effects.extend(effects);
                }
            }
            AgentSessionEvent::TreeChanged { document } => {
                self.session.is_suspending = false;
                self.session.suspended = None;
                self.session.cache_miss_tracker = CacheMissTracker::from_document(&document);
                self.session.last_cache_warming_notice = None;
                if self.host.tui_registry.has_tui_event_listeners() {
                    let runs = crate::tui::ratatui_host::summarize_transcript_runs(&document);
                    let now_ms = chrono::Utc::now().timestamp_millis();
                    let effects = self.host.tui_registry.dispatch_tui_event(
                        pi_plugin::ratatui::TuiLifecycleEvent::RunsSynced { runs: &runs },
                        now_ms,
                    );
                    self.host.pending_tui_effects.extend(effects);
                }
            }
            AgentSessionEvent::CacheWarmed { usage, note } => {
                let now_ms = chrono::Utc::now().timestamp_millis();
                self.session.cache_miss_tracker.observe_cache_warm(
                    &self.session.provider,
                    &self.session.model,
                    &usage,
                    now_ms,
                );
                if self.host.ui_settings.notices.cache_warming {
                    if let Some((index, accumulated_cost, previous_note)) =
                        self.session.last_cache_warming_notice.as_mut()
                        && *index + 1 == self.transcript.items.len()
                        && *previous_note == note
                        && let Some(TranscriptItem::Notice(text)) =
                            self.transcript.items.get_mut(*index)
                    {
                        *accumulated_cost += usage.cost.total;
                        *text =
                            format_cache_warming_usage(*accumulated_cost, previous_note.as_deref());
                    } else {
                        let notice = format_cache_warming_usage(usage.cost.total, note.as_deref());
                        let index = self.transcript.items.len();
                        self.transcript.items.push(TranscriptItem::Notice(notice));
                        self.session.last_cache_warming_notice =
                            Some((index, usage.cost.total, note));
                    }
                }
            }
            AgentSessionEvent::UsageRecorded { usage } => {
                self.record_usage_delta(&usage);
                self.session.session_tokens = self
                    .session
                    .session_tokens
                    .saturating_add(usage.input)
                    .saturating_add(usage.output)
                    .saturating_add(usage.cache_read)
                    .saturating_add(usage.cache_write);
                if self.host.tui_registry.has_tui_event_listeners() {
                    let now_ms = chrono::Utc::now().timestamp_millis();
                    let effects = self.host.tui_registry.dispatch_tui_event(
                        pi_plugin::ratatui::TuiLifecycleEvent::UsageRecorded(&usage),
                        now_ms,
                    );
                    self.host.pending_tui_effects.extend(effects);
                }
            }
            AgentSessionEvent::ThinkingLevelChanged { level } => {
                self.status = format!("Thinking: {}", level.as_str());
            }
            AgentSessionEvent::BashExecutionStart {
                command,
                exclude_from_context,
                ..
            } => {
                self.transcript.awaiting_assistant = false;
                self.transcript.items.push(TranscriptItem::Shell {
                    command,
                    output: String::new(),
                    excluded_from_context: exclude_from_context,
                    state: ShellState::Running,
                });
                self.transcript.bash_line = Some(self.transcript.items.len() - 1);
                self.status = "Shell running… Esc cancels".to_string();
            }
            AgentSessionEvent::BashExecutionUpdate { delta, .. } => {
                if let Some(index) = self.transcript.bash_line
                    && let Some(TranscriptItem::Shell { output, .. }) =
                        self.transcript.items.get_mut(index)
                {
                    output.push_str(&delta);
                }
            }
            AgentSessionEvent::BashExecutionEnd {
                result,
                error_message,
                ..
            } => {
                if let Some(index) = self.transcript.bash_line.take()
                    && let Some(TranscriptItem::Shell { output, state, .. }) =
                        self.transcript.items.get_mut(index)
                {
                    if let Some(error) = error_message.as_ref() {
                        *state = ShellState::Failed(error.clone());
                    } else if let Some(result) = result.as_ref() {
                        *output = result.output.clone();
                        *state = ShellState::Finished {
                            exit_code: result.exit_code,
                            cancelled: result.cancelled,
                            timed_out: result.timed_out,
                            truncated: result.truncated,
                        };
                    }
                }
                self.session.git_branch = footer::detect_git_branch(Path::new(&self.session.cwd));
                self.session.last_git_branch_refresh = Some(Instant::now());
                self.status = error_message.unwrap_or_else(|| "Shell complete".to_string());
            }
            AgentSessionEvent::SessionInfoChanged { name } => {
                self.session.session_name = name.clone();
                self.status = name.map_or_else(
                    || "Session name cleared".to_string(),
                    |name| format!("Session: {name}"),
                );
            }
            AgentSessionEvent::PluginNotice { level, message } => {
                self.status.clone_from(&message);
                let idx = self.transcript.items.len();
                self.transcript.items.push(TranscriptItem::Notice(message));
                self.transcript.meta.insert(
                    idx,
                    TranscriptItemMeta {
                        is_error: matches!(level, pi_plugin::NoticeLevel::Error),
                        ..Default::default()
                    },
                );
            }
            AgentSessionEvent::ActivityUpdated { activity } => {
                self.session.activities.upsert(activity);
            }
            AgentSessionEvent::ActivityRemoved { id } => {
                self.session.activities.remove(&id);
            }
            _ => {}
        }
    }

    pub(in crate::tui) fn apply_agent_event(&mut self, event: AgentEvent) {
        match event {
            AgentEvent::AgentStart => {
                self.transcript.awaiting_assistant = true;
                self.transcript
                    .working_started_at
                    .get_or_insert_with(Instant::now);
                self.session.is_running = true;
                self.session.is_suspending = false;
                self.session.suspended = None;
                self.status = "Agent running… Esc stops".to_string();
            }
            AgentEvent::MessageStart { message } => match message {
                Message::System(_) => {}
                Message::User(user) => {
                    let now_ms = chrono::Utc::now().timestamp_millis();
                    let ts = (user.timestamp_ms > 0)
                        .then_some(user.timestamp_ms)
                        .or(Some(now_ms));
                    let idx = self.transcript.items.len();
                    self.transcript
                        .items
                        .push(TranscriptItem::User(user_text(&user.content)));
                    self.transcript.meta.insert(
                        idx,
                        TranscriptItemMeta {
                            timestamp_ms: ts,
                            run_id: self.session.active_run_id.clone(),
                            ..Default::default()
                        },
                    );
                }
                Message::Assistant(assistant) => {
                    let now_ms = chrono::Utc::now().timestamp_millis();
                    self.transcript.awaiting_assistant = false;
                    let idx = self.transcript.items.len();
                    self.transcript.items.push(TranscriptItem::Assistant {
                        thinking: String::new(),
                        text: String::new(),
                        segments: Vec::new(),
                        streaming: true,
                        error: None,
                    });
                    let mut meta = assistant_meta(&assistant);
                    if meta.timestamp_ms.is_none() {
                        meta.timestamp_ms = Some(now_ms);
                    }
                    if meta.provider.is_none() && !self.session.provider.is_empty() {
                        meta.provider = Some(self.session.provider.clone());
                    }
                    if meta.model.is_none() && !self.session.model.is_empty() {
                        meta.model = Some(self.session.model.clone());
                    }
                    meta.run_id = self.session.active_run_id.clone();
                    self.transcript.meta.insert(idx, meta);
                    self.transcript.streaming_assistant = Some(idx);
                }
                Message::ToolResult(_) => {}
                // Custom messages are rendered from EntryAppended, including
                // messages added without a provider turn. One event owns insertion.
                Message::Custom(_) => {}
            },
            AgentEvent::MessageUpdate { stream, update } => {
                if let StreamEvent::TextDelta { delta, .. } = update.as_ref()
                    && let Some(index) = self.transcript.streaming_assistant
                    && let Some(TranscriptItem::Assistant {
                        text: current,
                        segments,
                        streaming,
                        ..
                    }) = self.transcript.items.get_mut(index)
                {
                    current.push_str(delta);
                    if let Some(AssistantSegment::Text(seg)) = segments.last_mut() {
                        seg.push_str(delta);
                    } else {
                        segments.push(AssistantSegment::Text(delta.clone()));
                    }
                    *streaming = true;
                }
                if let StreamEvent::ThinkingDelta { delta, .. } = update.as_ref()
                    && let Some(index) = self.transcript.streaming_assistant
                    && let Some(TranscriptItem::Assistant {
                        thinking, segments, ..
                    }) = self.transcript.items.get_mut(index)
                {
                    thinking.push_str(delta);
                    if let Some(AssistantSegment::Thinking(seg)) = segments.last_mut() {
                        seg.push_str(delta);
                    } else {
                        segments.push(AssistantSegment::Thinking(delta.clone()));
                    }
                }
                match update.as_ref() {
                    StreamEvent::ToolCallStart { id, name, .. } => {
                        self.transcript.tool_delta_throttle.remove(id);
                        self.upsert_tool(
                            id.clone(),
                            name.clone(),
                            None,
                            None,
                            None,
                            ToolState::Pending,
                        );
                    }
                    StreamEvent::ToolCallDelta { content_index, .. } => {
                        const SUMMARY_THROTTLE_INTERVAL: Duration = Duration::from_millis(64);
                        const SUMMARY_THROTTLE_BYTES: usize = 4 * 1024;
                        const INITIAL_SUMMARY_SCAN_CAP: usize = 1024;
                        if let Some(message) = stream.snapshot() {
                            let target_call = match message.content.get(*content_index) {
                                Some(pi_core::ContentBlock::ToolCall(call)) => Some(call.as_ref()),
                                _ => message.content.iter().rev().find_map(|block| match block {
                                    pi_core::ContentBlock::ToolCall(call) => Some(call.as_ref()),
                                    _ => None,
                                }),
                            };
                            if let Some(call) = target_call {
                                let raw = call.arguments.get();
                                let raw_len = raw.len();
                                let now = Instant::now();
                                let should_sample =
                                    match self.transcript.tool_delta_throttle.get(&call.id) {
                                        None => true,
                                        Some(entry)
                                            if !entry.has_summary
                                                && raw_len <= INITIAL_SUMMARY_SCAN_CAP =>
                                        {
                                            true
                                        }
                                        Some(entry) => {
                                            now.duration_since(entry.last_sampled_at)
                                                >= SUMMARY_THROTTLE_INTERVAL
                                                || raw_len.saturating_sub(entry.last_sampled_len)
                                                    >= SUMMARY_THROTTLE_BYTES
                                        }
                                    };
                                if should_sample {
                                    let detail = serde_json::from_str(raw)
                                        .ok()
                                        .and_then(|args| summarize_tool_args(&args));
                                    let has_summary = detail.is_some()
                                        || self
                                            .transcript
                                            .tool_delta_throttle
                                            .get(&call.id)
                                            .is_some_and(|prev| prev.has_summary);
                                    self.transcript.tool_delta_throttle.insert(
                                        call.id.clone(),
                                        ToolDeltaThrottleEntry {
                                            last_sampled_at: now,
                                            last_sampled_len: raw_len,
                                            has_summary,
                                        },
                                    );
                                    self.upsert_tool(
                                        call.id.clone(),
                                        call.name.clone(),
                                        detail,
                                        None,
                                        None,
                                        ToolState::Pending,
                                    );
                                }
                            }
                        }
                    }
                    StreamEvent::ToolCallEnd { content_index, .. } => {
                        if let Some(message) = stream.snapshot() {
                            let target_call = match message.content.get(*content_index) {
                                Some(pi_core::ContentBlock::ToolCall(call)) => Some(call.as_ref()),
                                _ => None,
                            };
                            if let Some(call) = target_call {
                                self.transcript.tool_delta_throttle.remove(&call.id);
                                let arguments =
                                    serde_json::from_str(call.arguments.get()).unwrap_or_default();
                                self.upsert_tool(
                                    call.id.clone(),
                                    call.name.clone(),
                                    summarize_tool_args(&arguments),
                                    format_tool_input(&arguments),
                                    None,
                                    ToolState::Pending,
                                );
                            } else {
                                for call in message.tool_calls() {
                                    self.transcript.tool_delta_throttle.remove(&call.id);
                                    let arguments = serde_json::from_str(call.arguments.get())
                                        .unwrap_or_default();
                                    self.upsert_tool(
                                        call.id.clone(),
                                        call.name.clone(),
                                        summarize_tool_args(&arguments),
                                        format_tool_input(&arguments),
                                        None,
                                        ToolState::Pending,
                                    );
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }
            AgentEvent::MessageEnd {
                message: Message::Assistant(message),
            } => {
                if !matches!(message.stop_reason, StopReason::Aborted | StopReason::Error)
                    && pi_session::calculate_context_tokens(&message.usage) > 0
                {
                    self.session.context_tokens = Some(assistant_context_usage(&message));
                }
                let text = assistant_text(&Message::Assistant(message.clone())).unwrap_or_default();
                let thinking = thinking_text(&message.content);
                let segments = assistant_segments(&message.content);
                let error = assistant_error(&message);
                let mut final_meta = assistant_meta(&message);
                final_meta.run_id = self.session.active_run_id.clone();
                if let Some(index) = self.transcript.streaming_assistant.take() {
                    if text.trim().is_empty()
                        && thinking.is_empty()
                        && error.is_none()
                        && index + 1 == self.transcript.items.len()
                    {
                        self.transcript.items.pop();
                        self.transcript.meta.remove(&index);
                    } else if let Some(TranscriptItem::Assistant {
                        text: current,
                        streaming,
                        error: current_error,
                        thinking: current_thinking,
                        segments: current_segments,
                    }) = self.transcript.items.get_mut(index)
                    {
                        *current = text;
                        *current_thinking = thinking;
                        *current_segments = segments;
                        *streaming = false;
                        *current_error = error;
                        if let Some(prev) = self.transcript.meta.get(&index) {
                            if final_meta.entry_id.is_none() {
                                final_meta.entry_id = prev.entry_id.clone();
                            }
                            if final_meta.run_id.is_none() {
                                final_meta.run_id = prev.run_id.clone();
                            }
                        }
                        self.transcript.meta.insert(index, final_meta);
                    }
                } else if !text.trim().is_empty() || !thinking.is_empty() || error.is_some() {
                    let idx = self.transcript.items.len();
                    self.transcript.items.push(TranscriptItem::Assistant {
                        thinking,
                        text,
                        segments,
                        streaming: false,
                        error,
                    });
                    self.transcript.meta.insert(idx, final_meta);
                }
                for call in message.tool_calls() {
                    self.transcript.tool_delta_throttle.remove(&call.id);
                    let arguments = serde_json::from_str(call.arguments.get()).unwrap_or_default();
                    self.maybe_compute_edit_preview(&call.id, &call.name, &arguments);
                    let _ = self.upsert_tool(
                        call.id,
                        call.name,
                        summarize_tool_args(&arguments),
                        format_tool_input(&arguments),
                        None,
                        ToolState::Pending,
                    );
                }
            }
            AgentEvent::ToolExecutionStart {
                tool_call_id,
                tool_name,
                args,
            } => {
                let now_ms = chrono::Utc::now().timestamp_millis();
                self.transcript.awaiting_assistant = false;
                self.transcript.tool_delta_throttle.remove(&tool_call_id);
                self.transcript
                    .tool_started_at
                    .insert(tool_call_id.clone(), Instant::now());
                let args = serde_json::from_str(args.get()).unwrap_or_default();
                self.maybe_compute_edit_preview(&tool_call_id, &tool_name, &args);
                let idx = self.upsert_tool(
                    tool_call_id,
                    tool_name.clone(),
                    summarize_tool_args(&args),
                    format_tool_input(&args),
                    None,
                    ToolState::Running,
                );
                let active_run_id = self.session.active_run_id.clone();
                self.transcript.meta.update_if_changed(idx, |m| {
                    m.tool_started_at_ms.get_or_insert(now_ms);
                    if m.run_id.is_none() {
                        m.run_id = active_run_id;
                    }
                });
                self.status = format!("Running {tool_name}…");
            }
            AgentEvent::ToolExecutionEnd {
                tool_call_id,
                tool_name,
                result,
                is_error,
                duration_ms,
                ..
            } => {
                let now_ms = chrono::Utc::now().timestamp_millis();
                self.transcript.tool_delta_throttle.remove(&tool_call_id);
                self.transcript.tool_edit_previews.remove(&tool_call_id);
                self.transcript
                    .pending_edit_preview_jobs
                    .retain(|job| job.tool_call_id != tool_call_id);
                let observed_duration_ms = self
                    .transcript
                    .tool_started_at
                    .remove(&tool_call_id)
                    .map(|started| started.elapsed().as_secs_f64() * 1_000.0);
                let duration_ms = duration_ms.map(|ms| ms as f64).or(observed_duration_ms);
                let state = if is_error {
                    ToolState::Failed(tool_result_text(&result))
                } else {
                    ToolState::Succeeded
                };
                let idx = self.upsert_tool(
                    tool_call_id.clone(),
                    tool_name.clone(),
                    None,
                    None,
                    Some(format_tool_result(&result)),
                    state,
                );
                let active_run_id = self.session.active_run_id.clone();
                self.transcript.meta.update_if_changed(idx, |m| {
                    m.timestamp_ms = Some(now_ms);
                    m.is_error = is_error;
                    if let Some(ms) = duration_ms.filter(|v| v.is_finite() && *v >= 0.0) {
                        m.duration_ms = Some(ms.round() as u64);
                    }
                    if m.run_id.is_none() {
                        m.run_id = active_run_id;
                    }
                });
                self.set_tool_render_result(
                    &tool_call_id,
                    serde_json::json!({
                        "content": result.content,
                        "details": result.details,
                        "isError": is_error,
                        "durationMs": duration_ms,
                    }),
                );
                const GIT_BRANCH_REFRESH_DEBOUNCE: Duration = Duration::from_secs(2);
                let now = Instant::now();
                if self
                    .session
                    .last_git_branch_refresh
                    .is_none_or(|prev| now.duration_since(prev) >= GIT_BRANCH_REFRESH_DEBOUNCE)
                {
                    self.session.git_branch =
                        footer::detect_git_branch(Path::new(&self.session.cwd));
                    self.session.last_git_branch_refresh = Some(now);
                }
                self.status = if is_error {
                    format!("{tool_name} failed")
                } else {
                    format!("{tool_name} complete")
                };
            }
            AgentEvent::AgentEnd { .. } => {
                self.transcript.awaiting_assistant = false;
                self.transcript.working_started_at = None;
                self.session.is_running = false;
            }
            AgentEvent::ToolExecutionUpdate {
                tool_call_id,
                tool_name,
                args,
                partial_result,
            } => {
                let args = serde_json::from_str(args.get()).unwrap_or_default();
                self.upsert_tool(
                    tool_call_id.clone(),
                    tool_name.clone(),
                    summarize_tool_args(&args),
                    format_tool_input(&args),
                    Some(format_tool_result(&partial_result)),
                    ToolState::Running,
                );
                self.set_tool_render_result(
                    &tool_call_id,
                    serde_json::json!({
                        "content": partial_result.content,
                        "details": partial_result.details,
                    }),
                );
                self.status = format!("Running {tool_name}…");
            }
            AgentEvent::TurnStart => {
                self.transcript.awaiting_assistant = true;
            }
            AgentEvent::TurnEnd { .. } | AgentEvent::MessageEnd { .. } => {}
        }
    }

    fn upsert_tool(
        &mut self,
        id: ToolCallId,
        name: String,
        detail: Option<String>,
        input: Option<String>,
        output: Option<String>,
        state: ToolState,
    ) -> usize {
        if let Some(idx) = self.transcript.items.iter().rposition(
            |item| matches!(item, TranscriptItem::Tool { id: current_id, .. } if current_id == &id),
        ) {
            let needs_item_mutation = match self.transcript.items.get(idx) {
                Some(TranscriptItem::Tool {
                    name: current_name,
                    detail: current_detail,
                    input: current_input,
                    output: current_output,
                    state: current_state,
                    ..
                }) => {
                    *current_name != name
                        || (detail.is_some() && *current_detail != detail)
                        || (input.is_some() && *current_input != input)
                        || (output.is_some() && *current_output != output)
                        || *current_state != state
                }
                _ => false,
            };
            if needs_item_mutation
                && let Some(TranscriptItem::Tool {
                    name: current_name,
                    detail: current_detail,
                    input: current_input,
                    output: current_output,
                    state: current_state,
                    ..
                }) = self.transcript.items.get_mut(idx)
            {
                *current_name = name;
                if detail.is_some() {
                    *current_detail = detail;
                }
                if input.is_some() {
                    *current_input = input;
                }
                if output.is_some() {
                    *current_output = output;
                }
                *current_state = state;
            }
            let active_run_id = self.session.active_run_id.clone();
            if active_run_id.is_some() {
                self.transcript.meta.update_if_changed(idx, |m| {
                    if m.run_id.is_none() {
                        m.run_id = active_run_id;
                    }
                });
            }
            return idx;
        }
        let idx = self.transcript.items.len();
        self.transcript.items.push(TranscriptItem::Tool {
            render_result: None,
            id,
            name,
            detail,
            input,
            output,
            state,
        });
        if let Some(run_id) = self.session.active_run_id.clone() {
            self.transcript.meta.insert(
                idx,
                TranscriptItemMeta {
                    run_id: Some(run_id),
                    ..Default::default()
                },
            );
        }
        idx
    }

    fn set_tool_render_result(&mut self, id: &ToolCallId, result: serde_json::Value) {
        if let Some(TranscriptItem::Tool { render_result, .. }) =
            self.transcript.items.find_last_mut(
                |item| matches!(item, TranscriptItem::Tool { id: current, .. } if current == id),
            )
        {
            *render_result = Some(result);
        }
    }
}

pub(in crate::tui) fn app_for_session(
    session: &Session,
    snapshot: &AgentSessionSnapshot,
    agent_dir: &Path,
    project_trusted: bool,
    terminal_appearance: TerminalAppearance,
) -> App {
    app_for_session_with_initial_settings(
        session,
        snapshot,
        agent_dir,
        project_trusted,
        terminal_appearance,
        None,
    )
}

pub(in crate::tui) fn app_for_session_with_initial_settings(
    session: &Session,
    snapshot: &AgentSessionSnapshot,
    agent_dir: &Path,
    project_trusted: bool,
    terminal_appearance: TerminalAppearance,
    initial_settings: Option<&crate::modes::InitialSettingsSeed>,
) -> App {
    let mut app = App::new(session, snapshot);
    app.host.agent_dir = Some(agent_dir.to_path_buf());
    app.viewport.appearance.set(terminal_appearance);
    app.host.keybindings = keybindings::KeybindingsManager::load(Some(agent_dir));
    let cwd = crate::tui::event_loop::session_cwd(session);
    let (workspace_preset, _) =
        pi_coding::parse_workspace_preset_metadata(session.history().header().metadata.as_deref());
    app.host.ui_settings = match initial_settings {
        Some(seed)
            if seed.project_trusted == project_trusted
                && seed.cwd == cwd
                && seed.workspace_preset.as_deref() == workspace_preset.as_deref() =>
        {
            settings_view::UiSettingsState::from_snapshot(&seed.snapshot, project_trusted)
        }
        _ => settings_view::UiSettingsState::load_with_preset(
            agent_dir,
            &cwd,
            project_trusted,
            workspace_preset.as_deref(),
        ),
    };
    for discovered_theme in session.runtime_inventory().theme_paths() {
        if !app.host.ui_settings.extra_themes.contains(discovered_theme) {
            app.host
                .ui_settings
                .extra_themes
                .push(discovered_theme.clone());
        }
    }
    app.transcript.hide_thinking_block = app.host.ui_settings.hide_thinking_block;
    app.viewport.fullscreen = matches!(
        app.host.ui_settings.tui_mode,
        pi_settings::TuiModeSetting::Fullscreen
    );
    app.refresh_available_themes();
    let initial_theme = app.host.ui_settings.theme_name.clone();
    app.set_theme_by_name(&initial_theme, terminal_appearance);
    if let Err(error) = app.refresh_auth_choices(agent_dir) {
        app.status = format!("Could not read provider credentials: {error}");
    }
    app.session.provider_is_subscription =
        auth::is_oauth_authenticated(Some(agent_dir), &app.session.provider);
    app
}

fn load_inline_image(url: &str, cwd: &str) -> Option<(String, String)> {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    let trimmed = url.trim();
    if let Some(rest) = trimmed.strip_prefix("data:") {
        let (meta, b64) = rest.split_once(',')?;
        let mime = meta.strip_suffix(";base64")?;
        if !mime.starts_with("image/") || b64.is_empty() {
            return None;
        }
        return Some((mime.to_string(), b64.to_string()));
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("http://") || lower.starts_with("https://") {
        return None;
    }
    let expanded = if let Some(rest) = trimmed.strip_prefix("~/")
        && let Ok(home) = std::env::var("HOME")
    {
        PathBuf::from(home).join(rest)
    } else {
        let path = PathBuf::from(trimmed);
        if path.is_absolute() {
            path
        } else {
            PathBuf::from(cwd).join(path)
        }
    };
    let mime = match expanded
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .as_deref()?
    {
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "bmp" => "image/bmp",
        _ => return None,
    };
    const MAX_INLINE_IMAGE_BYTES: u64 = 16 * 1024 * 1024;
    let meta = std::fs::metadata(&expanded).ok()?;
    if !meta.is_file() || meta.len() > MAX_INLINE_IMAGE_BYTES {
        return None;
    }
    let bytes = std::fs::read(&expanded).ok()?;
    Some((mime.to_string(), STANDARD.encode(&bytes)))
}
