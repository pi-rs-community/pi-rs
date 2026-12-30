//! Session construction, rebind lifecycle, background scans, and host filesystem sync.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use pi_core::Message;
use pi_session::{
    AgentSessionSnapshot, CacheMissTracker, Session, SessionEntry, aggregate_document_usage,
    current_session_context_tokens,
};
use pi_tui_sdk::TuiFrozenRegistriesExt;
use ratatui::layout::Rect;

use super::state::{
    App, BackgroundScanResult, ComposerState, HostUiState, InputHistory, ModalStack,
    RegisteredPluginInventory, RenderCaches, SessionMirror, SessionRebindScope, TranscriptModel,
    TranscriptScroll, ViewportState, WorkspaceFilesCache,
};
use crate::bottom_pane::BottomPaneView;
use crate::ports::{AuthPort, NoopAuthPort};
use crate::session_catalog::{discover_session_choices_for_workspace, session_entry_choices};
use crate::terminal::{ScrollInputNormalizer, TerminalAppearance};
use crate::transcript::{
    RunReplayContext, ShellState, TranscriptItem, TranscriptMetaStore, TranscriptStore,
    assistant_meta, assistant_segments, latest_context_usage,
    push_history_record_with_meta_in_runs, thinking_text,
};
use crate::workspace_meta::assistant_text;
use crate::{extensions, footer, keybindings, settings_view, theme};

impl App {
    pub fn new(session: &Session, snapshot: &AgentSessionSnapshot) -> Self {
        let mut transcript = Vec::new();
        let mut transcript_meta = HashMap::new();
        let presenters = session.catalog().presenters();
        let tui_registry = session.catalog().registries().tui_registry();
        let runtime_env = session.catalog().env().clone();
        let activities = crate::presentation::ActivityState::from_snapshots(&snapshot.activities);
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
            loaded_runs = crate::ratatui_host::summarize_transcript_runs(&document);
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
                    && let Some(view) = crate::ratatui_host::session_record_to_entry_view(record)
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
        let cwd_path = crate::event_loop::session_cwd(session);
        let (active_workspace_preset, _) = crate::workspace_meta::parse_workspace_preset_metadata(
            session.history().header().metadata.as_ref(),
        );
        let session_choices_source = session
            .location()
            .file_path()
            .map(Path::to_path_buf)
            .or_else(|| {
                session
                    .catalog()
                    .env()
                    .metadata::<String>("agentDir")
                    .ok()
                    .flatten()
                    .map(|dir| PathBuf::from(dir).join("sessions/ephemeral.jsonl"))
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
                git_branch_dirty: false,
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
                presenters,
                tui_registry,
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
            status: status.to_string(),
            quit: false,
        };
        if app.host.tui_registry.has_tui_event_listeners() {
            let entries = crate::ratatui_host::build_transcript_entries(&app);
            let now_ms = pi_core::time::unix_timestamp_ms();
            let effects = app.host.tui_registry.dispatch_tui_event(
                pi_tui_sdk::TuiLifecycleEvent::SessionLoaded {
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

    pub fn rebind_session(
        &mut self,
        session: &Session,
        snapshot: &AgentSessionSnapshot,
        agent_dir: &Path,
        project_trusted: bool,
        terminal_appearance: TerminalAppearance,
        scope: SessionRebindScope,
    ) {
        let extension_surface = std::mem::take(&mut self.host.extension_surface);
        let auth_port = Arc::clone(&self.host.auth_port);
        let images = self.caches.images.clone();
        let background_scan_tx = self.host.background_scan_tx.clone();
        let tool_preview_provider = self.transcript.tool_preview_provider.clone();
        let tools_expanded = self.transcript.tools_expanded;
        let fullscreen = self.viewport.fullscreen;
        let has_terminal_background = self.viewport.has_terminal_background.get();
        let terminal_colors = self.viewport.terminal_colors.get();
        let mut next = app_for_session_with_ports(
            session,
            snapshot,
            agent_dir,
            project_trusted,
            terminal_appearance,
            None,
            auth_port,
        );
        next.host.extension_surface = extension_surface;
        next.caches.images = images;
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

    pub fn persist_ui_setting(&mut self, update: pi_settings::UiSettingUpdate) -> bool {
        if let Some(agent_dir) = self.host.agent_dir.as_deref()
            && let Err(err) = pi_settings::SettingsManager::new(agent_dir).set_ui_setting(update)
        {
            self.status = format!("Failed to save setting: {err}");
            return false;
        }
        true
    }

    pub fn refresh_git_branch_if_dirty(&mut self) -> bool {
        if !self.session.git_branch_dirty {
            return false;
        }
        const GIT_BRANCH_REFRESH_DEBOUNCE: Duration = Duration::from_secs(2);
        let now = Instant::now();
        if self
            .session
            .last_git_branch_refresh
            .is_some_and(|prev| now.duration_since(prev) < GIT_BRANCH_REFRESH_DEBOUNCE)
        {
            return false;
        }
        self.session.git_branch = footer::detect_git_branch(Path::new(&self.session.cwd));
        self.session.last_git_branch_refresh = Some(now);
        self.session.git_branch_dirty = false;
        true
    }

    /// Hot-reload active custom theme JSON if its on-disk stamp changed.
    pub fn poll_theme_file_reload(&mut self) -> bool {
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

    pub fn refresh_available_themes(&mut self) {
        let cwd_path = PathBuf::from(&self.session.cwd);
        self.host.available_themes = theme::available_theme_names(
            self.host.agent_dir.as_deref(),
            Some(&cwd_path),
            self.host.ui_settings.project_trusted,
            &self.host.ui_settings.extra_themes,
        );
    }

    pub fn set_background_scan_tx(
        &mut self,
        tx: tokio::sync::mpsc::UnboundedSender<BackgroundScanResult>,
    ) {
        self.host.background_scan_tx = Some(tx);
    }

    pub fn ensure_session_choices(&mut self) {
        if self.session.session_choices.is_empty() && !self.host.session_scan_loading {
            self.refresh_session_choices(false);
        }
    }

    pub fn refresh_session_choices(&mut self, all_folders: bool) {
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

    pub fn apply_background_scan(&mut self, result: BackgroundScanResult) -> bool {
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

    pub fn sync_snapshot(&mut self, snapshot: &AgentSessionSnapshot) {
        self.session.queue = snapshot.queue.clone();
        self.session.pending_recovery = snapshot.pending_recovery.clone();
        self.session.is_suspending = snapshot.is_suspending;
        self.session.suspended = snapshot.suspended.clone();
        let next_provider = snapshot.agent.provider_id.as_str();
        if self.session.provider != next_provider {
            self.session.provider = next_provider.to_string();
            self.session.provider_is_subscription = self
                .host
                .auth_port
                .is_oauth_authenticated(self.host.agent_dir.as_deref(), &self.session.provider);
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

    pub fn refresh_auth_choices(&mut self, agent_dir: &Path) -> Result<(), String> {
        self.session.login_providers = self.host.auth_port.login_provider_catalog(agent_dir)?;
        self.session.logout_providers = self.host.auth_port.logout_provider_catalog(agent_dir)?;
        self.session.provider_is_subscription = self
            .host
            .auth_port
            .is_oauth_authenticated(Some(agent_dir), &self.session.provider);
        Ok(())
    }
}

pub fn app_for_session(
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

pub fn app_for_session_with_initial_settings(
    session: &Session,
    snapshot: &AgentSessionSnapshot,
    agent_dir: &Path,
    project_trusted: bool,
    terminal_appearance: TerminalAppearance,
    initial_settings: Option<&crate::ports::InitialSettingsSeed>,
) -> App {
    app_for_session_with_ports(
        session,
        snapshot,
        agent_dir,
        project_trusted,
        terminal_appearance,
        initial_settings,
        Arc::new(NoopAuthPort),
    )
}

pub fn app_for_session_with_ports(
    session: &Session,
    snapshot: &AgentSessionSnapshot,
    agent_dir: &Path,
    project_trusted: bool,
    terminal_appearance: TerminalAppearance,
    initial_settings: Option<&crate::ports::InitialSettingsSeed>,
    auth_port: Arc<dyn AuthPort>,
) -> App {
    let mut app = App::new(session, snapshot);
    app.host.auth_port = auth_port;
    app.host.agent_dir = Some(agent_dir.to_path_buf());
    app.viewport.appearance.set(terminal_appearance);
    app.host.keybindings = keybindings::KeybindingsManager::load(Some(agent_dir));
    let cwd = crate::event_loop::session_cwd(session);
    let (workspace_preset, _) = crate::workspace_meta::parse_workspace_preset_metadata(
        session.history().header().metadata.as_ref(),
    );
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
    app.session.provider_is_subscription = app
        .host
        .auth_port
        .is_oauth_authenticated(Some(agent_dir), &app.session.provider);
    app
}

#[cfg(test)]
mod persist_ui_setting_tests {
    use super::App;

    #[test]
    fn persist_ui_setting_surfaces_disk_failure_in_status_and_returns_false() {
        let dir = tempfile::tempdir().unwrap();
        let agent_dir = dir.path().join("agent");
        // Make `settings.json` a directory so `set_ui_setting` fails deterministically.
        std::fs::create_dir_all(agent_dir.join("settings.json")).unwrap();

        let mut app = App::for_test();
        app.host.agent_dir = Some(agent_dir);
        app.status = "Ready".to_string();

        let saved = app.persist_ui_setting(pi_settings::UiSettingUpdate::HideThinkingBlock(true));
        assert!(
            !saved,
            "persist_ui_setting must return false when disk write fails"
        );
        assert!(
            app.status.starts_with("Failed to save setting:"),
            "persist_ui_setting must surface failure in app.status, got: {}",
            app.status
        );
    }
}
