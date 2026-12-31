//! Async terminal event loop, input coalescing, session observation, and post-event sync.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crossterm::event::{Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use pi_session::{Session, SessionInput, SessionResetReason, SessionUpdate};
use ratatui::layout::Rect;

use super::commands::{EffectMode, spawn_effect};
use super::components::ComposerInput;
use super::controller::{
    KeyUi, can_paste_to_composer, execute_app_action, handle_copy_command, handle_copy_shortcut,
    handle_key, handle_mouse_event, handle_paste, paste_into_composer, set_tools_expanded,
    step_selection_auto_scroll, submit_editor,
};
use super::platform::clipboard::{self, ClipboardWorker, ClipboardWriter};
use super::platform::input::InputStream as EventStream;
use super::platform::terminal::{RgbColor, TerminalSession, UiPalette};
use super::ports::{AuthPort, NoopAuthPort, TrustPort, TuiRuntimeChannels};
use super::state::{App, AuthOperation, SessionRebindScope, app_for_session_with_ports};
use super::text_selection::ScreenTextSurface;
use super::transcript::{EditPreviewDone, ToolPreviewProvider, compute_tool_edit_preview};
use super::view::{UiAreas, draw_with_areas_and_cursor_mode_into_surface};
use super::{
    ACTIVITY_ANIMATION_INTERVAL, MAX_DRAINED_INPUT_PACKETS, MIN_FRAME_INTERVAL, bottom_pane,
    controller, extensions, input, keybindings, login_dialog, message::AppMessage, ratatui_host,
    slash_commands, state, terminal, theme, view,
};

/// Optional host-supplied callbacks injected into the generic TUI runtime by the CLI shell.
#[derive(Default)]
pub struct TuiHostHooks {
    pub tool_preview_provider: Option<Arc<dyn ToolPreviewProvider>>,
    pub auth_port: Option<Arc<dyn AuthPort>>,
}

#[allow(clippy::too_many_arguments)]
pub async fn run(
    session: Session,
    fullscreen: bool,
    initial_prompt: Option<SessionInput>,
    resume_run: bool,
    project_trust: Arc<dyn TrustPort>,
    interactive_requests: TuiRuntimeChannels,
    agent_dir: PathBuf,
    hooks: TuiHostHooks,
) -> Result<(), String> {
    let palette = UiPalette::detect();
    let mut terminal = TerminalSession::new(fullscreen).map_err(|error| error.to_string())?;
    let result = run_loop(
        &mut terminal,
        session,
        initial_prompt,
        resume_run,
        palette,
        project_trust,
        interactive_requests,
        agent_dir,
        hooks,
    )
    .await;
    match result {
        Ok(exit_output) => {
            terminal
                .finish_with_output(exit_output.as_deref())
                .map_err(|error| error.to_string())?;
            Ok(())
        }
        Err(error) => {
            let _ = terminal.finish();
            Err(error)
        }
    }
}

const MAX_DRAINED_SESSION_UPDATES: usize = 256;

fn render_tui_frame(
    terminal_session: &mut TerminalSession,
    app: &App,
    palette: UiPalette,
    surface: Option<&mut ScreenTextSurface>,
    force_clear: bool,
) -> Result<(u16, ratatui::layout::Size), String> {
    let fullscreen = terminal_session.fullscreen;
    let show_hardware_cursor = app
        .host
        .ui_settings
        .show_hardware_cursor
        .unwrap_or_else(terminal::hardware_cursor_enabled);
    let desired_cursor_color = if show_hardware_cursor {
        app.active_theme(palette.terminal_appearance)
            .hardware_cursor_rgb()
    } else {
        None
    };
    let _ = crossterm::queue!(
        terminal_session.terminal_mut().backend_mut(),
        crossterm::terminal::BeginSynchronizedUpdate
    );
    let _ = terminal_session.set_cursor_color_queued(desired_cursor_color);
    let terminal = terminal_session.terminal_mut();
    if force_clear {
        app.host.extension_surface.reset_graphics();
        if fullscreen {
            let _ = terminal::write_disable_autowrap(terminal.backend_mut());
        }
        // Use `Terminal::resize` instead of `Terminal::clear` so we emit `\x1b[2J` and reset the
        // back buffer without calling `get_cursor_position()` (`\x1b[6n`), which would race with
        // `InputStream` for `/dev/tty` reads.
        let area: Rect = terminal.size().map_err(|error| error.to_string())?.into();
        terminal.resize(area).map_err(|error| error.to_string())?;
    }
    app.host.extension_surface.begin_frame();
    let mut areas = UiAreas::default();
    let draw_result = terminal
        .draw(|frame| {
            areas = draw_with_areas_and_cursor_mode_into_surface(
                frame,
                app,
                palette,
                show_hardware_cursor,
                surface,
            );
        })
        .map_err(|error| error.to_string());
    let finish_result = match draw_result {
        Ok(completed) => {
            let rendered_size = completed.area.as_size();
            let result = (areas.transcript.height, rendered_size);
            let paint = app.host.extension_surface.prepare_frame(completed.buffer);
            paint
                .emit_queued(terminal)
                .and_then(|()| {
                    terminal::sync_ime_cursor_queued(
                        terminal,
                        areas.ime_cursor,
                        show_hardware_cursor,
                    )
                })
                .map(|()| result)
                .map_err(|error| error.to_string())
        }
        Err(error) => Err(error),
    };
    let _ = crossterm::execute!(
        terminal.backend_mut(),
        crossterm::terminal::EndSynchronizedUpdate
    );
    finish_result
}

pub fn session_cwd(session: &Session) -> PathBuf {
    crate::workspace_meta::env_cwd(session.catalog().env())
}

fn is_cwd_trusted(project_trust: &dyn TrustPort, cwd: &Path) -> bool {
    project_trust.is_trusted(cwd)
}

#[allow(clippy::too_many_arguments)]
async fn run_loop(
    terminal: &mut TerminalSession,
    session: Session,
    initial_prompt: Option<SessionInput>,
    resume_run: bool,
    mut palette: UiPalette,
    project_trust: Arc<dyn TrustPort>,
    interactive_requests: TuiRuntimeChannels,
    agent_dir: PathBuf,
    hooks: TuiHostHooks,
) -> Result<Option<String>, String> {
    let mut detected_palette = palette;
    let mut live_palette_slots: [Option<RgbColor>; 16] = detected_palette
        .terminal_colors
        .palette
        .map_or([None; 16], |p| p.map(Some));
    let TuiRuntimeChannels {
        project_trust: mut trust_requests,
        plugin_surface: mut surface_requests,
        tui_overlays: mut tui_overlay_rx,
        tui_repaint,
        initial_settings,
    } = interactive_requests;
    let auth_port: Arc<dyn AuthPort> = hooks.auth_port.unwrap_or_else(|| Arc::new(NoopAuthPort));
    if let Some(selected) = surface_requests
        .theme
        .as_deref()
        .and_then(extensions::host::theme)
    {
        palette = selected;
    }
    let mut observation = session.observe();
    let project_trusted = is_cwd_trusted(project_trust.as_ref(), &session_cwd(&session));
    let mut app = app_for_session_with_ports(
        &session,
        observation.snapshot(),
        &agent_dir,
        project_trusted,
        detected_palette.terminal_appearance,
        initial_settings.as_ref(),
        Arc::clone(&auth_port),
    );
    // CLI `--no-fullscreen` explicitly forces regular mode; otherwise honor persisted `tuiMode`.
    if !terminal.fullscreen {
        app.viewport.fullscreen = false;
    } else if !app.viewport.fullscreen {
        terminal
            .set_fullscreen(false)
            .map_err(|error| error.to_string())?;
    }
    app.viewport
        .has_terminal_background
        .set(detected_palette.has_background());
    app.viewport
        .terminal_colors
        .set(detected_palette.terminal_colors);
    app.viewport.quantize_256 = !theme::supports_truecolor();
    app.session.epoch = observation.version().epoch;
    app.transcript.async_edit_previews = true;
    app.transcript.tool_preview_provider = hooks.tool_preview_provider;
    app.caches
        .images
        .set_repaint_notify(Arc::clone(&tui_repaint));
    let (effect_sender, mut effect_receiver) = tokio::sync::mpsc::unbounded_channel();
    let (preview_sender, mut preview_receiver) = tokio::sync::mpsc::unbounded_channel();
    let (paste_sender, mut paste_receiver) = tokio::sync::mpsc::unbounded_channel();
    let mut paste_pending = false;
    let can_resume_run = app.session.suspended.is_some()
        || session.can_continue_suspended()
        || app.session.pending_recovery.is_some()
        || session.has_pending_messages()
        || session.can_continue_stopped();
    if resume_run && can_resume_run && initial_prompt.is_none() {
        spawn_effect(
            &mut app,
            session.clone(),
            "/continue",
            EffectMode::Submit,
            effect_sender.clone(),
        );
    } else if let Some(prompt) = initial_prompt {
        app.composer.history.record(prompt.text());
        if resume_run && can_resume_run {
            app.transcript.awaiting_assistant = true;
            app.transcript.working_started_at = Some(Instant::now());
            app.status = "Resuming interrupted run...".to_string();
            let epoch = app.session.epoch;
            let session_for_task = session.clone();
            let sender_for_task = effect_sender.clone();
            tokio::spawn(async move {
                let first =
                    slash_commands::run_effect(&session_for_task, "/continue", EffectMode::Submit)
                        .await;
                let status = match first {
                    Ok(_) => {
                        slash_commands::run_effect(&session_for_task, prompt, EffectMode::Submit)
                            .await
                    }
                    Err(err) => Err(err),
                };
                let _ = sender_for_task.send(slash_commands::EffectDone {
                    epoch,
                    status,
                    refresh_transcript: false,
                });
            });
        } else {
            spawn_effect(
                &mut app,
                session.clone(),
                prompt,
                EffectMode::Submit,
                effect_sender.clone(),
            );
        }
    }
    let mut events = if let Some(startup) = surface_requests.take_startup() {
        app.host.extension_surface = startup.surface;
        let snapshot = surface_requests
            .snapshot
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        app.composer.input.set_text(snapshot.editor_text.clone());
        app.transcript.tools_expanded = snapshot.tools_expanded;
        startup.input
    } else {
        EventStream::new()
    };
    app.host
        .extension_surface
        .set_images_enabled(surface_requests.show_images);

    let (mut clipboard, mut clipboard_receiver) = ClipboardWorker::new();
    let (host_clipboard_tx, mut host_clipboard_rx) =
        tokio::sync::mpsc::unbounded_channel::<(String, u64, Result<Option<String>, String>)>();
    let (login_sender, mut login_receiver) =
        tokio::sync::mpsc::unbounded_channel::<login_dialog::LoginUiEvent>();
    let (background_scan_tx, mut background_scan_rx) =
        tokio::sync::mpsc::unbounded_channel::<state::BackgroundScanResult>();
    app.set_background_scan_tx(background_scan_tx);
    let mut animation_tick = tokio::time::interval(ACTIVITY_ANIMATION_INTERVAL);
    animation_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut theme_watch_tick = tokio::time::interval(Duration::from_millis(250));
    theme_watch_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut auto_scroll_tick = tokio::time::interval(state::SELECTION_AUTO_SCROLL_INTERVAL);
    auto_scroll_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut generation_status_override = None;
    let mut program_status = crate::platform::program_protocol::ProgramStatusReporter::new(
        app.session.session_name.clone(),
    );
    if let Some(status) = program_status.take_if_changed() {
        let _ = terminal.set_auto_program_status(status);
    }
    let _ = terminal.emit_program_status_query();
    let mut program_resume = crate::platform::program_protocol::ProgramResumeReporter::from_env();
    if let Some(reporter) = program_resume.as_mut() {
        let session_file = session.history().materialized_file_path();
        let command = crate::platform::program_protocol::build_program_resume_command(
            session_file.as_deref(),
            &session_cwd(&session),
        );
        if let Some(sequence) = reporter.report(command) {
            let _ = terminal.write_program_resume_sequence(&sequence);
        }
    }
    // Skip emitting OSC 10/11/4 color queries when an explicit named theme is configured.
    if app.host.theme_override.is_none() {
        let _ = terminal::emit_palette_query(terminal.terminal_mut().backend_mut());
    }
    let mut surface = ScreenTextSurface::default();
    let mut surface_dirty = true;
    let (mut transcript_viewport_height, initial_size) =
        render_tui_frame(terminal, &app, palette, None, false)?;
    let mut cached_terminal_size = Some(initial_size);
    surface_requests.publish_regions(&mut app.host.extension_surface);
    let mut last_frame_at = Instant::now();
    let mut redraw_pending = false;
    let mut force_clear_screen = false;
    let mut pending_snapshot_sync = false;
    let mut pending_transcript_dirty = false;
    while !app.quit {
        let next_frame_at = last_frame_at
            .checked_add(MIN_FRAME_INTERVAL)
            .unwrap_or(last_frame_at);
        let mouse_deadline = app.host.extension_surface.mouse_deadline();
        let ui_timer_deadline = app.ui_timer_deadline();
        let mut sync_snapshot = true;
        let mut transcript_dirty = true;
        let mut mark_redraw = true;
        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(next_frame_at.into()), if redraw_pending => {
                if app.host.extension_surface.can_accept_input() {
                    if pending_snapshot_sync && app.host.extension_surface.has_active_input_targets() {
                        let sync_tx_dirty = std::mem::take(&mut pending_transcript_dirty);
                        pending_snapshot_sync = false;
                        sync_post_event_state(
                            &mut PostEventContext {
                                app: &mut app,
                                terminal,
                                events: &mut events,
                                session: &session,
                                clipboard: &mut clipboard,
                                external_editor: surface_requests.external_editor.as_deref(),
                                surface_snapshot: &surface_requests.snapshot,
                                agent_dir: &agent_dir,
                                login_sender: &login_sender,
                                generation_status_override: &mut generation_status_override,
                                preview_sender: &preview_sender,
                                cached_terminal_size: &mut cached_terminal_size,
                                program_status: &mut program_status,
                                program_resume: &mut program_resume,
                            },
                            true,
                            sync_tx_dirty,
                        )
                        .await?;
                    }
                    let outcome = process_terminal_input_batch(
                        &mut InputLoopCtx {
                            app: &mut app,
                            terminal,
                            events: &mut events,
                            session: &session,
                            project_trust: project_trust.as_ref(),
                            effect_sender: &effect_sender,
                            paste_sender: &paste_sender,
                            paste_pending: &mut paste_pending,
                            clipboard: &mut clipboard,
                            surface: &mut surface,
                            surface_dirty: &mut surface_dirty,
                            transcript_viewport_height: &mut transcript_viewport_height,
                            surface_snapshot: &surface_requests.snapshot,
                            palette: &mut palette,
                            detected_palette: &mut detected_palette,
                            live_palette_slots: &mut live_palette_slots,
                            cached_terminal_size: &mut cached_terminal_size,
                        },
                        None,
                    )
                    .await?;
                    if app.quit {
                        break;
                    }
                    force_clear_screen |= outcome.force_clear;
                    pending_snapshot_sync |= outcome.sync_snapshot;
                    pending_transcript_dirty |= outcome.transcript_dirty;
                }
                let do_snapshot_sync = std::mem::take(&mut pending_snapshot_sync);
                let do_transcript_dirty = std::mem::take(&mut pending_transcript_dirty);
                let needs_post_sync = do_snapshot_sync
                    || app.viewport.fullscreen != terminal.fullscreen
                    || app.host.pending_host_op.is_some()
                    || app.modal.pending_auth.is_some()
                    || !app.transcript.pending_edit_preview_jobs.is_empty();
                if needs_post_sync {
                    sync_post_event_state(
                        &mut PostEventContext {
                            app: &mut app,
                            terminal,
                            events: &mut events,
                            session: &session,
                            clipboard: &mut clipboard,
                            external_editor: surface_requests.external_editor.as_deref(),
                            surface_snapshot: &surface_requests.snapshot,
                            agent_dir: &agent_dir,
                            login_sender: &login_sender,
                            generation_status_override: &mut generation_status_override,
                            preview_sender: &preview_sender,
                            cached_terminal_size: &mut cached_terminal_size,
                            program_status: &mut program_status,
                            program_resume: &mut program_resume,
                        },
                        do_snapshot_sync,
                        do_transcript_dirty,
                    )
                    .await?;
                } else if app.host.extension_surface.take_mouse_selection_reset() {
                    app.viewport.screen_selection = None;
                }
                let rendered_size;
                let clear_before_draw =
                    std::mem::take(&mut force_clear_screen) || cached_terminal_size.is_none();
                let capture_surface = terminal.fullscreen && app.viewport.screen_selection.is_some();
                (transcript_viewport_height, rendered_size) = render_tui_frame(
                    terminal,
                    &app,
                    palette,
                    capture_surface.then_some(&mut surface),
                    clear_before_draw,
                )?;
                surface_dirty = !capture_surface;
                cached_terminal_size = Some(rendered_size);
                surface_requests.publish_regions(&mut app.host.extension_surface);
                last_frame_at = Instant::now();
                redraw_pending = false;
                continue;
            }
            (terminal_packet, forwarded) = async {
                if let Some((event, forwarded)) = app.host.extension_surface.pop_input() {
                    (Some(Ok(input::InputPacket { event: Some(event), data: None })), forwarded)
                } else {
                    (events.next().await, false)
                }
            }, if app.host.extension_surface.can_accept_input() => {
                if pending_snapshot_sync && app.host.extension_surface.has_active_input_targets() {
                    let sync_tx_dirty = std::mem::take(&mut pending_transcript_dirty);
                    pending_snapshot_sync = false;
                    sync_post_event_state(
                        &mut PostEventContext {
                            app: &mut app,
                            terminal,
                            events: &mut events,
                            session: &session,
                            clipboard: &mut clipboard,
                            external_editor: surface_requests.external_editor.as_deref(),
                            surface_snapshot: &surface_requests.snapshot,
                            agent_dir: &agent_dir,
                            login_sender: &login_sender,
                            generation_status_override: &mut generation_status_override,
                            preview_sender: &preview_sender,
                            cached_terminal_size: &mut cached_terminal_size,
                            program_status: &mut program_status,
                            program_resume: &mut program_resume,
                        },
                        true,
                        sync_tx_dirty,
                    )
                    .await?;
                }
                let outcome = process_terminal_input_batch(
                    &mut InputLoopCtx {
                        app: &mut app,
                        terminal,
                        events: &mut events,
                        session: &session,
                        project_trust: project_trust.as_ref(),
                        effect_sender: &effect_sender,
                        paste_sender: &paste_sender,
                        paste_pending: &mut paste_pending,
                        clipboard: &mut clipboard,
                        surface: &mut surface,
                        surface_dirty: &mut surface_dirty,
                        transcript_viewport_height: &mut transcript_viewport_height,
                        surface_snapshot: &surface_requests.snapshot,
                        palette: &mut palette,
                        detected_palette: &mut detected_palette,
                        live_palette_slots: &mut live_palette_slots,
                        cached_terminal_size: &mut cached_terminal_size,
                    },
                    Some((terminal_packet, forwarded)),
                )
                .await?;
                sync_snapshot = outcome.sync_snapshot;
                transcript_dirty = outcome.transcript_dirty;
                mark_redraw = outcome.redraw;
                force_clear_screen |= outcome.force_clear;
                if !mark_redraw
                    && !sync_snapshot
                    && !app.quit
                    && app.viewport.fullscreen == terminal.fullscreen
                    && app.host.pending_host_op.is_none()
                    && app.modal.pending_auth.is_none()
                    && app.transcript.pending_edit_preview_jobs.is_empty()
                {
                    if app.host.extension_surface.take_mouse_selection_reset() {
                        app.viewport.screen_selection = None;
                        redraw_pending = true;
                    }
                    continue;
                }
            }
            session_update = observation.recv() => {
                // Drain queued streaming updates in one batch so high-rate token bursts only sync
                // snapshots once per burst and defer extension area/transcript snapshots to the
                // 60 Hz frame boundary.
                let mut next_update = session_update;
                let mut applied_events = false;
                let mut saw_reset_or_quit = false;
                let mut check_resume_after_events = false;
                for _ in 0..MAX_DRAINED_SESSION_UPDATES {
                    match next_update {
                        Some(SessionUpdate::Event { event, run_id, .. }) => {
                            if let Some(status) = program_status.handle_session_event(&event) {
                                let _ = terminal.set_auto_program_status(status);
                            }
                            if matches!(
                                &event,
                                pi_session::AgentSessionEvent::Agent(agent_event)
                                    if matches!(
                                        agent_event.as_ref(),
                                        pi_core::AgentEvent::MessageEnd { .. }
                                    )
                            ) || matches!(
                                event,
                                pi_session::AgentSessionEvent::AgentSettled { .. }
                                    | pi_session::AgentSessionEvent::EntryAppended { .. }
                            ) {
                                check_resume_after_events = true;
                            }
                            let synced_runs = if matches!(
                                event,
                                pi_session::AgentSessionEvent::AgentSettled { .. }
                            ) {
                                session
                                    .history()
                                    .shared_document()
                                    .ok()
                                    .map(|doc| {
                                        crate::ratatui_host::summarize_transcript_runs(&doc)
                                    })
                            } else {
                                None
                            };
                            app.viewport.screen_selection = None;
                            app.apply_session_event_with_runs(
                                event,
                                run_id.map(|id| id.to_string()),
                                synced_runs,
                            );
                            applied_events = true;
                        }
                        Some(SessionUpdate::Reset { version, reason: SessionResetReason::Replacement, snapshot }) => {
                            let project_trusted = is_cwd_trusted(project_trust.as_ref(), &session_cwd(&session));
                            app.rebind_session(
                                &session,
                                &snapshot,
                                &agent_dir,
                                project_trusted,
                                detected_palette.terminal_appearance,
                                SessionRebindScope::Replacement {
                                    epoch: version.epoch,
                                    status_override: generation_status_override.take(),
                                },
                            );
                            if let Some(status) =
                                program_status.reset(app.session.session_name.clone())
                            {
                                let _ = terminal.set_auto_program_status(status);
                            }
                            if let Some(reporter) = program_resume.as_mut() {
                                let session_file = session.history().materialized_file_path();
                                let command =
                                    crate::platform::program_protocol::build_program_resume_command(
                                        session_file.as_deref(),
                                        &session_cwd(&session),
                                    );
                                if let Some(sequence) = reporter.report(command) {
                                    let _ = terminal.write_program_resume_sequence(&sequence);
                                }
                            }
                            applied_events = false;
                            saw_reset_or_quit = true;
                            break;
                        }
                        Some(SessionUpdate::Reset { reason: SessionResetReason::Lagged { .. }, snapshot, .. }) => {
                            let project_trusted = is_cwd_trusted(project_trust.as_ref(), &session_cwd(&session));
                            app.rebind_session(
                                &session,
                                &snapshot,
                                &agent_dir,
                                project_trusted,
                                detected_palette.terminal_appearance,
                                SessionRebindScope::LagRecovery,
                            );
                            if let Some(reporter) = program_resume.as_mut() {
                                let session_file = session.history().materialized_file_path();
                                let command =
                                    crate::platform::program_protocol::build_program_resume_command(
                                        session_file.as_deref(),
                                        &session_cwd(&session),
                                    );
                                if let Some(sequence) = reporter.report(command) {
                                    let _ = terminal.write_program_resume_sequence(&sequence);
                                }
                            }
                            applied_events = false;
                            saw_reset_or_quit = true;
                            break;
                        }
                        None => {
                            app.update(AppMessage::Quit);
                            applied_events = false;
                            saw_reset_or_quit = true;
                            break;
                        }
                    }
                    next_update = observation.try_recv();
                    if next_update.is_none() {
                        break;
                    }
                }
                if applied_events {
                    let snapshot = session.snapshot();
                    if check_resume_after_events
                        && let Some(reporter) = program_resume.as_mut()
                    {
                        let session_file = session.history().materialized_file_path();
                        let command =
                            crate::platform::program_protocol::build_program_resume_command(
                                session_file.as_deref(),
                                &session_cwd(&session),
                            );
                        if let Some(sequence) = reporter.report_if_none(command) {
                            let _ = terminal.write_program_resume_sequence(&sequence);
                        }
                    }
                    app.sync_snapshot(&snapshot);
                    app.refresh_git_branch_if_dirty();
                    let _ = drain_tui_effects_and_commands(
                        &mut app,
                        &session,
                        project_trust.as_ref(),
                        &effect_sender,
                        &mut clipboard,
                    )
                    .await;
                }
                if !saw_reset_or_quit {
                    pending_snapshot_sync = true;
                    pending_transcript_dirty = true;
                    sync_snapshot = false;
                    transcript_dirty = false;
                }
            }
            _ = async {
                if let Some(sig) = app.host.plugin_overlay_signal.as_ref() {
                    sig.wait().await;
                }
            }, if app.host.plugin_overlay.is_some() && app.host.plugin_overlay_signal.is_some() => {
                if let Some(mut overlay) = app.host.plugin_overlay.take() {
                    overlay.cancel();
                }
                app.host.plugin_overlay_signal = None;
                app.host.last_plugin_popover_area
                    .set(ratatui::layout::Rect::default());
                app.host.last_plugin_bottom_pane_area
                    .set(ratatui::layout::Rect::default());
                if app.active_bottom_view() == Some(bottom_pane::BottomPaneView::PluginOverlay) {
                    app.pop_bottom_view();
                }
                app.host.chrome_ui_revision = app.host.chrome_ui_revision.wrapping_add(1);
            }
            _ = tui_repaint.notified() => {
                // Async plugin background tasks (e.g. region probes) requested a lightweight repaint.
                // Do not bump transcript layout revision; only wake the frame loop.
                app.host.chrome_ui_revision = app.host.chrome_ui_revision.wrapping_add(1);
            }
            Some(scan) = background_scan_rx.recv() => {
                if !app.apply_background_scan(scan) {
                    mark_redraw = false;
                }
            }
            Some(req) = tui_overlay_rx.recv() => {
                if let Some(mut prev) = app.host.plugin_overlay.take() {
                    prev.cancel();
                }
                if app.active_bottom_view() == Some(bottom_pane::BottomPaneView::PluginOverlay) {
                    app.pop_bottom_view();
                }
                app.host.last_plugin_popover_area
                    .set(ratatui::layout::Rect::default());
                app.host.last_plugin_bottom_pane_area
                    .set(ratatui::layout::Rect::default());
                if !req.signal.is_aborted() {
                    let is_bottom_pane = matches!(
                        req.overlay.placement(),
                        pi_tui_sdk::TuiOverlayPlacement::BottomPane
                    );
                    app.host.plugin_overlay = Some(req.overlay);
                    app.host.plugin_overlay_signal = Some(req.signal);
                    if is_bottom_pane {
                        app.push_bottom_view(bottom_pane::BottomPaneView::PluginOverlay);
                    }
                    app.host.chrome_ui_revision = app.host.chrome_ui_revision.wrapping_add(1);
                }
            }
            Some(done) = effect_receiver.recv() => {
                let current_epoch = done.epoch == app.session.epoch;
                let refresh_transcript = done.refresh_transcript;
                app.update(AppMessage::EffectCompleted(done));
                if current_epoch && refresh_transcript {
                    let project_trusted = is_cwd_trusted(project_trust.as_ref(), &session_cwd(&session));
                    app.rebind_session(
                        &session,
                        &session.snapshot(),
                        &agent_dir,
                        project_trusted,
                        detected_palette.terminal_appearance,
                        SessionRebindScope::TranscriptRefresh,
                    );
                } else if current_epoch {
                    app.sync_snapshot(&session.snapshot());
                }
            }
            Some(done) = preview_receiver.recv() => {
                app.update(AppMessage::EditPreviewCompleted(done));
            }
            Some(done) = clipboard_receiver.recv() => {
                app.update(AppMessage::ClipboardCopyCompleted(done));
                sync_snapshot = false;
            }
            Some((owner, id, result)) = host_clipboard_rx.recv() => {
                let snapshot = surface_requests
                    .snapshot
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone();
                app.host
                    .extension_surface
                    .host_result(&owner, id, result, &snapshot);
                sync_snapshot = false;
            }
            Some((epoch, draft, result)) = paste_receiver.recv() => {
                paste_pending = false;
                if epoch == app.session.epoch && draft == app.composer.input.text() && can_paste_to_composer(&app) {
                    match result {
                        Ok(Some(text)) => paste_into_composer(&mut app, &text),
                        Ok(None) => app.status = "Clipboard contains no image or text".to_string(),
                        Err(error) => app.status = format!("Paste failed: {error}"),
                    }
                }
            }
            Some(request) = surface_requests.recv() => {
                use extensions::Effect;
                let snapshot = surface_requests
                    .snapshot
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone();
                let mut any_visual_dirty = false;
                let mut any_snapshot_dirty = false;
                let mut any_transcript_dirty = false;
                let mut forward_continue = false;
                let mut next_request = Some(request);
                let mut drained = 0usize;
                while let Some(request) = next_request {
                    drained += 1;
                    let req_outcome = app
                        .host.extension_surface
                        .handle_request_tracked(request, &snapshot);
                    any_visual_dirty |= req_outcome.visual_dirty;
                    any_snapshot_dirty |= req_outcome.snapshot_dirty;
                    if let Some(effect) = req_outcome.effect {
                        any_transcript_dirty = true;
                        match effect {
                            Effect::ClearOwner { owner } => terminal.clear_owner(&owner)?,
                            Effect::HostOperation {
                                owner,
                                id,
                                operation: pi_plugin::UiHostOperation::Clipboard { text },
                            } => match clipboard.set_text_awaited(&text) {
                                Ok(Some(rx)) => {
                                    let tx = host_clipboard_tx.clone();
                                    tokio::spawn(async move {
                                        let result = match rx.await {
                                            Ok(Ok(())) => Ok(None),
                                            Ok(Err(error)) => Err(error),
                                            Err(_) => Err(
                                                "clipboard worker task terminated unexpectedly"
                                                    .to_string(),
                                            ),
                                        };
                                        let _ = tx.send((owner, id, result));
                                    });
                                }
                                Ok(None) => {
                                    app.host
                                        .extension_surface
                                        .host_result(&owner, id, Ok(None), &snapshot);
                                }
                                Err(error) => {
                                    app.host
                                        .extension_surface
                                        .host_result(&owner, id, Err(error), &snapshot);
                                }
                            },
                            Effect::HostOperation {
                                owner,
                                id,
                                operation,
                            } => {
                                let cwd = session_cwd(&session);
                                let result = extensions::host::execute(
                                    operation,
                                    terminal,
                                    &mut clipboard,
                                    &cwd,
                                    surface_requests.external_editor.as_deref(),
                                )
                                .await;
                                app.host.extension_surface
                                    .finish_host_operation(&owner, id, result, &snapshot);
                            }
                            Effect::Product { owner, command } => match command {
                                pi_plugin::UiProductCommand::AppAction { action } => {
                                    use pi_plugin::UiAppAction as A;
                                    match action {
                                        A::Clear => {
                                            app.host.extension_surface.forward(Event::Key(
                                                KeyEvent::new(
                                                    KeyCode::Char('c'),
                                                    KeyModifiers::CONTROL,
                                                ),
                                            ));
                                            forward_continue = true;
                                            break;
                                        }
                                        A::Interrupt => {
                                            app.host.extension_surface.forward(Event::Key(
                                                KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE),
                                            ));
                                            forward_continue = true;
                                            break;
                                        }
                                        A::Exit => {
                                            app.host.extension_surface.forward(Event::Key(
                                                KeyEvent::new(
                                                    KeyCode::Char('d'),
                                                    KeyModifiers::CONTROL,
                                                ),
                                            ));
                                            forward_continue = true;
                                            break;
                                        }
                                        A::Paste => {
                                            if can_paste_to_composer(&app) && !paste_pending {
                                                paste_pending = true;
                                                let sender = paste_sender.clone();
                                                let epoch = app.session.epoch;
                                                let draft = app.composer.input.text();
                                                tokio::spawn(async move {
                                                    let result =
                                                        clipboard::read_clipboard_paste().await;
                                                    let _ = sender.send((epoch, draft, result));
                                                });
                                            }
                                        }
                                        A::FollowUp => {
                                            submit_editor(
                                                &mut app,
                                                &session,
                                                project_trust.as_ref(),
                                                &effect_sender,
                                                &mut clipboard,
                                                EffectMode::FollowUp,
                                            );
                                        }
                                        A::Copy => {
                                            if app.viewport.screen_selection.is_some()
                                                && surface_dirty
                                                && let Ok((vh, sz)) = render_tui_frame(
                                                    terminal,
                                                    &app,
                                                    palette,
                                                    Some(&mut surface),
                                                    false,
                                                )
                                            {
                                                transcript_viewport_height = vh;
                                                cached_terminal_size = Some(sz);
                                                surface_dirty = false;
                                            }
                                            if let Some(text) = app
                                                .viewport.screen_selection
                                                .and_then(|selection| {
                                                    controller::selected_text_for_copy(
                                                        &app,
                                                        &surface,
                                                        selection,
                                                    )
                                                })
                                            {
                                                controller::write_copied_text(
                                                    &mut app,
                                                    &mut clipboard,
                                                    &text,
                                                );
                                            } else {
                                                handle_copy_command(&mut app, &mut clipboard);
                                            }
                                        }
                                        A::Dequeue => {
                                            execute_app_action(
                                                keybindings::AppAction::Dequeue,
                                                &mut app,
                                                &session,
                                                project_trust.as_ref(),
                                                &effect_sender,
                                                &mut clipboard,
                                            )
                                            .await;
                                        }
                                        A::Tree | A::Fork | A::Resume | A::ModelSelect => {
                                            let mapped = match action {
                                                A::Tree => keybindings::AppAction::SessionTree,
                                                A::Fork => keybindings::AppAction::SessionFork,
                                                A::Resume => keybindings::AppAction::SessionResume,
                                                _ => keybindings::AppAction::ModelSelect,
                                            };
                                            execute_app_action(
                                                mapped,
                                                &mut app,
                                                &session,
                                                project_trust.as_ref(),
                                                &effect_sender,
                                                &mut clipboard,
                                            )
                                            .await;
                                        }
                                        A::NewSession => {
                                            execute_app_action(
                                                keybindings::AppAction::SessionNew,
                                                &mut app,
                                                &session,
                                                project_trust.as_ref(),
                                                &effect_sender,
                                                &mut clipboard,
                                            )
                                            .await;
                                        }
                                        A::ModelCycleForward
                                        | A::ModelCycleBackward
                                        | A::ThinkingCycle
                                        | A::ThinkingToggle
                                        | A::ThinkingSave
                                        | A::ToolsExpand => {
                                            let mapped = match action {
                                                A::ModelCycleForward => {
                                                    keybindings::AppAction::ModelCycleForward
                                                }
                                                A::ModelCycleBackward => {
                                                    keybindings::AppAction::ModelCycleBackward
                                                }
                                                A::ThinkingCycle => {
                                                    keybindings::AppAction::ThinkingCycle
                                                }
                                                A::ThinkingToggle => {
                                                    keybindings::AppAction::ThinkingToggle
                                                }
                                                A::ThinkingSave => {
                                                    keybindings::AppAction::ThinkingSave
                                                }
                                                _ => keybindings::AppAction::ToolsExpand,
                                            };
                                            execute_app_action(
                                                mapped,
                                                &mut app,
                                                &session,
                                                project_trust.as_ref(),
                                                &effect_sender,
                                                &mut clipboard,
                                            )
                                            .await;
                                        }
                                    }
                                }
                                pi_plugin::UiProductCommand::EditorText { text, append } => {
                                    if !append {
                                        app.composer.input = ComposerInput::default();
                                    }
                                    app.composer.input.insert_str(text);
                                }
                                pi_plugin::UiProductCommand::ToolsExpanded { expanded } => {
                                    set_tools_expanded(&mut app, expanded);
                                }
                                pi_plugin::UiProductCommand::Title { title } => {
                                    extensions::host::set_title(&title)?;
                                }
                                pi_plugin::UiProductCommand::Theme { name } => {
                                    if name.trim().eq_ignore_ascii_case(theme::SYSTEM_THEME_NAME) {
                                        palette = detected_palette;
                                    } else if let Some(next) = extensions::host::theme(&name) {
                                        palette = next;
                                    }
                                    app.set_theme_by_name(
                                        &name,
                                        detected_palette.terminal_appearance,
                                    );
                                }
                                pi_plugin::UiProductCommand::Progress { active } => {
                                    terminal.set_progress(&owner, active)?;
                                }
                                pi_plugin::UiProductCommand::ProgramStatus {
                                    state,
                                    text,
                                    progress,
                                } => terminal.set_program_status(&owner, state, text, progress)?,
                                pi_plugin::UiProductCommand::Submit { text } => {
                                    app.composer.input = ComposerInput::default();
                                    app.composer.input.insert_str(text);
                                    submit_editor(
                                        &mut app,
                                        &session,
                                        project_trust.as_ref(),
                                        &effect_sender,
                                        &mut clipboard,
                                        EffectMode::Submit,
                                    );
                                }
                            },
                        }
                    }
                    if app.quit || drained >= 64 {
                        break;
                    }
                    next_request = surface_requests.try_recv();
                }
                if forward_continue {
                    continue;
                }
                mark_redraw = any_visual_dirty;
                sync_snapshot = any_snapshot_dirty;
                transcript_dirty = any_transcript_dirty;
                if !mark_redraw
                    && !sync_snapshot
                    && !app.quit
                    && app.viewport.fullscreen == terminal.fullscreen
                    && app.host.pending_host_op.is_none()
                    && app.modal.pending_auth.is_none()
                    && app.transcript.pending_edit_preview_jobs.is_empty()
                {
                    if app.host.extension_surface.take_mouse_selection_reset() {
                        app.viewport.screen_selection = None;
                        redraw_pending = true;
                    }
                    continue;
                }
            }
            Some(request) = trust_requests.recv() => {
                app.update(AppMessage::TrustRequested(request));
            }
            Some(login_event) = login_receiver.recv() => {
                let finished = app
                    .modal.login_dialog
                    .as_mut()
                    .and_then(|dialog| dialog.apply_event(login_event));
                if let Some(result) = finished {
                    app.modal.login_dialog = None;
                    if app.active_bottom_view() == Some(bottom_pane::BottomPaneView::LoginDialog) {
                        app.pop_bottom_view();
                    }
                    match result {
                        Ok(status) => match session.reload().await {
                            Ok(()) => {
                                let status = match app.refresh_auth_choices(&agent_dir) {
                                    Ok(()) => status,
                                    Err(error) => format!(
                                        "Credential changed, but catalog refresh failed: {error}"
                                    ),
                                };
                                generation_status_override = Some(status.clone());
                                app.status = status;
                            }
                            Err(error) => {
                                app.status = format!(
                                    "Credential changed, but session reload failed: {error}"
                                );
                            }
                        },
                        Err(error) => app.status = format!("Authentication error: {error}"),
                    }
                }
            }
            _ = tokio::time::sleep_until(mouse_deadline.unwrap_or_else(Instant::now).into()), if mouse_deadline.is_some() => {
                app.host.extension_surface.expire_mouse();
            }
            _ = tokio::time::sleep_until(ui_timer_deadline.unwrap_or_else(Instant::now).into()), if ui_timer_deadline.is_some() => {
                if !app.expire_ui_timers(Instant::now()) {
                    continue;
                }
            }
            _ = auto_scroll_tick.tick(), if app.viewport.selection_auto_scroll.is_some() => {
                if surface_dirty
                    && let Ok((vh, sz)) = render_tui_frame(
                        terminal,
                        &app,
                        palette,
                        Some(&mut surface),
                        false,
                    )
                {
                        transcript_viewport_height = vh;
                        cached_terminal_size = Some(sz);
                        surface_dirty = false;
                }
                if !step_selection_auto_scroll(&mut app, &surface) {
                    continue;
                }
                sync_snapshot = false;
            }
            _ = animation_tick.tick(), if app.has_active_animation() => {
                app.update(AppMessage::AnimationTick);
                sync_snapshot = false;
            }
            _ = theme_watch_tick.tick(), if app.host.theme_file_stamp.is_some() => {
                if !app.poll_theme_file_reload() {
                    continue;
                }
                sync_snapshot = false;
            }
        }
        sync_post_event_state(
            &mut PostEventContext {
                app: &mut app,
                terminal,
                events: &mut events,
                session: &session,
                clipboard: &mut clipboard,
                external_editor: surface_requests.external_editor.as_deref(),
                surface_snapshot: &surface_requests.snapshot,
                agent_dir: &agent_dir,
                login_sender: &login_sender,
                generation_status_override: &mut generation_status_override,
                preview_sender: &preview_sender,
                cached_terminal_size: &mut cached_terminal_size,
                program_status: &mut program_status,
                program_resume: &mut program_resume,
            },
            sync_snapshot,
            transcript_dirty,
        )
        .await?;
        if mark_redraw {
            redraw_pending = true;
        }
    }
    if let Some(reporter) = program_resume.as_mut()
        && let Some(sequence) = reporter.clear()
    {
        let _ = terminal.write_program_resume_sequence(&sequence);
    }
    session.abort();
    session.abort_shell();
    let exit_output = if terminal.fullscreen
        && app.host.ui_settings.fullscreen_exit_output
            == pi_settings::FullscreenExitOutputSetting::Transcript
    {
        let width = terminal
            .terminal_mut()
            .size()
            .map(|size| size.width)
            .unwrap_or(80);
        let serialized = view::serialize_transcript_for_exit(&app, width, palette);
        (!serialized.trim().is_empty()).then_some(serialized)
    } else {
        None
    };
    Ok(exit_output)
}

pub fn spawn_pending_edit_previews(
    app: &mut App,
    sender: &tokio::sync::mpsc::UnboundedSender<EditPreviewDone>,
) {
    let provider = app.transcript.tool_preview_provider.clone();
    for job in app.transcript.pending_edit_preview_jobs.drain(..) {
        let tx = sender.clone();
        let provider = provider.clone();
        tokio::task::spawn_blocking(move || {
            let preview =
                compute_tool_edit_preview(provider.as_deref(), &job.tool_name, &job.cwd, &job.args);
            let _ = tx.send(EditPreviewDone {
                epoch: job.epoch,
                tool_call_id: job.tool_call_id,
                args_key: job.args_key,
                preview,
            });
        });
    }
}

#[derive(Default)]
struct InputBatchOutcome {
    redraw: bool,
    sync_snapshot: bool,
    transcript_dirty: bool,
    update_pointer: bool,
    force_clear: bool,
}

type PasteResultPayload = (u64, String, Result<Option<String>, String>);

struct InputLoopCtx<'a> {
    app: &'a mut App,
    terminal: &'a mut TerminalSession,
    events: &'a mut EventStream,
    session: &'a Session,
    project_trust: &'a dyn TrustPort,
    effect_sender: &'a tokio::sync::mpsc::UnboundedSender<slash_commands::EffectDone>,
    paste_sender: &'a tokio::sync::mpsc::UnboundedSender<PasteResultPayload>,
    paste_pending: &'a mut bool,
    clipboard: &'a mut ClipboardWorker,
    surface: &'a mut ScreenTextSurface,
    surface_dirty: &'a mut bool,
    transcript_viewport_height: &'a mut u16,
    surface_snapshot: &'a std::sync::RwLock<pi_plugin::UiSurfaceSnapshot>,
    palette: &'a mut UiPalette,
    detected_palette: &'a mut UiPalette,
    live_palette_slots: &'a mut [Option<RgbColor>; 16],
    cached_terminal_size: &'a mut Option<ratatui::layout::Size>,
}

async fn drain_tui_effects_and_commands(
    app: &mut App,
    session: &Session,
    project_trust: &dyn TrustPort,
    effect_sender: &tokio::sync::mpsc::UnboundedSender<slash_commands::EffectDone>,
    clipboard: &mut impl ClipboardWriter,
) -> bool {
    let mut ran = false;
    let mut needs_reload = false;
    for _ in 0..8 {
        let queued = std::mem::take(&mut app.host.pending_tui_effects);
        let commands = std::mem::take(&mut app.host.pending_tui_commands);
        if queued.is_empty() && commands.is_empty() {
            break;
        }
        ran = true;
        for effect in queued {
            if ratatui_host::execute_tui_effect(effect, app, Some(clipboard), Some(session)).await {
                needs_reload = true;
            }
        }
        for cmd in commands {
            controller::run_tui_command(cmd, app, session, project_trust, effect_sender, clipboard);
        }
    }
    if needs_reload {
        ratatui_host::spawn_tui_reload(app, session, effect_sender);
    }
    ran
}

fn ensure_surface_ready(ctx: &mut InputLoopCtx<'_>) {
    if !*ctx.surface_dirty {
        return;
    }
    if let Ok((vh, sz)) = render_tui_frame(
        ctx.terminal,
        ctx.app,
        *ctx.palette,
        Some(ctx.surface),
        false,
    ) {
        *ctx.transcript_viewport_height = vh;
        *ctx.cached_terminal_size = Some(sz);
        *ctx.surface_dirty = false;
    }
}

async fn dispatch_native_mouse(
    mouse: crossterm::event::MouseEvent,
    ctx: &mut InputLoopCtx<'_>,
    outcome: &mut InputBatchOutcome,
) {
    use crossterm::event::{MouseButton, MouseEventKind};

    if *ctx.surface_dirty
        && matches!(
            mouse.kind,
            MouseEventKind::Down(MouseButton::Left)
                | MouseEventKind::Drag(MouseButton::Left)
                | MouseEventKind::Up(MouseButton::Left)
        )
    {
        ensure_surface_ready(ctx);
    }

    let dirty = handle_mouse_event(mouse, ctx.app, ctx.surface, ctx.clipboard);
    let had_effects = drain_tui_effects_and_commands(
        ctx.app,
        ctx.session,
        ctx.project_trust,
        ctx.effect_sender,
        ctx.clipboard,
    )
    .await;
    outcome.redraw |= dirty || had_effects;
    outcome.update_pointer = true;
    if had_effects || matches!(mouse.kind, MouseEventKind::Down(_) | MouseEventKind::Up(_)) {
        outcome.sync_snapshot = true;
        outcome.transcript_dirty = true;
    }
}

#[inline]
fn coalesceable_composer_char(key: KeyEvent, app: &App) -> Option<char> {
    let KeyCode::Char(ch) = key.code else {
        return None;
    };
    if ch.is_control()
        || !(key.modifiers - KeyModifiers::SHIFT).is_empty()
        || !can_paste_to_composer(app)
        || app.viewport.search.active
        || app.host.keybindings.has_unmodified_char_binding()
    {
        return None;
    }
    Some(ch)
}

fn flush_pending_chars(
    pending_chars: &mut String,
    ctx: &mut InputLoopCtx<'_>,
    outcome: &mut InputBatchOutcome,
) {
    if pending_chars.is_empty() {
        return;
    }
    ctx.app.viewport.screen_selection = None;
    ctx.app.composer.dismissed_completion = None;
    ctx.app.composer.input.insert_str(pending_chars.as_str());
    ctx.app.composer.history.reset_navigation();
    ctx.app.composer.command_palette.get_mut().reset();
    controller::ensure_resume_choices_if_needed(ctx.app);
    pending_chars.clear();
    outcome.redraw = true;
    outcome.sync_snapshot = true;
    outcome.update_pointer = true;
}

async fn process_terminal_input_batch(
    ctx: &mut InputLoopCtx<'_>,
    mut initial: Option<(Option<std::io::Result<input::InputPacket>>, bool)>,
) -> Result<InputBatchOutcome, String> {
    use crossterm::event::{MouseButton, MouseEventKind};

    let mut outcome = InputBatchOutcome::default();
    let mut cached_snapshot: Option<pi_plugin::UiSurfaceSnapshot> = None;
    let mut pending_mouse: Option<crossterm::event::MouseEvent> = None;
    let mut pending_chars = String::new();
    let mut peeked: Option<(Option<std::io::Result<input::InputPacket>>, bool)> = None;
    let mut step = 0usize;

    loop {
        if peeked.is_none() && step >= MAX_DRAINED_INPUT_PACKETS {
            break;
        }
        let current_step = step;
        step += 1;
        let (terminal_packet, forwarded) = if let Some(saved) = peeked.take() {
            saved
        } else if current_step == 0 {
            if let Some(first) = initial.take() {
                first
            } else if ctx.app.quit
                || ctx.app.viewport.fullscreen != ctx.terminal.fullscreen
                || ctx.app.host.pending_host_op.is_some()
                || ctx.app.modal.pending_auth.is_some()
                || !ctx.app.host.extension_surface.can_accept_input()
            {
                break;
            } else if let Some((event, forwarded)) = ctx.app.host.extension_surface.pop_input() {
                (
                    Some(Ok(input::InputPacket {
                        event: Some(event),
                        data: None,
                    })),
                    forwarded,
                )
            } else {
                match ctx.events.try_next() {
                    Ok(Some(packet)) => (Some(Ok(packet)), false),
                    Ok(None) => break,
                    Err(error) => (Some(Err(error)), false),
                }
            }
        } else if ctx.app.quit
            || ctx.app.viewport.fullscreen != ctx.terminal.fullscreen
            || ctx.app.host.pending_host_op.is_some()
            || ctx.app.modal.pending_auth.is_some()
            || !ctx.app.host.extension_surface.can_accept_input()
        {
            break;
        } else if let Some((event, forwarded)) = ctx.app.host.extension_surface.pop_input() {
            (
                Some(Ok(input::InputPacket {
                    event: Some(event),
                    data: None,
                })),
                forwarded,
            )
        } else {
            match ctx.events.try_next() {
                Ok(Some(packet)) => (Some(Ok(packet)), false),
                Ok(None) => break,
                Err(error) => (Some(Err(error)), false),
            }
        };

        let terminal_event = match terminal_packet {
            Some(Ok(mut packet)) => {
                // Pre-coalesce consecutive terminal MouseMoved packets BEFORE extension surface
                // interception so moving the pointer across Starline's editor/footer/bubble only
                // dispatches the latest position in a burst. Note: Unix `InputDecoder` attaches
                // raw escape bytes in `packet.data` for every event, so only exclude actual
                // OSC/DEC color reports rather than checking `packet.data.is_none()`.
                if !forwarded
                    && !terminal::is_color_or_scheme_report(packet.data.as_deref())
                    && matches!(
                        packet.event,
                        Some(Event::Mouse(mouse)) if mouse.kind == MouseEventKind::Moved
                    )
                {
                    for _ in 0..MAX_DRAINED_INPUT_PACKETS {
                        match ctx.events.try_next() {
                            Ok(Some(next))
                                if !terminal::is_color_or_scheme_report(next.data.as_deref())
                                    && matches!(
                                        next.event,
                                        Some(Event::Mouse(mouse))
                                            if mouse.kind == MouseEventKind::Moved
                                    ) =>
                            {
                                packet = next;
                            }
                            Ok(Some(next)) => {
                                peeked = Some((Some(Ok(next)), false));
                                break;
                            }
                            Ok(None) => break,
                            Err(error) => {
                                peeked = Some((Some(Err(error)), false));
                                break;
                            }
                        }
                    }
                }
                if let Some(raw) = packet.data.as_deref() {
                    if crate::platform::program_protocol::is_program_status_reply(raw) {
                        let _ = ctx.terminal.on_program_status_reply();
                        continue;
                    }
                    if let Some(next_appearance) = terminal::parse_color_scheme_report(raw) {
                        ctx.detected_palette.terminal_appearance = next_appearance;
                        if ctx.app.host.theme_override.is_none() {
                            *ctx.palette = *ctx.detected_palette;
                        }
                        ctx.app.on_terminal_colors_changed(
                            ctx.detected_palette.terminal_colors,
                            next_appearance,
                        );
                        outcome.redraw = true;
                        continue;
                    }
                    if let Some((target, rgb)) = terminal::parse_osc_color_response(raw) {
                        if let Some(rgb) = rgb {
                            let mut colors = ctx.detected_palette.terminal_colors;
                            match target {
                                terminal::OscColorTarget::Foreground => {
                                    colors.foreground = Some(rgb);
                                }
                                terminal::OscColorTarget::Background => {
                                    colors.background = Some(rgb);
                                }
                                terminal::OscColorTarget::Palette(idx) if usize::from(idx) < 16 => {
                                    ctx.live_palette_slots[usize::from(idx)] = Some(rgb);
                                    if ctx.live_palette_slots.iter().all(Option::is_some) {
                                        let mut full = [RgbColor::new(0, 0, 0); 16];
                                        for (i, slot) in ctx.live_palette_slots.iter().enumerate() {
                                            full[i] = slot.unwrap();
                                        }
                                        colors.palette = Some(full);
                                    }
                                }
                                _ => {}
                            }
                            *ctx.detected_palette = UiPalette::from_terminal_colors(colors);
                            if ctx.app.host.theme_override.is_none() {
                                *ctx.palette = *ctx.detected_palette;
                            }
                            ctx.app.on_terminal_colors_changed(
                                colors,
                                ctx.detected_palette.terminal_appearance,
                            );
                            outcome.redraw = true;
                        }
                        continue;
                    }
                }
                let mouse_skipped_by_extension = matches!(
                    packet.event,
                    Some(Event::Mouse(mouse))
                        if !ctx.app.host.extension_surface.wants_mouse_event(mouse)
                );
                if !forwarded
                    && !mouse_skipped_by_extension
                    && ctx.app.modal.trust_prompt.is_none()
                    && ctx.app.active_bottom_view().is_none()
                    && !ctx.app.has_active_plugin_popover()
                    && !ctx.app.viewport.search.active
                    && ctx.app.host.extension_surface.has_active_input_targets()
                {
                    flush_pending_chars(&mut pending_chars, ctx, &mut outcome);
                    if let Some(mouse) = pending_mouse.take() {
                        dispatch_native_mouse(mouse, ctx, &mut outcome).await;
                    }
                    let snapshot = cached_snapshot.get_or_insert_with(|| {
                        ctx.surface_snapshot
                            .read()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .clone()
                    });
                    let disposition = ctx.app.host.extension_surface.input_packet(
                        packet.event.clone(),
                        packet.data.as_deref(),
                        snapshot,
                    );
                    if disposition.consumed() {
                        if disposition.needs_redraw() {
                            outcome.redraw = true;
                            outcome.sync_snapshot = true;
                            outcome.transcript_dirty = true;
                            break;
                        }
                        // Async extension dispatch (`Dispatched` / `Deferred`): pixels have not
                        // changed yet. Avoid wasting a redraw (which would steal the 16ms frame
                        // budget before JS replies) and continue draining/coalescing queued input.
                        continue;
                    }
                }
                match packet.event {
                    Some(event) => Some(Ok(event)),
                    None => continue,
                }
            }
            Some(Err(error)) => Some(Err(error)),
            None => None,
        };

        match terminal_event {
            Some(Ok(Event::Mouse(mouse))) if ctx.terminal.fullscreen => {
                flush_pending_chars(&mut pending_chars, ctx, &mut outcome);
                let coalesceable_move = matches!(mouse.kind, MouseEventKind::Moved);
                let coalesceable_scrollbar_drag =
                    matches!(mouse.kind, MouseEventKind::Drag(MouseButton::Left))
                        && ctx
                            .app
                            .viewport
                            .scrollbar_interaction
                            .drag_grab_offset
                            .is_some();
                if coalesceable_move || coalesceable_scrollbar_drag {
                    if let Some(prev) = pending_mouse
                        && prev.kind != mouse.kind
                    {
                        dispatch_native_mouse(prev, ctx, &mut outcome).await;
                    }
                    pending_mouse = Some(mouse);
                    continue;
                }
                if let Some(prev) = pending_mouse.take() {
                    dispatch_native_mouse(prev, ctx, &mut outcome).await;
                }
                dispatch_native_mouse(mouse, ctx, &mut outcome).await;
            }
            Some(Ok(Event::Key(key))) if key.kind == KeyEventKind::Press => {
                if let Some(prev) = pending_mouse.take() {
                    dispatch_native_mouse(prev, ctx, &mut outcome).await;
                }
                if let Some(ch) = coalesceable_composer_char(key, ctx.app) {
                    pending_chars.push(ch);
                    continue;
                }
                flush_pending_chars(&mut pending_chars, ctx, &mut outcome);
                if ctx.terminal.fullscreen
                    && ctx.app.viewport.screen_selection.is_some()
                    && *ctx.surface_dirty
                {
                    ensure_surface_ready(ctx);
                }
                let copied_selection = ctx.terminal.fullscreen
                    && handle_copy_shortcut(key, ctx.app, ctx.surface, ctx.clipboard);
                let paste_shortcut = ctx
                    .app
                    .host
                    .keybindings
                    .matches(key, keybindings::AppAction::PasteImage);
                if !copied_selection && paste_shortcut && can_paste_to_composer(ctx.app) {
                    if !*ctx.paste_pending {
                        *ctx.paste_pending = true;
                        let sender = ctx.paste_sender.clone();
                        let epoch = ctx.app.session.epoch;
                        let draft = ctx.app.composer.input.text();
                        tokio::spawn(async move {
                            let result = clipboard::read_clipboard_paste().await;
                            let _ = sender.send((epoch, draft, result));
                        });
                    }
                } else if !copied_selection {
                    let is_pure_composer_edit = can_paste_to_composer(ctx.app)
                        && !ctx.app.viewport.search.active
                        && matches!(
                            key.code,
                            KeyCode::Backspace
                                | KeyCode::Delete
                                | KeyCode::Left
                                | KeyCode::Right
                                | KeyCode::Home
                                | KeyCode::End
                        )
                        && (key.modifiers - KeyModifiers::SHIFT - KeyModifiers::ALT).is_empty();
                    ctx.app.viewport.screen_selection = None;
                    let mut ui = KeyUi {
                        clipboard: ctx.clipboard,
                        transcript_viewport_height: *ctx.transcript_viewport_height,
                    };
                    handle_key(
                        key,
                        ctx.app,
                        ctx.session,
                        ctx.project_trust,
                        ctx.effect_sender,
                        &mut ui,
                    )
                    .await;
                    let _ = drain_tui_effects_and_commands(
                        ctx.app,
                        ctx.session,
                        ctx.project_trust,
                        ctx.effect_sender,
                        ctx.clipboard,
                    )
                    .await;
                    if !is_pure_composer_edit {
                        outcome.transcript_dirty = true;
                    }
                    outcome.update_pointer = true;
                }
                outcome.redraw = true;
                outcome.sync_snapshot = true;
            }
            Some(Ok(Event::Paste(text))) if ctx.app.modal.trust_prompt.is_none() => {
                flush_pending_chars(&mut pending_chars, ctx, &mut outcome);
                if let Some(prev) = pending_mouse.take() {
                    dispatch_native_mouse(prev, ctx, &mut outcome).await;
                }
                if handle_paste(ctx.app, &text) {
                    outcome.redraw = true;
                    outcome.sync_snapshot = true;
                }
            }
            Some(Ok(Event::Resize(width, height))) => {
                flush_pending_chars(&mut pending_chars, ctx, &mut outcome);
                if let Some(prev) = pending_mouse.take() {
                    dispatch_native_mouse(prev, ctx, &mut outcome).await;
                }
                *ctx.cached_terminal_size = Some(ratatui::layout::Size::new(width, height));
                ctx.app.viewport.screen_selection = None;
                outcome.redraw = true;
                outcome.sync_snapshot = true;
                outcome.transcript_dirty = true;
                outcome.force_clear = true;
            }
            Some(Ok(_)) => {}
            Some(Err(error)) => return Err(error.to_string()),
            None => {
                ctx.app.quit = true;
                break;
            }
        }
    }

    flush_pending_chars(&mut pending_chars, ctx, &mut outcome);
    if let Some(prev) = pending_mouse.take() {
        dispatch_native_mouse(prev, ctx, &mut outcome).await;
    }

    if outcome.update_pointer {
        let _ = ctx
            .terminal
            .set_pointer_shape(controller::effective_pointer_shape(ctx.app));
    }

    Ok(outcome)
}

struct PostEventContext<'a> {
    app: &'a mut App,
    terminal: &'a mut TerminalSession,
    events: &'a mut EventStream,
    session: &'a Session,
    clipboard: &'a mut ClipboardWorker,
    external_editor: Option<&'a str>,
    surface_snapshot: &'a std::sync::RwLock<pi_plugin::UiSurfaceSnapshot>,
    agent_dir: &'a Path,
    login_sender: &'a tokio::sync::mpsc::UnboundedSender<login_dialog::LoginUiEvent>,
    generation_status_override: &'a mut Option<String>,
    preview_sender: &'a tokio::sync::mpsc::UnboundedSender<EditPreviewDone>,
    cached_terminal_size: &'a mut Option<ratatui::layout::Size>,
    program_status: &'a mut crate::platform::program_protocol::ProgramStatusReporter,
    program_resume: &'a mut Option<crate::platform::program_protocol::ProgramResumeReporter>,
}

async fn sync_post_event_state(
    ctx: &mut PostEventContext<'_>,
    sync_snapshot: bool,
    transcript_dirty: bool,
) -> Result<(), String> {
    let PostEventContext {
        app,
        terminal,
        events,
        session,
        clipboard,
        external_editor,
        surface_snapshot,
        agent_dir,
        login_sender,
        generation_status_override,
        preview_sender,
        cached_terminal_size,
        program_status,
        program_resume,
    } = ctx;
    let app: &mut App = app;
    let terminal: &mut TerminalSession = terminal;
    let events: &mut EventStream = events;
    let session: &Session = session;
    let clipboard: &mut ClipboardWorker = clipboard;
    let external_editor: Option<&str> = *external_editor;
    let surface_snapshot: &std::sync::RwLock<pi_plugin::UiSurfaceSnapshot> = surface_snapshot;
    let agent_dir: &Path = agent_dir;
    let login_sender: &tokio::sync::mpsc::UnboundedSender<login_dialog::LoginUiEvent> =
        login_sender;
    let generation_status_override: &mut Option<String> = generation_status_override;
    let preview_sender: &tokio::sync::mpsc::UnboundedSender<EditPreviewDone> = preview_sender;
    let cached_terminal_size: &mut Option<ratatui::layout::Size> = cached_terminal_size;
    if app.viewport.fullscreen != terminal.fullscreen {
        terminal
            .set_fullscreen(app.viewport.fullscreen)
            .map_err(|error| error.to_string())?;
        app.viewport.screen_selection = None;
        *cached_terminal_size = None;
    }
    if app.host.extension_surface.take_mouse_selection_reset() {
        app.viewport.screen_selection = None;
    }
    if app.modal.trust_prompt.is_some() || app.active_bottom_view().is_some() {
        app.host.extension_surface.cancel_mouse();
        let _ = terminal.set_pointer_shape(terminal::PointerShape::Default);
    }
    if let Some(host_op) = app.host.pending_host_op.take() {
        events.pause();
        let cwd = session_cwd(session);
        let result =
            extensions::host::execute(host_op, terminal, clipboard, &cwd, external_editor).await;
        *events = EventStream::new();
        match result {
            Ok(Some(updated_text)) => {
                app.composer.input.set_text(updated_text);
                app.status = "Updated draft from external editor".to_string();
            }
            Ok(None) => {
                app.status = "Resumed".to_string();
            }
            Err(error) => {
                app.status = format!("Error: {error}");
            }
        }
        if let Some(reporter) = program_resume.as_mut() {
            let session_file = session.history().materialized_file_path();
            let command = crate::platform::program_protocol::build_program_resume_command(
                session_file.as_deref(),
                &cwd,
            );
            if let Some(sequence) = reporter.report_again(command) {
                let _ = terminal.write_program_resume_sequence(&sequence);
            }
        }
    }
    if let Some(request) = app.modal.pending_auth.take() {
        let auth_port = Arc::clone(&app.host.auth_port);
        match request.operation {
            AuthOperation::Logout => match auth_port.run_logout(agent_dir, &request.provider) {
                Ok(status) => match session.reload().await {
                    Ok(()) => {
                        let status = match app.refresh_auth_choices(agent_dir) {
                            Ok(()) => status,
                            Err(error) => {
                                format!("Credential changed, but catalog refresh failed: {error}")
                            }
                        };
                        *generation_status_override = Some(status.clone());
                        app.status = status;
                    }
                    Err(error) => {
                        app.status =
                            format!("Credential changed, but session reload failed: {error}");
                    }
                },
                Err(error) => app.status = format!("Authentication error: {error}"),
            },
            AuthOperation::Login => {
                if let Some(mut existing) = app.modal.login_dialog.take() {
                    existing.cancel();
                }
                let provider = request.provider.clone();
                let dir = agent_dir.to_path_buf();
                let tx = login_sender.clone();
                let handle = tokio::spawn(async move {
                    let prompter = login_dialog::TuiAuthPrompter::new(tx.clone());
                    let result = auth_port.run_login(&dir, &provider, &prompter).await;
                    let _ = tx.send(login_dialog::LoginUiEvent::Finished(result));
                });
                app.modal.login_dialog = Some(login_dialog::LoginDialogState::new(
                    request.provider,
                    Some(handle),
                ));
                app.push_bottom_view(bottom_pane::BottomPaneView::LoginDialog);
                app.status = "Authenticating…".to_string();
            }
        }
    }
    sync_program_status_blocked_and_name(app, terminal, program_status);
    if sync_snapshot {
        let size = match *cached_terminal_size {
            Some(size) => size,
            None => {
                let queried = terminal.terminal_mut().size().map_err(|e| e.to_string())?;
                *cached_terminal_size = Some(queried);
                queried
            }
        };
        let editor_text = app.composer.input.text_arc();
        let is_running = app.session.is_running || app.transcript.awaiting_assistant;
        let renders_transcript = app.host.extension_surface.renders_transcript();
        let areas = view::extension_surface_areas(Rect::new(0, 0, size.width, size.height), app);
        let regions = app.host.extension_surface.region_snapshots();
        let presentation_preferences = app.host.ui_settings.presentation_preferences();

        let mut shared = surface_snapshot
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let need_transcript_rebuild = renders_transcript
            && (transcript_dirty
                || shared.transcript_width != size.width
                || (shared.transcript.is_empty() && !app.transcript.items.is_empty()));
        let mut changed = false;
        if shared.columns != size.width {
            shared.columns = size.width;
            changed = true;
        }
        if shared.rows != size.height {
            shared.rows = size.height;
            changed = true;
        }
        if shared.editor_text.as_str() != editor_text.as_ref() {
            shared.editor_text.clear();
            shared.editor_text.push_str(&editor_text);
            changed = true;
        }
        if shared.tools_expanded != app.transcript.tools_expanded {
            shared.tools_expanded = app.transcript.tools_expanded;
            changed = true;
        }
        if shared.is_running != is_running {
            shared.is_running = is_running;
            changed = true;
        }
        if shared.transcript_width != size.width {
            shared.transcript_width = size.width;
            changed = true;
        }
        if !renders_transcript {
            if !shared.transcript.is_empty() {
                shared.transcript.clear();
                changed = true;
            }
        } else if need_transcript_rebuild {
            let next_transcript = extensions::transcript_snapshot(app);
            if shared.transcript != next_transcript {
                shared.transcript = next_transcript;
                changed = true;
            }
        }
        if shared.areas != areas {
            shared.areas = areas;
            changed = true;
        }
        if shared.regions != regions {
            shared.regions = regions;
            changed = true;
        }
        if shared.presentation_preferences != presentation_preferences {
            shared.presentation_preferences = presentation_preferences;
            changed = true;
        }
        if changed && app.host.extension_surface.has_active_input_targets() {
            app.host.extension_surface.refresh(&shared);
        }
    }
    spawn_pending_edit_previews(app, preview_sender);
    Ok(())
}

fn sync_program_status_blocked_and_name(
    app: &App,
    terminal: &mut TerminalSession,
    program_status: &mut crate::platform::program_protocol::ProgramStatusReporter,
) {
    use crate::platform::program_protocol::{BlockedKind, BlockedStatus};

    if let Some(status) = program_status.set_session_name(app.session.session_name.clone()) {
        let _ = terminal.set_auto_program_status(status);
    }

    let trust_blocked = app.modal.trust_prompt.as_ref().map(|prompt| {
        BlockedStatus::from_dialog(
            BlockedKind::Permission,
            &format!("Trust project {}", prompt.cwd.display()),
        )
    });
    if let Some(status) = program_status.set_blocked("trust-prompt", trust_blocked) {
        let _ = terminal.set_auto_program_status(status);
    }

    let login_blocked = app.modal.login_dialog.as_ref().map(|dialog| BlockedStatus {
        kind: BlockedKind::Auth,
        message: format!("Log in to {}", dialog.provider),
    });
    if let Some(status) = program_status.set_blocked("login", login_blocked) {
        let _ = terminal.set_auto_program_status(status);
    }

    let overlay_blocked = app.host.plugin_overlay.as_ref().map(|_| BlockedStatus {
        kind: BlockedKind::Question,
        message: "Waiting for input".to_owned(),
    });
    if let Some(status) = program_status.set_blocked("plugin-overlay", overlay_blocked) {
        let _ = terminal.set_auto_program_status(status);
    }
}

#[cfg(test)]
#[test]
fn tui_run_future_is_send() {
    fn assert_send<F: std::future::Future + Send>(_f: F) {}
    #[allow(dead_code)]
    fn check(
        session: Session,
        fullscreen: bool,
        initial_prompt: Option<SessionInput>,
        project_trust: Arc<dyn TrustPort>,
        interactive_requests: TuiRuntimeChannels,
        agent_dir: PathBuf,
        hooks: TuiHostHooks,
    ) {
        assert_send(run(
            session,
            fullscreen,
            initial_prompt,
            false,
            project_trust,
            interactive_requests,
            agent_dir,
            hooks,
        ));
    }
}
