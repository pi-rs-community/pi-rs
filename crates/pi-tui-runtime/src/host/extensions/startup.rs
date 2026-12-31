//! Temporary frontend while session-start hooks are still activating the session.

use crossterm::event::Event;
use pi_plugin::{UiCommand, UiProductCommand, UiSurfaceSnapshot};
use ratatui::layout::Rect;

use super::bridge::{SurfaceReceiver, SurfaceRequest};
use super::host;
use super::surface::ExtensionSurface;
use crate::TerminalSession;
use crate::clipboard::{ClipboardWorker, ClipboardWriter};
use crate::input::InputStream;

pub struct StartupUi {
    pub surface: ExtensionSurface,
    pub input: InputStream,
}

fn snapshot(receiver: &SurfaceReceiver) -> UiSurfaceSnapshot {
    receiver
        .snapshot
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
}

fn store_snapshot(receiver: &SurfaceReceiver, snapshot: UiSurfaceSnapshot) {
    *receiver
        .snapshot
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = snapshot;
}

type HostClipboardCompletion = (String, u64, Result<Option<String>, String>);

fn dispatch_host_clipboard(
    owner: String,
    id: u64,
    text: &str,
    clipboard: &mut impl ClipboardWriter,
    surface: &mut ExtensionSurface,
    snapshot: &UiSurfaceSnapshot,
    completion_tx: &tokio::sync::mpsc::UnboundedSender<HostClipboardCompletion>,
) {
    match clipboard.set_text_awaited(text) {
        Ok(Some(rx)) => {
            let tx = completion_tx.clone();
            tokio::spawn(async move {
                let result = match rx.await {
                    Ok(Ok(())) => Ok(None),
                    Ok(Err(error)) => Err(error),
                    Err(_) => Err("clipboard worker task terminated unexpectedly".to_string()),
                };
                let _ = tx.send((owner, id, result));
            });
        }
        Ok(None) => surface.host_result(&owner, id, Ok(None), snapshot),
        Err(error) => surface.host_result(&owner, id, Err(error), snapshot),
    }
}

fn is_headless_safe_startup_request(request: &SurfaceRequest) -> bool {
    match request {
        SurfaceRequest::Status { .. } => true,
        SurfaceRequest::Exchange(frame, _) => {
            frame.regions.is_empty()
                && frame.transcript.is_empty()
                && !frame.render_transcript
                && !frame.hide_working
        }
        SurfaceRequest::Command(
            _,
            UiCommand::Host(pi_plugin::UiHostRequest {
                operation: pi_plugin::UiHostOperation::Clipboard { .. },
                ..
            }),
        ) => true,
        _ => false,
    }
}

async fn apply_effect(
    effect: super::surface::Effect,
    receiver: &mut SurfaceReceiver,
    surface: &mut ExtensionSurface,
    terminal: &mut TerminalSession,
    clipboard: &mut impl ClipboardWriter,
    snapshot: &UiSurfaceSnapshot,
    host_clipboard_tx: &tokio::sync::mpsc::UnboundedSender<HostClipboardCompletion>,
) -> Result<(), String> {
    use super::surface::Effect;
    match effect {
        Effect::ClearOwner { owner } => terminal.clear_owner(&owner)?,
        Effect::HostOperation {
            owner,
            id,
            operation: pi_plugin::UiHostOperation::Clipboard { text },
        } => {
            dispatch_host_clipboard(
                owner,
                id,
                &text,
                clipboard,
                surface,
                snapshot,
                host_clipboard_tx,
            );
        }
        Effect::HostOperation {
            owner,
            id,
            operation,
        } => {
            let cwd = std::env::current_dir().map_err(|error| error.to_string())?;
            let result = host::execute(
                operation,
                terminal,
                clipboard,
                &cwd,
                receiver.external_editor.as_deref(),
            )
            .await;
            surface.finish_host_operation(&owner, id, result, snapshot);
        }
        Effect::Product { owner, command } => match command {
            UiProductCommand::EditorText { text, append } => {
                let mut shared = receiver
                    .snapshot
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if append {
                    shared.editor_text.push_str(&text);
                } else {
                    shared.editor_text = text;
                }
                surface.refresh(&shared);
            }
            UiProductCommand::ToolsExpanded { expanded } => {
                receiver
                    .snapshot
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .tools_expanded = expanded;
            }
            UiProductCommand::Title { title } => host::set_title(&title)?,
            command => {
                match &command {
                    UiProductCommand::Theme { name } => {
                        if let Some(palette) = host::theme(name) {
                            surface.set_palette(palette);
                        }
                    }
                    UiProductCommand::Progress { active } => {
                        terminal.set_progress(&owner, *active)?
                    }
                    UiProductCommand::ProgramStatus {
                        state,
                        text,
                        progress,
                    } => {
                        terminal.set_program_status(
                            &owner,
                            state.clone(),
                            text.clone(),
                            *progress,
                        )?;
                    }
                    _ => {}
                }
                // Re-enter owner admission when the active frontend takes over: an owner may
                // retire after issuing a startup command and before session activation.
                receiver.defer(SurfaceRequest::Command(owner, UiCommand::Product(command)));
            }
        },
    }
    Ok(())
}

fn handle_input(
    event: Option<Result<crate::input::InputPacket, std::io::Error>>,
    receiver: &SurfaceReceiver,
    surface: &mut ExtensionSurface,
) -> Result<(), String> {
    let Some(event) = event else {
        return Err("terminal closed during startup".into());
    };
    let packet = event.map_err(|error| error.to_string())?;
    let mut current = snapshot(receiver);
    if let Some(Event::Resize(columns, rows)) = packet.event {
        surface.cancel_mouse();
        current.columns = columns;
        current.rows = rows;
        store_snapshot(receiver, current.clone());
        surface.refresh(&current);
    } else {
        surface.input_packet(packet.event, packet.data.as_deref(), &current);
    }
    Ok(())
}

fn render(
    receiver: &SurfaceReceiver,
    surface: &mut ExtensionSurface,
    terminal: &mut TerminalSession,
) -> Result<(), String> {
    let size = terminal
        .terminal_mut()
        .size()
        .map_err(|error| error.to_string())?;
    let mut current = snapshot(receiver);
    let areas = surface.startup_areas(size.width, size.height);
    if current.areas != areas || current.columns != size.width || current.rows != size.height {
        current.areas = areas;
        current.columns = size.width;
        current.rows = size.height;
        store_snapshot(receiver, current.clone());
        surface.refresh(&current);
    }

    let show_hardware_cursor = crate::terminal::hardware_cursor_enabled();
    let mut ime_cursor = None;
    surface.begin_frame();
    let completed = terminal
        .terminal_mut()
        .draw(|frame| {
            for area in &current.areas {
                surface.draw_regions(
                    frame,
                    area.placement,
                    Rect::new(area.column, area.row, area.width, area.height),
                );
            }
            surface.draw_overlays(frame);
            ime_cursor = surface.ime_cursor_position();
            if show_hardware_cursor
                && let Some(pos) = ime_cursor
                && pos.x < frame.area().right()
                && pos.y < frame.area().bottom()
            {
                let cell = &mut frame.buffer_mut()[(pos.x, pos.y)];
                cell.set_style(
                    cell.style()
                        .remove_modifier(ratatui::style::Modifier::REVERSED),
                );
                frame.set_cursor_position(pos);
            }
            crate::view::guard_styled_wide_glyph_trailing_cells(frame.buffer_mut());
        })
        .map_err(|error| error.to_string())?;
    let paint = surface.prepare_frame(completed.buffer);
    receiver.publish_regions(surface);
    paint
        .emit(terminal.terminal_mut())
        .map_err(|error| error.to_string())?;
    crate::terminal::sync_ime_cursor(terminal.terminal_mut(), ime_cursor, show_hardware_cursor)
        .map_err(|error| error.to_string())
}

/// Session-start hooks can await UI before a Session exists. Keep the same
/// component channel live during activation, then hand its state to the full frontend.
pub async fn during_startup<T>(
    startup: impl std::future::Future<Output = Result<T, String>>,
    receiver: &mut SurfaceReceiver,
    fullscreen: bool,
) -> Result<T, String> {
    let (clipboard, _clipboard_rx) = ClipboardWorker::new();
    during_startup_with_clipboard(startup, receiver, fullscreen, clipboard).await
}

async fn during_startup_with_clipboard<T>(
    startup: impl std::future::Future<Output = Result<T, String>>,
    receiver: &mut SurfaceReceiver,
    fullscreen: bool,
    mut clipboard: impl ClipboardWriter,
) -> Result<T, String> {
    tokio::pin!(startup);
    let mut terminal: Option<TerminalSession> = None;
    let mut input = InputStream::new();
    let mut surface = ExtensionSurface::default();
    let (host_clipboard_tx, mut host_clipboard_rx) =
        tokio::sync::mpsc::unbounded_channel::<HostClipboardCompletion>();
    surface.set_palette(
        receiver
            .theme
            .as_deref()
            .and_then(host::theme)
            .unwrap_or_else(|| {
                crate::terminal::UiPalette::from_background(
                    crate::terminal::background_from_colorfgbg(),
                )
            }),
    );
    surface.set_images_enabled(receiver.show_images);

    let result = loop {
        let mouse_deadline = surface.mouse_deadline();
        tokio::select! {
            result = &mut startup => {
                while let Some(request) = receiver.try_recv() {
                    if terminal.is_none() && matches!(request, SurfaceRequest::Status { .. }) {
                        let current = snapshot(receiver);
                        let _ = surface.handle_request(request, &current);
                    }
                }
                break result;
            }
            Some((owner, id, completion)) = host_clipboard_rx.recv() => {
                let current = snapshot(receiver);
                surface.host_result(&owner, id, completion, &current);
            }
            request = receiver.recv_live() => {
                let Some(request) = request else {
                    break Err("extension UI closed during startup".into());
                };
                if terminal.is_none() && is_headless_safe_startup_request(&request) {
                    let current = snapshot(receiver);
                    if let Some(super::surface::Effect::HostOperation {
                        owner,
                        id,
                        operation: pi_plugin::UiHostOperation::Clipboard { text },
                    }) = surface.handle_request(request, &current)
                    {
                        dispatch_host_clipboard(
                            owner,
                            id,
                            &text,
                            &mut clipboard,
                            &mut surface,
                            &current,
                            &host_clipboard_tx,
                        );
                    }
                    continue;
                }
                if terminal.is_none() {
                    terminal = Some(TerminalSession::new(fullscreen).map_err(|error| error.to_string())?);
                }
                let frontend = terminal.as_mut().expect("startup terminal initialized above");
                let size = frontend.terminal_mut().size().map_err(|error| error.to_string())?;
                let current = UiSurfaceSnapshot {
                    columns: size.width,
                    rows: size.height,
                    ..snapshot(receiver)
                };
                store_snapshot(receiver, current.clone());
                if let Some(effect) = surface.handle_request(request, &current) {
                    apply_effect(
                        effect,
                        receiver,
                        &mut surface,
                        frontend,
                        &mut clipboard,
                        &current,
                        &host_clipboard_tx,
                    )
                    .await?;
                }
            }
            event = async {
                if let Some((event, forwarded)) = surface.pop_input() {
                    (Some(Ok(crate::input::InputPacket { event: Some(event), data: None })), forwarded)
                } else { (input.next().await, false) }
            }, if terminal.is_some() && surface.can_accept_input() => {
                // There is no app-level selection/scroll fallback during startup.
                if !event.1 { handle_input(event.0, receiver, &mut surface)?; }
            }
            _ = tokio::time::sleep_until(mouse_deadline.unwrap_or_else(std::time::Instant::now).into()), if mouse_deadline.is_some() => {
                surface.expire_mouse();
            }
        }
        if let Some(frontend) = terminal.as_mut() {
            render(receiver, &mut surface, frontend)?;
        }
    };

    if result.is_ok() {
        receiver.startup = Some(StartupUi { surface, input });
    } else {
        surface.close();
    }
    if let Some(terminal) = terminal {
        terminal.finish().map_err(|error| error.to_string())?;
    }
    result
}

#[cfg(test)]
mod tests {
    use pi_plugin::UiNotification;
    use pi_session::PluginUiBridge as _;

    use super::super::bridge::PluginUiService;
    use super::during_startup;

    #[tokio::test]
    async fn passive_status_during_startup_updates_surface_without_opening_terminal() {
        let (service, mut receiver) = PluginUiService::channel();
        let outcome = during_startup(
            async move {
                service.notification(UiNotification::Status {
                    key: "quota".into(),
                    text: Some("ok".into()),
                })?;
                // Yield once so `during_startup`'s `select!` polls `receiver.recv_live()` before completion.
                tokio::task::yield_now().await;
                Ok::<_, String>("started")
            },
            &mut receiver,
            true,
        )
        .await;

        assert_eq!(outcome.as_deref(), Ok("started"));
        let startup_ui = receiver.startup.expect("startup surface preserved");
        assert_eq!(
            startup_ui.surface.extension_statuses(),
            vec![("quota".to_string(), "ok".to_string())]
        );
    }

    #[tokio::test]
    async fn clipboard_host_operation_during_startup_completes_without_opening_terminal() {
        use pi_plugin::{
            UiCommand, UiHostOperation, UiHostRequest, UiSurfaceEvent, UiSurfaceFrame,
        };
        use std::sync::{Arc, Mutex};

        struct MockStartupClipboard {
            copied: Arc<Mutex<Vec<String>>>,
        }
        impl crate::clipboard::ClipboardWriter for MockStartupClipboard {
            fn set_text(&mut self, text: &str) -> Result<(), String> {
                if text == "FAIL_ME" {
                    return Err("mock clipboard backend offline".to_string());
                }
                self.copied.lock().unwrap().push(text.to_string());
                Ok(())
            }
        }

        let copied = Arc::new(Mutex::new(Vec::new()));
        let (worker, _rx) =
            crate::clipboard::ClipboardWorker::with_writer(Box::new(MockStartupClipboard {
                copied: Arc::clone(&copied),
            }));

        let (service, mut receiver) = PluginUiService::channel();
        let outcome = super::during_startup_with_clipboard(
            async move {
                let frame = UiSurfaceFrame {
                    owner: "clip-ext".into(),
                    revision: 1,
                    ..UiSurfaceFrame::default()
                };
                let exchange = tokio::spawn({
                    let service = service.clone();
                    async move { service.surface_exchange(frame).await }
                });
                tokio::task::yield_now().await;
                service.ui_command(
                    "clip-ext".into(),
                    UiCommand::Host(UiHostRequest {
                        id: 9,
                        operation: UiHostOperation::Clipboard {
                            text: "startup-copy".into(),
                        },
                    }),
                )?;
                let first = tokio::time::timeout(std::time::Duration::from_secs(2), exchange)
                    .await
                    .map_err(|_| "timed out waiting for first HostResult".to_string())?
                    .map_err(|err| err.to_string())??;
                match first {
                    UiSurfaceEvent::HostResult {
                        id: 9,
                        result: None,
                        error: None,
                        ..
                    } => {}
                    other => return Err(format!("expected ok HostResult(id=9), got {other:?}")),
                }

                // Re-arm exchange and verify backend error is propagated to JS instead of swallowed.
                let frame2 = UiSurfaceFrame {
                    owner: "clip-ext".into(),
                    revision: 2,
                    ..UiSurfaceFrame::default()
                };
                let exchange2 = tokio::spawn({
                    let service = service.clone();
                    async move { service.surface_exchange(frame2).await }
                });
                tokio::task::yield_now().await;
                service.ui_command(
                    "clip-ext".into(),
                    UiCommand::Host(UiHostRequest {
                        id: 10,
                        operation: UiHostOperation::Clipboard {
                            text: "FAIL_ME".into(),
                        },
                    }),
                )?;
                let second = tokio::time::timeout(std::time::Duration::from_secs(2), exchange2)
                    .await
                    .map_err(|_| "timed out waiting for error HostResult".to_string())?
                    .map_err(|err| err.to_string())??;
                match second {
                    UiSurfaceEvent::HostResult {
                        id: 10,
                        result: None,
                        error: Some(err),
                        ..
                    } if err == "mock clipboard backend offline" => {
                        Ok::<_, String>("host-result-ok")
                    }
                    other => Err(format!("expected error HostResult(id=10), got {other:?}")),
                }
            },
            &mut receiver,
            true,
            worker,
        )
        .await;

        assert_eq!(outcome.as_deref(), Ok("host-result-ok"));
        assert_eq!(*copied.lock().unwrap(), vec!["startup-copy"]);
    }
}
