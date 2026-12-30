//! Keybinding action execution, clipboard copy/paste, and plugin overlay lifecycle dispatch.

use crate::ports::TrustPort;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use pi_session::Session;

use super::keys::{reindex_transcript_search, scroll_transcript_to_row};
use crate::bottom_pane::activate_bottom_view_for_command;
use crate::clipboard::{ClipboardCopyFeedback, ClipboardWriter};
use crate::commands::{EffectDone, EffectMode, completion_panel_visible, submit_editor};
use crate::keybindings::{self};
use crate::state::App;
use crate::text_selection::{ScreenSelection, ScreenTextSurface};
use crate::transcript::TranscriptItem;
use pi_core::ModelSpec;

pub fn can_paste_to_composer(app: &App) -> bool {
    app.modal.trust_prompt.is_none()
        && app.active_bottom_view().is_none()
        && !app.has_active_plugin_popover()
        && !app.viewport.search.active
        && app.modal.pending_auth.is_none()
}

/// Routes terminal bracketed-paste text according to unified focus precedence so pastes never
/// leak into the hidden composer while a modal, search overlay, or popover is active.
pub fn handle_paste(app: &mut App, text: &str) -> bool {
    if app.modal.trust_prompt.is_some() {
        return false;
    }
    if app.active_bottom_view().is_some() {
        return crate::bottom_pane::paste_into_bottom_pane_view(app, text);
    }
    if app.has_active_plugin_popover() {
        return dispatch_plugin_overlay_paste(app, text, PluginOverlaySlot::Popover);
    }
    if app.viewport.search.active {
        let single_line: String = text
            .chars()
            .map(|ch| if matches!(ch, '\r' | '\n') { ' ' } else { ch })
            .collect();
        if !single_line.is_empty() {
            app.viewport.search.query.push_str(&single_line);
            app.viewport.search.active_index = 0;
            reindex_transcript_search(app);
            if let Some(row) = app.viewport.search.active_row() {
                scroll_transcript_to_row(app, row);
            }
            return true;
        }
        return false;
    }
    paste_into_composer(app, text);
    true
}

pub fn paste_into_composer(app: &mut App, text: &str) {
    app.viewport.screen_selection = None;
    app.composer
        .input
        .paste_text(text, app.host.ui_settings.paste_collapse_lines);
    app.composer.history.reset_navigation();
    app.composer.command_palette.get_mut().reset();
    ensure_resume_choices_if_needed(app);
}

pub fn ensure_resume_choices_if_needed(app: &mut App) {
    if app.composer.input.starts_with_trimmed("/resume ") {
        app.ensure_session_choices();
    }
}

pub fn set_tools_expanded(app: &mut App, expanded: bool) {
    app.transcript.tools_expanded = expanded;
    app.transcript.item_expanded_overrides.clear();
    app.transcript.tool_scroll_offsets.clear();
    app.transcript.overrides_revision = app.transcript.overrides_revision.wrapping_add(1);
    if app.host.tui_registry.has_tui_event_listeners() {
        let effects = app.host.tui_registry.dispatch_tui_event(
            pi_tui_sdk::TuiLifecycleEvent::Reset(pi_tui_sdk::TuiResetReason::ToolsExpandToggled(
                expanded,
            )),
            chrono::Utc::now().timestamp_millis(),
        );
        app.host.pending_tui_effects.extend(effects);
    }
    app.host.transcript_ui_revision = app.host.transcript_ui_revision.wrapping_add(1);
}

pub fn toggle_tools_expanded(app: &mut App) {
    set_tools_expanded(app, !app.transcript.tools_expanded);
    app.status = format!(
        "Tool output: {}",
        if app.transcript.tools_expanded {
            "expanded"
        } else {
            "collapsed"
        }
    );
}

pub fn handle_tool_output_key(key: KeyEvent, app: &mut App) -> bool {
    if !app
        .host
        .keybindings
        .matches(key, keybindings::AppAction::ToolsExpand)
    {
        return false;
    }
    toggle_tools_expanded(app);
    true
}

#[allow(clippy::too_many_arguments)]
pub async fn execute_app_action(
    action: keybindings::AppAction,
    app: &mut App,
    session: &Session,
    project_trust: &dyn TrustPort,
    sender: &tokio::sync::mpsc::UnboundedSender<EffectDone>,
    clipboard: &mut impl ClipboardWriter,
) -> bool {
    use keybindings::AppAction as A;
    match action {
        A::ToolsExpand => {
            toggle_tools_expanded(app);
            true
        }
        A::ThinkingToggle => {
            app.transcript.hide_thinking_block = !app.transcript.hide_thinking_block;
            app.host.ui_settings.hide_thinking_block = app.transcript.hide_thinking_block;
            app.transcript.overrides_revision = app.transcript.overrides_revision.wrapping_add(1);
            if app.persist_ui_setting(pi_settings::UiSettingUpdate::HideThinkingBlock(
                app.transcript.hide_thinking_block,
            )) {
                app.status = format!(
                    "Thinking blocks: {}",
                    if app.transcript.hide_thinking_block {
                        "hidden"
                    } else {
                        "visible"
                    }
                );
            }
            true
        }
        A::ThinkingCycle => {
            let choices = app.thinking_choices();
            if choices.len() <= 1 {
                app.status = "Model does not support thinking levels".to_string();
                return true;
            }
            let current = choices
                .iter()
                .position(|c| c.level.as_str() == app.session.thinking)
                .unwrap_or(0);
            let next = choices[(current + 1) % choices.len()].level;
            if let Err(err) = session.config().set_thinking_level(next).await {
                app.status = format!("Error: {err}");
            } else {
                app.session.thinking = next.as_str().to_string();
                app.status = format!("Thinking: {}", next.as_str());
            }
            true
        }
        A::ThinkingSave => {
            if let Ok(level) = serde_json::from_value::<pi_settings::ThinkingLevelSetting>(
                serde_json::Value::String(app.session.thinking.clone()),
            ) {
                let model_key = format!("{}/{}", app.session.provider, app.session.model);
                if app.persist_ui_setting(pi_settings::UiSettingUpdate::ModelThinkingLevel {
                    model_key: model_key.clone(),
                    level: Some(level),
                }) {
                    app.status = format!(
                        "Saved thinking level '{}' for {model_key}",
                        app.session.thinking
                    );
                }
            }
            true
        }
        A::ModelCycleForward => {
            cycle_scoped_model(app, session, 1).await;
            true
        }
        A::ModelCycleBackward => {
            cycle_scoped_model(app, session, -1).await;
            true
        }
        A::ModelSelect => {
            let draft = app.composer.input.clone();
            activate_bottom_view_for_command(app, "/model");
            app.composer.input = draft;
            true
        }
        A::ExternalEditor => {
            app.host.pending_host_op = Some(pi_plugin::UiHostOperation::ExternalEditor {
                text: app.composer.input.expand_text(),
                command: None,
            });
            true
        }
        A::Suspend => {
            app.host.pending_host_op = Some(pi_plugin::UiHostOperation::Suspend);
            true
        }
        A::PauseRun => {
            if app.session.is_running
                && session.suspend(pi_core::SuspendReason::user_paused("Paused by user"))
            {
                app.session.is_suspending = true;
                app.status = "Pausing after current step...".to_string();
            } else if app.session.is_suspending || session.is_suspending() {
                app.status = "Pause already requested; waiting for safepoint...".to_string();
            } else if app.session.suspended.is_some() || session.suspended_reason().is_some() {
                app.status = "Session is already paused (/continue to resume)".to_string();
            } else {
                app.status = "No active run to pause".to_string();
            }
            true
        }
        A::BackgroundTask => {
            if app.session.is_running && session.detach_active_tools() {
                app.status = "Moving active task to background...".to_string();
            } else {
                app.status = "No backgroundable task running".to_string();
            }
            true
        }
        A::CopyMessage => {
            handle_copy_command(app, clipboard);
            true
        }
        A::Dequeue => {
            if let Ok(queue) = session.queue().clear().await {
                let restored = queue
                    .steering
                    .into_iter()
                    .chain(queue.follow_up)
                    .collect::<Vec<_>>()
                    .join("\n\n");
                if !restored.is_empty() {
                    let combined = [restored, app.composer.input.take_expanded_text()]
                        .into_iter()
                        .filter(|t| !t.is_empty())
                        .collect::<Vec<_>>()
                        .join("\n\n");
                    app.composer.input.set_text(combined);
                    app.status = "Restored queued messages".to_string();
                } else {
                    app.status = "No queued messages".to_string();
                }
            }
            true
        }
        A::SessionTree => {
            let draft = app.composer.input.clone();
            activate_bottom_view_for_command(app, "/tree");
            app.composer.input = draft;
            true
        }
        A::SessionFork => {
            let draft = app.composer.input.clone();
            activate_bottom_view_for_command(app, "/fork");
            app.composer.input = draft;
            true
        }
        A::SessionResume => {
            let draft = app.composer.input.clone();
            activate_bottom_view_for_command(app, "/resume");
            app.composer.input = draft;
            true
        }
        A::SessionNew => {
            let draft = app.composer.input.clone();
            app.composer.input.set_text("/new");
            submit_editor(
                app,
                session,
                project_trust,
                sender,
                clipboard,
                EffectMode::Submit,
            );
            app.composer.input = draft;
            true
        }
        A::Interrupt
        | A::Clear
        | A::Exit
        | A::FollowUp
        | A::PasteImage
        | A::EditorDeleteToLineEnd
        | A::AltScreenSearch
        | A::AltScreenSearchNext
        | A::AltScreenSearchPrevious
        | A::AltScreenSearchClose
        | A::AltScreenPreviousPrompt
        | A::AltScreenNextPrompt
        | A::AltScreenBottom
        | A::ModelsSave
        | A::ModelsEnableAll
        | A::ModelsClearAll
        | A::ModelsToggleProvider
        | A::ModelsReorderUp
        | A::ModelsReorderDown
        | A::SessionToggleNamedFilter
        | A::SessionTogglePath
        | A::SessionToggleSort
        | A::SessionRename
        | A::SessionDelete => false,
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn handle_app_action_key(
    key: KeyEvent,
    app: &mut App,
    session: &Session,
    project_trust: &dyn TrustPort,
    sender: &tokio::sync::mpsc::UnboundedSender<EffectDone>,
    clipboard: &mut impl ClipboardWriter,
) -> bool {
    if matches!(key.code, KeyCode::Char(_))
        && (key.modifiers - KeyModifiers::SHIFT).is_empty()
        && !app.host.keybindings.has_unmodified_char_binding()
    {
        return false;
    }
    use keybindings::AppAction as A;
    let candidates = [
        A::ThinkingToggle,
        A::ThinkingCycle,
        A::ThinkingSave,
        A::ModelCycleForward,
        A::ModelCycleBackward,
        A::ModelSelect,
        A::ExternalEditor,
        A::Suspend,
        A::BackgroundTask,
        A::CopyMessage,
        A::Dequeue,
        A::SessionTree,
        A::SessionFork,
        A::SessionResume,
        A::SessionNew,
    ];
    for action in candidates {
        if action == A::ThinkingCycle && completion_panel_visible(app) {
            continue;
        }
        if app.host.keybindings.matches(key, action) {
            return execute_app_action(action, app, session, project_trust, sender, clipboard)
                .await;
        }
    }
    false
}

async fn cycle_scoped_model(app: &mut App, session: &Session, delta: isize) {
    let candidates: Vec<&ModelSpec> = if let Some(enabled) =
        app.host.ui_settings.enabled_models.as_ref()
        && !enabled.is_empty()
    {
        app.session
            .model_specs
            .iter()
            .filter(|m| {
                let full = format!("{}/{}", m.provider, m.id);
                enabled.iter().any(|p| p == &full || p == m.id.as_str())
            })
            .collect()
    } else {
        app.session.model_specs.iter().collect()
    };
    if candidates.is_empty() {
        app.status = "No models available to cycle".to_string();
        return;
    }
    let current = candidates
        .iter()
        .position(|m| {
            m.provider.as_str() == app.session.provider && m.id.as_str() == app.session.model
        })
        .unwrap_or(0);
    let len = candidates.len() as isize;
    let next_idx = ((current as isize + delta).rem_euclid(len)) as usize;
    let next = candidates[next_idx];
    if let Err(err) = session
        .config()
        .set_model(next.provider.clone(), next.id.clone())
        .await
    {
        app.status = format!("Error: {err}");
    } else {
        app.session.provider = next.provider.to_string();
        app.session.model = next.id.to_string();
        app.status = format!("Model: {}/{}", next.provider, next.id);
    }
}

pub fn is_copy_shortcut(key: KeyEvent) -> bool {
    let KeyCode::Char(character) = key.code else {
        return false;
    };
    character.eq_ignore_ascii_case(&'c')
        && (key.modifiers.contains(KeyModifiers::SUPER)
            || (key.modifiers.contains(KeyModifiers::CONTROL)
                && key.modifiers.contains(KeyModifiers::SHIFT)))
}

pub fn handle_copy_shortcut(
    key: KeyEvent,
    app: &mut App,
    surface: &ScreenTextSurface,
    clipboard: &mut impl ClipboardWriter,
) -> bool {
    if !is_copy_shortcut(key) {
        return false;
    }
    let Some(selection) = app.viewport.screen_selection else {
        app.status = "No screen text selected".to_string();
        return true;
    };
    let Some(text) = selected_text_for_copy(app, surface, selection) else {
        app.status = "No screen text selected".to_string();
        return true;
    };
    write_copied_text(app, clipboard, &text);
    true
}

pub fn selected_text_for_copy(
    app: &App,
    surface: &ScreenTextSurface,
    selection: ScreenSelection,
) -> Option<String> {
    let raw = surface.selected_text(selection)?;
    if app.modal.trust_prompt.is_none()
        && app.active_bottom_view().is_none()
        && let Some((start_row, start_col, end_row, end_col_excl)) =
            surface.selection_row_col_bounds(selection)
    {
        let rows = surface.plain_rows();
        let refs: Vec<&str> = rows.iter().map(String::as_str).collect();
        let range = pi_tui_sdk::TuiCopyRange {
            start_row,
            start_col,
            end_row,
            end_col: end_col_excl,
        };
        return Some(app.host.tui_registry.apply_copy_filters(&raw, &refs, range));
    }
    Some(raw)
}

pub fn write_copied_text(app: &mut App, clipboard: &mut impl ClipboardWriter, payload: &str) {
    let feedback = ClipboardCopyFeedback {
        flash: Some("Copied!".to_string()),
        status: format!("Copied {} characters", payload.chars().count()),
    };
    match clipboard.set_text_with_feedback(payload, Some(feedback.clone())) {
        Some(Ok(())) => {
            if let Some(flash) = feedback.flash {
                app.flash(flash);
            }
            app.status = feedback.status;
        }
        Some(Err(error)) => app.status = format!("Copy failed: {error}"),
        None => {}
    }
}

pub fn handle_copy_command(app: &mut App, clipboard: &mut impl ClipboardWriter) -> bool {
    let Some(text) = app
        .transcript
        .items
        .iter()
        .rev()
        .find_map(|item| match item {
            TranscriptItem::Assistant {
                text,
                streaming: false,
                ..
            } if !text.trim().is_empty() => Some(text.as_str()),
            _ => None,
        })
    else {
        app.status = "No assistant messages to copy yet".to_string();
        return true;
    };
    let feedback = ClipboardCopyFeedback {
        flash: Some("Copied!".to_string()),
        status: "Copied last assistant message to clipboard".to_string(),
    };
    match clipboard.set_text_with_feedback(text, Some(feedback.clone())) {
        Some(Ok(())) => {
            if let Some(flash) = feedback.flash {
                app.flash(flash);
            }
            app.status = feedback.status;
        }
        Some(Err(error)) => app.status = format!("Copy failed: {error}"),
        None => {}
    }
    true
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PluginOverlaySlot {
    Popover,
    BottomPane,
}

pub struct PluginOverlayOutcome {
    pub consumed: bool,
    pub dirty: bool,
    pub effect: Option<pi_tui_sdk::TuiEffect>,
}

pub fn clear_plugin_overlay_slot(app: &mut App, slot: PluginOverlaySlot) {
    app.host.plugin_overlay_signal = None;
    app.host.hovered_pointer_shape = crate::terminal::PointerShape::Default;
    match slot {
        PluginOverlaySlot::Popover => {
            app.host
                .last_plugin_popover_area
                .set(ratatui::layout::Rect::default());
        }
        PluginOverlaySlot::BottomPane => {
            app.host
                .last_plugin_bottom_pane_area
                .set(ratatui::layout::Rect::default());
            app.pop_bottom_view();
        }
    }
}

/// Single authoritative state transition for [`pi_tui_sdk::ErasedOverlayUpdate`] shared
/// across Popover and BottomPane key, paste, and mouse handlers.
pub fn apply_plugin_overlay_update(
    app: &mut App,
    mut overlay: Box<dyn pi_tui_sdk::ErasedTuiOverlay>,
    update: pi_tui_sdk::ErasedOverlayUpdate,
    slot: PluginOverlaySlot,
    hover_cursor: Option<pi_tui_sdk::TuiCursor>,
    esc_cancels_ignored: bool,
) -> PluginOverlayOutcome {
    let apply_hover = |app: &mut App| -> bool {
        let Some(cursor) = hover_cursor else {
            return false;
        };
        let next = match cursor {
            pi_tui_sdk::TuiCursor::Pointer => crate::terminal::PointerShape::Pointer,
            pi_tui_sdk::TuiCursor::Default => crate::terminal::PointerShape::Default,
        };
        if app.host.hovered_pointer_shape != next {
            app.host.hovered_pointer_shape = next;
            true
        } else {
            false
        }
    };
    match update {
        pi_tui_sdk::ErasedOverlayUpdate::Ignored => {
            if esc_cancels_ignored {
                overlay.cancel();
                drop(overlay);
                clear_plugin_overlay_slot(app, slot);
                app.host.chrome_ui_revision = app.host.chrome_ui_revision.wrapping_add(1);
                PluginOverlayOutcome {
                    consumed: true,
                    dirty: true,
                    effect: None,
                }
            } else {
                app.host.plugin_overlay = Some(overlay);
                let cursor_dirty = apply_hover(app);
                PluginOverlayOutcome {
                    consumed: false,
                    dirty: cursor_dirty,
                    effect: None,
                }
            }
        }
        pi_tui_sdk::ErasedOverlayUpdate::Handled => {
            app.host.plugin_overlay = Some(overlay);
            apply_hover(app);
            app.host.chrome_ui_revision = app.host.chrome_ui_revision.wrapping_add(1);
            PluginOverlayOutcome {
                consumed: true,
                dirty: true,
                effect: None,
            }
        }
        pi_tui_sdk::ErasedOverlayUpdate::Effect(effect) => {
            let aborted = app
                .host
                .plugin_overlay_signal
                .as_ref()
                .is_some_and(pi_core::AbortSignal::is_aborted);
            if aborted {
                drop(overlay);
                clear_plugin_overlay_slot(app, slot);
            } else {
                app.host.plugin_overlay = Some(overlay);
                apply_hover(app);
            }
            app.host.chrome_ui_revision = app.host.chrome_ui_revision.wrapping_add(1);
            PluginOverlayOutcome {
                consumed: true,
                dirty: true,
                effect: (!effect.is_none()).then_some(effect),
            }
        }
        pi_tui_sdk::ErasedOverlayUpdate::Closed { effect } => {
            drop(overlay);
            clear_plugin_overlay_slot(app, slot);
            app.host.chrome_ui_revision = app.host.chrome_ui_revision.wrapping_add(1);
            PluginOverlayOutcome {
                consumed: true,
                dirty: true,
                effect: (!effect.is_none()).then_some(effect),
            }
        }
    }
}

pub fn dispatch_plugin_overlay_paste(app: &mut App, text: &str, slot: PluginOverlaySlot) -> bool {
    let Some(mut overlay) = app.host.plugin_overlay.take() else {
        return false;
    };
    if app
        .host
        .plugin_overlay_signal
        .as_ref()
        .is_some_and(pi_core::AbortSignal::is_aborted)
    {
        overlay.cancel();
        drop(overlay);
        clear_plugin_overlay_slot(app, slot);
        app.host.chrome_ui_revision = app.host.chrome_ui_revision.wrapping_add(1);
        return true;
    }
    let update = overlay.handle_paste(text);
    let outcome = apply_plugin_overlay_update(app, overlay, update, slot, None, false);
    if let Some(effect) = outcome.effect {
        app.host.pending_tui_effects.push(effect);
    }
    outcome.dirty
}

pub async fn handle_plugin_overlay_key<C: ClipboardWriter>(
    key: KeyEvent,
    app: &mut App,
    session: &Session,
    sender: &tokio::sync::mpsc::UnboundedSender<EffectDone>,
    clipboard: &mut C,
    slot: PluginOverlaySlot,
) -> bool {
    let Some(mut overlay) = app.host.plugin_overlay.take() else {
        if slot == PluginOverlaySlot::BottomPane {
            app.pop_bottom_view();
            return true;
        }
        return false;
    };
    if app
        .host
        .plugin_overlay_signal
        .as_ref()
        .is_some_and(pi_core::AbortSignal::is_aborted)
    {
        overlay.cancel();
        drop(overlay);
        clear_plugin_overlay_slot(app, slot);
        app.host.chrome_ui_revision = app.host.chrome_ui_revision.wrapping_add(1);
        return true;
    }
    let Some(tui_key) = crate::ratatui_host::to_tui_key_event(key) else {
        app.host.plugin_overlay = Some(overlay);
        return slot == PluginOverlaySlot::BottomPane;
    };
    let area = match slot {
        PluginOverlaySlot::Popover => app.host.last_plugin_popover_area.get(),
        PluginOverlaySlot::BottomPane => app.host.last_plugin_bottom_pane_area.get(),
    };
    let update = overlay.handle_key(tui_key, area);
    let outcome = apply_plugin_overlay_update(
        app,
        overlay,
        update,
        slot,
        None,
        slot == PluginOverlaySlot::Popover && key.code == KeyCode::Esc,
    );
    if let Some(effect) = outcome.effect
        && crate::ratatui_host::execute_tui_effect(effect, app, Some(clipboard), Some(session))
            .await
    {
        crate::ratatui_host::spawn_tui_reload(app, session, sender);
    }
    outcome.consumed || slot == PluginOverlaySlot::BottomPane
}

pub async fn handle_plugin_popover_key<C: ClipboardWriter>(
    key: KeyEvent,
    app: &mut App,
    session: &Session,
    sender: &tokio::sync::mpsc::UnboundedSender<EffectDone>,
    clipboard: &mut C,
) -> bool {
    if !app.has_active_plugin_popover() {
        return false;
    }
    handle_plugin_overlay_key(
        key,
        app,
        session,
        sender,
        clipboard,
        PluginOverlaySlot::Popover,
    )
    .await
}
