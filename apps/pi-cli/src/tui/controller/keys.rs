//! Keyboard event routing, transcript navigation, incremental search, and trust-prompt reducer.

use std::sync::Arc;
use std::time::Instant;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use pi_coding::ProjectTrustService;
use pi_session::{AgentSession, PiSession};

use super::actions::{
    ensure_resume_choices_if_needed, handle_app_action_key, handle_plugin_popover_key,
    handle_tool_output_key,
};
use crate::tui::PAGE_SCROLL_OVERLAP;
use crate::tui::bottom_pane::handle_bottom_pane_view_key;
use crate::tui::clipboard::ClipboardWriter;
use crate::tui::commands::{
    EffectDone, EffectMode, cached_suggestions_for_app, complete_selected_command,
    complete_selected_command_for_enter, completion_panel_visible, move_command_selection,
    submit_editor,
};
use crate::tui::components::scrollbar;
use crate::tui::keybindings::{self};
use crate::tui::layout_cache::cached_transcript_layout;
use crate::tui::state::{App, CtrlCAction};
use crate::tui::view::horizontal_gutter;

pub(in crate::tui) struct KeyUi<'a, C> {
    pub(in crate::tui) clipboard: &'a mut C,
    pub(in crate::tui) transcript_viewport_height: u16,
}

pub(in crate::tui) fn handle_key<C: ClipboardWriter>(
    key: KeyEvent,
    app: &mut App,
    session: &Arc<AgentSession>,
    session_handle: &PiSession,
    project_trust: &ProjectTrustService,
    sender: &tokio::sync::mpsc::UnboundedSender<EffectDone>,
    ui: &mut KeyUi<'_, C>,
) {
    if handle_bottom_pane_view_key(
        key,
        app,
        session,
        session_handle,
        project_trust,
        sender,
        ui.clipboard,
    ) {
        return;
    }
    if handle_plugin_popover_key(key, app, session, session_handle, sender, ui.clipboard) {
        return;
    }
    if handle_trust_prompt_key(key, app, project_trust) {
        return;
    }
    if handle_search_key(key, app) {
        return;
    }
    if handle_tool_output_key(key, app) {
        return;
    }
    if handle_app_action_key(
        key,
        app,
        session,
        session_handle,
        project_trust,
        sender,
        ui.clipboard,
    ) {
        return;
    }
    if handle_transcript_navigation(key, app, ui.transcript_viewport_height) {
        return;
    }
    if key.modifiers.is_empty() && handle_vertical_navigation(key.code, app) {
        return;
    }
    if app
        .host
        .keybindings
        .matches(key, keybindings::AppAction::FollowUp)
    {
        submit_editor(
            app,
            session,
            session_handle,
            project_trust,
            sender,
            ui.clipboard,
            EffectMode::FollowUp,
        );
        return;
    }
    if app
        .host
        .keybindings
        .matches(key, keybindings::AppAction::Clear)
    {
        match ctrl_c_action(app) {
            CtrlCAction::ClearComposer => {
                app.composer.input.clear();
                app.composer.dismissed_completion = None;
                app.composer.history.reset_navigation();
                app.composer.command_palette.get_mut().reset();
            }
            CtrlCAction::Interrupt => {
                app.transcript.awaiting_assistant = false;
                session.abort();
                session.abort_shell();
                app.status = "Interrupt requested".to_string();
            }
            CtrlCAction::Quit => app.quit = true,
        }
        return;
    }
    if app
        .host
        .keybindings
        .matches(key, keybindings::AppAction::Exit)
        && app.composer.input.is_empty()
    {
        app.quit = true;
        return;
    }
    if app
        .host
        .keybindings
        .matches(key, keybindings::AppAction::Interrupt)
    {
        if completion_panel_visible(app) {
            app.composer.dismissed_completion = Some(app.composer.input.text());
            app.composer.command_palette.get_mut().reset();
        } else {
            app.transcript.awaiting_assistant = false;
            session.abort();
            session.abort_shell();
            if let Ok(queue) = session.clear_queue() {
                let restored = queue
                    .steering
                    .into_iter()
                    .chain(queue.follow_up)
                    .collect::<Vec<_>>()
                    .join("\n\n");
                if !restored.is_empty() {
                    let input = [restored, app.composer.input.take_expanded_text()]
                        .into_iter()
                        .filter(|text| !text.is_empty())
                        .collect::<Vec<_>>()
                        .join("\n\n");
                    app.composer.input.set_text(input);
                }
            }
            app.composer.command_palette.get_mut().reset();
            app.status = "Abort requested".to_string();
        }
        return;
    }
    if app
        .host
        .keybindings
        .matches(key, keybindings::AppAction::EditorDeleteToLineEnd)
    {
        app.composer.dismissed_completion = None;
        app.composer.input.delete_to_line_end();
        app.composer.history.reset_navigation();
        app.composer.command_palette.get_mut().reset();
        ensure_resume_choices_if_needed(app);
        return;
    }
    if is_newline_key(key) {
        app.composer.input.insert_newline();
        app.composer.history.reset_navigation();
        app.composer.command_palette.get_mut().reset();
        return;
    }
    match (key.code, key.modifiers) {
        (KeyCode::Tab, _) => {
            complete_selected_command(app);
            ensure_resume_choices_if_needed(app);
        }
        (KeyCode::Enter, _) => {
            if !completion_panel_visible(app)
                && app.composer.input.ends_line_with_backslash_before_cursor()
            {
                app.composer.input.delete_char_before_cursor();
                app.composer.input.insert_newline();
                app.composer.history.reset_navigation();
                app.composer.command_palette.get_mut().reset();
            } else if !complete_selected_command_for_enter(app) {
                submit_editor(
                    app,
                    session,
                    session_handle,
                    project_trust,
                    sender,
                    ui.clipboard,
                    EffectMode::Submit,
                );
            }
        }
        (KeyCode::Esc, _) if completion_panel_visible(app) => {
            app.composer.dismissed_completion = Some(app.composer.input.text());
            app.composer.command_palette.get_mut().reset();
        }
        _ => {
            app.composer.dismissed_completion = None;
            app.composer.input.handle_key(key);
            app.composer.history.reset_navigation();
            app.composer.command_palette.get_mut().reset();
            ensure_resume_choices_if_needed(app);
        }
    }
}

pub(in crate::tui) fn ctrl_c_action(app: &App) -> CtrlCAction {
    if !app.composer.input.is_empty() {
        CtrlCAction::ClearComposer
    } else if app.session.is_running || app.transcript.bash_line.is_some() || app.session.compacting
    {
        CtrlCAction::Interrupt
    } else {
        CtrlCAction::Quit
    }
}

pub(in crate::tui) fn handle_transcript_navigation(
    key: KeyEvent,
    app: &mut App,
    viewport_height: u16,
) -> bool {
    let page_rows = usize::from(viewport_height)
        .saturating_sub(PAGE_SCROLL_OVERLAP)
        .max(1);
    if app
        .host
        .keybindings
        .matches(key, keybindings::AppAction::AltScreenBottom)
    {
        app.scroll_transcript_to_end();
        app.viewport
            .scrollbar_interaction
            .mark_activity(Instant::now());
        return true;
    }
    if app.viewport.fullscreen
        && app
            .host
            .keybindings
            .matches(key, keybindings::AppAction::AltScreenPreviousPrompt)
    {
        jump_prompt_boundary(app, -1);
        return true;
    }
    if app.viewport.fullscreen
        && app
            .host
            .keybindings
            .matches(key, keybindings::AppAction::AltScreenNextPrompt)
    {
        jump_prompt_boundary(app, 1);
        return true;
    }
    match key.code {
        KeyCode::PageUp => {
            app.scroll_transcript_up(page_rows);
            app.viewport
                .scrollbar_interaction
                .mark_activity(Instant::now());
            true
        }
        KeyCode::PageDown => {
            app.scroll_transcript_down(page_rows);
            app.viewport
                .scrollbar_interaction
                .mark_activity(Instant::now());
            true
        }
        _ => false,
    }
}

fn jump_prompt_boundary(app: &mut App, direction: i8) {
    let area = app.viewport.last_transcript_area.get();
    if area.is_empty() {
        return;
    }
    let content_width =
        scrollbar::transcript_content_width(area.width, app.host.ui_settings.fullscreen_scrollbar);
    let gutter = horizontal_gutter(area.width);
    let layout = cached_transcript_layout(app, content_width, gutter, app.effective_appearance());
    let viewport = usize::from(area.height);
    let max_scroll = layout.line_count.saturating_sub(viewport);
    if max_scroll == 0 {
        return;
    }
    let current_scroll = app.transcript_scroll_top(max_scroll);
    let boundaries: Vec<usize> = layout
        .blocks
        .iter()
        .filter(|block| block.is_prompt_boundary)
        .map(|block| block.start)
        .collect();
    if boundaries.is_empty() {
        return;
    }
    let target_scroll = if direction < 0 {
        boundaries
            .iter()
            .rev()
            .copied()
            .find(|&start| start < current_scroll)
            .unwrap_or(0)
    } else {
        boundaries
            .iter()
            .copied()
            .find(|&start| start > current_scroll)
            .unwrap_or(max_scroll)
    };
    let clamped = target_scroll.min(max_scroll);
    app.scroll_transcript_to(clamped, max_scroll, false);
    app.viewport
        .scrollbar_interaction
        .mark_activity(Instant::now());
}

pub(in crate::tui) fn reindex_transcript_search(app: &mut App) {
    let area = app.viewport.last_transcript_area.get();
    let width = if area.width > 0 { area.width } else { 80 };
    let content_width =
        scrollbar::transcript_content_width(width, app.host.ui_settings.fullscreen_scrollbar);
    let gutter = horizontal_gutter(width);
    let layout = cached_transcript_layout(app, content_width, gutter, app.effective_appearance());
    app.viewport
        .search
        .reindex_blocks(&layout.blocks, content_width);
}

pub(super) fn scroll_transcript_to_row(app: &mut App, row: usize) {
    let area = app.viewport.last_transcript_area.get();
    if area.is_empty() {
        return;
    }
    let content_width =
        scrollbar::transcript_content_width(area.width, app.host.ui_settings.fullscreen_scrollbar);
    let gutter = horizontal_gutter(area.width);
    let layout = cached_transcript_layout(app, content_width, gutter, app.effective_appearance());
    let viewport = usize::from(area.height);
    let max_scroll = layout.line_count.saturating_sub(viewport);
    let target_scroll = row.saturating_sub(viewport / 2).min(max_scroll);
    app.scroll_transcript_to(target_scroll, max_scroll, true);
    app.viewport
        .scrollbar_interaction
        .mark_activity(Instant::now());
}

pub(in crate::tui) fn handle_search_key(key: KeyEvent, app: &mut App) -> bool {
    if app
        .host
        .keybindings
        .matches(key, keybindings::AppAction::AltScreenSearch)
    {
        app.viewport.search.open();
        reindex_transcript_search(app);
        if let Some(row) = app.viewport.search.active_row() {
            scroll_transcript_to_row(app, row);
        }
        return true;
    }
    if !app.viewport.search.active {
        return false;
    }
    if app
        .host
        .keybindings
        .matches(key, keybindings::AppAction::AltScreenSearchClose)
        || app
            .host
            .keybindings
            .matches(key, keybindings::AppAction::Clear)
    {
        app.viewport.search.close();
        return true;
    }
    if app
        .host
        .keybindings
        .matches(key, keybindings::AppAction::AltScreenSearchPrevious)
        || matches!(key.code, KeyCode::Up)
    {
        reindex_transcript_search(app);
        if let Some(row) = app.viewport.search.step(-1) {
            scroll_transcript_to_row(app, row);
        }
        return true;
    }
    if app
        .host
        .keybindings
        .matches(key, keybindings::AppAction::AltScreenSearchNext)
        || matches!(key.code, KeyCode::Down)
    {
        reindex_transcript_search(app);
        if let Some(row) = app.viewport.search.step(1) {
            scroll_transcript_to_row(app, row);
        }
        return true;
    }
    match (key.code, key.modifiers) {
        (KeyCode::Backspace, _) => {
            app.viewport.search.query.pop();
            app.viewport.search.active_index = 0;
            reindex_transcript_search(app);
            if let Some(row) = app.viewport.search.active_row() {
                scroll_transcript_to_row(app, row);
            }
        }
        (KeyCode::Char('u'), m) if m.contains(KeyModifiers::CONTROL) => {
            app.viewport.search.query.clear();
            app.viewport.search.active_index = 0;
            reindex_transcript_search(app);
        }
        (KeyCode::Char(c), m)
            if !m.contains(KeyModifiers::CONTROL) && !m.contains(KeyModifiers::ALT) =>
        {
            app.viewport.search.query.push(c);
            app.viewport.search.active_index = 0;
            reindex_transcript_search(app);
            if let Some(row) = app.viewport.search.active_row() {
                scroll_transcript_to_row(app, row);
            }
        }
        _ => {}
    }
    true
}

/// Unified key reducer shared by both standalone fullscreen `trust_prompt` and `BottomPaneView::Trust`.
/// Returns `true` when the prompt remains open, `false` when it has been resolved or cancelled.
pub(in crate::tui) fn reduce_trust_prompt_key(
    key: KeyEvent,
    app: &mut App,
    project_trust: &ProjectTrustService,
) -> bool {
    let Some(mut prompt) = app.modal.trust_prompt.take() else {
        return false;
    };
    let mut keep_open = true;
    match (key.code, key.modifiers) {
        (KeyCode::Up, _) | (KeyCode::Char('k'), KeyModifiers::NONE) => {
            prompt.selected = prompt
                .selected
                .checked_sub(1)
                .unwrap_or_else(|| prompt.options.len().saturating_sub(1));
        }
        (KeyCode::Down, _) | (KeyCode::Char('j'), KeyModifiers::NONE) => {
            prompt.selected = if prompt.selected + 1 >= prompt.options.len() {
                0
            } else {
                prompt.selected + 1
            };
        }
        (KeyCode::Enter, _) => {
            keep_open = false;
            if let Some(response) = prompt.response.take() {
                let _ = response.send(Some(prompt.selected));
                app.status = "Applying project trust…".to_string();
            } else if let Some(option) = prompt.options.get(prompt.selected).cloned() {
                match project_trust.apply_option(&prompt.cwd, &option) {
                    Ok(trusted) => {
                        app.host.ui_settings.project_trusted = trusted;
                        app.status = "Project trust saved · restart to apply".to_string();
                    }
                    Err(error) => {
                        app.status = format!("Project trust error: {error}");
                    }
                }
            }
        }
        (KeyCode::Esc, _) => {
            keep_open = false;
            if let Some(response) = prompt.response.take() {
                let _ = response.send(None);
            }
            app.status = "Project trust unchanged".to_string();
        }
        (KeyCode::Char('c'), m) if m.contains(KeyModifiers::CONTROL) => {
            keep_open = false;
            if let Some(response) = prompt.response.take() {
                let _ = response.send(None);
            }
            app.status = "Project trust unchanged".to_string();
        }
        _ => {}
    }
    if keep_open {
        app.modal.trust_prompt = Some(prompt);
    }
    keep_open
}

pub(in crate::tui) fn handle_trust_prompt_key(
    key: KeyEvent,
    app: &mut App,
    project_trust: &ProjectTrustService,
) -> bool {
    if app.modal.trust_prompt.is_none() {
        return false;
    }
    let _ = reduce_trust_prompt_key(key, app, project_trust);
    true
}

pub(in crate::tui) fn is_newline_key(key: KeyEvent) -> bool {
    matches!(
        (key.code, key.modifiers),
        (KeyCode::Char('j'), KeyModifiers::CONTROL)
            | (KeyCode::Char('\n'), _)
            | (KeyCode::Enter, KeyModifiers::SHIFT)
    )
}

pub(in crate::tui) fn handle_vertical_navigation(code: KeyCode, app: &mut App) -> bool {
    if !matches!(code, KeyCode::Up | KeyCode::Down) {
        return false;
    }
    let has_command_suggestions = !cached_suggestions_for_app(app).is_empty();
    match code {
        KeyCode::Up if has_command_suggestions => move_command_selection(app, -1),
        KeyCode::Down if has_command_suggestions => move_command_selection(app, 1),
        KeyCode::Up if app.composer.input.cursor_row() == 0 => {
            let current = app.composer.input.expand_text();
            if let Some(input) = app.composer.history.older(&current) {
                app.composer.input.set_text(input);
                app.composer.command_palette.get_mut().reset();
            } else {
                return false;
            }
        }
        KeyCode::Down
            if app.composer.history.is_browsing()
                && app.composer.input.is_cursor_on_last_line() =>
        {
            if let Some(input) = app.composer.history.newer() {
                app.composer.input.set_text(input);
                app.composer.command_palette.get_mut().reset();
            }
        }
        _ => return false,
    }
    true
}
