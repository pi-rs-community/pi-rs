//! Modal activation, key handling, and paste routing for bottom-pane views.

use std::sync::Arc;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use pi_coding::ProjectTrustService;
use pi_session::{AgentSession, PiSession};
use pi_settings::TreeFilterModeSetting;

use super::filter::{
    filtered_forks, filtered_login_providers, filtered_logout_providers, filtered_models,
    filtered_scoped_models, filtered_sessions, filtered_setting_rows, filtered_themes,
    flattened_tree_rows,
};
use super::{BottomPaneView, supports_search};
use crate::tui::clipboard::ClipboardWriter;
use crate::tui::commands::EffectDone;
use crate::tui::controller::dispatch_picker_command;
use crate::tui::session_catalog::{
    delete_session_file, rename_session_file, session_entry_choices,
};
use crate::tui::state::App;
use crate::tui::{settings_view, theme};

// ============================================================================
// Activation & Key Handling
// ============================================================================

pub(in crate::tui) fn activate_bottom_view_for_command(app: &mut App, input: &str) -> bool {
    match input {
        "/settings" => {
            app.push_bottom_view(BottomPaneView::Settings);
            app.modal
                .selection_mut()
                .reconcile_len(settings_view::SettingRowKind::ALL.len());
            app.status = "Settings".to_string();
            true
        }
        "/theme" => {
            open_theme_picker(app);
            true
        }
        "/hotkeys" => {
            let count = app.host.keybindings.hotkey_rows().len();
            app.push_bottom_view(BottomPaneView::Hotkeys);
            app.modal.selection_mut().reconcile_len(count);
            app.status = "Keyboard shortcuts".to_string();
            true
        }
        "/scoped-models" => {
            app.modal.scoped_models_picker = settings_view::ScopedModelsPicker::from_models(
                &app.session.model_specs,
                app.host.ui_settings.enabled_models.as_deref(),
            );
            let len = app.modal.scoped_models_picker.items.len();
            app.push_bottom_view(BottomPaneView::ScopedModels);
            app.modal.selection_mut().reconcile_len(len);
            let save_key = app
                .host
                .keybindings
                .key_display(crate::tui::keybindings::AppAction::ModelsSave);
            app.status = if save_key.is_empty() {
                "Configure scoped models".to_string()
            } else {
                format!("Configure scoped models ({save_key} to save)")
            };
            true
        }
        "/login" => {
            if app.session.login_providers.is_empty() {
                app.status = "No login providers available".to_string();
                return true;
            }
            app.push_bottom_view(BottomPaneView::Login);
            app.modal
                .selection_mut()
                .reconcile_len(app.session.login_providers.len());
            app.status = "Select provider to configure".to_string();
            true
        }
        "/logout" => {
            if app.session.logout_providers.is_empty() {
                app.status = "No stored credentials to remove · environment variables and models.json config are unchanged".to_string();
                return true;
            }
            app.push_bottom_view(BottomPaneView::Logout);
            app.modal
                .selection_mut()
                .reconcile_len(app.session.logout_providers.len());
            app.status = "Select provider to log out".to_string();
            true
        }
        "/model" => {
            app.push_bottom_view(BottomPaneView::Model);
            app.modal.selector_mut().model_scope_all =
                app.host.ui_settings.enabled_models.is_none();
            let items = filtered_models(app);
            let selected = items
                .iter()
                .position(|(_, model)| {
                    model.provider.as_str() == app.session.provider
                        && model.id.as_str() == app.session.model
                })
                .unwrap_or_default();
            let count = items.len();
            app.modal.selection_mut().reconcile_len(count);
            app.modal.selection_mut().select(selected);
            app.status = "Select model".to_string();
            true
        }
        "/thinking" => {
            open_thinking_picker(app);
            true
        }
        "/resume" => {
            app.ensure_session_choices();
            app.push_bottom_view(BottomPaneView::Resume);
            app.modal.selector_mut().resume_all_folders = false;
            let rows = filtered_sessions(app);
            let selected = rows
                .iter()
                .position(|row| row.choice.current)
                .unwrap_or_default();
            let count = rows.len();
            app.modal.selection_mut().reconcile_len(count);
            app.modal.selection_mut().select(selected);
            app.status = "Resume a session".to_string();
            true
        }
        "/tree" => {
            if app.session.tree_choices.is_empty() {
                app.status = "No entries in session".to_string();
                return true;
            }
            app.push_bottom_view(BottomPaneView::Tree);
            app.modal.selector_mut().tree_filter = app.host.ui_settings.tree_filter_mode;
            let rows = flattened_tree_rows(app);
            let selected = rows
                .iter()
                .position(|row| row.choice.current)
                .unwrap_or_else(|| rows.len().saturating_sub(1));
            let count = rows.len();
            app.modal.selection_mut().reconcile_len(count);
            app.modal.selection_mut().select(selected);
            app.status = "Navigate session tree".to_string();
            true
        }
        "/fork" => {
            if app.session.fork_choices.is_empty() {
                app.status = "No messages to fork from".to_string();
                return true;
            }
            app.push_bottom_view(BottomPaneView::Fork);
            let len = app.session.fork_choices.len();
            app.modal.selection_mut().reconcile_len(len);
            app.modal.selection_mut().select(len.saturating_sub(1));
            app.status = "Fork from a user message".to_string();
            true
        }
        _ => false,
    }
}

pub(in crate::tui) fn handle_bottom_pane_view_key(
    key: KeyEvent,
    app: &mut App,
    session: &Arc<AgentSession>,
    session_handle: &PiSession,
    project_trust: &ProjectTrustService,
    sender: &tokio::sync::mpsc::UnboundedSender<EffectDone>,
    clipboard: &mut impl ClipboardWriter,
) -> bool {
    let Some(view) = app.active_bottom_view() else {
        return false;
    };

    // 0. Inline `/login` dialog handles all its own keys (Esc/Ctrl+C cancels background task).
    if view == BottomPaneView::LoginDialog {
        if let Some(dialog) = app.modal.login_dialog.as_mut() {
            match dialog.handle_key(key, clipboard) {
                crate::tui::login_dialog::LoginKeyOutcome::Consumed => {}
                crate::tui::login_dialog::LoginKeyOutcome::Cancelled => {
                    app.modal.login_dialog = None;
                    app.pop_bottom_view();
                    app.status = "Login cancelled".to_string();
                }
            }
        } else {
            app.pop_bottom_view();
        }
        return true;
    }

    // 0b. Generic Ratatui `TuiOverlay` launched by any plugin via `TuiOverlayLauncher`.
    if view == BottomPaneView::PluginOverlay {
        return crate::tui::controller::handle_plugin_overlay_key(
            key,
            app,
            session,
            session_handle,
            sender,
            clipboard,
            crate::tui::controller::PluginOverlaySlot::BottomPane,
        );
    }

    // 1. Handle inline text-editing sub-modes (`/resume` rename, `/tree` label edit) first.
    if view == BottomPaneView::Resume
        && let Some((path, mut draft)) = app.modal.selector_mut().resume_renaming.take()
    {
        match (key.code, key.modifiers) {
            (KeyCode::Esc, _) => {
                app.status = "Rename cancelled".to_string();
            }
            (KeyCode::Enter, _) => {
                let trimmed = draft.trim().to_string();
                let next_name = (!trimmed.is_empty()).then_some(trimmed);
                match rename_session_file(&path, next_name) {
                    Ok(()) => {
                        app.refresh_session_choices(app.modal.selector().resume_all_folders);
                        app.status = "Session renamed".to_string();
                    }
                    Err(error) => app.status = format!("Rename failed: {error}"),
                }
            }
            (KeyCode::Backspace, _) => {
                draft.pop();
                app.modal.selector_mut().resume_renaming = Some((path, draft));
            }
            (KeyCode::Char('u'), m) if m.contains(KeyModifiers::CONTROL) => {
                draft.clear();
                app.modal.selector_mut().resume_renaming = Some((path, draft));
            }
            (KeyCode::Char(c), m)
                if !m.contains(KeyModifiers::CONTROL) && !m.contains(KeyModifiers::ALT) =>
            {
                draft.push(c);
                app.modal.selector_mut().resume_renaming = Some((path, draft));
            }
            _ => {
                app.modal.selector_mut().resume_renaming = Some((path, draft));
            }
        }
        return true;
    }

    if view == BottomPaneView::Tree
        && let Some((entry_id, mut draft)) = app.modal.selector_mut().tree_editing_label.take()
    {
        match (key.code, key.modifiers) {
            (KeyCode::Esc, _) => {
                app.status = "Label edit cancelled".to_string();
            }
            (KeyCode::Enter, _) => {
                let trimmed = draft.trim().to_string();
                let next_label = (!trimmed.is_empty()).then_some(trimmed);
                match session.set_label(&entry_id, next_label) {
                    Ok(()) => {
                        let (tree, forks) = session_entry_choices(session);
                        app.session.tree_choices = tree;
                        app.session.fork_choices = forks;
                        app.status = "Updated entry label".to_string();
                    }
                    Err(error) => app.status = format!("Label update failed: {error}"),
                }
            }
            (KeyCode::Backspace, _) => {
                draft.pop();
                app.modal.selector_mut().tree_editing_label = Some((entry_id, draft));
            }
            (KeyCode::Char('u'), m) if m.contains(KeyModifiers::CONTROL) => {
                draft.clear();
                app.modal.selector_mut().tree_editing_label = Some((entry_id, draft));
            }
            (KeyCode::Char(c), m)
                if !m.contains(KeyModifiers::CONTROL) && !m.contains(KeyModifiers::ALT) =>
            {
                draft.push(c);
                app.modal.selector_mut().tree_editing_label = Some((entry_id, draft));
            }
            _ => {
                app.modal.selector_mut().tree_editing_label = Some((entry_id, draft));
            }
        }
        return true;
    }

    // 2. Inline `/trust` selector (shared reducer with standalone fullscreen trust prompt).
    if view == BottomPaneView::Trust {
        if !crate::tui::controller::reduce_trust_prompt_key(key, app, project_trust) {
            app.pop_bottom_view();
        }
        return true;
    }

    let item_count = view.item_count(app);
    app.modal.selection_mut().reconcile_len(item_count);

    // 3. `/resume` delete confirmation mode
    if view == BottomPaneView::Resume
        && let Some(target_path) = app.modal.selector().resume_confirm_delete.clone()
    {
        match (key.code, key.modifiers) {
            (KeyCode::Enter, _) => {
                app.modal.selector_mut().resume_confirm_delete = None;
                match delete_session_file(&target_path) {
                    Ok(()) => {
                        app.refresh_session_choices(app.modal.selector().resume_all_folders);
                        let count = filtered_sessions(app).len();
                        app.modal.selection_mut().reconcile_len(count);
                        app.status = "Session deleted".to_string();
                    }
                    Err(error) => app.status = format!("Delete failed: {error}"),
                }
            }
            (KeyCode::Esc, _) | (KeyCode::Char('c'), KeyModifiers::CONTROL) => {
                app.modal.selector_mut().resume_confirm_delete = None;
                app.status = "Delete cancelled".to_string();
            }
            _ => {}
        }
        return true;
    }

    // 4. View-specific hotkeys (before generic search input capture)
    match view {
        BottomPaneView::Model
            if app
                .host
                .keybindings
                .matches(key, crate::tui::keybindings::AppAction::ModelsSave) =>
        {
            let selected = app
                .modal
                .selection()
                .borrow()
                .selected()
                .unwrap_or_default();
            if let Some((_, model)) = filtered_models(app).get(selected) {
                let provider = model.provider.to_string();
                let id = model.id.to_string();
                app.persist_ui_setting(pi_settings::UiSettingUpdate::DefaultModel {
                    provider: provider.clone(),
                    model: id.clone(),
                });
                app.status = format!("Default model saved: {provider}/{id}");
            }
            return true;
        }
        BottomPaneView::Resume
            if app
                .host
                .keybindings
                .matches(key, crate::tui::keybindings::AppAction::SessionToggleSort) =>
        {
            app.modal.selector_mut().resume_sort = app.modal.selector().resume_sort.next();
            let count = filtered_sessions(app).len();
            app.modal.selection_mut().reconcile_len(count);
            return true;
        }
        BottomPaneView::Resume
            if app.host.keybindings.matches(
                key,
                crate::tui::keybindings::AppAction::SessionToggleNamedFilter,
            ) =>
        {
            app.modal.selector_mut().resume_named_only = !app.modal.selector().resume_named_only;
            let count = filtered_sessions(app).len();
            app.modal.selection_mut().reconcile_len(count);
            return true;
        }
        BottomPaneView::Resume
            if app
                .host
                .keybindings
                .matches(key, crate::tui::keybindings::AppAction::SessionTogglePath) =>
        {
            app.modal.selector_mut().resume_show_path = !app.modal.selector().resume_show_path;
            return true;
        }
        BottomPaneView::Resume
            if app
                .host
                .keybindings
                .matches(key, crate::tui::keybindings::AppAction::SessionRename) =>
        {
            let selected = app
                .modal
                .selection()
                .borrow()
                .selected()
                .unwrap_or_default();
            if let Some(row) = filtered_sessions(app).get(selected) {
                let path = row.choice.path.clone();
                let initial = row.choice.name.clone().unwrap_or_default();
                app.modal.selector_mut().resume_renaming = Some((path, initial));
            }
            return true;
        }
        BottomPaneView::Resume
            if app
                .host
                .keybindings
                .matches(key, crate::tui::keybindings::AppAction::SessionDelete) =>
        {
            let selected = app
                .modal
                .selection()
                .borrow()
                .selected()
                .unwrap_or_default();
            if let Some(row) = filtered_sessions(app).get(selected) {
                if row.choice.current {
                    app.status = "Cannot delete the active session".to_string();
                } else {
                    app.modal.selector_mut().resume_confirm_delete = Some(row.choice.path.clone());
                }
            }
            return true;
        }
        BottomPaneView::ScopedModels
            if app
                .host
                .keybindings
                .matches(key, crate::tui::keybindings::AppAction::ModelsReorderUp) =>
        {
            let selected = app
                .modal
                .selection()
                .borrow()
                .selected()
                .unwrap_or_default();
            let orig_idx = filtered_scoped_models(app)
                .get(selected)
                .map(|(idx, _)| *idx);
            if let Some(idx) = orig_idx
                && app.modal.scoped_models_picker.move_item(idx, -1).is_some()
            {
                app.modal.selection_mut().previous();
            }
            return true;
        }
        BottomPaneView::ScopedModels
            if app
                .host
                .keybindings
                .matches(key, crate::tui::keybindings::AppAction::ModelsReorderDown) =>
        {
            let selected = app
                .modal
                .selection()
                .borrow()
                .selected()
                .unwrap_or_default();
            let orig_idx = filtered_scoped_models(app)
                .get(selected)
                .map(|(idx, _)| *idx);
            if let Some(idx) = orig_idx
                && app.modal.scoped_models_picker.move_item(idx, 1).is_some()
            {
                app.modal.selection_mut().next();
            }
            return true;
        }
        BottomPaneView::ScopedModels
            if app.host.keybindings.matches(
                key,
                crate::tui::keybindings::AppAction::ModelsToggleProvider,
            ) =>
        {
            let selected = app
                .modal
                .selection()
                .borrow()
                .selected()
                .unwrap_or_default();
            let orig_idx = filtered_scoped_models(app)
                .get(selected)
                .map(|(idx, _)| *idx);
            if let Some(idx) = orig_idx {
                app.modal.scoped_models_picker.toggle_provider_at(idx);
            }
            return true;
        }
        BottomPaneView::ScopedModels
            if app
                .host
                .keybindings
                .matches(key, crate::tui::keybindings::AppAction::ModelsEnableAll) =>
        {
            app.modal.scoped_models_picker.set_all(true);
            return true;
        }
        BottomPaneView::ScopedModels
            if app
                .host
                .keybindings
                .matches(key, crate::tui::keybindings::AppAction::ModelsClearAll) =>
        {
            app.modal.scoped_models_picker.set_all(false);
            return true;
        }
        BottomPaneView::ScopedModels
            if app
                .host
                .keybindings
                .matches(key, crate::tui::keybindings::AppAction::ModelsSave) =>
        {
            let selected_keys = app.modal.scoped_models_picker.selected_keys();
            app.host.ui_settings.enabled_models = selected_keys.clone();
            app.modal.scoped_models_picker.dirty = false;
            app.persist_ui_setting(pi_settings::UiSettingUpdate::EnabledModels(selected_keys));
            app.pop_bottom_view();
            app.modal.selector_mut().reset_transient();
            app.status = "Saved scoped models".to_string();
            return true;
        }
        _ => {}
    }

    match (view, key.code, key.modifiers) {
        (BottomPaneView::Model, KeyCode::Tab, _) => {
            app.modal.selector_mut().model_scope_all = !app.modal.selector().model_scope_all;
            let count = filtered_models(app).len();
            app.modal.selection_mut().reconcile_len(count);
            return true;
        }
        (BottomPaneView::Resume, KeyCode::Tab, _) => {
            app.modal.selector_mut().resume_all_folders = !app.modal.selector().resume_all_folders;
            app.refresh_session_choices(app.modal.selector().resume_all_folders);
            let count = filtered_sessions(app).len();
            app.modal.selection_mut().reconcile_len(count);
            return true;
        }
        (BottomPaneView::Tree, KeyCode::Tab, _) => {
            app.modal.selector_mut().tree_filter = match app.modal.selector().tree_filter {
                TreeFilterModeSetting::Default => TreeFilterModeSetting::NoTools,
                TreeFilterModeSetting::NoTools => TreeFilterModeSetting::UserOnly,
                TreeFilterModeSetting::UserOnly => TreeFilterModeSetting::LabeledOnly,
                TreeFilterModeSetting::LabeledOnly => TreeFilterModeSetting::All,
                TreeFilterModeSetting::All => TreeFilterModeSetting::Default,
            };
            let count = flattened_tree_rows(app).len();
            app.modal.selection_mut().reconcile_len(count);
            return true;
        }
        (BottomPaneView::Tree, KeyCode::Char('d'), m) if m.contains(KeyModifiers::CONTROL) => {
            app.modal.selector_mut().tree_filter = TreeFilterModeSetting::Default;
            let count = flattened_tree_rows(app).len();
            app.modal.selection_mut().reconcile_len(count);
            return true;
        }
        (BottomPaneView::Tree, KeyCode::Char('t'), m) if m.contains(KeyModifiers::CONTROL) => {
            app.modal.selector_mut().tree_filter = TreeFilterModeSetting::NoTools;
            let count = flattened_tree_rows(app).len();
            app.modal.selection_mut().reconcile_len(count);
            return true;
        }
        (BottomPaneView::Tree, KeyCode::Char('u'), m) if m.contains(KeyModifiers::CONTROL) => {
            app.modal.selector_mut().tree_filter = TreeFilterModeSetting::UserOnly;
            let count = flattened_tree_rows(app).len();
            app.modal.selection_mut().reconcile_len(count);
            return true;
        }
        (BottomPaneView::Tree, KeyCode::Char('l'), m) if m.contains(KeyModifiers::CONTROL) => {
            app.modal.selector_mut().tree_filter = TreeFilterModeSetting::LabeledOnly;
            let count = flattened_tree_rows(app).len();
            app.modal.selection_mut().reconcile_len(count);
            return true;
        }
        (BottomPaneView::Tree, KeyCode::Char('a'), m) if m.contains(KeyModifiers::CONTROL) => {
            app.modal.selector_mut().tree_filter = TreeFilterModeSetting::All;
            let count = flattened_tree_rows(app).len();
            app.modal.selection_mut().reconcile_len(count);
            return true;
        }
        (BottomPaneView::Tree, KeyCode::Char('l'), KeyModifiers::NONE)
            if app.modal.selector().query.is_empty() =>
        {
            let selected = app
                .modal
                .selection()
                .borrow()
                .selected()
                .unwrap_or_default();
            if let Some(row) = flattened_tree_rows(app).get(selected) {
                let id = row.choice.id.clone();
                let initial = row.choice.label_tag.clone().unwrap_or_default();
                app.modal.selector_mut().tree_editing_label = Some((id, initial));
            }
            return true;
        }
        (BottomPaneView::Tree, KeyCode::Char(' '), _) => {
            let selected = app
                .modal
                .selection()
                .borrow()
                .selected()
                .unwrap_or_default();
            let toggle_id = flattened_tree_rows(app)
                .get(selected)
                .filter(|row| row.has_children)
                .map(|row| row.choice.id.clone());
            if let Some(id) = toggle_id {
                if !app.modal.selector_mut().tree_folded.remove(&id) {
                    app.modal.selector_mut().tree_folded.insert(id);
                }
                let count = flattened_tree_rows(app).len();
                app.modal.selection_mut().reconcile_len(count);
            }
            return true;
        }
        (BottomPaneView::Tree, KeyCode::Left, _) => {
            app.modal.selector_mut().tree_h_scroll =
                app.modal.selector().tree_h_scroll.saturating_sub(4);
            return true;
        }
        (BottomPaneView::Tree, KeyCode::Right, _) => {
            app.modal.selector_mut().tree_h_scroll =
                app.modal.selector().tree_h_scroll.saturating_add(4);
            return true;
        }
        (BottomPaneView::ScopedModels, KeyCode::Char(' '), _)
        | (BottomPaneView::ScopedModels, KeyCode::Enter, _) => {
            let selected = app
                .modal
                .selection()
                .borrow()
                .selected()
                .unwrap_or_default();
            let orig_idx = filtered_scoped_models(app)
                .get(selected)
                .map(|(idx, _)| *idx);
            if let Some(idx) = orig_idx {
                app.modal.scoped_models_picker.toggle(idx);
            }
            return true;
        }
        _ => {}
    }

    // 5. Generic navigation, search input, confirm, and cancel
    match (key.code, key.modifiers) {
        (KeyCode::Up, _) => {
            app.modal.selection_mut().previous();
            if view == BottomPaneView::Theme {
                preview_selected_theme(app);
            }
        }
        (KeyCode::Down, _) => {
            app.modal.selection_mut().next();
            if view == BottomPaneView::Theme {
                preview_selected_theme(app);
            }
        }
        (KeyCode::Backspace, _) if supports_search(view) => {
            app.modal.selector_mut().query.pop();
            let count = view.item_count(app);
            app.modal.selection_mut().reconcile_len(count);
            if view == BottomPaneView::Theme {
                preview_selected_theme(app);
            }
        }
        (KeyCode::Char('u'), m) if m.contains(KeyModifiers::CONTROL) && supports_search(view) => {
            app.modal.selector_mut().query.clear();
            let count = view.item_count(app);
            app.modal.selection_mut().reconcile_len(count);
            if view == BottomPaneView::Theme {
                preview_selected_theme(app);
            }
        }
        (KeyCode::Esc, _) => {
            if supports_search(view) && !app.modal.selector().query.is_empty() {
                app.modal.selector_mut().query.clear();
                let count = view.item_count(app);
                app.modal.selection_mut().reconcile_len(count);
                return true;
            }
            if view == BottomPaneView::Theme
                && let Some(backup) = app.modal.theme_preview_backup.take()
            {
                app.set_theme_by_name(&backup, app.viewport.appearance.get());
            }
            app.pop_bottom_view();
            app.status = "Ready".to_string();
        }
        (KeyCode::Char('c'), m) if m.contains(KeyModifiers::CONTROL) => {
            if view == BottomPaneView::Theme
                && let Some(backup) = app.modal.theme_preview_backup.take()
            {
                app.set_theme_by_name(&backup, app.viewport.appearance.get());
            }
            app.pop_bottom_view();
            app.status = "Ready".to_string();
        }
        (KeyCode::Enter, _) => {
            let selected = app
                .modal
                .selection()
                .borrow()
                .selected()
                .unwrap_or_default();
            match view {
                BottomPaneView::Settings => {
                    if let Some(&row) = filtered_setting_rows(app).get(selected) {
                        apply_setting_row(app, row);
                    }
                    return true;
                }
                BottomPaneView::Theme => {
                    if let Some(name) = filtered_themes(app).get(selected).map(|s| (*s).clone()) {
                        app.modal.theme_preview_backup = None;
                        app.set_theme_by_name(&name, app.viewport.appearance.get());
                        let persisted = (name != theme::SYSTEM_THEME_NAME).then(|| name.clone());
                        app.persist_ui_setting(pi_settings::UiSettingUpdate::Theme(persisted));
                        app.pop_bottom_view();
                        app.status = format!("Theme: {name}");
                    }
                    return true;
                }
                BottomPaneView::Hotkeys => {
                    app.pop_bottom_view();
                    app.status = "Ready".to_string();
                    return true;
                }
                _ => {}
            }
            let command = match view {
                BottomPaneView::Model => filtered_models(app)
                    .get(selected)
                    .map(|(_, model)| format!("/model {}/{}", model.provider, model.id)),
                BottomPaneView::Thinking => app
                    .thinking_choices()
                    .get(selected)
                    .map(|choice| format!("/thinking {}", choice.level.as_str())),
                BottomPaneView::Resume => filtered_sessions(app)
                    .get(selected)
                    .map(|row| format!("/resume {}", row.choice.path.display())),
                BottomPaneView::Tree => flattened_tree_rows(app)
                    .get(selected)
                    .map(|row| format!("/tree {}", row.choice.id)),
                BottomPaneView::Fork => filtered_forks(app)
                    .get(selected)
                    .map(|choice| format!("/fork {}", choice.id)),
                BottomPaneView::Login => filtered_login_providers(app)
                    .get(selected)
                    .map(|provider| format!("/login {}", provider.id)),
                BottomPaneView::Logout => filtered_logout_providers(app)
                    .get(selected)
                    .map(|provider| format!("/logout {}", provider.id)),
                BottomPaneView::Settings
                | BottomPaneView::Theme
                | BottomPaneView::Hotkeys
                | BottomPaneView::ScopedModels
                | BottomPaneView::Trust
                | BottomPaneView::LoginDialog
                | BottomPaneView::PluginOverlay => None,
            };
            if let Some(command) = command {
                app.pop_bottom_view();
                dispatch_picker_command(
                    app,
                    session,
                    session_handle,
                    project_trust,
                    sender,
                    clipboard,
                    command,
                );
            }
        }
        (KeyCode::Char(' '), KeyModifiers::NONE)
            if matches!(view, BottomPaneView::Settings)
                && app.modal.selector().query.is_empty() =>
        {
            let selected = app
                .modal
                .selection()
                .borrow()
                .selected()
                .unwrap_or_default();
            if let Some(&row) = filtered_setting_rows(app).get(selected) {
                apply_setting_row(app, row);
            }
        }
        (KeyCode::Char(c), m)
            if supports_search(view)
                && !m.contains(KeyModifiers::CONTROL)
                && !m.contains(KeyModifiers::ALT) =>
        {
            app.modal.selector_mut().query.push(c);
            let count = view.item_count(app);
            app.modal.selection_mut().reconcile_len(count);
            app.modal.selection_mut().select(0);
            if view == BottomPaneView::Theme {
                preview_selected_theme(app);
            }
        }
        _ => {}
    }
    true
}

/// Routes bracketed paste into the focused bottom-pane view (login dialog, inline rename/label
/// draft, or selector search query) while swallowing paste on non-text views so it never leaks
/// into the hidden composer.
pub(in crate::tui) fn paste_into_bottom_pane_view(app: &mut App, text: &str) -> bool {
    let Some(view) = app.active_bottom_view() else {
        return false;
    };
    if view == BottomPaneView::PluginOverlay {
        return crate::tui::controller::dispatch_plugin_overlay_paste(
            app,
            text,
            crate::tui::controller::PluginOverlaySlot::BottomPane,
        );
    }
    if view == BottomPaneView::LoginDialog {
        if let Some(dialog) = app.modal.login_dialog.as_mut() {
            dialog.paste(text);
            return true;
        }
        return false;
    }
    let single_line: String = text
        .chars()
        .map(|ch| if matches!(ch, '\r' | '\n') { ' ' } else { ch })
        .collect();
    if single_line.is_empty() {
        return false;
    }
    if view == BottomPaneView::Resume
        && let Some((_, draft)) = app.modal.selector_mut().resume_renaming.as_mut()
    {
        draft.push_str(&single_line);
        return true;
    }
    if view == BottomPaneView::Tree
        && let Some((_, draft)) = app.modal.selector_mut().tree_editing_label.as_mut()
    {
        draft.push_str(&single_line);
        return true;
    }
    if supports_search(view) {
        app.modal.selector_mut().query.push_str(&single_line);
        let count = view.item_count(app);
        app.modal.selection_mut().reconcile_len(count);
        app.modal.selection_mut().select(0);
        if view == BottomPaneView::Theme {
            preview_selected_theme(app);
        }
        return true;
    }
    false
}

fn apply_setting_row(app: &mut App, row: settings_view::SettingRowKind) {
    match row {
        settings_view::SettingRowKind::Theme => open_theme_picker(app),
        settings_view::SettingRowKind::ThinkingLevel => open_thinking_picker(app),
        _ => {
            if let Some(update) = app.host.ui_settings.cycle_row(row) {
                if row == settings_view::SettingRowKind::HideThinking {
                    app.transcript.hide_thinking_block = app.host.ui_settings.hide_thinking_block;
                }
                if row == settings_view::SettingRowKind::ShowImages {
                    app.host
                        .extension_surface
                        .set_images_enabled(app.host.ui_settings.show_images);
                }
                if row == settings_view::SettingRowKind::TuiMode {
                    app.viewport.fullscreen = matches!(
                        app.host.ui_settings.tui_mode,
                        pi_settings::TuiModeSetting::Fullscreen
                    );
                }
                app.transcript.overrides_revision =
                    app.transcript.overrides_revision.wrapping_add(1);
                app.persist_ui_setting(update);
                app.status = format!(
                    "{}: {}",
                    row.label(),
                    app.host.ui_settings.value_label(row, &app.session.thinking)
                );
            }
        }
    }
}

fn preview_selected_theme(app: &mut App) {
    let selected = app
        .modal
        .selection()
        .borrow()
        .selected()
        .unwrap_or_default();
    if let Some(name) = filtered_themes(app).get(selected).map(|s| (*s).clone()) {
        app.set_theme_by_name(&name, app.viewport.appearance.get());
    }
}

pub(in crate::tui) fn open_theme_picker(app: &mut App) {
    app.refresh_available_themes();
    app.modal.theme_preview_backup = Some(app.host.ui_settings.theme_name.clone());
    app.push_bottom_view(BottomPaneView::Theme);
    app.modal
        .selection_mut()
        .reconcile_len(app.host.available_themes.len());
    let selected = app
        .host
        .available_themes
        .iter()
        .position(|t| t.eq_ignore_ascii_case(&app.host.ui_settings.theme_name))
        .unwrap_or_default();
    app.modal.selection_mut().select(selected);
    app.status = "Select theme".to_string();
}

pub(in crate::tui) fn open_thinking_picker(app: &mut App) {
    app.push_bottom_view(BottomPaneView::Thinking);
    let choices = app.thinking_choices();
    app.modal.selection_mut().reconcile_len(choices.len());
    let selected = choices
        .iter()
        .position(|choice| choice.level.as_str() == app.session.thinking)
        .unwrap_or_default();
    app.modal.selection_mut().select(selected);
    app.status = "Select thinking level".to_string();
}
