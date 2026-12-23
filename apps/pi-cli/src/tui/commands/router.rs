//! Single unified slash-command router shared by composer submission, bottom-pane pickers,
//! and plugin `TuiEffect::RunCommand` effects.

use pi_coding::ProjectTrustService;
use pi_session::Session;

use super::effects::{EffectDone, EffectMode, spawn_effect};
use super::registry::{command_argument, incomplete_command_status};
use crate::tui::bottom_pane::{BottomPaneView, activate_bottom_view_for_command};
use crate::tui::clipboard::ClipboardWriter;
use crate::tui::controller::handle_copy_command;
use crate::tui::state::{App, AuthOperation, AuthRequest, TrustPromptState};
use crate::tui::theme;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CommandDispatchSource {
    Editor,
    Picker,
    PluginEffect,
}

#[allow(clippy::too_many_arguments)]
fn dispatch_command(
    app: &mut App,
    session: &Session,
    project_trust: &ProjectTrustService,
    sender: &tokio::sync::mpsc::UnboundedSender<EffectDone>,
    clipboard: &mut impl ClipboardWriter,
    raw_input: &str,
    mode: EffectMode,
    source: CommandDispatchSource,
) {
    let trimmed = raw_input.trim();
    if trimmed.is_empty() {
        return;
    }
    if source == CommandDispatchSource::Editor {
        if let Some(status) = incomplete_command_status(trimmed, &app.session.command_specs) {
            app.status = status.to_string();
            return;
        }
        app.composer.history.record(trimmed);
        app.composer.input.clear();
        app.composer.command_palette.get_mut().reset();
    }
    if activate_bottom_view_for_command(app, trimmed) {
        if source == CommandDispatchSource::PluginEffect {
            app.close_plugin_popover(true);
        }
        return;
    }
    match auth_request_for_input(app, trimmed) {
        Ok(Some(request)) => {
            let provider = request.provider.clone();
            let operation = request.operation;
            app.modal.pending_auth = Some(request);
            app.status = match operation {
                AuthOperation::Login => format!("Configure authentication for {provider}"),
                AuthOperation::Logout => format!("Remove stored credential for {provider}"),
            };
            return;
        }
        Ok(None) => {}
        Err(error) => {
            app.status = error;
            return;
        }
    }
    if let Some(theme_arg) = command_argument(trimmed, "/theme")
        && !theme_arg.is_empty()
    {
        app.refresh_available_themes();
        let has_theme = |candidate: &str| {
            app.host
                .available_themes
                .iter()
                .any(|t| t.eq_ignore_ascii_case(candidate))
        };
        let is_valid = has_theme(theme_arg)
            || theme::parse_auto_theme_setting(theme_arg)
                .is_some_and(|(light, dark)| has_theme(light) && has_theme(dark));
        if is_valid {
            app.set_theme_by_name(theme_arg, app.viewport.appearance.get());
            let persisted = (!theme_arg.eq_ignore_ascii_case(theme::SYSTEM_THEME_NAME))
                .then(|| app.host.ui_settings.theme_name.clone());
            app.persist_ui_setting(pi_settings::UiSettingUpdate::Theme(persisted));
            app.status = format!("Theme: {}", app.host.ui_settings.theme_name);
        } else {
            app.status = format!("Unknown theme: {theme_arg}");
        }
        return;
    }
    if trimmed == "/quit" {
        app.quit = true;
        return;
    }
    if trimmed == "/copy" {
        handle_copy_command(app, clipboard);
        return;
    }
    if trimmed == "/clear" {
        app.clear_transcript();
        return;
    }
    if let Some(reason_arg) = command_argument(trimmed, "/pause") {
        let summary = if reason_arg.is_empty() {
            "Paused by user"
        } else {
            reason_arg
        };
        if session.suspend(pi_core::SuspendReason::user_paused(summary)) {
            app.session.is_suspending = true;
            app.status = "Pausing after current step...".to_string();
        } else if session.is_suspending() {
            app.status = "Pause already requested; waiting for safepoint...".to_string();
        } else if session.suspended_reason().is_some() {
            app.status = "Session is already paused (/continue to resume)".to_string();
        } else {
            app.status = "No active run to pause".to_string();
        }
        return;
    }
    if trimmed == "/trust" {
        let cwd = crate::tui::event_loop::session_cwd(session);
        match project_trust.manual_options(&cwd) {
            Ok(options) => {
                app.modal.trust_prompt = Some(TrustPromptState {
                    cwd,
                    options,
                    selected: 0,
                    response: None,
                });
                app.push_bottom_view(BottomPaneView::Trust);
                app.status = "Choose project trust".to_string();
            }
            Err(error) => app.status = format!("Project trust error: {error}"),
        }
        return;
    }
    spawn_effect(
        app,
        session.clone(),
        trimmed.to_string(),
        mode,
        sender.clone(),
    );
}

pub(in crate::tui) fn run_tui_command(
    command: String,
    app: &mut App,
    session: &Session,
    project_trust: &ProjectTrustService,
    sender: &tokio::sync::mpsc::UnboundedSender<EffectDone>,
    clipboard: &mut impl ClipboardWriter,
) {
    dispatch_command(
        app,
        session,
        project_trust,
        sender,
        clipboard,
        &command,
        EffectMode::Submit,
        CommandDispatchSource::PluginEffect,
    );
}

pub(in crate::tui) fn dispatch_picker_command(
    app: &mut App,
    session: &Session,
    project_trust: &ProjectTrustService,
    sender: &tokio::sync::mpsc::UnboundedSender<EffectDone>,
    clipboard: &mut impl ClipboardWriter,
    command: String,
) {
    dispatch_command(
        app,
        session,
        project_trust,
        sender,
        clipboard,
        &command,
        EffectMode::Submit,
        CommandDispatchSource::Picker,
    );
}

pub(in crate::tui) fn submit_editor(
    app: &mut App,
    session: &Session,
    project_trust: &ProjectTrustService,
    sender: &tokio::sync::mpsc::UnboundedSender<EffectDone>,
    clipboard: &mut impl ClipboardWriter,
    mode: EffectMode,
) {
    let input = app.composer.input.expand_text();
    dispatch_command(
        app,
        session,
        project_trust,
        sender,
        clipboard,
        &input,
        mode,
        CommandDispatchSource::Editor,
    );
}

pub(in crate::tui) fn auth_request_for_input(
    app: &App,
    input: &str,
) -> Result<Option<AuthRequest>, String> {
    let (operation, providers, argument) = if let Some(argument) = command_argument(input, "/login")
    {
        (AuthOperation::Login, &app.session.login_providers, argument)
    } else if let Some(argument) = command_argument(input, "/logout") {
        (
            AuthOperation::Logout,
            &app.session.logout_providers,
            argument,
        )
    } else {
        return Ok(None);
    };
    if argument.is_empty() {
        return Ok(None);
    }
    let provider = providers
        .iter()
        .find(|provider| provider.id.eq_ignore_ascii_case(argument))
        .ok_or_else(|| match operation {
            AuthOperation::Login => format!("Unknown login provider: {argument}"),
            AuthOperation::Logout => format!("No stored credential for {argument}"),
        })?;
    Ok(Some(AuthRequest {
        operation,
        provider: provider.id.clone(),
    }))
}
