use std::path::Path;

use pi_coding::{ProjectTrustEvaluation, ProjectTrustPromptRequest, ProjectTrustService};
use pi_js_plugin::package_manager::PackageManager as JsPackageManager;
use pi_js_plugin::{JsPluginHost, JsProjectTrustDecision, JsProjectTrustRequest};
use pi_settings::{SettingsContext, SettingsManager};
use tokio::sync::mpsc;

use super::{AppConfig, Cli};
use crate::modes::CliMode;

pub struct ResolvedProjectTrust {
    pub(crate) service: ProjectTrustService,
    pub(crate) requests: mpsc::UnboundedReceiver<ProjectTrustPromptRequest>,
    trusted: bool,
}

impl ResolvedProjectTrust {
    pub fn trusted(&self) -> bool {
        self.trusted
    }
}

/// Evaluates project trust without prompting or starting a session (used by `mcp` and `doctor`).
pub fn evaluate_noninteractive_project_trust(
    agent_dir: &Path,
    cwd: &Path,
    trust_override: Option<bool>,
    settings: &SettingsManager,
) -> Result<(ProjectTrustService, bool), String> {
    let default_trust = settings
        .load(&SettingsContext::new(cwd, false))
        .default_project_trust();
    let (service, _requests) =
        ProjectTrustService::new(agent_dir, trust_override, false, default_trust)
            .map_err(|error| error.to_string())?;
    let trusted = match service.evaluate(cwd).map_err(|error| error.to_string())? {
        ProjectTrustEvaluation::Known(trusted) => trusted,
        ProjectTrustEvaluation::Ask(_) => false,
    };
    Ok((service, trusted))
}

pub(crate) async fn resolve_project_trust(
    cli: &Cli,
    config: &AppConfig,
    interactive: bool,
    settings: &SettingsManager,
) -> Result<ResolvedProjectTrust, String> {
    resolve_project_trust_with_js_host(cli, config, interactive, settings, None).await
}

pub async fn resolve_project_trust_with_js_host(
    cli: &Cli,
    config: &AppConfig,
    interactive: bool,
    settings: &SettingsManager,
    js_host: Option<&dyn JsPluginHost>,
) -> Result<ResolvedProjectTrust, String> {
    let default_trust = settings
        .load(&config.settings_context(false))
        .default_project_trust();
    let (project_trust, trust_requests) = ProjectTrustService::new(
        &config.agent_dir,
        config.trust_override,
        interactive,
        default_trust,
    )
    .map_err(|error| error.to_string())?;
    let mut hook_decision: Option<bool> = None;
    if config.trust_override.is_none()
        && project_trust
            .has_trust_requiring_resources(&config.cwd)
            .map_err(|error| error.to_string())?
        && let Some(host) = js_host
    {
        let js_packages = JsPackageManager::with_settings_context(
            config.javascript_resolve_request(false),
            settings.clone(),
            config.settings_context(false),
        );
        if js_packages.requires_javascript_host() {
            let js_resolution = js_packages
                .resolve()
                .await
                .map_err(|error| error.to_string())?;
            let extension_paths = js_resolution
                .extension_paths
                .iter()
                .map(|path| path.display().to_string())
                .collect::<Vec<_>>();
            if !extension_paths.is_empty() {
                let outcome = host
                    .evaluate_project_trust(JsProjectTrustRequest {
                        agent_dir: config.agent_dir.display().to_string(),
                        cwd: config.cwd.display().to_string(),
                        extension_paths,
                        mode: CliMode::requested_presentation(cli, interactive),
                    })
                    .await
                    .map_err(|error| error.to_string())?;
                for error in outcome.errors {
                    eprintln!(
                        "Extension project_trust error ({}): {}",
                        error.path, error.message
                    );
                }
                if let Some(decision) = outcome.decision {
                    let trusted = matches!(decision, JsProjectTrustDecision::Yes);
                    if outcome.remember {
                        project_trust
                            .save_decision(&config.cwd, trusted)
                            .map_err(|error| error.to_string())?;
                    }
                    hook_decision = Some(trusted);
                }
            }
        }
    }
    let trusted = match hook_decision {
        Some(trusted) => trusted,
        None => match project_trust
            .evaluate(&config.cwd)
            .map_err(|error| error.to_string())?
        {
            ProjectTrustEvaluation::Known(trusted) => trusted,
            ProjectTrustEvaluation::Ask(options) => {
                let tui_options: Vec<pi_tui_runtime::TrustOption> = options
                    .iter()
                    .map(|opt| pi_tui_runtime::TrustOption {
                        label: opt.label.clone(),
                    })
                    .collect();
                let selected = pi_tui_runtime::select_project_trust(
                    cli.fullscreen_enabled(),
                    &config.cwd,
                    &tui_options,
                )
                .await?;
                selected
                    .and_then(|index| options.get(index))
                    .map(|option| project_trust.apply_option(&config.cwd, option))
                    .transpose()
                    .map_err(|error| error.to_string())?
                    .unwrap_or(false)
            }
        },
    };
    project_trust
        .remember(&config.cwd, trusted)
        .map_err(|error| error.to_string())?;
    Ok(ResolvedProjectTrust {
        service: project_trust,
        requests: trust_requests,
        trusted,
    })
}
