//! Daemon CLI host operations (`start`, `run`, `service`, `status`, `stop`, `reload`, `pair`,
//! `devices`, `handoff`, `worktree`, `dream`, `logs`, `doctor`, `signals`, `approve`, `reject`)
//! owned directly by `pi-daemon` with zero `clap` or TUI dependencies.

mod daemon;
mod doctor;
mod doctor_budget;
mod ops;
mod pairing;
pub mod qr;
mod service;
mod service_platform;
mod signals;
mod supervisor;

use std::path::{Path, PathBuf};

use pi_coding::{ProjectTrustEvaluation, ProjectTrustService};
use pi_settings::{SettingsContext, SettingsManager};

pub use daemon::{run_approve, run_daemon, run_reject};
pub use pi_daemon_store::{
    DaemonDevicesAction, DaemonDreamAction, DaemonHostCommand, DaemonServiceAction,
    DaemonSignalsAction, DaemonWorktreeAction,
};

/// Plain, `clap`-free CLI environment passed into `pi-daemon::cli_host`.
#[derive(Debug, Clone, Default)]
pub struct DaemonCliEnv {
    pub agent_dir: Option<PathBuf>,
    pub cwd: Option<PathBuf>,
    pub config: Option<pi_coding::Config>,
    pub config_error: Option<String>,
    pub no_extensions: bool,
    pub no_mcp: bool,
    pub no_skills: bool,
    pub no_prompt_templates: bool,
    pub approve: bool,
    pub no_approve: bool,
    pub model: Option<String>,
    pub provider: Option<String>,
    pub workspace: Option<String>,
    pub native_plugins: Vec<PathBuf>,
    pub api_key: Option<String>,
}

impl DaemonCliEnv {
    pub fn resolve_config(&self) -> Result<pi_coding::Config, String> {
        if let Some(ref cfg) = self.config {
            return Ok(cfg.clone());
        }
        if let Some(ref err) = self.config_error {
            return Err(err.clone());
        }
        let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
        let agent_dir = self
            .agent_dir
            .clone()
            .or_else(pi_coding::default_agent_dir)
            .ok_or_else(|| "cannot determine agent directory; pass --agent-dir".to_owned())?;
        let mut config = pi_coding::Config::new(cwd, agent_dir);
        config.api_key = self
            .api_key
            .as_deref()
            .map(str::trim)
            .filter(|k| !k.is_empty())
            .map(ToOwned::to_owned)
            .or_else(|| {
                std::env::var(pi_coding::PI_API_KEY_OVERRIDE_ENV)
                    .ok()
                    .map(|k| k.trim().to_owned())
                    .filter(|k| !k.is_empty())
            });
        Ok(config)
    }
}

pub(crate) fn resolve_app_config(cli: &DaemonCliEnv) -> Result<pi_coding::Config, String> {
    cli.resolve_config()
}

pub(crate) fn evaluate_noninteractive_project_trust(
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
