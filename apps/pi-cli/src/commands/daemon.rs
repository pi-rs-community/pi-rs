use std::sync::Arc;

use pi_daemon::cli_host::{self, DaemonCliEnv, DaemonHostCommand};
use pi_daemon_cli::{AttachExit, AttachOptions, DaemonCommand, DaemonHostDispatcher};
use pi_js_plugin::JsPluginHost;

use crate::cli::{Cli, resolve_app_config};

fn build_daemon_env(cli: &Cli) -> DaemonCliEnv {
    let (config, config_error) = match resolve_app_config(cli) {
        Ok(cfg) => (Some(cfg), None),
        Err(err) => (None, Some(err)),
    };
    DaemonCliEnv {
        agent_dir: cli.agent_dir.clone(),
        cwd: cli.cwd.clone(),
        config,
        config_error,
        no_extensions: cli.no_extensions,
        no_mcp: cli.no_mcp,
        no_skills: cli.no_skills,
        no_prompt_templates: cli.no_prompt_templates,
        approve: cli.approve,
        no_approve: cli.no_approve,
        model: cli.model.clone(),
        provider: cli.provider.clone(),
        workspace: cli.workspace.clone(),
        native_plugins: cli.native_plugins.clone(),
        api_key: cli.api_key.clone(),
    }
}

struct CliDaemonHostDispatcher {
    env: DaemonCliEnv,
    js_host: Option<Arc<dyn JsPluginHost>>,
}

#[async_trait::async_trait]
impl DaemonHostDispatcher for CliDaemonHostDispatcher {
    async fn run_daemon(&self, command: &DaemonHostCommand) -> Result<i32, String> {
        cli_host::run_daemon(&self.env, command, self.js_host.clone()).await
    }

    async fn run_approve(
        &self,
        approval_id: &str,
        session_wide: bool,
        json: bool,
    ) -> Result<i32, String> {
        cli_host::run_approve(&self.env, approval_id, session_wide, json).await
    }

    async fn run_reject(
        &self,
        approval_id: &str,
        reason: Option<&str>,
        silent: bool,
        json: bool,
    ) -> Result<i32, String> {
        cli_host::run_reject(&self.env, approval_id, reason, silent, json).await
    }
}

pub(crate) async fn run_daemon(
    cli: &Cli,
    command: &DaemonCommand,
    js_host: Option<Arc<dyn JsPluginHost>>,
) -> Result<i32, String> {
    let dispatcher = CliDaemonHostDispatcher {
        env: build_daemon_env(cli),
        js_host,
    };
    pi_daemon_cli::dispatch_daemon_command(command, &dispatcher).await
}

pub(crate) async fn run_approve(
    cli: &Cli,
    approval_id: &str,
    session_wide: bool,
    json: bool,
) -> Result<i32, String> {
    let dispatcher = CliDaemonHostDispatcher {
        env: build_daemon_env(cli),
        js_host: None,
    };
    dispatcher
        .run_approve(approval_id, session_wide, json)
        .await
}

pub(crate) async fn run_reject(
    cli: &Cli,
    approval_id: &str,
    reason: Option<&str>,
    silent: bool,
    json: bool,
) -> Result<i32, String> {
    let dispatcher = CliDaemonHostDispatcher {
        env: build_daemon_env(cli),
        js_host: None,
    };
    dispatcher
        .run_reject(approval_id, reason, silent, json)
        .await
}

pub(crate) async fn run_attach(
    cli: &Cli,
    target: Option<&str>,
    takeover: bool,
    remote_ws_url: Option<&str>,
    bearer_token: Option<&str>,
) -> Result<AttachExit, String> {
    let agent_dir = cli
        .agent_dir
        .clone()
        .or_else(pi_coding::default_agent_dir)
        .ok_or_else(|| "cannot determine agent directory; pass --agent-dir".to_owned())?;
    let cwd = cli
        .cwd
        .clone()
        .or_else(|| std::env::current_dir().ok())
        .unwrap_or_else(|| std::path::PathBuf::from("."));
    let options = AttachOptions {
        agent_dir: agent_dir.clone(),
        remote_ws_url: remote_ws_url.map(ToOwned::to_owned),
        bearer_token: bearer_token.map(ToOwned::to_owned),
        target: target.map(ToOwned::to_owned),
        takeover,
        fullscreen: cli.fullscreen_enabled(),
    };
    let registries = pi_coding::builtin_tui_registries(&agent_dir, &cwd, cli.approve);
    pi_daemon_cli::run_attach(&options, registries).await
}
