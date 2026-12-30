//! Opt-in Always-On background daemon binary (`pi-daemon`) hosting channels, schedules,
//! `daemon.sock`, remote `WSS /v1/ws` gateway, and `attach`/`approve`/`reject` controls.

use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

pub mod cli;

use clap::{Parser, Subcommand};
use pi_daemon::cli_host::{self, DaemonCliEnv, DaemonHostCommand};
use pi_js_plugin::JsPluginHost;

pub use cli::{
    AttachExit, AttachOptions, DaemonCommand, DaemonDevicesAction, DaemonDevicesCommand,
    DaemonDreamAction, DaemonDreamSubcommand, DaemonHostDispatcher, DaemonServiceAction,
    DaemonServiceCommand, DaemonSignalsAction, DaemonSignalsCommand, DaemonWorktreeAction,
    DaemonWorktreeCommand, SessionTakeoverTarget, daemon_socket_path, dispatch_daemon_command,
    run_attach,
};

#[derive(Debug, Parser)]
#[command(
    name = "pi-daemon",
    version,
    about = "Pi Always-On background daemon, channels, schedule runner, and remote gateway"
)]
pub struct DaemonCli {
    #[command(subcommand)]
    pub command: DaemonCliCommand,

    /// Working directory override.
    #[arg(long, global = true)]
    pub cwd: Option<PathBuf>,

    /// Named multi-root workspace preset from <agent-dir>/workspaces.json.
    #[arg(long, value_name = "NAME", global = true)]
    pub workspace: Option<String>,

    /// Root for global skills, sessions, and daemon state (default: PI_AGENT_DIR or ~/.pi/agent).
    #[arg(long, env = "PI_AGENT_DIR", global = true)]
    pub agent_dir: Option<PathBuf>,

    /// Initial model override.
    #[arg(long, global = true)]
    pub model: Option<String>,

    /// Provider override paired with --model.
    #[arg(long, global = true)]
    pub provider: Option<String>,

    /// API key override.
    #[arg(long, hide_env_values = true, global = true)]
    pub api_key: Option<String>,

    /// Load a native plugin from a dynamic library or pi-plugin.toml. May be repeated.
    #[arg(long = "plugin", value_name = "PATH", global = true)]
    pub native_plugins: Vec<PathBuf>,

    /// Disable automatic JavaScript/TypeScript extension discovery and built-in extensions.
    #[arg(long, global = true)]
    pub no_extensions: bool,

    /// Disable configured MCP servers.
    #[arg(long, global = true)]
    pub no_mcp: bool,

    /// Disable automatic skill discovery.
    #[arg(long, global = true)]
    pub no_skills: bool,

    /// Disable automatic prompt template discovery.
    #[arg(long, global = true)]
    pub no_prompt_templates: bool,

    /// Disable startup network operations.
    #[arg(long, global = true)]
    pub offline: bool,

    /// Run one prompt non-interactively (forwarded on `attach --takeover`).
    #[arg(short = 'p', long, global = true)]
    pub print: bool,

    /// Trust project-local settings and resources without prompting.
    #[arg(short = 'a', long, conflicts_with = "no_approve", global = true)]
    pub approve: bool,

    /// Do not trust project-local settings or resources.
    #[arg(long, conflicts_with = "approve", global = true)]
    pub no_approve: bool,

    /// Use the terminal alternate screen (default).
    #[arg(long, global = true)]
    pub fullscreen: bool,

    /// Use main-screen mode instead of alternate screen.
    #[arg(long, global = true)]
    pub no_fullscreen: bool,
}

#[derive(Debug, Clone, Subcommand)]
pub enum DaemonCliCommand {
    /// Manage the Always-On daemon lifecycle (`run`, `start`, `stop`, `restart`, `status`, `pair`, `devices`, ...).
    #[command(flatten)]
    Daemon(DaemonCommand),
    /// Approve a deferred unattended daemon tool call and resume its sleeping session.
    Approve {
        /// Identifier of the pending approval (`PendingApproval.approval_id`).
        approval_id: String,
        /// Also persist the suggested safe rule into global `settings.json` `permissions.allow`.
        #[arg(long, alias = "remember")]
        session: bool,
        /// Render the approval resolution as machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Reject a deferred unattended daemon tool call and resume its sleeping session.
    Reject {
        /// Identifier of the pending approval (`PendingApproval.approval_id`).
        approval_id: String,
        /// Optional rejection reason forwarded to the resumed session.
        #[arg(long)]
        reason: Option<String>,
        /// Dismiss the approval as rejected without waking the sleeping session.
        #[arg(long)]
        silent: bool,
        /// Render the rejection resolution as machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Attach a lightweight console to a background daemon session or take over its worktree locally.
    Attach {
        /// Session ID, ID prefix, `latest`, or `<channel>:<conversation>[:<thread>]`. Omit to pick interactively.
        #[arg(value_name = "SESSION_OR_THREAD")]
        target: Option<String>,
        /// Release the daemon session lease and resume the session locally in-process inside its worktree.
        #[arg(long)]
        takeover: bool,
        /// Remote Gateway WebSocket URL (`ws://...` or `wss://.../v1/ws`) instead of local `daemon.sock`.
        #[arg(long, value_name = "WS_URL")]
        url: Option<String>,
        /// Remote Gateway device bearer token or one-time WebSocket ticket (`wst_...`).
        #[arg(long, env = "PI_REMOTE_TOKEN", hide_env_values = true)]
        token: Option<String>,
    },
}

fn strip_optional_daemon_prefix(args: Vec<OsString>) -> Vec<OsString> {
    let mut out = Vec::with_capacity(args.len());
    let mut iter = args.into_iter();
    if let Some(prog) = iter.next() {
        out.push(prog);
    }
    let mut consumes_next = false;
    let mut seen_positional = false;
    for arg in iter {
        if consumes_next {
            consumes_next = false;
            out.push(arg);
            continue;
        }
        if !seen_positional {
            if let Some(s) = arg.to_str() {
                if s == "daemon" {
                    seen_positional = true;
                    continue;
                }
                if let Some(long) = s.strip_prefix("--") {
                    let (name, has_eq) = long
                        .split_once('=')
                        .map_or((long, false), |(n, _)| (n, true));
                    if !has_eq
                        && matches!(
                            name,
                            "cwd"
                                | "workspace"
                                | "agent-dir"
                                | "model"
                                | "provider"
                                | "api-key"
                                | "plugin"
                        )
                    {
                        consumes_next = true;
                    }
                    out.push(arg);
                    continue;
                }
                if s.starts_with('-') {
                    out.push(arg);
                    continue;
                }
            }
            seen_positional = true;
        }
        out.push(arg);
    }
    out
}

static SCRUBBED_API_KEY_OVERRIDE: OnceLock<Option<String>> = OnceLock::new();

/// Captures `PI_API_KEY_OVERRIDE` into process-local memory and removes it from the process
/// environment so child shell/tool processes never inherit it.
///
/// # Safety
/// Must be called on the main thread before spawning the Tokio runtime or any background threads.
pub unsafe fn scrub_api_key_override_env() {
    let captured = std::env::var(pi_coding::PI_API_KEY_OVERRIDE_ENV)
        .ok()
        .map(|val| val.trim().to_owned())
        .filter(|val| !val.is_empty());
    // SAFETY: caller guarantees single-threaded startup before any worker threads exist.
    unsafe {
        std::env::remove_var(pi_coding::PI_API_KEY_OVERRIDE_ENV);
    }
    let _ = SCRUBBED_API_KEY_OVERRIDE.set(captured);
}

fn resolve_api_key_override(explicit: Option<&str>) -> Option<String> {
    explicit
        .map(str::trim)
        .filter(|k| !k.is_empty())
        .map(ToOwned::to_owned)
        .or_else(|| {
            std::env::var(pi_coding::PI_API_KEY_OVERRIDE_ENV)
                .ok()
                .map(|val| val.trim().to_owned())
                .filter(|val| !val.is_empty())
        })
        .or_else(|| SCRUBBED_API_KEY_OVERRIDE.get().cloned().flatten())
}

fn resolve_daemon_config(cli: &DaemonCli) -> Result<pi_coding::Config, String> {
    let agent_dir = cli
        .agent_dir
        .clone()
        .or_else(pi_coding::default_agent_dir)
        .ok_or_else(|| "cannot determine agent directory; pass --agent-dir".to_string())?;
    let cwd = match &cli.cwd {
        Some(path) => std::fs::canonicalize(path)
            .map_err(|err| format!("cannot access cwd {}: {err}", path.display()))?,
        None => std::fs::canonicalize(".").map_err(|err| format!("cannot access cwd .: {err}"))?,
    };
    let mut config = pi_coding::Config::new(cwd, agent_dir);
    config.workspace_preset = cli.workspace.clone();
    config.model = cli.model.clone().filter(|m| !m.trim().is_empty());
    config.requested_provider = cli.provider.clone().filter(|p| !p.trim().is_empty());
    config.provider = config
        .requested_provider
        .clone()
        .unwrap_or_else(|| "openai-compatible".to_string());
    config.api_key = resolve_api_key_override(cli.api_key.as_deref()).or_else(|| {
        (config.provider == "openai-compatible")
            .then(|| std::env::var("OPENAI_API_KEY").ok())
            .flatten()
            .filter(|k| !k.trim().is_empty())
    });
    config.trust_override = cli
        .approve
        .then_some(true)
        .or(cli.no_approve.then_some(false));
    config.native_plugins = cli.native_plugins.clone();
    config.discover_extensions = !cli.no_extensions;
    config.load_mcp_config = !cli.no_mcp && !cli.no_extensions;
    config.discover_skills = !cli.no_skills;
    config.discover_prompt_templates = !cli.no_prompt_templates;
    config.offline = cli.offline
        || std::env::var("PI_OFFLINE").is_ok_and(|value| {
            value == "1" || value.eq_ignore_ascii_case("true") || value.eq_ignore_ascii_case("yes")
        });
    Ok(config)
}

fn build_daemon_env(cli: &DaemonCli) -> DaemonCliEnv {
    let (config, config_error) = match resolve_daemon_config(cli) {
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
        api_key: resolve_api_key_override(cli.api_key.as_deref()),
    }
}

struct StandaloneDaemonDispatcher {
    env: DaemonCliEnv,
    js_host: Option<Arc<dyn JsPluginHost>>,
}

#[async_trait::async_trait]
impl DaemonHostDispatcher for StandaloneDaemonDispatcher {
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

fn find_sibling_or_path_pi() -> PathBuf {
    if let Some(explicit) = std::env::var_os("PI_BIN")
        && !explicit.is_empty()
    {
        return PathBuf::from(explicit);
    }
    let bin_name = if cfg!(windows) { "pi.exe" } else { "pi" };
    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        let sibling = dir.join(bin_name);
        if sibling.is_file() {
            return sibling;
        }
    }
    PathBuf::from(bin_name)
}

fn build_takeover_pi_command(
    cli: &DaemonCli,
    resume_target: SessionTakeoverTarget,
) -> (PathBuf, std::process::Command) {
    let pi_bin = find_sibling_or_path_pi();
    let mut cmd = std::process::Command::new(&pi_bin);
    if let Some(agent_dir) = &cli.agent_dir {
        cmd.arg("--agent-dir").arg(agent_dir);
    }
    let cwd = resume_target.worktree_path.unwrap_or(resume_target.cwd);
    cmd.arg("--cwd").arg(&cwd);
    if cli.offline {
        cmd.arg("--offline");
    }
    if cli.print {
        cmd.arg("--print");
    }
    if cli.no_extensions {
        cmd.arg("--no-extensions");
    }
    if cli.no_mcp {
        cmd.arg("--no-mcp");
    }
    if cli.no_skills {
        cmd.arg("--no-skills");
    }
    if cli.no_prompt_templates {
        cmd.arg("--no-prompt-templates");
    }
    if cli.approve {
        cmd.arg("--approve");
    }
    if cli.no_approve {
        cmd.arg("--no-approve");
    }
    if let Some(model) = &cli.model {
        cmd.arg("--model").arg(model);
    }
    if let Some(provider) = &cli.provider {
        cmd.arg("--provider").arg(provider);
    }
    if let Some(api_key) = resolve_api_key_override(cli.api_key.as_deref()) {
        cmd.env(pi_coding::PI_API_KEY_OVERRIDE_ENV, api_key);
    }
    for plugin in &cli.native_plugins {
        cmd.arg("--plugin").arg(plugin);
    }
    if let Some(storage_key) = resume_target.storage_key {
        let path = PathBuf::from(&storage_key);
        if path.is_file() {
            cmd.arg("--session").arg(path);
        } else {
            cmd.arg("--session-id").arg(storage_key);
        }
    }
    (pi_bin, cmd)
}

fn exec_takeover_in_pi(
    cli: &DaemonCli,
    resume_target: SessionTakeoverTarget,
) -> Result<i32, String> {
    let (pi_bin, mut cmd) = build_takeover_pi_command(cli, resume_target);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        let err = cmd.exec();
        Err(format!(
            "failed to exec `{}` for local session takeover: {err}",
            pi_bin.display()
        ))
    }
    #[cfg(not(unix))]
    {
        let status = cmd.status().map_err(|err| {
            format!(
                "failed to launch `{}` for local session takeover: {err}",
                pi_bin.display()
            )
        })?;
        Ok(status.code().unwrap_or(1))
    }
}

pub async fn run_from_env_with_exit_code() -> Result<i32, String> {
    let raw_args: Vec<OsString> = std::env::args_os().collect();
    let normalized = strip_optional_daemon_prefix(raw_args);
    let cli = DaemonCli::parse_from(normalized);
    run_cli(cli, None).await
}

pub async fn run_cli(
    cli: DaemonCli,
    js_host: Option<Arc<dyn JsPluginHost>>,
) -> Result<i32, String> {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    let dispatcher = StandaloneDaemonDispatcher {
        env: build_daemon_env(&cli),
        js_host,
    };

    match &cli.command {
        DaemonCliCommand::Daemon(command) => dispatch_daemon_command(command, &dispatcher).await,
        DaemonCliCommand::Approve {
            approval_id,
            session,
            json,
        } => dispatcher.run_approve(approval_id, *session, *json).await,
        DaemonCliCommand::Reject {
            approval_id,
            reason,
            silent,
            json,
        } => {
            dispatcher
                .run_reject(approval_id, reason.as_deref(), *silent, *json)
                .await
        }
        DaemonCliCommand::Attach {
            target,
            takeover,
            url,
            token,
        } => {
            let agent_dir = cli
                .agent_dir
                .clone()
                .or_else(pi_coding::default_agent_dir)
                .ok_or_else(|| "cannot determine agent directory; pass --agent-dir".to_owned())?;
            let cwd = cli
                .cwd
                .clone()
                .or_else(|| std::env::current_dir().ok())
                .unwrap_or_else(|| PathBuf::from("."));
            let options = AttachOptions {
                agent_dir: agent_dir.clone(),
                remote_ws_url: url.clone(),
                bearer_token: token.clone(),
                target: target.clone(),
                takeover: *takeover,
                fullscreen: cli.fullscreen || !cli.no_fullscreen,
            };
            let registries = pi_coding::builtin_tui_registries(&agent_dir, &cwd, cli.approve);
            match run_attach(&options, registries).await? {
                AttachExit::Detached => Ok(0),
                AttachExit::Takeover(resume_target) => exec_takeover_in_pi(&cli, resume_target),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_both_direct_and_prefixed_daemon_subcommands() {
        let direct = DaemonCli::try_parse_from(strip_optional_daemon_prefix(vec![
            "pi-daemon".into(),
            "status".into(),
            "--json".into(),
        ]))
        .expect("parse direct status");
        assert!(matches!(
            direct.command,
            DaemonCliCommand::Daemon(DaemonCommand::Status { json: true })
        ));

        let prefixed = DaemonCli::try_parse_from(strip_optional_daemon_prefix(vec![
            "pi-daemon".into(),
            "--agent-dir".into(),
            "/tmp/a".into(),
            "daemon".into(),
            "status".into(),
            "--json".into(),
        ]))
        .expect("parse prefixed daemon status");
        assert_eq!(prefixed.agent_dir, Some(PathBuf::from("/tmp/a")));
        assert!(matches!(
            prefixed.command,
            DaemonCliCommand::Daemon(DaemonCommand::Status { json: true })
        ));

        let attach = DaemonCli::try_parse_from(strip_optional_daemon_prefix(vec![
            "pi-daemon".into(),
            "attach".into(),
            "latest".into(),
            "--takeover".into(),
        ]))
        .expect("parse attach");
        assert!(matches!(
            attach.command,
            DaemonCliCommand::Attach {
                target: Some(_),
                takeover: true,
                ..
            }
        ));
    }

    #[test]
    fn parses_daemon_dream_subcommands() {
        let parse = |args: &[&str]| {
            let mut argv: Vec<OsString> = vec!["pi-daemon".into()];
            argv.extend(args.iter().map(OsString::from));
            DaemonCli::try_parse_from(strip_optional_daemon_prefix(argv)).expect("parse pi-daemon")
        };

        assert!(matches!(
            parse(&[
                "daemon",
                "dream",
                "--force",
                "--focus",
                "rust build",
                "--dry-run",
                "--json"
            ])
            .command,
            DaemonCliCommand::Daemon(DaemonCommand::Dream {
                subcommand: None,
                force: true,
                focus: Some(ref f),
                dry_run: true,
                json: true,
            }) if f == "rust build"
        ));
        assert!(matches!(
            parse(&["daemon", "dream", "status", "--json"]).command,
            DaemonCliCommand::Daemon(DaemonCommand::Dream {
                subcommand: Some(DaemonDreamSubcommand::Status { json: true }),
                ..
            })
        ));
        assert!(matches!(
            parse(&["daemon", "dream", "apply", "run-1"]).command,
            DaemonCliCommand::Daemon(DaemonCommand::Dream {
                subcommand: Some(DaemonDreamSubcommand::Apply {
                    ref run_id,
                    json: false
                }),
                ..
            }) if run_id == "run-1"
        ));
        assert!(matches!(
            parse(&["daemon", "dream", "discard", "run-1"]).command,
            DaemonCliCommand::Daemon(DaemonCommand::Dream {
                subcommand: Some(DaemonDreamSubcommand::Discard {
                    ref run_id,
                    json: false
                }),
                ..
            }) if run_id == "run-1"
        ));
        assert!(matches!(
            parse(&["daemon", "dream", "history"]).command,
            DaemonCliCommand::Daemon(DaemonCommand::Dream {
                subcommand: Some(DaemonDreamSubcommand::History { json: false }),
                ..
            })
        ));
        assert!(matches!(
            parse(&["daemon", "dream", "rollback", "3"]).command,
            DaemonCliCommand::Daemon(DaemonCommand::Dream {
                subcommand: Some(DaemonDreamSubcommand::Rollback {
                    target_revision: Some(3),
                    json: false
                }),
                ..
            })
        ));
    }

    #[test]
    fn takeover_command_passes_api_key_via_env_override_without_exposing_cli_argv() {
        let dir = tempfile::tempdir().unwrap();
        let cli = DaemonCli::try_parse_from(strip_optional_daemon_prefix(vec![
            "pi-daemon".into(),
            "--agent-dir".into(),
            dir.path().into(),
            "--provider".into(),
            "anthropic".into(),
            "--api-key".into(),
            "sk-ant-secret-takeover".into(),
            "attach".into(),
            "sess-123".into(),
            "--takeover".into(),
        ]))
        .expect("parse takeover cli");

        let cfg = resolve_daemon_config(&cli).expect("resolve daemon config");
        assert_eq!(cfg.provider, "anthropic");
        assert_eq!(cfg.api_key.as_deref(), Some("sk-ant-secret-takeover"));

        let (_pi_bin, cmd) = build_takeover_pi_command(
            &cli,
            SessionTakeoverTarget {
                session_id: "sess-123".into(),
                storage_key: Some("sess-123".into()),
                cwd: dir.path().to_path_buf(),
                worktree_path: None,
                branch: None,
            },
        );
        let argv: Vec<String> = cmd
            .get_args()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect();
        assert!(
            !argv
                .iter()
                .any(|arg| arg == "--api-key" || arg.contains("sk-ant-secret-takeover")),
            "takeover argv must never expose --api-key secret: {argv:?}"
        );
        let envs: Vec<(String, Option<String>)> = cmd
            .get_envs()
            .map(|(k, v)| {
                (
                    k.to_string_lossy().into_owned(),
                    v.map(|val| val.to_string_lossy().into_owned()),
                )
            })
            .collect();
        assert!(
            envs.contains(&(
                pi_coding::PI_API_KEY_OVERRIDE_ENV.to_owned(),
                Some("sk-ant-secret-takeover".to_owned()),
            )),
            "takeover command must pass secret via PI_API_KEY_OVERRIDE env: {envs:?}"
        );
    }
}
