use std::collections::BTreeSet;
use std::fs;
use std::io::{Read, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::{Duration, Instant};

use crate::{
    DaemonError, DaemonIpcClient, DaemonLogOptions, DaemonLogWriter, DaemonReloadController,
    DaemonRuntime, DaemonRuntimeConfig, DaemonSessionHost, DaemonSessionRunner, DaemonStore,
    DreamOutcomeStatus, DreamingConfig, EXIT_FATAL_STORAGE, EXIT_INSECURE_PATH, EXIT_INVALID_INPUT,
    GlobalTimerTicker, InteractiveSessionManager, LOCAL_WEBHOOK_CHANNEL_ID,
    LocalWebhookChannelPlugin, LocalWebhookOptions, OwnerPermissionMode, PairingService,
    PermissionConfig, PermissionRuleSet, PrivateDaemonDir, RemoteAuthService, RemoteDeviceRole,
    RemoteGateway, RemoteGatewayConfig, RemoteTlsConfig, SignalConfig, SignalRouter,
    StagedDaemonReload, SupervisorOptions, WorkerExit, exit_code_for_daemon_error,
    load_signals_config, redact_sensitive_text, run_supervisor_with_options,
};
use pi_channel_sdk::{
    ChannelLogLevel, ChannelLogSink, ChannelPlugin, ChannelPluginDriver, ChannelPluginFactory,
    ThreadKey,
};
use pi_coding::{CodingHostContext, WorkspaceSpec, attach_coding_environment};
use pi_core::Environment;
use pi_plugin::{AbortHandle, PrepareContext, PrepareError};
use pi_plugin_feishu::{FEISHU_CHANNEL_ID, FeishuCardMode, FeishuChannelPlugin, FeishuOptions};
use pi_plugin_manager::loader::{NativePluginLoader, NativePluginLoaderOptions};
use pi_plugin_memory::{DreamingConfigOverrides, WikiMemoryConfig, load_wiki_memory_config};
use pi_settings::{SettingsContext, SettingsManager};
use serde_json::json;

use super::{
    DaemonCliEnv, DaemonDevicesAction, DaemonDreamAction, DaemonHostCommand, DaemonWorktreeAction,
    evaluate_noninteractive_project_trust, resolve_app_config,
};

#[derive(Debug, Clone, Default)]
struct RemoteStartOptions {
    addr: Option<SocketAddr>,
    tls_cert: Option<PathBuf>,
    tls_key: Option<PathBuf>,
    tls_auto: bool,
    no_bonjour: bool,
    routes: Vec<String>,
    allow_roots: Vec<PathBuf>,
}

impl RemoteStartOptions {
    fn validate(&self) -> Result<(), String> {
        if self.tls_cert.is_some() != self.tls_key.is_some() {
            return Err(
                "both `--remote-tls-cert` and `--remote-tls-key` must be provided together"
                    .to_owned(),
            );
        }
        if self.tls_auto && self.tls_cert.is_some() {
            return Err(
                "`--remote-tls-auto` cannot be combined with `--remote-tls-cert` / `--remote-tls-key`"
                    .to_owned(),
            );
        }
        if self.addr.is_none()
            && (self.tls_cert.is_some()
                || self.tls_auto
                || self.no_bonjour
                || !self.routes.is_empty()
                || !self.allow_roots.is_empty())
        {
            return Err(
                "`--remote-addr` is required when using `--remote-tls-*`, `--remote-no-bonjour`, `--remote-route`, or `--remote-allow-root`"
                    .to_owned(),
            );
        }
        Ok(())
    }

    fn to_gateway_config(
        &self,
        agent_dir: &Path,
    ) -> Result<Option<RemoteGatewayConfig>, crate::DaemonError> {
        let Some(bind_addr) = self.addr else {
            return Ok(None);
        };
        let tls = match (&self.tls_cert, &self.tls_key) {
            (Some(cert), Some(key)) => Some(RemoteTlsConfig {
                cert_pem_path: cert.clone(),
                key_pem_path: key.clone(),
            }),
            _ if self.tls_auto => {
                let mut san_entries = self.routes.clone();
                san_entries.push(bind_addr.ip().to_string());
                Some(crate::ensure_self_signed_tls(agent_dir, &san_entries)?)
            }
            _ => None,
        };
        let advertise_bonjour = !self.no_bonjour && !bind_addr.ip().is_loopback();
        Ok(Some(RemoteGatewayConfig {
            bind_addr,
            advertised_routes: self.routes.clone(),
            allowed_roots: self.allow_roots.clone(),
            blobs_dir: agent_dir.join("daemon").join("remote-blobs"),
            tls,
            advertise_bonjour,
        }))
    }
}

const STARTUP_WAIT_TIMEOUT: Duration = Duration::from_secs(10);
const STOP_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const STARTUP_STDERR_MAX_BYTES: usize = 64 * 1024;

pub async fn run_daemon(
    cli: &DaemonCliEnv,
    command: &DaemonHostCommand,
    js_host: Option<Arc<dyn pi_js_plugin::JsPluginHost>>,
) -> Result<i32, String> {
    match command {
        DaemonHostCommand::Start {
            webhook_addr,
            webhook_secret,
            idle_ttl_ms,
            permission_mode,
            remote_addr,
            remote_tls_cert,
            remote_tls_key,
            remote_tls_auto,
            remote_no_bonjour,
            remote_routes,
            remote_allow_roots,
            direct,
            json,
        } => {
            let parsed_mode = parse_optional_permission_mode(permission_mode.as_deref())?;
            let remote = RemoteStartOptions {
                addr: *remote_addr,
                tls_cert: remote_tls_cert.clone(),
                tls_key: remote_tls_key.clone(),
                tls_auto: *remote_tls_auto,
                no_bonjour: *remote_no_bonjour,
                routes: remote_routes.clone(),
                allow_roots: remote_allow_roots.clone(),
            };
            remote.validate()?;
            run_start(
                cli,
                *webhook_addr,
                webhook_secret.as_deref(),
                *idle_ttl_ms,
                parsed_mode,
                remote,
                *direct,
                *json,
            )
            .await
        }
        DaemonHostCommand::Run {
            no_supervisor,
            service_managed,
            webhook_addr,
            webhook_secret,
            idle_ttl_ms,
            permission_mode,
            remote_addr,
            remote_tls_cert,
            remote_tls_key,
            remote_tls_auto,
            remote_no_bonjour,
            remote_routes,
            remote_allow_roots,
        } => {
            let parsed_mode = parse_optional_permission_mode(permission_mode.as_deref())?;
            let remote = RemoteStartOptions {
                addr: *remote_addr,
                tls_cert: remote_tls_cert.clone(),
                tls_key: remote_tls_key.clone(),
                tls_auto: *remote_tls_auto,
                no_bonjour: *remote_no_bonjour,
                routes: remote_routes.clone(),
                allow_roots: remote_allow_roots.clone(),
            };
            remote.validate()?;
            run_foreground(
                cli,
                *no_supervisor,
                *service_managed,
                *webhook_addr,
                webhook_secret.as_deref(),
                *idle_ttl_ms,
                parsed_mode,
                remote,
                js_host,
            )
            .await
        }
        DaemonHostCommand::Service { command } => {
            super::service::run_daemon_service(cli, command).await
        }
        DaemonHostCommand::Status { json } => run_status(cli, *json).await,
        DaemonHostCommand::Stop { json } => run_stop(cli, *json).await,
        DaemonHostCommand::Reload { json } => run_reload(cli, *json).await,
        DaemonHostCommand::Pair {
            channel_id,
            device,
            role,
            allow_admin_pair,
            list,
            json,
        } => {
            run_pair(
                cli,
                channel_id.as_deref(),
                *device,
                role,
                *allow_admin_pair,
                *list,
                *json,
            )
            .await
        }
        DaemonHostCommand::Devices {
            command,
            include_revoked,
            json,
        } => run_devices(cli, command.as_ref(), *include_revoked, *json).await,
        DaemonHostCommand::Handoff {
            session,
            to,
            target_thread,
            json,
        } => {
            let raw_thread = to.as_deref().or(target_thread.as_deref()).ok_or_else(|| {
                "target thread is required: pass `--to <channel>:<conversation>[:<thread>]`"
                    .to_owned()
            })?;
            run_handoff(cli, session, raw_thread, *json).await
        }
        DaemonHostCommand::Worktree { command, json } => {
            run_worktree(cli, command.as_ref(), *json).await
        }
        DaemonHostCommand::Dream {
            subcommand,
            force,
            focus,
            dry_run,
            json,
        } => {
            run_dream_command(
                cli,
                subcommand.as_ref(),
                *force,
                focus.as_deref(),
                *dry_run,
                *json,
            )
            .await
        }
        DaemonHostCommand::Logs { lines, follow } => {
            super::ops::run_logs(cli, *lines, *follow).await
        }
        DaemonHostCommand::Doctor { online, json } => {
            super::ops::run_doctor(cli, *online, *json).await
        }
        DaemonHostCommand::Signals { command } => {
            super::signals::run_daemon_signals(cli, command).await
        }
    }
}

pub async fn run_approve(
    cli: &DaemonCliEnv,
    approval_id: &str,
    session_wide: bool,
    json_output: bool,
) -> Result<i32, String> {
    let agent_dir = resolve_agent_dir_only(cli)?;
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);
    let (resolution, wake_receipt_id) = client
        .approve_with_scope(approval_id, Some("cli:owner".to_owned()), session_wide)
        .await
        .map_err(|err| format_ipc_error(&agent_dir, err))?;

    if json_output {
        let payload = json!({
            "approval": resolution.approval,
            "grant": resolution.grant,
            "wakeReceiptId": wake_receipt_id,
            "sessionWide": session_wide,
        });
        println!(
            "{}",
            serde_json::to_string_pretty(&payload).map_err(|e| e.to_string())?
        );
    } else if session_wide {
        if let Some(rule) = resolution
            .approval
            .resolution_note
            .as_deref()
            .and_then(|note| note.strip_prefix("remembered rule: "))
        {
            println!(
                "Approved {} for tool `{}` on session {} (remembered `{rule}` in settings.json; session woken).",
                resolution.approval.approval_id,
                resolution.approval.tool_name,
                resolution.approval.session_id
            );
        } else {
            println!(
                "Approved {} for tool `{}` on session {} (session-wide tool grant minted; session woken).",
                resolution.approval.approval_id,
                resolution.approval.tool_name,
                resolution.approval.session_id
            );
        }
    } else {
        println!(
            "Approved {} for tool `{}` on session {} (one-time grant minted; session woken).",
            resolution.approval.approval_id,
            resolution.approval.tool_name,
            resolution.approval.session_id
        );
    }
    Ok(0)
}

pub async fn run_reject(
    cli: &DaemonCliEnv,
    approval_id: &str,
    reason: Option<&str>,
    silent: bool,
    json_output: bool,
) -> Result<i32, String> {
    let agent_dir = resolve_agent_dir_only(cli)?;
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);
    let (resolution, wake_receipt_id) = client
        .reject_with_wake(
            approval_id,
            reason.map(str::to_owned),
            Some("cli:owner".to_owned()),
            !silent,
        )
        .await
        .map_err(|err| format_ipc_error(&agent_dir, err))?;

    if json_output {
        let payload = json!({
            "approval": resolution.approval,
            "wakeReceiptId": wake_receipt_id,
            "silent": silent,
        });
        println!(
            "{}",
            serde_json::to_string_pretty(&payload).map_err(|e| e.to_string())?
        );
    } else if silent {
        println!(
            "Dismissed {} for tool `{}` on session {} silently (session not woken).",
            resolution.approval.approval_id,
            resolution.approval.tool_name,
            resolution.approval.session_id
        );
    } else {
        println!(
            "Rejected {} for tool `{}` on session {} (session woken).",
            resolution.approval.approval_id,
            resolution.approval.tool_name,
            resolution.approval.session_id
        );
    }
    Ok(0)
}

pub(super) fn resolve_agent_dir_only(cli: &DaemonCliEnv) -> Result<PathBuf, String> {
    cli.agent_dir
        .clone()
        .or_else(pi_coding::default_agent_dir)
        .ok_or_else(|| "cannot determine agent directory; pass --agent-dir".to_owned())
}

pub(super) fn format_ipc_error(agent_dir: &Path, err: DaemonError) -> String {
    let sock_path = agent_dir.join("daemon").join("daemon.sock");
    match err {
        DaemonError::Io(io_err)
            if matches!(
                io_err.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
            ) =>
        {
            format!(
                "daemon is not running (socket {} unavailable: {io_err}); start it with `pi daemon start`",
                sock_path.display()
            )
        }
        other => other.to_string(),
    }
}

pub(crate) fn parse_thread_key(raw: &str) -> Result<ThreadKey, String> {
    let trimmed = raw.trim();
    let mut parts = trimmed.splitn(3, ':');
    let channel_id = parts
        .next()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            format!("invalid thread {raw:?}; expected `<channel>:<conversation>[:<thread>]`")
        })?;
    let conversation_id = parts
        .next()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            format!("invalid thread {raw:?}; expected `<channel>:<conversation>[:<thread>]`")
        })?;
    let thread_id = parts
        .next()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    Ok(ThreadKey {
        channel_id: channel_id.to_owned(),
        conversation_id: conversation_id.to_owned(),
        thread_id,
    })
}

pub(super) fn resolve_spawn_executable_with_inputs(
    prefer_js_host: bool,
    native_bin_env: Option<&str>,
    script_entrypoint_env: Option<&str>,
    current_exe: &Path,
) -> (PathBuf, Vec<String>) {
    let exe_stem = current_exe
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    let node_entrypoint = (exe_stem == "node" || exe_stem == "tsx")
        .then(|| {
            script_entrypoint_env
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned)
        })
        .flatten();

    if prefer_js_host && let Some(script) = node_entrypoint.clone() {
        return (current_exe.to_path_buf(), vec![script]);
    }

    if let Some(trimmed) = native_bin_env.map(str::trim).filter(|s| !s.is_empty()) {
        let path = PathBuf::from(trimmed);
        if path.is_file() {
            return (path, Vec::new());
        }
    }

    if let Some(script) = node_entrypoint {
        return (current_exe.to_path_buf(), vec![script]);
    }

    (current_exe.to_path_buf(), Vec::new())
}

pub(super) fn resolve_spawn_executable(
    prefer_js_host: bool,
) -> Result<(PathBuf, Vec<String>), String> {
    let current_exe =
        std::env::current_exe().map_err(|err| format!("cannot locate pi executable: {err}"))?;
    let native_bin = std::env::var("PI_RS_NATIVE_BIN").ok();
    let script_entry = std::env::var("PI_CLI_SCRIPT_ENTRYPOINT").ok();
    Ok(resolve_spawn_executable_with_inputs(
        prefer_js_host,
        native_bin.as_deref(),
        script_entry.as_deref(),
        &current_exe,
    ))
}

struct StartupStderrCapture {
    buf: Arc<Mutex<Vec<u8>>>,
    done: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl StartupStderrCapture {
    fn spawn(mut stderr: std::process::ChildStderr) -> Self {
        let buf = Arc::new(Mutex::new(Vec::new()));
        let done = Arc::new(AtomicBool::new(false));
        let buf_bg = Arc::clone(&buf);
        let done_bg = Arc::clone(&done);
        let handle = std::thread::spawn(move || {
            let mut chunk = [0_u8; 4096];
            loop {
                match stderr.read(&mut chunk) {
                    Ok(0) => break,
                    Ok(n) => {
                        let mut guard = buf_bg
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        if guard.len() < STARTUP_STDERR_MAX_BYTES {
                            let remaining = STARTUP_STDERR_MAX_BYTES - guard.len();
                            let take = n.min(remaining);
                            guard.extend_from_slice(&chunk[..take]);
                        }
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(_) => break,
                }
            }
            done_bg.store(true, Ordering::Release);
        });
        Self {
            buf,
            done,
            handle: Some(handle),
        }
    }

    fn finish_and_read(mut self, wait_limit: Duration) -> String {
        let deadline = Instant::now() + wait_limit;
        while !self.done.load(Ordering::Acquire) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        if self.done.load(Ordering::Acquire)
            && let Some(handle) = self.handle.take()
        {
            let _ = handle.join();
        }
        let guard = self
            .buf
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        String::from_utf8_lossy(&guard).trim().to_owned()
    }
}

fn format_startup_failure_diagnostic(captured_stderr: String, log_path: &Path) -> String {
    if !captured_stderr.is_empty() {
        return captured_stderr;
    }
    fs::read_to_string(log_path)
        .unwrap_or_default()
        .lines()
        .rev()
        .take(15)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect::<Vec<_>>()
        .join("\n")
}

#[allow(clippy::too_many_arguments)]
async fn run_start(
    cli: &DaemonCliEnv,
    webhook_addr: Option<SocketAddr>,
    webhook_secret: Option<&str>,
    idle_ttl_ms: Option<u64>,
    permission_mode: Option<OwnerPermissionMode>,
    remote: RemoteStartOptions,
    direct: bool,
    json_output: bool,
) -> Result<i32, String> {
    let config = resolve_app_config(cli)?;
    if !direct && super::service::is_service_installed(&config.agent_dir) {
        if !json_output
            && (webhook_addr.is_some()
                || webhook_secret.is_some()
                || idle_ttl_ms.is_some()
                || permission_mode.is_some()
                || remote.addr.is_some())
        {
            eprintln!(
                "note: delegating to installed OS service; pass `--direct` to start with one-off CLI overrides"
            );
        }
        return super::service::run_service_start(cli, json_output).await;
    }

    let client = DaemonIpcClient::for_agent_dir(&config.agent_dir);

    // Validate `<agent_dir>` (`/` / `$HOME` / `..` / ancestor symlinks / `0700` permissions) and
    // verify `daemon.lock` is unheld BEFORE probing sockets or spawning any subprocess.
    // `DaemonLogWriter` inside `run_single_daemon_worker` exclusively owns opening and rotating `daemon.log`.
    let dir = match PrivateDaemonDir::open(&config.agent_dir) {
        Ok(dir) => dir,
        Err(DaemonError::AlreadyRunning { lock_path }) => {
            if let Ok(existing) = client.status().await {
                return Err(format!(
                    "daemon is already running (pid {}, socket {})",
                    existing.pid,
                    existing.socket_path.display()
                ));
            }
            return Err(format!(
                "daemon is already running (lock held at {})",
                lock_path.display()
            ));
        }
        Err(other) => return Err(other.to_string()),
    };
    let log_path = dir.log_path();

    let (exe, prefix_args) = resolve_spawn_executable(!cli.no_extensions)?;
    let mut cmd = Command::new(&exe);
    cmd.args(prefix_args);
    cmd.arg("--cwd")
        .arg(&config.cwd)
        .arg("--agent-dir")
        .arg(&config.agent_dir);
    if config.offline {
        cmd.arg("--offline");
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
    } else if cli.no_approve {
        cmd.arg("--no-approve");
    }
    if let Some(ref model) = cli.model {
        cmd.arg("--model").arg(model);
    }
    if let Some(ref provider) = cli.provider {
        cmd.arg("--provider").arg(provider);
    }
    if let Some(ref workspace) = cli.workspace {
        cmd.arg("--workspace").arg(workspace);
    }
    for plugin_path in &cli.native_plugins {
        cmd.arg("--plugin").arg(plugin_path);
    }

    cmd.args(["daemon", "run"]);
    if let Some(addr) = webhook_addr {
        cmd.arg("--webhook-addr").arg(addr.to_string());
    }
    if let Some(ms) = idle_ttl_ms {
        cmd.arg("--idle-ttl-ms").arg(ms.to_string());
    }
    if let Some(mode) = permission_mode {
        cmd.arg("--permission-mode").arg(mode.as_str());
    }
    if let Some(addr) = remote.addr {
        cmd.arg("--remote-addr").arg(addr.to_string());
    }
    if let Some(ref cert) = remote.tls_cert {
        cmd.arg("--remote-tls-cert").arg(cert);
    }
    if let Some(ref key) = remote.tls_key {
        cmd.arg("--remote-tls-key").arg(key);
    }
    if remote.tls_auto {
        cmd.arg("--remote-tls-auto");
    }
    if remote.no_bonjour {
        cmd.arg("--remote-no-bonjour");
    }
    for route in &remote.routes {
        cmd.arg("--remote-route").arg(route);
    }
    for root in &remote.allow_roots {
        cmd.arg("--remote-allow-root").arg(root);
    }
    if let Some(secret) = webhook_secret {
        cmd.env("PI_DAEMON_WEBHOOK_SECRET", secret);
    }
    if let Some(key) = cli
        .api_key
        .as_deref()
        .map(str::trim)
        .filter(|k| !k.is_empty())
    {
        cmd.env(pi_coding::PI_API_KEY_OVERRIDE_ENV, key);
    }

    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());

    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }

    // Release `daemon.lock` immediately before spawning the child supervisor; the child's
    // `DaemonLogWriter` is the sole writer/rotator of `daemon.log`.
    drop(dir);

    let mut child = cmd.spawn().map_err(|err| {
        format!(
            "failed spawning background daemon ({}): {err}",
            exe.display()
        )
    })?;
    let stderr_capture = child.stderr.take().map(StartupStderrCapture::spawn);

    let expect_webhook = webhook_secret.is_some_and(|s| !s.trim().is_empty());
    let expect_remote = remote.addr.is_some();
    let deadline = Instant::now() + STARTUP_WAIT_TIMEOUT;

    loop {
        if let Some(exit_status) = child
            .try_wait()
            .map_err(|err| format!("failed checking background daemon status: {err}"))?
        {
            let captured = stderr_capture
                .map(|cap| cap.finish_and_read(Duration::from_millis(200)))
                .unwrap_or_default();
            let detail = format_startup_failure_diagnostic(captured, &log_path);
            if exit_status.code() == Some(EXIT_FATAL_STORAGE) {
                eprintln!(
                    "pi: daemon halted on fatal storage error ({}):\n{}",
                    log_path.display(),
                    detail
                );
                return Ok(EXIT_FATAL_STORAGE);
            }
            if exit_status.code() == Some(EXIT_INVALID_INPUT) {
                eprintln!(
                    "pi: daemon halted on invalid configuration ({}):\n{}",
                    log_path.display(),
                    detail
                );
                return Ok(EXIT_INVALID_INPUT);
            }
            if exit_status.code() == Some(EXIT_INSECURE_PATH) {
                eprintln!(
                    "pi: daemon halted on insecure state path ({}):\n{}",
                    log_path.display(),
                    detail
                );
                return Ok(EXIT_INSECURE_PATH);
            }
            return Err(format!(
                "background daemon exited prematurely with {exit_status} (log {}):\n{detail}",
                log_path.display()
            ));
        }

        if let Ok(status) = client.status().await
            && (!expect_webhook || status.webhook_listen_addr.is_some())
            && (!expect_remote || status.remote_gateway.is_some())
        {
            drop(stderr_capture);
            if json_output {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&status).map_err(|e| e.to_string())?
                );
            } else {
                println!(
                    "Daemon started (pid {}, socket {}, channels: [{}])",
                    status.pid,
                    status.socket_path.display(),
                    status.active_channels.join(", ")
                );
                if let Some(ref rg) = status.remote_gateway {
                    println!("  Remote gateway: {}://{}", rg.scheme, rg.listen_addr);
                }
            }
            return Ok(0);
        }

        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            let captured = stderr_capture
                .map(|cap| cap.finish_and_read(Duration::from_millis(200)))
                .unwrap_or_default();
            let detail = format_startup_failure_diagnostic(captured, &log_path);
            if detail.trim().is_empty() {
                return Err(format!(
                    "timed out waiting for daemon.sock readiness (check {})",
                    log_path.display()
                ));
            }
            return Err(format!(
                "timed out waiting for daemon.sock readiness (log {}):\n{detail}",
                log_path.display()
            ));
        }

        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

pub(super) const CHANNELS_CONFIG_FILE_NAME: &str = "channels.json";
const MAX_CHANNELS_CONFIG_BYTES: u64 = 1024 * 1024;

fn default_feishu_attachment_dir(agent_dir: &Path) -> PathBuf {
    agent_dir
        .join("daemon")
        .join("attachments")
        .join(FEISHU_CHANNEL_ID)
}

fn redact_secret(message: &str, secret: Option<&str>) -> String {
    match secret.map(str::trim).filter(|s| !s.is_empty()) {
        Some(sec) => message.replace(sec, "<redacted>"),
        None => message.to_owned(),
    }
}

fn parse_feishu_card_mode_env(raw: &str) -> Result<FeishuCardMode, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "auto" => Ok(FeishuCardMode::Auto),
        "cardkit" => Ok(FeishuCardMode::CardKit),
        "patch" => Ok(FeishuCardMode::Patch),
        other => Err(format!(
            "invalid FEISHU_CARD_MODE `{other}`: expected `auto`, `cardkit`, or `patch`"
        )),
    }
}

fn open_private_channels_file(path: &Path) -> Result<fs::File, String> {
    let mut opts = fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32);
    }
    opts.open(path)
        .map_err(|err| format!("failed opening {}: {err}", path.display()))
}

fn validate_feishu_options_with_env<F>(options: &FeishuOptions, get_env: &F) -> Result<(), String>
where
    F: Fn(&str) -> Option<String>,
{
    if options.channel_id.trim().is_empty() {
        return Err("Feishu channelId must not be empty".to_owned());
    }
    if options.app_id.trim().is_empty() {
        return Err("Feishu appId must not be empty".to_owned());
    }
    options.resolve_base_url().map_err(|err| err.to_string())?;
    if let Some(raw_var) = options.app_secret_env.as_deref() {
        let var_name = raw_var.trim();
        if var_name.is_empty() {
            return Err("Feishu appSecretEnv must not be empty".to_owned());
        }
        let value = get_env(var_name)
            .ok_or_else(|| format!("Feishu appSecretEnv `{var_name}` is not set"))?;
        if value.trim().is_empty() {
            return Err(format!("Feishu appSecretEnv `{var_name}` is empty"));
        }
    } else if let Some(raw_secret) = options.app_secret.as_deref() {
        if raw_secret.trim().is_empty() {
            return Err("Feishu appSecret must not be empty".to_owned());
        }
    } else {
        return Err("Feishu requires either appSecretEnv or appSecret".to_owned());
    }
    Ok(())
}

pub(super) fn parse_optional_permission_mode(
    raw: Option<&str>,
) -> Result<Option<OwnerPermissionMode>, String> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        Some(value) => value.parse::<OwnerPermissionMode>().map(Some),
        None => Ok(None),
    }
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
struct DaemonSectionConfig {
    permission_mode: Option<OwnerPermissionMode>,
    dreaming: DreamingConfig,
}

fn validate_dreaming_config(cfg: &DreamingConfig) -> Result<(), String> {
    if cfg.interval_ms < 0 {
        return Err("`dreaming.intervalMs` must be >= 0".to_owned());
    }
    if cfg.min_idle_ms < 0 {
        return Err("`dreaming.minIdleMs` must be >= 0".to_owned());
    }
    if cfg.stale_checkpoint_ttl_ms < 0 {
        return Err("`dreaming.staleCheckpointTtlMs` must be >= 0".to_owned());
    }
    if cfg.max_transcript_excerpt_bytes == 0 {
        return Err("`dreaming.maxTranscriptExcerptBytes` must be > 0".to_owned());
    }
    Ok(())
}

#[derive(Debug, Default)]
pub(super) struct LoadedChannelsConfig {
    pub(super) feishu: Option<FeishuOptions>,
    pub(super) daemon_permission_mode: Option<OwnerPermissionMode>,
    pub(super) dreaming: DreamingConfig,
    pub(super) dreaming_fallback: Option<DreamingConfigOverrides>,
}

pub(super) fn load_channels_config(agent_dir: &Path) -> Result<LoadedChannelsConfig, String> {
    load_channels_config_with_env(agent_dir, |key| std::env::var(key).ok())
}

#[cfg(test)]
fn load_feishu_channel_options_with_env<F>(
    agent_dir: &Path,
    get_env: F,
) -> Result<Option<FeishuOptions>, String>
where
    F: Fn(&str) -> Option<String>,
{
    load_channels_config_with_env(agent_dir, get_env).map(|cfg| cfg.feishu)
}

fn load_channels_config_with_env<F>(
    agent_dir: &Path,
    get_env: F,
) -> Result<LoadedChannelsConfig, String>
where
    F: Fn(&str) -> Option<String>,
{
    let path = agent_dir.join(CHANNELS_CONFIG_FILE_NAME);
    let env_secret = get_env("FEISHU_APP_SECRET")
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty());
    let mut daemon_permission_mode = None;
    let mut daemon_dreaming = DreamingConfig::default();
    let mut daemon_dreaming_fallback: Option<DreamingConfigOverrides> = None;

    match fs::symlink_metadata(&path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(format!(
                    "refusing to load {}: symbolic links are not allowed for channel credentials",
                    path.display()
                ));
            }
            if !meta.is_file() {
                return Err(format!(
                    "refusing to load {}: expected a regular file",
                    path.display()
                ));
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = meta.permissions().mode() & 0o777;
                if mode & 0o077 != 0 {
                    return Err(format!(
                        "refusing to load {}: permissions {:04o} allow group/other access; fix with `chmod 600 {}`",
                        path.display(),
                        mode,
                        path.display()
                    ));
                }
            }

            let file = open_private_channels_file(&path)?;
            let opened_meta = file
                .metadata()
                .map_err(|err| format!("failed inspecting opened {}: {err}", path.display()))?;
            if !opened_meta.is_file() {
                return Err(format!(
                    "refusing to load {}: expected a regular file",
                    path.display()
                ));
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = opened_meta.permissions().mode() & 0o777;
                if mode & 0o077 != 0 {
                    return Err(format!(
                        "refusing to load {}: permissions {:04o} allow group/other access; fix with `chmod 600 {}`",
                        path.display(),
                        mode,
                        path.display()
                    ));
                }
            }
            if opened_meta.len() > MAX_CHANNELS_CONFIG_BYTES {
                return Err(format!(
                    "refusing to load {}: file size exceeds {} bytes",
                    path.display(),
                    MAX_CHANNELS_CONFIG_BYTES
                ));
            }

            let mut raw = String::new();
            file.take(MAX_CHANNELS_CONFIG_BYTES + 1)
                .read_to_string(&mut raw)
                .map_err(|err| format!("failed reading {}: {err}", path.display()))?;
            if raw.len() as u64 > MAX_CHANNELS_CONFIG_BYTES {
                return Err(format!(
                    "refusing to load {}: file size exceeds {} bytes",
                    path.display(),
                    MAX_CHANNELS_CONFIG_BYTES
                ));
            }

            let root: serde_json::Value = serde_json::from_str(&raw).map_err(|err| {
                // Never echo raw channels.json contents or secret bytes in syntax errors.
                format!(
                    "failed parsing {} as JSON at line {}, column {}",
                    path.display(),
                    err.line(),
                    err.column()
                )
            })?;
            let Some(root_obj) = root.as_object() else {
                return Err(format!(
                    "{} must contain a top-level JSON object",
                    path.display()
                ));
            };

            if let Some(daemon_val) = root_obj.get("daemon")
                && !daemon_val.is_null()
            {
                let daemon_cfg: DaemonSectionConfig = serde_json::from_value(daemon_val.clone())
                    .map_err(|err| {
                        format!(
                            "invalid `daemon` configuration in {}: {err}",
                            path.display()
                        )
                    })?;
                validate_dreaming_config(&daemon_cfg.dreaming).map_err(|err| {
                    format!(
                        "invalid `daemon` configuration in {}: {err}",
                        path.display()
                    )
                })?;
                if let Some(dream_obj) = daemon_val
                    .as_object()
                    .and_then(|d| d.get("dreaming"))
                    .and_then(serde_json::Value::as_object)
                {
                    let fb = DreamingConfigOverrides {
                        enabled: dream_obj
                            .get("enabled")
                            .and_then(serde_json::Value::as_bool),
                        interval_ms: dream_obj
                            .get("intervalMs")
                            .and_then(serde_json::Value::as_i64),
                        min_idle_ms: dream_obj
                            .get("minIdleMs")
                            .and_then(serde_json::Value::as_i64),
                    };
                    if fb.enabled.is_some() || fb.interval_ms.is_some() || fb.min_idle_ms.is_some()
                    {
                        daemon_dreaming_fallback = Some(fb);
                    }
                }
                daemon_permission_mode = daemon_cfg.permission_mode;
                daemon_dreaming = daemon_cfg.dreaming;
            }

            if let Some(feishu_val) = root_obj.get(FEISHU_CHANNEL_ID)
                && !feishu_val.is_null()
            {
                let inline_secret = feishu_val
                    .as_object()
                    .and_then(|obj| obj.get("appSecret"))
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_owned);

                let mut options: FeishuOptions = serde_json::from_value(feishu_val.clone())
                    .map_err(|err| {
                        let msg = redact_secret(&err.to_string(), inline_secret.as_deref());
                        let msg = redact_secret(&msg, env_secret.as_deref());
                        format!(
                            "invalid `feishu` configuration in {}: {msg}",
                            path.display()
                        )
                    })?;

                if !options.enabled {
                    return Ok(LoadedChannelsConfig {
                        feishu: None,
                        daemon_permission_mode,
                        dreaming: daemon_dreaming,
                        dreaming_fallback: daemon_dreaming_fallback,
                    });
                }

                if options
                    .attachment_dir
                    .as_ref()
                    .is_none_or(|dir| dir.as_os_str().is_empty())
                {
                    options.attachment_dir = Some(default_feishu_attachment_dir(agent_dir));
                }

                validate_feishu_options_with_env(&options, &get_env).map_err(|err| {
                    let msg = redact_secret(&err, inline_secret.as_deref());
                    let msg = redact_secret(&msg, env_secret.as_deref());
                    format!(
                        "invalid `feishu` configuration in {}: {msg}",
                        path.display()
                    )
                })?;

                return Ok(LoadedChannelsConfig {
                    feishu: Some(options),
                    daemon_permission_mode,
                    dreaming: daemon_dreaming,
                    dreaming_fallback: daemon_dreaming_fallback,
                });
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            return Err(format!("failed inspecting {}: {err}", path.display()));
        }
    }

    let Some(app_id) = get_env("FEISHU_APP_ID")
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
    else {
        return Ok(LoadedChannelsConfig {
            feishu: None,
            daemon_permission_mode,
            dreaming: daemon_dreaming,
            dreaming_fallback: daemon_dreaming_fallback,
        });
    };

    if env_secret.is_none() {
        return Err("FEISHU_APP_ID is set but FEISHU_APP_SECRET is missing".to_owned());
    }

    let domain = get_env("FEISHU_DOMAIN")
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| FEISHU_CHANNEL_ID.to_owned());
    let card_mode = match get_env("FEISHU_CARD_MODE")
        .map(|v| v.trim().to_owned())
        .filter(|v| !v.is_empty())
    {
        Some(raw) => parse_feishu_card_mode_env(&raw)?,
        None => FeishuCardMode::default(),
    };

    let options = FeishuOptions {
        enabled: true,
        domain,
        app_id,
        app_secret: None,
        app_secret_env: Some("FEISHU_APP_SECRET".to_owned()),
        card_mode,
        attachment_dir: Some(default_feishu_attachment_dir(agent_dir)),
        ..FeishuOptions::default()
    };

    validate_feishu_options_with_env(&options, &get_env).map_err(|err| {
        let msg = redact_secret(&err, env_secret.as_deref());
        format!("invalid Feishu environment configuration: {msg}")
    })?;

    Ok(LoadedChannelsConfig {
        feishu: Some(options),
        daemon_permission_mode,
        dreaming: daemon_dreaming,
        dreaming_fallback: daemon_dreaming_fallback,
    })
}

const KNOWN_SECRET_ENV_VARS: &[&str] = &[
    "FEISHU_APP_SECRET",
    "PI_DAEMON_WEBHOOK_SECRET",
    "PI_API_KEY_OVERRIDE",
    "PI_REMOTE_TOKEN",
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_AUTH_TOKEN",
    "ANTHROPIC_OAUTH_TOKEN",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "GOOGLE_CLOUD_API_KEY",
    "GOOGLE_CLOUD_ACCESS_TOKEN",
    "GOOGLE_OAUTH_ACCESS_TOKEN",
    "XAI_API_KEY",
    "MISTRAL_API_KEY",
    "GROQ_API_KEY",
    "DEEPSEEK_API_KEY",
    "OPENROUTER_API_KEY",
    "MOONSHOT_API_KEY",
    "KIMI_API_KEY",
    "MINIMAX_API_KEY",
    "MINIMAX_CN_API_KEY",
    "ZAI_API_KEY",
    "DASHSCOPE_API_KEY",
    "CLOUDFLARE_API_TOKEN",
    "CLOUDFLARE_API_KEY",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_BEARER_TOKEN_BEDROCK",
    "AZURE_OPENAI_API_KEY",
    "RADIUS_API_KEY",
    "TYPESAFE_API_KEY",
    "COPILOT_GITHUB_TOKEN",
    "GITHUB_TOKEN",
    "GH_TOKEN",
    "HF_TOKEN",
];

fn extract_env_var_references(raw: &str) -> Vec<&str> {
    let mut refs = Vec::new();
    let mut rest = raw;
    while let Some(dollar_idx) = rest.find('$') {
        rest = &rest[dollar_idx + 1..];
        if let Some(braced) = rest.strip_prefix('{') {
            if let Some(close_idx) = braced.find('}') {
                let name = braced[..close_idx].trim();
                if !name.is_empty() {
                    refs.push(name);
                }
                rest = &braced[close_idx + 1..];
            } else {
                break;
            }
        } else {
            let end = rest
                .find(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_'))
                .unwrap_or(rest.len());
            let name = &rest[..end];
            if !name.is_empty() {
                refs.push(name);
            }
            rest = &rest[end..];
        }
    }
    refs
}

pub(super) fn collect_known_secrets(
    agent_dir: &Path,
    webhook_secret: Option<&str>,
    api_key: Option<&str>,
) -> Vec<String> {
    collect_known_secrets_with_env(agent_dir, webhook_secret, api_key, |key| {
        std::env::var(key).ok()
    })
}

pub(super) fn collect_known_secrets_with_env<F>(
    agent_dir: &Path,
    webhook_secret: Option<&str>,
    api_key: Option<&str>,
    get_env: F,
) -> Vec<String>
where
    F: Fn(&str) -> Option<String>,
{
    let mut secrets = Vec::new();
    let mut push_secret = |candidate: Option<&str>| {
        if let Some(trimmed) = candidate.map(str::trim).filter(|s| !s.is_empty())
            && !secrets.iter().any(|existing| existing == trimmed)
        {
            secrets.push(trimmed.to_owned());
        }
    };

    push_secret(webhook_secret);
    push_secret(api_key);
    for env_key in KNOWN_SECRET_ENV_VARS.iter().copied().chain(
        pi_coding::catalog_credential_environment_variables()
            .iter()
            .map(String::as_str),
    ) {
        if let Some(val) = get_env(env_key) {
            push_secret(Some(&val));
        }
    }

    let models_path = agent_dir.join("models.json");
    if let Ok(meta) = fs::symlink_metadata(&models_path)
        && !meta.file_type().is_symlink()
        && meta.is_file()
        && meta.len() <= MAX_CHANNELS_CONFIG_BYTES
        && let Ok(raw) = fs::read_to_string(&models_path)
        && let Ok(root) = serde_json::from_str::<serde_json::Value>(&raw)
        && let Some(providers) = root.get("providers").and_then(serde_json::Value::as_object)
    {
        for provider_cfg in providers.values() {
            let Some(obj) = provider_cfg.as_object() else {
                continue;
            };
            if let Some(raw_key) = obj
                .get("apiKey")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty() && !s.starts_with('!'))
            {
                let env_refs = extract_env_var_references(raw_key);
                if !env_refs.is_empty() {
                    for env_name in env_refs {
                        if let Some(val) = get_env(env_name) {
                            push_secret(Some(&val));
                        }
                    }
                } else if raw_key
                    .chars()
                    .all(|ch| ch.is_ascii_uppercase() || ch.is_ascii_digit() || ch == '_')
                    && let Some(val) = get_env(raw_key)
                {
                    push_secret(Some(&val));
                } else {
                    push_secret(Some(raw_key));
                }
            }
            if let Some(headers) = obj.get("headers").and_then(serde_json::Value::as_object) {
                for header_val in headers.values().filter_map(serde_json::Value::as_str) {
                    for env_name in extract_env_var_references(header_val) {
                        if let Some(val) = get_env(env_name) {
                            push_secret(Some(&val));
                        }
                    }
                }
            }
        }
    }

    let channels_path = agent_dir.join(CHANNELS_CONFIG_FILE_NAME);
    if let Ok(meta) = fs::symlink_metadata(&channels_path)
        && !meta.file_type().is_symlink()
        && meta.is_file()
        && meta.len() <= MAX_CHANNELS_CONFIG_BYTES
        && let Ok(file) = open_private_channels_file(&channels_path)
    {
        let mut raw = String::new();
        if file
            .take(MAX_CHANNELS_CONFIG_BYTES + 1)
            .read_to_string(&mut raw)
            .is_ok()
            && raw.len() as u64 <= MAX_CHANNELS_CONFIG_BYTES
            && let Ok(root) = serde_json::from_str::<serde_json::Value>(&raw)
            && let Some(feishu) = root
                .get(FEISHU_CHANNEL_ID)
                .and_then(serde_json::Value::as_object)
        {
            if let Some(inline_secret) = feishu.get("appSecret").and_then(serde_json::Value::as_str)
            {
                push_secret(Some(inline_secret));
            }
            if let Some(env_name) = feishu
                .get("appSecretEnv")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                && let Some(val) = get_env(env_name)
            {
                push_secret(Some(&val));
            }
        }
    }

    secrets
}

fn write_stderr_line(line: &str) {
    let mut stderr = std::io::stderr().lock();
    let _ = writeln!(stderr, "{line}");
}

pub(super) fn merge_feishu_watch_groups(options: &mut FeishuOptions, signals: &SignalConfig) {
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut merged = Vec::new();
    for group in options
        .watch_groups
        .iter()
        .map(|g| g.trim())
        .filter(|g| !g.is_empty())
    {
        if seen.insert(group.to_owned()) {
            merged.push(group.to_owned());
        }
    }
    for group in signals.watch_conversations_for_channel(&options.channel_id) {
        if seen.insert(group.clone()) {
            merged.push(group);
        }
    }
    options.watch_groups = merged;
}

#[derive(Clone)]
pub(super) struct StagedChannelReload {
    pub(super) signal_config: SignalConfig,
    pub(super) permission_config: PermissionConfig,
    pub(super) dreaming_config: DreamingConfig,
    pub(super) wiki_config: WikiMemoryConfig,
    pub(super) candidate_feishu: Option<Weak<FeishuChannelPlugin>>,
    pub(super) candidate_webhook: Option<Weak<LocalWebhookChannelPlugin>>,
}

#[derive(Clone)]
pub(super) struct ChannelDiscoveryConfig {
    pub(super) cwd: PathBuf,
    pub(super) agent_dir: PathBuf,
    pub(super) project_trusted: bool,
    pub(super) explicit_native_plugins: Vec<PathBuf>,
    pub(super) webhook_addr: Option<SocketAddr>,
    pub(super) webhook_secret: Option<String>,
    pub(super) permission_mode_override: Option<OwnerPermissionMode>,
    pub(super) shared_permission_config: Arc<RwLock<PermissionConfig>>,
    pub(super) permission_config_reload_epoch: Arc<AtomicU64>,
    pub(super) shared_dreaming_config: Arc<RwLock<DreamingConfig>>,
    pub(super) shared_wiki_config: Arc<RwLock<WikiMemoryConfig>>,
    pub(super) tracked_webhooks: Arc<Mutex<Vec<Weak<LocalWebhookChannelPlugin>>>>,
    pub(super) tracked_feishu: Arc<Mutex<Vec<Weak<FeishuChannelPlugin>>>>,
    pub(super) staged_reload: Arc<Mutex<Option<StagedChannelReload>>>,
    pub(super) log_writer: Option<Arc<DaemonLogWriter>>,
}

impl ChannelDiscoveryConfig {
    fn prepare_reload_daemon(
        &self,
        ctx: &PrepareContext,
    ) -> Result<Vec<ChannelPluginFactory>, DaemonError> {
        *self
            .staged_reload
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;

        let mut loader_opts = NativePluginLoaderOptions::new(&self.cwd, &self.agent_dir);
        loader_opts.project_trusted = self.project_trusted;
        loader_opts
            .explicit_paths
            .clone_from(&self.explicit_native_plugins);

        let discovery = NativePluginLoader::new(loader_opts).discover_with_diagnostics();
        for diag in discovery.diagnostics {
            write_stderr_line(&format!("pi: [Native plugin issues] {}", diag.message));
        }
        let loaded = discovery.plugins;

        let mut factories: Vec<ChannelPluginFactory> = loaded
            .channel_factories()
            .iter()
            .map(|native_factory| {
                let native_factory = native_factory.clone();
                ChannelPluginFactory::new(move |ctx: &PrepareContext| {
                    native_factory
                        .create(ctx)
                        .map_err(|err| PrepareError::initialization(err.to_string()))
                })
            })
            .collect();

        // Load and validate channels.json, signals.json, memory.json, and settings.json BEFORE touching live
        // handles or staging state so invalid config fails atomically without split-brain.
        let loaded_channels =
            load_channels_config(&self.agent_dir).map_err(DaemonError::InvalidInput)?;
        let signal_config =
            load_signals_config(&self.agent_dir)?.unwrap_or_else(SignalConfig::empty);
        let wiki_config =
            load_wiki_memory_config(&self.agent_dir, loaded_channels.dreaming_fallback.as_ref())
                .map_err(|err| DaemonError::InvalidInput(err.to_string()))?;
        let mut effective_dreaming = loaded_channels.dreaming;
        effective_dreaming.enabled = wiki_config.dreaming.enabled;
        effective_dreaming.interval_ms = wiki_config.dreaming.interval_ms;
        effective_dreaming.min_idle_ms = wiki_config.dreaming.min_idle_ms;
        if let Some(ref writer) = self.log_writer {
            for secret in
                collect_known_secrets(&self.agent_dir, self.webhook_secret.as_deref(), None)
            {
                writer.register_secret(secret);
            }
        }

        let mut candidate_feishu = None;
        if let Some(mut feishu_options) = loaded_channels.feishu {
            merge_feishu_watch_groups(&mut feishu_options, &signal_config);
            if let Some(feishu_plugin) =
                <FeishuChannelPlugin as ChannelPlugin>::prepare(ctx, feishu_options)
                    .map_err(|err| DaemonError::InvalidInput(err.to_string()))?
            {
                let arc = Arc::new(feishu_plugin);
                candidate_feishu = Some(Arc::downgrade(&arc));
                factories.push(ChannelPluginFactory::pinned(arc));
            }
        }

        let mut candidate_webhook = None;
        if let Some(ref secret) = self.webhook_secret
            && !secret.trim().is_empty()
        {
            let mut opts = LocalWebhookOptions::loopback(secret.trim());
            if let Some(addr) = self.webhook_addr {
                opts = opts.with_bind_addr(addr);
            }
            let webhook = Arc::new(
                LocalWebhookChannelPlugin::new(opts)
                    .map_err(|e| DaemonError::InvalidInput(e.to_string()))?,
            );
            candidate_webhook = Some(Arc::downgrade(&webhook));
            factories.push(ChannelPluginFactory::pinned(webhook));
        }

        let settings_snapshot =
            SettingsManager::new(&self.agent_dir).load(&SettingsContext::new(&self.cwd, false));
        let global_perms = &settings_snapshot.global().permissions;
        let settings_default_mode = match global_perms.default_mode.as_deref() {
            Some(raw) => Some(
                raw.parse::<OwnerPermissionMode>()
                    .map_err(DaemonError::InvalidInput)?,
            ),
            None => None,
        };
        let effective_permission_mode = self
            .permission_mode_override
            .or(loaded_channels.daemon_permission_mode)
            .or(settings_default_mode)
            .unwrap_or_default();
        let next_permission_config = PermissionConfig::new(
            effective_permission_mode,
            PermissionRuleSet {
                deny: global_perms.deny.clone(),
                ask: global_perms.ask.clone(),
                allow: global_perms.allow.clone(),
            },
        )
        .with_auto_classifier(crate::auto_classifier_config_from_settings(global_perms));

        *self
            .staged_reload
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(StagedChannelReload {
            signal_config,
            permission_config: next_permission_config,
            dreaming_config: effective_dreaming,
            wiki_config,
            candidate_feishu,
            candidate_webhook,
        });

        Ok(factories)
    }

    fn prepare_reload(&self, ctx: &PrepareContext) -> Result<Vec<ChannelPluginFactory>, String> {
        self.prepare_reload_daemon(ctx).map_err(|e| e.to_string())
    }

    fn staged_signal_config(&self) -> Result<SignalConfig, String> {
        if let Some(ref staged) = *self
            .staged_reload
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
        {
            return Ok(staged.signal_config.clone());
        }
        load_signals_config(&self.agent_dir)
            .map(|opt| opt.unwrap_or_else(SignalConfig::empty))
            .map_err(|e| e.to_string())
    }

    fn commit_staged(&self) {
        let Some(staged) = self
            .staged_reload
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        else {
            return;
        };

        if let Some(feishu_weak) = staged.candidate_feishu {
            let mut guard = self
                .tracked_feishu
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.retain(|weak| weak.strong_count() > 0);
            guard.push(feishu_weak);
        }
        if let Some(webhook_weak) = staged.candidate_webhook {
            let mut guard = self
                .tracked_webhooks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.retain(|weak| weak.strong_count() > 0);
            guard.push(webhook_weak);
        }

        *self
            .shared_permission_config
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = staged.permission_config;
        self.permission_config_reload_epoch
            .fetch_add(1, Ordering::Release);
        *self
            .shared_dreaming_config
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = staged.dreaming_config;
        *self
            .shared_wiki_config
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = staged.wiki_config;
    }

    fn build_initial_factories_daemon(
        &self,
        ctx: &PrepareContext,
    ) -> Result<(Vec<ChannelPluginFactory>, SignalConfig), DaemonError> {
        let factories = self.prepare_reload_daemon(ctx)?;
        let signal_config = self
            .staged_signal_config()
            .map_err(DaemonError::InvalidInput)?;
        self.commit_staged();
        Ok((factories, signal_config))
    }

    #[cfg(test)]
    pub(super) fn build_initial_factories(
        &self,
        ctx: &PrepareContext,
    ) -> Result<(Vec<ChannelPluginFactory>, SignalConfig), String> {
        self.build_initial_factories_daemon(ctx)
            .map_err(|e| e.to_string())
    }

    #[cfg(test)]
    fn build_factories(&self, ctx: &PrepareContext) -> Result<Vec<ChannelPluginFactory>, String> {
        let factories = self.prepare_reload(ctx)?;
        self.commit_staged();
        Ok(factories)
    }

    #[cfg(test)]
    pub(super) fn active_feishu_plugin(&self) -> Option<Arc<FeishuChannelPlugin>> {
        let mut guard = self
            .tracked_feishu
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.retain(|weak| weak.strong_count() > 0);
        guard.iter().rev().filter_map(Weak::upgrade).next()
    }

    pub(super) fn reload_controller(&self) -> Arc<dyn DaemonReloadController> {
        Arc::new(self.clone())
    }
}

impl DaemonReloadController for ChannelDiscoveryConfig {
    fn stage_reload(&self, prepare: &PrepareContext) -> Result<StagedDaemonReload, String> {
        let factories = self.prepare_reload(prepare)?;
        let signal_config = self.staged_signal_config()?;
        Ok(StagedDaemonReload {
            channel_factories: Some(factories),
            signal_config: Some(signal_config),
        })
    }

    fn commit_reload(&self) {
        self.commit_staged();
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_foreground(
    cli: &DaemonCliEnv,
    no_supervisor: bool,
    service_managed: bool,
    webhook_addr: Option<SocketAddr>,
    webhook_secret: Option<&str>,
    idle_ttl_ms: Option<u64>,
    permission_mode: Option<OwnerPermissionMode>,
    remote: RemoteStartOptions,
    js_host: Option<Arc<dyn pi_js_plugin::JsPluginHost>>,
) -> Result<i32, String> {
    let config = resolve_app_config(cli)?;
    let webhook_secret_owned = webhook_secret
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let known_secrets = collect_known_secrets(
        &config.agent_dir,
        webhook_secret_owned.as_deref(),
        config.api_key.as_deref(),
    );

    let (supervisor_abort, supervisor_signal) = AbortHandle::new();
    let active_engine_stop: Arc<Mutex<Option<AbortHandle>>> = Arc::new(Mutex::new(None));
    let shared_log_writer: Arc<Mutex<Option<Arc<DaemonLogWriter>>>> = Arc::new(Mutex::new(None));

    // Forward OS SIGINT / SIGTERM into graceful engine & supervisor cancellation.
    {
        let sup_abort = supervisor_abort.clone();
        let eng_stop = Arc::clone(&active_engine_stop);
        tokio::spawn(async move {
            wait_for_termination_signal().await;
            sup_abort.abort();
            if let Some(handle) = eng_stop
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
            {
                handle.abort();
            }
        });
    }

    let run_one_attempt = {
        let config = config.clone();
        let webhook_secret_for_worker = webhook_secret_owned.clone();
        let eng_stop = Arc::clone(&active_engine_stop);
        let sup_sig = supervisor_signal.clone();
        let log_slot = Arc::clone(&shared_log_writer);
        let secrets = known_secrets.clone();
        let remote_for_worker = remote.clone();
        let js_host_for_worker = js_host.clone();
        move |attempt: usize| {
            let config = config.clone();
            let webhook_secret_owned = webhook_secret_for_worker.clone();
            let eng_stop = Arc::clone(&eng_stop);
            let sup_sig = sup_sig.clone();
            let log_slot = Arc::clone(&log_slot);
            let secrets = secrets.clone();
            let remote_opts = remote_for_worker.clone();
            let js_host = js_host_for_worker.clone();
            async move {
                let exit = WorkerExit::from_result(
                    run_single_daemon_worker(
                        config,
                        webhook_addr,
                        webhook_secret_owned,
                        idle_ttl_ms,
                        permission_mode,
                        remote_opts,
                        js_host,
                        eng_stop,
                        sup_sig,
                        Arc::clone(&log_slot),
                    )
                    .await,
                );
                if let WorkerExit::TransientFailure { ref reason, .. } = exit {
                    let redacted = redact_sensitive_text(reason, &secrets);
                    if let Some(ref writer) = *log_slot
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                    {
                        writer.write_entry(
                            ChannelLogLevel::Warn,
                            "daemon.lifecycle",
                            &format!("daemon worker attempt {attempt} failed: {redacted}"),
                        );
                    }
                    write_stderr_line(&format!(
                        "pi: daemon worker attempt {attempt} failed: {redacted}"
                    ));
                }
                exit
            }
        }
    };

    let result = if no_supervisor {
        match run_one_attempt(1).await {
            WorkerExit::CleanShutdown => Ok(()),
            WorkerExit::FatalStorage { reason } => Err(DaemonError::FatalStorage(reason)),
            WorkerExit::AlreadyRunning { lock_path } => {
                Err(DaemonError::AlreadyRunning { lock_path })
            }
            WorkerExit::InsecurePath { reason } => Err(DaemonError::InsecurePath(reason)),
            WorkerExit::InvalidInput { reason } => Err(DaemonError::InvalidInput(reason)),
            WorkerExit::TransientFailure { reason, .. } => {
                Err(DaemonError::TransientStorage(reason))
            }
        }
    } else {
        run_supervisor_with_options(
            SupervisorOptions::default(),
            supervisor_signal,
            run_one_attempt,
        )
        .await
    };

    match result {
        Ok(()) => Ok(0),
        Err(err) => {
            let mut final_secrets = known_secrets;
            for fresh in collect_known_secrets(
                &config.agent_dir,
                webhook_secret_owned.as_deref(),
                config.api_key.as_deref(),
            ) {
                if !final_secrets.iter().any(|s| s == &fresh) {
                    final_secrets.push(fresh);
                }
            }
            let redacted = redact_sensitive_text(&err.to_string(), &final_secrets);
            if let Some(ref writer) = *shared_log_writer
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
            {
                writer.write_entry(ChannelLogLevel::Error, "daemon.lifecycle", &redacted);
            }
            write_stderr_line(&format!("pi: {redacted}"));
            if service_managed && cfg!(target_os = "macos") {
                Ok(super::service::handle_service_managed_exit(
                    &config.agent_dir,
                    &err,
                    &final_secrets,
                ))
            } else {
                Ok(exit_code_for_daemon_error(&err))
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_single_daemon_worker(
    config: pi_coding::Config,
    webhook_addr: Option<SocketAddr>,
    webhook_secret: Option<String>,
    idle_ttl_ms: Option<u64>,
    permission_mode_override: Option<OwnerPermissionMode>,
    remote: RemoteStartOptions,
    js_host: Option<Arc<dyn pi_js_plugin::JsPluginHost>>,
    active_engine_stop: Arc<Mutex<Option<AbortHandle>>>,
    supervisor_signal: pi_plugin::AbortSignal,
    shared_log_writer: Arc<Mutex<Option<Arc<DaemonLogWriter>>>>,
) -> Result<(), DaemonError> {
    let agent_dir = config.agent_dir.clone();
    let daemon_dir = PrivateDaemonDir::open(&config.agent_dir)?;
    let log_writer = Arc::new(DaemonLogWriter::open(
        &daemon_dir,
        DaemonLogOptions::default(),
    )?);
    for secret in collect_known_secrets(
        &agent_dir,
        webhook_secret.as_deref(),
        config.api_key.as_deref(),
    ) {
        log_writer.register_secret(secret);
    }
    *shared_log_writer
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Arc::clone(&log_writer));

    let store = DaemonStore::open(&daemon_dir)?;

    let settings = SettingsManager::new(&config.agent_dir);
    let (_trust_service, project_trusted) = evaluate_noninteractive_project_trust(
        &config.agent_dir,
        &config.cwd,
        config.trust_override,
        &settings,
    )
    .map_err(DaemonError::InvalidInput)?;

    let env = attach_coding_environment(
        Environment::builder(),
        WorkspaceSpec::from_cwd(&config.cwd).snapshot(),
        Some(CodingHostContext::new(&config.agent_dir, project_trusted)),
    )
    .build();
    let prepare_context = PrepareContext::new(env);

    let tracked_webhooks: Arc<Mutex<Vec<Weak<LocalWebhookChannelPlugin>>>> =
        Arc::new(Mutex::new(Vec::new()));
    let tracked_feishu: Arc<Mutex<Vec<Weak<FeishuChannelPlugin>>>> =
        Arc::new(Mutex::new(Vec::new()));
    let staged_reload: Arc<Mutex<Option<StagedChannelReload>>> = Arc::new(Mutex::new(None));
    let shared_permission_config = Arc::new(RwLock::new(PermissionConfig::new(
        permission_mode_override.unwrap_or_default(),
        PermissionRuleSet::default(),
    )));
    let permission_config_reload_epoch = Arc::new(AtomicU64::new(0));
    let shared_dreaming_config = Arc::new(RwLock::new(DreamingConfig::default()));
    let shared_wiki_config = Arc::new(RwLock::new(
        WikiMemoryConfig::default_for_agent_dir(&config.agent_dir)
            .map_err(|err| DaemonError::InsecurePath(err.to_string()))?,
    ));
    let discovery = ChannelDiscoveryConfig {
        cwd: config.cwd.clone(),
        agent_dir: config.agent_dir.clone(),
        project_trusted,
        explicit_native_plugins: config.native_plugins.clone(),
        webhook_addr,
        webhook_secret: webhook_secret.clone(),
        permission_mode_override,
        shared_permission_config: Arc::clone(&shared_permission_config),
        permission_config_reload_epoch: Arc::clone(&permission_config_reload_epoch),
        shared_dreaming_config: Arc::clone(&shared_dreaming_config),
        shared_wiki_config: Arc::clone(&shared_wiki_config),
        tracked_webhooks: Arc::clone(&tracked_webhooks),
        tracked_feishu: Arc::clone(&tracked_feishu),
        staged_reload: Arc::clone(&staged_reload),
        log_writer: Some(Arc::clone(&log_writer)),
    };

    if webhook_secret.is_some() {
        let pairing = PairingService::new(store.clone());
        if pairing
            .owner_for_channel(LOCAL_WEBHOOK_CHANNEL_ID)?
            .is_none()
        {
            let update_default = pairing.default_owner_route()?.is_none();
            pairing.bind_owner(
                LOCAL_WEBHOOK_CHANNEL_ID,
                "local-owner",
                &ThreadKey::new(LOCAL_WEBHOOK_CHANNEL_ID, "default"),
                update_default,
                pi_core::time::unix_timestamp_ms(),
            )?;
        }
    }

    let (initial_factories, initial_signals) =
        discovery.build_initial_factories_daemon(&prepare_context)?;
    let channel_driver = Arc::new(
        ChannelPluginDriver::prepare(&prepare_context, initial_factories)
            .map_err(|err| DaemonError::InvalidInput(err.to_string()))?,
    );

    let mut runner = DaemonSessionRunner::new(config, store.clone())?
        .with_channel_driver(Arc::clone(&channel_driver))
        .with_shared_permission_config(Arc::clone(&shared_permission_config))
        .with_permission_config_reload_epoch(Arc::clone(&permission_config_reload_epoch))
        .with_shared_dreaming_config(Arc::clone(&shared_dreaming_config))
        .with_shared_wiki_config(Arc::clone(&shared_wiki_config))
        .with_mcp_oauth_host(Arc::new(pi_coding::NativeMcpOAuthHost::default()))
        .with_log_sink(Arc::clone(&log_writer) as Arc<dyn ChannelLogSink>);
    if let Some(js_host) = js_host {
        runner = runner.with_js_plugin_host(js_host);
    }
    let signal_router = Arc::new(SignalRouter::new(
        initial_signals,
        runner.inbox().clone(),
        runner.outbox().clone(),
    ));
    runner = runner.with_signal_router(Arc::clone(&signal_router));
    let rule_persister = runner.rule_persister();
    let reload_controller = discovery.reload_controller();
    let remote_auth = RemoteAuthService::new(store.clone());
    let mut engine_options = DaemonRuntimeConfig {
        prepare_context,
        reload_controller: Some(reload_controller),
        signal_router: Some(Arc::clone(&signal_router)),
        webhook_channels: Some(Arc::clone(&tracked_webhooks)),
        remote_auth: Some(remote_auth.clone()),
        permission_config: Some(Arc::clone(&shared_permission_config)),
        rule_persister: Some(rule_persister),
        log_writer: Some(Arc::clone(&log_writer)),
        blobs_dir: Some(agent_dir.join("daemon").join("remote-blobs")),
        ..DaemonRuntimeConfig::default()
    };

    if let Some(ms) = idle_ttl_ms {
        let ttl = Duration::from_millis(ms);
        runner = runner.with_idle_ttl(ttl);
        engine_options.idle_check_interval =
            (ttl / 2).clamp(Duration::from_millis(15), Duration::from_secs(5));
    }

    let ticker = GlobalTimerTicker::new(Arc::new(runner.timer_source()), runner.inbox().clone());
    runner = runner.with_timer_ticker(ticker.clone());

    let runner_arc = Arc::new(runner);
    let host: Arc<dyn DaemonSessionHost> = Arc::clone(&runner_arc) as Arc<dyn DaemonSessionHost>;
    let bound = DaemonRuntime::bind_with_dir(
        daemon_dir,
        store,
        channel_driver,
        host,
        Some(ticker),
        engine_options,
    )?;

    let interactive = InteractiveSessionManager::from_daemon_runner(
        Arc::clone(&runner_arc),
        idle_ttl_ms.map(Duration::from_millis),
    )?;
    let interactive_arc = Arc::new(interactive);
    bound.attach_interactive_sessions(Arc::clone(&interactive_arc));

    let mut remote_gateway_handle = if let Some(gw_cfg) = remote.to_gateway_config(&agent_dir)? {
        let handle = RemoteGateway::spawn(
            gw_cfg,
            remote_auth,
            Arc::clone(&interactive_arc),
            Some(bound.live_events_sender()),
        )
        .await?;
        let info = handle.runtime_info();
        bound.attach_remote_gateway(info.clone(), handle.active_ws_registry());
        log_writer.write_entry(
            ChannelLogLevel::Info,
            "daemon.remote_gateway",
            &format!(
                "remote gateway listening on {}://{} (routes=[{}])",
                info.scheme,
                info.listen_addr,
                info.routes.join(", ")
            ),
        );
        Some(handle)
    } else {
        None
    };

    let _ = super::service::clear_service_error(&agent_dir);

    let stop_handle = bound.stop_handle();
    *active_engine_stop
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(stop_handle.clone());
    if supervisor_signal.is_aborted() {
        stop_handle.abort();
    }

    let res = tokio::select! {
        res = bound.run() => res,
        gw_exit = async {
            match remote_gateway_handle.as_mut() {
                Some(handle) => handle.wait_server_exit().await,
                None => std::future::pending().await,
            }
        } => {
            stop_handle.abort();
            Err(DaemonError::TransientStorage(match gw_exit {
                Ok(()) => "remote gateway server exited unexpectedly".to_owned(),
                Err(err) => format!("remote gateway server task panicked: {err}"),
            }))
        }
    };
    if let Some(handle) = remote_gateway_handle {
        handle.shutdown().await;
    }
    *active_engine_stop
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    res
}

pub(super) async fn wait_for_termination_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                match sigterm.as_mut() {
                    Some(stream) => {
                        let _ = stream.recv().await;
                    }
                    None => std::future::pending::<()>().await,
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

async fn run_status(cli: &DaemonCliEnv, json_output: bool) -> Result<i32, String> {
    let agent_dir = resolve_agent_dir_only(cli)?;
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);
    let status = client
        .status()
        .await
        .map_err(|err| format_ipc_error(&agent_dir, err))?;

    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(&status).map_err(|e| e.to_string())?
        );
    } else {
        println!("Daemon running (pid {})", status.pid);
        println!("  Socket:              {}", status.socket_path.display());
        println!("  Uptime:              {}s", status.uptime_ms / 1_000);
        println!(
            "  Channels (gen {}):    [{}]",
            status.channel_generation,
            status.active_channels.join(", ")
        );
        if let Some(mode) = status.permission_mode {
            if let Some(rules) = status.permission_rules
                && rules.total() > 0
            {
                println!(
                    "  Permissions:         {mode} (deny: {}, ask: {}, allow: {})",
                    rules.deny, rules.ask, rules.allow
                );
            } else {
                println!("  Permissions:         {mode}");
            }
        }
        if let Some(addr) = status.webhook_listen_addr {
            println!("  Webhook listener:    http://{addr}");
        }
        if let Some(ref rg) = status.remote_gateway {
            println!("  Remote gateway:      {}://{}", rg.scheme, rg.listen_addr);
            if !rg.routes.is_empty() {
                println!("  Remote routes:       {}", rg.routes.join(", "));
            }
            if let Some(ref pin) = rg.cert_spki_fingerprint {
                println!("  Remote TLS pin:      {pin}");
            }
        }
        println!(
            "  Inbox:               {} pending, {} running, {} completed",
            status.inbox.pending, status.inbox.claimed, status.inbox.completed
        );
        println!("  Pending approvals:   {}", status.pending_approvals);
        println!(
            "  In-memory sessions:  {}",
            status.active_in_memory_sessions
        );
        println!(
            "  Outbox:              {} pending, {} quiet-held, {} delivered, {} local-retained, {} dead-letter",
            status.outbox.pending,
            status.outbox.held_for_quiet_hours,
            status.outbox.delivered,
            status.outbox.local_retained,
            status.outbox.dead_letter
        );
        if let Some(ref dreaming) = status.dreaming {
            let last_at = format_dreaming_timestamp(dreaming.last_dream_at_ms);
            let notes_count = count_daemon_notes(&agent_dir);
            println!(
                "  Dreaming:            {} (last: {}, notes: {})",
                dreaming.last_status, last_at, notes_count
            );
        }
    }
    Ok(0)
}

fn format_dreaming_timestamp(ts_ms: i64) -> String {
    if ts_ms <= 0 {
        return "never".to_owned();
    }
    jiff::Timestamp::from_millisecond(ts_ms)
        .ok()
        .map(|ts| {
            ts.to_zoned_datetime(jiff::tz::TimeZone::UTC)
                .strftime("%Y-%m-%d %H:%MZ")
                .to_string()
        })
        .unwrap_or_else(|| ts_ms.to_string())
}

fn count_daemon_notes(agent_dir: &Path) -> usize {
    if let Ok(cfg) = load_wiki_memory_config(agent_dir, None)
        && let Ok(store) = pi_plugin_memory::WikiMemoryStore::open(cfg)
        && let Ok(Some(_)) = store.current_revision()
        && let Ok(pages) = store.current_page_count()
    {
        return pages;
    }
    let notes_dir = agent_dir.join("daemon").join("home").join("notes");
    count_markdown_files_recursive(&notes_dir)
}

fn count_markdown_files_recursive(dir: &Path) -> usize {
    let Ok(meta) = fs::symlink_metadata(dir) else {
        return 0;
    };
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return 0;
    }
    let Ok(entries) = fs::read_dir(dir) else {
        return 0;
    };
    let mut count = 0_usize;
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(entry_meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if entry_meta.file_type().is_symlink() {
            continue;
        }
        if entry_meta.is_dir() {
            count += count_markdown_files_recursive(&path);
        } else if entry_meta.is_file() && path.extension().and_then(|e| e.to_str()) == Some("md") {
            count += 1;
        }
    }
    count
}

async fn run_dream_command(
    cli: &DaemonCliEnv,
    subcommand: Option<&DaemonDreamAction>,
    force: bool,
    focus: Option<&str>,
    dry_run: bool,
    json_output: bool,
) -> Result<i32, String> {
    let agent_dir = resolve_agent_dir_only(cli)?;
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);

    match subcommand {
        None => {
            let report = client
                .trigger_dream_with_options(force, focus.map(str::to_owned), dry_run)
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            print_daemon_dream_report(&report, json_output, "pi daemon dream")?;
            Ok(if report.status == DreamOutcomeStatus::Failed {
                1
            } else {
                0
            })
        }
        Some(DaemonDreamAction::Status { json }) => {
            let effective_json = *json || json_output;
            let status = client
                .dream_status()
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            if effective_json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&status).map_err(|e| e.to_string())?
                );
            } else {
                print_daemon_dream_status_human(&status);
            }
            Ok(0)
        }
        Some(DaemonDreamAction::Apply { run_id, json }) => {
            let effective_json = *json || json_output;
            let res = client
                .dream_apply(run_id)
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            print_daemon_dream_action(&res, effective_json)?;
            Ok(0)
        }
        Some(DaemonDreamAction::Discard { run_id, json }) => {
            let effective_json = *json || json_output;
            let res = client
                .dream_discard(run_id)
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            print_daemon_dream_action(&res, effective_json)?;
            Ok(0)
        }
        Some(DaemonDreamAction::History { json }) => {
            let effective_json = *json || json_output;
            let revisions = client
                .dream_history()
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            print_daemon_dream_history(&revisions, effective_json)?;
            Ok(0)
        }
        Some(DaemonDreamAction::Rollback {
            target_revision,
            json,
        }) => {
            let effective_json = *json || json_output;
            let res = client
                .dream_rollback(*target_revision)
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            print_daemon_dream_action(&res, effective_json)?;
            Ok(0)
        }
    }
}

fn print_daemon_dream_report(
    report: &crate::DaemonDreamReport,
    json_output: bool,
    cmd_prefix: &str,
) -> Result<(), String> {
    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(report).map_err(|e| e.to_string())?
        );
        return Ok(());
    }
    let rev_hint = report
        .published_revision
        .map(|r| format!(" -> Wiki rev-{r}"))
        .unwrap_or_default();
    let run_hint = report
        .run_id
        .as_deref()
        .or(report.session_id.as_deref())
        .map(|id| format!(" (run {id})"))
        .unwrap_or_default();
    println!(
        "Dreaming {}{rev_hint}: reviewed {} session(s), pruned {} stale checkpoint(s){run_hint}.",
        report.status.as_str(),
        report.reviewed_sessions,
        report.pruned_checkpoints,
    );
    if let Some(ref summary) = report.summary {
        println!("  Summary: {summary}");
    }
    if report.status == DreamOutcomeStatus::PendingReview
        && let Some(ref run_id) = report.run_id
    {
        println!("  Next: run `{cmd_prefix} apply {run_id}` or `{cmd_prefix} discard {run_id}`.");
    }
    Ok(())
}

fn print_daemon_dream_status_human(status: &crate::DaemonDreamStatusReport) {
    let rev_str = status
        .current_revision
        .map(|r| format!("rev-{r}"))
        .unwrap_or_else(|| "none (rev-0)".to_owned());
    println!(
        "Wiki revision:              {rev_str} ({} page(s))",
        status.page_count
    );
    println!("Publish mode:               {}", status.publish_mode);
    println!("Pending inbox-notes:        {}", status.pending_inbox_notes);
    println!(
        "Session queue:              {} unanalyzed, {} analyzed-pending-reduce",
        status.unanalyzed_sessions, status.analyzed_pending_reduce_sessions
    );
    if let Some(ref rid) = status.pending_review_run_id {
        println!("Pending review proposal:    {rid}");
        if let Some(ref summary) = status.pending_review_summary {
            println!("  Preview: {summary}");
        }
    } else {
        println!("Pending review proposal:    none");
    }
    println!(
        "Last Dreaming status:       {}",
        status.dreaming.last_status
    );
}

fn print_daemon_dream_action(
    res: &crate::DaemonDreamActionReport,
    json_output: bool,
) -> Result<(), String> {
    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(res).map_err(|e| e.to_string())?
        );
    } else {
        println!("{}", res.message);
    }
    Ok(())
}

fn print_daemon_dream_history(
    revisions: &[crate::DaemonWikiRevisionSummary],
    json_output: bool,
) -> Result<(), String> {
    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({ "revisions": revisions }))
                .map_err(|e| e.to_string())?
        );
        return Ok(());
    }
    if revisions.is_empty() {
        println!("No published Wiki revisions yet.");
        return Ok(());
    }
    for rev in revisions {
        let parent = rev
            .parent_revision
            .map(|p| format!(" (parent rev-{p})"))
            .unwrap_or_default();
        println!(
            "rev-{}{parent}  pages={}  run={}  published_ms={}  sha256={}",
            rev.revision,
            rev.page_count,
            rev.run_id,
            rev.published_at_ms,
            &rev.sha256[..rev.sha256.len().min(12)]
        );
    }
    Ok(())
}

async fn run_stop(cli: &DaemonCliEnv, json_output: bool) -> Result<i32, String> {
    let agent_dir = resolve_agent_dir_only(cli)?;
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);
    let sock_path = client.socket_path().to_path_buf();
    client
        .stop()
        .await
        .map_err(|err| format_ipc_error(&agent_dir, err))?;

    let deadline = Instant::now() + STOP_WAIT_TIMEOUT;
    while sock_path.exists() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "stopped": true,
                "socketPath": sock_path,
            }))
            .map_err(|e| e.to_string())?
        );
    } else {
        println!("Daemon stopped ({}).", sock_path.display());
    }
    Ok(0)
}

async fn run_reload(cli: &DaemonCliEnv, json_output: bool) -> Result<i32, String> {
    let agent_dir = resolve_agent_dir_only(cli)?;
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);
    let report = client
        .reload()
        .await
        .map_err(|err| format_ipc_error(&agent_dir, err))?;

    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
        );
    } else {
        println!(
            "Reloaded channels -> generation {} ([{}])",
            report.channel_generation,
            report.active_channels.join(", ")
        );
        for diag in &report.diagnostics {
            println!("  warning: {diag}");
        }
    }
    Ok(0)
}

async fn run_pair(
    cli: &DaemonCliEnv,
    channel_id: Option<&str>,
    device: bool,
    role: &str,
    allow_admin_pair: bool,
    list: bool,
    json_output: bool,
) -> Result<i32, String> {
    if allow_admin_pair && (!device || list) {
        return Err(
            "`--allow-admin-pair` requires `--device` (and cannot be combined with `--list`)"
                .to_owned(),
        );
    }

    let agent_dir = resolve_agent_dir_only(cli)?;
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);

    if device {
        if list {
            return run_devices(cli, None, false, json_output).await;
        }
        let parsed_role = role
            .parse::<RemoteDeviceRole>()
            .map_err(|err| err.to_string())?;
        let report = client
            .remote_pair_with_options(parsed_role, allow_admin_pair)
            .await
            .map_err(|err| format_ipc_error(&agent_dir, err))?;
        if json_output {
            println!(
                "{}",
                serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
            );
        } else {
            if let Some(qr) = super::qr::render_terminal_qr(&report.pairing_uri) {
                println!("{qr}");
            }
            println!(
                "Remote device pairing code (role `{}`): {}",
                report.role.as_str(),
                report.code
            );
            println!("  Host ID:     {}", report.host_id);
            if report.allow_admin_pair {
                println!("  Admin Pair:  enabled (`admin:pair` scope granted)");
            }
            println!("  Pairing URI: {}", report.pairing_uri);
            if let Some(ref gw) = report.remote_gateway {
                println!("  Gateway:     {}://{}", gw.scheme, gw.listen_addr);
                if let Some(ref pin) = gw.cert_spki_fingerprint {
                    println!("  TLS Pin:     {pin}");
                }
            } else {
                println!(
                    "  Note:        remote gateway is not listening (restart daemon with `--remote-addr <addr>`)."
                );
            }
            println!("  Valid for:   10 minutes (max 5 failed attempts).");
        }
        return Ok(0);
    }

    let effective_list = list || channel_id.is_none();
    let report = client
        .pair(channel_id.map(str::to_owned), effective_list)
        .await
        .map_err(|err| format_ipc_error(&agent_dir, err))?;

    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
        );
    } else if let Some(ref code) = report.issued_code {
        let ch = report.channel_id.as_deref().unwrap_or("unknown");
        println!(
            "Pairing code for `{ch}`: {code} (valid for 10 minutes; send `{code}` from your owner account)."
        );
    } else {
        println!("Owner pairings ({}):", report.owner_pairings.len());
        for entry in &report.owner_pairings {
            println!(
                "  - {}: owner `{}` (thread `{}`)",
                entry.channel_id, entry.owner_user_id, entry.paired_thread
            );
        }
    }
    Ok(0)
}

async fn run_devices(
    cli: &DaemonCliEnv,
    command: Option<&DaemonDevicesAction>,
    include_revoked: bool,
    json_output: bool,
) -> Result<i32, String> {
    let agent_dir = resolve_agent_dir_only(cli)?;
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);

    match command {
        None => {
            let devices = client
                .remote_devices_list(include_revoked)
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            print_remote_devices(&devices, json_output)?;
            Ok(0)
        }
        Some(DaemonDevicesAction::List {
            include_revoked: sub_revoked,
            json: sub_json,
        }) => {
            let devices = client
                .remote_devices_list(*sub_revoked || include_revoked)
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            print_remote_devices(&devices, *sub_json || json_output)?;
            Ok(0)
        }
        Some(DaemonDevicesAction::Revoke {
            device_id,
            json: sub_json,
        }) => {
            let revoked = client
                .remote_device_revoke(device_id)
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            if *sub_json || json_output {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&json!({
                        "deviceId": device_id,
                        "revoked": revoked,
                    }))
                    .map_err(|e| e.to_string())?
                );
            } else if revoked {
                println!("Revoked remote device `{device_id}`.");
            } else {
                println!("Remote device `{device_id}` was not active or not found.");
            }
            Ok(0)
        }
    }
}

fn print_remote_devices(
    devices: &[crate::RemoteDeviceRecord],
    json_output: bool,
) -> Result<(), String> {
    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(&json!({ "devices": devices }))
                .map_err(|e| e.to_string())?
        );
    } else if devices.is_empty() {
        println!("No paired remote devices.");
    } else {
        println!("Paired remote devices ({}):", devices.len());
        for dev in devices {
            let status = if dev.revoked_at_ms.is_some() {
                "revoked"
            } else {
                "active"
            };
            println!(
                "  - {}  {} ({}, role={}, {})",
                dev.device_id,
                dev.device_name,
                dev.platform.as_str(),
                dev.role.as_str(),
                status
            );
        }
    }
    Ok(())
}

async fn run_handoff(
    cli: &DaemonCliEnv,
    session_id_or_path: &str,
    raw_thread: &str,
    json_output: bool,
) -> Result<i32, String> {
    let agent_dir = resolve_agent_dir_only(cli)?;
    let thread = parse_thread_key(raw_thread)?;
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);
    let report = client
        .handoff(session_id_or_path, thread)
        .await
        .map_err(|err| format_ipc_error(&agent_dir, err))?;

    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
        );
    } else {
        println!(
            "Adopted session {} ({}) onto thread `{}`.",
            report.session_id,
            report.session_jsonl_path.display(),
            report.thread
        );
    }
    Ok(0)
}

async fn run_worktree(
    cli: &DaemonCliEnv,
    subcommand: Option<&DaemonWorktreeAction>,
    top_json: bool,
) -> Result<i32, String> {
    let agent_dir = resolve_agent_dir_only(cli)?;
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);

    match subcommand {
        None => {
            let worktrees = client
                .worktree_list()
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            print_worktrees("Active managed worktrees", &worktrees, top_json)?;
        }
        Some(DaemonWorktreeAction::List { json }) => {
            let worktrees = client
                .worktree_list()
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            print_worktrees("Active managed worktrees", &worktrees, *json || top_json)?;
        }
        Some(DaemonWorktreeAction::Prune {
            max_idle_hours,
            max_idle_ms,
            json,
        }) => {
            let cutoff_ms = max_idle_ms.unwrap_or_else(|| {
                i64::try_from(max_idle_hours.saturating_mul(3_600_000)).unwrap_or(i64::MAX)
            });
            let pruned = client
                .worktree_prune(cutoff_ms)
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            print_worktrees("Pruned clean idle worktrees", &pruned, *json || top_json)?;
        }
    }
    Ok(0)
}

fn print_worktrees(
    heading: &str,
    worktrees: &[crate::DaemonWorktreeInfo],
    json_output: bool,
) -> Result<(), String> {
    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(worktrees).map_err(|e| e.to_string())?
        );
    } else if worktrees.is_empty() {
        println!("{heading}: none.");
    } else {
        println!("{heading} ({}):", worktrees.len());
        for wt in worktrees {
            println!(
                "  - [{}] {} ({} @ {})",
                wt.workspace_name,
                wt.branch,
                wt.worktree_path.display(),
                wt.session_id
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_thread_key_accepts_dm_and_threaded_conversations_and_rejects_malformed() {
        assert_eq!(
            parse_thread_key("feishu:oc_123").unwrap(),
            ThreadKey::new("feishu", "oc_123")
        );
        assert_eq!(
            parse_thread_key("feishu:oc_123:om_root_456").unwrap(),
            ThreadKey::thread("feishu", "oc_123", "om_root_456")
        );
        assert!(parse_thread_key("feishu").is_err());
        assert!(parse_thread_key(":oc_123").is_err());
        assert!(parse_thread_key("feishu:").is_err());
    }

    #[test]
    fn load_feishu_channel_options_enforces_0600_populates_attachment_dir_and_supports_env_fallback()
     {
        let temp = tempfile::tempdir().unwrap();
        let agent_dir = temp.path();
        let channels_path = agent_dir.join("channels.json");
        let no_env = |_key: &str| -> Option<String> { None };

        // 1. No file + no env -> Ok(None).
        assert!(
            load_feishu_channel_options_with_env(agent_dir, no_env)
                .unwrap()
                .is_none()
        );

        // 2. Env fallback: FEISHU_APP_ID without FEISHU_APP_SECRET fails clearly.
        let missing_secret_err = load_feishu_channel_options_with_env(agent_dir, |key| match key {
            "FEISHU_APP_ID" => Some("cli_env_1".to_owned()),
            _ => None,
        })
        .expect_err("missing FEISHU_APP_SECRET must error");
        assert!(
            missing_secret_err.contains("FEISHU_APP_ID is set but FEISHU_APP_SECRET is missing"),
            "unexpected error: {missing_secret_err}"
        );

        // 3. Env fallback: valid FEISHU_APP_ID + FEISHU_APP_SECRET + FEISHU_DOMAIN + FEISHU_CARD_MODE.
        let env_opts = load_feishu_channel_options_with_env(agent_dir, |key| match key {
            "FEISHU_APP_ID" => Some("cli_env_1".to_owned()),
            "FEISHU_APP_SECRET" => Some("sec_env_1".to_owned()),
            "FEISHU_DOMAIN" => Some("lark".to_owned()),
            "FEISHU_CARD_MODE" => Some("patch".to_owned()),
            _ => None,
        })
        .expect("valid env fallback")
        .expect("feishu options present");
        assert_eq!(env_opts.app_id, "cli_env_1");
        assert_eq!(env_opts.domain, "lark");
        assert_eq!(env_opts.card_mode, FeishuCardMode::Patch);
        assert_eq!(
            env_opts.app_secret_env.as_deref(),
            Some("FEISHU_APP_SECRET")
        );
        assert_eq!(
            env_opts.attachment_dir,
            Some(agent_dir.join("daemon").join("attachments").join("feishu"))
        );

        // 4. Valid 0600 channels.json with sibling channel section + omitted attachmentDir.
        fs::write(
            &channels_path,
            serde_json::to_string_pretty(&json!({
                "slack": { "enabled": false },
                "feishu": {
                    "enabled": true,
                    "domain": "feishu",
                    "appId": "cli_file_1",
                    "appSecret": "sec_file_secret_xyz"
                }
            }))
            .unwrap(),
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&channels_path, fs::Permissions::from_mode(0o600)).unwrap();
        }
        let file_opts = load_feishu_channel_options_with_env(agent_dir, no_env)
            .expect("valid 0600 channels.json")
            .expect("feishu options present");
        assert_eq!(file_opts.app_id, "cli_file_1");
        assert_eq!(
            file_opts.attachment_dir,
            Some(agent_dir.join("daemon").join("attachments").join("feishu"))
        );

        // 5. Explicit `"enabled": false` returns Ok(None) even if FEISHU_APP_ID env is set.
        fs::write(
            &channels_path,
            serde_json::to_string_pretty(&json!({
                "feishu": {
                    "enabled": false,
                    "appId": "cli_disabled"
                }
            }))
            .unwrap(),
        )
        .unwrap();
        assert!(
            load_feishu_channel_options_with_env(agent_dir, |key| match key {
                "FEISHU_APP_ID" => Some("cli_env_should_not_override".to_owned()),
                "FEISHU_APP_SECRET" => Some("sec_env".to_owned()),
                _ => None,
            })
            .expect("disabled feishu should succeed")
            .is_none()
        );

        // 6. channels.json without `"feishu"` key falls back cleanly to env vars.
        fs::write(&channels_path, r#"{"slack": {"enabled": false}}"#).unwrap();
        let fallback_opts = load_feishu_channel_options_with_env(agent_dir, |key| match key {
            "FEISHU_APP_ID" => Some("cli_env_fallback".to_owned()),
            "FEISHU_APP_SECRET" => Some("sec_env_fallback".to_owned()),
            _ => None,
        })
        .expect("env fallback when feishu section absent")
        .expect("feishu options present");
        assert_eq!(fallback_opts.app_id, "cli_env_fallback");

        // 7. Unknown field inside `feishu` fails without leaking `appSecret`.
        let sentinel = "super_secret_never_leak_554433";
        fs::write(
            &channels_path,
            serde_json::to_string_pretty(&json!({
                "feishu": {
                    "appId": "cli_bad",
                    "appSecret": sentinel,
                    "unknownKey": true
                }
            }))
            .unwrap(),
        )
        .unwrap();
        let err = load_feishu_channel_options_with_env(agent_dir, no_env)
            .expect_err("unknown feishu key must fail");
        assert!(!err.contains(sentinel), "error leaked appSecret: {err}");

        // 8. 0644 permissions rejected on Unix without leaking secret.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&channels_path, fs::Permissions::from_mode(0o644)).unwrap();
            let perm_err = load_feishu_channel_options_with_env(agent_dir, no_env)
                .expect_err("0644 channels.json must be rejected");
            assert!(
                perm_err.contains("chmod 600"),
                "unexpected error: {perm_err}"
            );
            assert!(!perm_err.contains(sentinel));
        }

        // 9. Valid `daemon.permissionMode` in 0600 channels.json parses cleanly, and invalid fails.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&channels_path, fs::Permissions::from_mode(0o600)).unwrap();
        }
        fs::write(
            &channels_path,
            serde_json::to_string_pretty(&json!({
                "daemon": { "permissionMode": "bypass" },
                "feishu": {
                    "enabled": true,
                    "appId": "cli_mode_1",
                    "appSecret": "sec_mode_1"
                }
            }))
            .unwrap(),
        )
        .unwrap();
        let loaded =
            load_channels_config_with_env(agent_dir, no_env).expect("valid daemon section");
        assert_eq!(
            loaded.daemon_permission_mode,
            Some(OwnerPermissionMode::Bypass)
        );
        assert!(loaded.feishu.is_some());

        fs::write(
            &channels_path,
            serde_json::to_string_pretty(&json!({
                "daemon": { "permissionMode": "invalid-tier" }
            }))
            .unwrap(),
        )
        .unwrap();
        let bad_mode = load_channels_config_with_env(agent_dir, no_env)
            .expect_err("invalid daemon.permissionMode must fail");
        assert!(bad_mode.contains("invalid `daemon` configuration"));

        // 10. `daemon.dreaming` section parses, defaults cleanly when omitted, validates bounds,
        //     and hot-reloads via `ChannelDiscoveryConfig::build_factories`.
        fs::write(
            &channels_path,
            serde_json::to_string_pretty(&json!({
                "daemon": {
                    "permissionMode": "plan",
                    "dreaming": {
                        "enabled": false,
                        "intervalMs": 120000,
                        "minIdleMs": 30000,
                        "staleCheckpointTtlMs": 86400000,
                        "maxTranscriptExcerptBytes": 8192
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();
        let loaded_dream =
            load_channels_config_with_env(agent_dir, no_env).expect("valid daemon.dreaming");
        assert!(!loaded_dream.dreaming.enabled);
        assert_eq!(loaded_dream.dreaming.interval_ms, 120_000);
        assert_eq!(loaded_dream.dreaming.min_idle_ms, 30_000);
        assert_eq!(loaded_dream.dreaming.stale_checkpoint_ttl_ms, 86_400_000);
        assert_eq!(loaded_dream.dreaming.max_transcript_excerpt_bytes, 8_192);

        let shared_perm = Arc::new(RwLock::new(PermissionConfig::default()));
        let perm_reload_epoch = Arc::new(AtomicU64::new(0));
        let shared_dream = Arc::new(RwLock::new(DreamingConfig::default()));
        let shared_wiki = Arc::new(RwLock::new(
            WikiMemoryConfig::default_for_agent_dir(agent_dir).unwrap(),
        ));
        let discovery = ChannelDiscoveryConfig {
            cwd: agent_dir.to_path_buf(),
            agent_dir: agent_dir.to_path_buf(),
            project_trusted: false,
            explicit_native_plugins: Vec::new(),
            webhook_addr: None,
            webhook_secret: None,
            permission_mode_override: None,
            shared_permission_config: Arc::clone(&shared_perm),
            permission_config_reload_epoch: Arc::clone(&perm_reload_epoch),
            shared_dreaming_config: Arc::clone(&shared_dream),
            shared_wiki_config: Arc::clone(&shared_wiki),
            tracked_webhooks: Arc::new(Mutex::new(Vec::new())),
            tracked_feishu: Arc::new(Mutex::new(Vec::new())),
            staged_reload: Arc::new(Mutex::new(None)),
            log_writer: None,
        };
        discovery
            .build_factories(&PrepareContext::default())
            .expect("initial build_factories");
        assert_eq!(perm_reload_epoch.load(Ordering::Acquire), 1);
        assert!(!shared_dream.read().unwrap().enabled);
        assert_eq!(shared_dream.read().unwrap().interval_ms, 120_000);

        fs::write(
            &channels_path,
            serde_json::to_string_pretty(&json!({
                "daemon": {
                    "dreaming": {
                        "enabled": true,
                        "intervalMs": 3600000
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();
        discovery
            .build_factories(&PrepareContext::default())
            .expect("hot-reload build_factories");
        assert_eq!(perm_reload_epoch.load(Ordering::Acquire), 2);
        assert!(shared_dream.read().unwrap().enabled);
        assert_eq!(shared_dream.read().unwrap().interval_ms, 3_600_000);

        fs::write(
            &channels_path,
            r#"{"daemon":{"dreaming":{"intervalMs":-1}}}"#,
        )
        .unwrap();
        let bad_dream = discovery
            .build_factories(&PrepareContext::default())
            .err()
            .expect("negative intervalMs must fail atomically");
        assert!(bad_dream.contains("invalid `daemon` configuration"));
        assert_eq!(perm_reload_epoch.load(Ordering::Acquire), 2);
        assert_eq!(shared_dream.read().unwrap().interval_ms, 3_600_000);
    }

    #[test]
    fn test_daemon_reload_rolls_back_atomically_on_invalid_memory_json() {
        let dir = tempfile::tempdir().unwrap();
        let agent_dir = dir.path();
        let memory_path = agent_dir.join("memory.json");
        fs::write(
            &memory_path,
            serde_json::to_string_pretty(&json!({
                "version": 1,
                "enabled": true,
                "provider": "wiki",
                "providers": {
                    "wiki": {
                        "dreaming": {
                            "maxParallelAnalyzers": 4,
                            "intervalMs": 240000
                        }
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();

        let shared_perm = Arc::new(RwLock::new(PermissionConfig::default()));
        let perm_reload_epoch = Arc::new(AtomicU64::new(0));
        let shared_dream = Arc::new(RwLock::new(DreamingConfig::default()));
        let shared_wiki = Arc::new(RwLock::new(
            WikiMemoryConfig::default_for_agent_dir(agent_dir).unwrap(),
        ));
        let discovery = ChannelDiscoveryConfig {
            cwd: agent_dir.to_path_buf(),
            agent_dir: agent_dir.to_path_buf(),
            project_trusted: false,
            explicit_native_plugins: Vec::new(),
            webhook_addr: None,
            webhook_secret: None,
            permission_mode_override: None,
            shared_permission_config: Arc::clone(&shared_perm),
            permission_config_reload_epoch: Arc::clone(&perm_reload_epoch),
            shared_dreaming_config: Arc::clone(&shared_dream),
            shared_wiki_config: Arc::clone(&shared_wiki),
            tracked_webhooks: Arc::new(Mutex::new(Vec::new())),
            tracked_feishu: Arc::new(Mutex::new(Vec::new())),
            staged_reload: Arc::new(Mutex::new(None)),
            log_writer: None,
        };

        discovery
            .build_factories(&PrepareContext::default())
            .expect("valid memory.json should load");
        assert_eq!(
            shared_wiki.read().unwrap().dreaming.max_parallel_analyzers,
            4
        );
        assert_eq!(shared_dream.read().unwrap().interval_ms, 240_000);

        fs::write(
            &memory_path,
            r#"{"version":1,"enabled":true,"provider":"wiki","providers":{"wiki":{"dreaming":{"maxParallelAnalyzers":99}}}}"#,
        )
        .unwrap();
        let err = discovery
            .build_factories(&PrepareContext::default())
            .err()
            .expect("invalid memory.json must fail atomically");
        assert!(err.contains("maxParallelAnalyzers"));
        assert_eq!(
            shared_wiki.read().unwrap().dreaming.max_parallel_analyzers,
            4
        );
        assert_eq!(shared_dream.read().unwrap().interval_ms, 240_000);
    }

    #[test]
    fn test_channels_json_legacy_dreaming_explicit_presence_preserves_subhour_ms() {
        let dir = tempfile::tempdir().unwrap();
        let channels_path = dir.path().join(CHANNELS_CONFIG_FILE_NAME);
        fs::write(
            &channels_path,
            r#"{"daemon":{"dreaming":{"intervalMs":120000,"minIdleMs":5000}}}"#,
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&channels_path, fs::Permissions::from_mode(0o600)).unwrap();
        }
        let loaded = load_channels_config(dir.path()).unwrap();
        let wiki_cfg =
            load_wiki_memory_config(dir.path(), loaded.dreaming_fallback.as_ref()).unwrap();
        assert_eq!(wiki_cfg.dreaming.interval_ms, 120_000);
        assert_eq!(wiki_cfg.dreaming.min_idle_ms, 5_000);
    }

    #[test]
    fn validates_remote_gateway_start_options() {
        // Validation catches incomplete TLS pairs and remote options without --remote-addr.
        let half_tls = RemoteStartOptions {
            addr: Some("127.0.0.1:0".parse().unwrap()),
            tls_cert: Some(PathBuf::from("/tmp/cert.pem")),
            tls_key: None,
            ..Default::default()
        };
        assert!(half_tls.validate().is_err());

        let orphan_route = RemoteStartOptions {
            addr: None,
            routes: vec!["https://example.ts.net".to_owned()],
            ..Default::default()
        };
        assert!(orphan_route.validate().is_err());

        let conflicting_tls = RemoteStartOptions {
            addr: Some("127.0.0.1:0".parse().unwrap()),
            tls_cert: Some(PathBuf::from("/tmp/cert.pem")),
            tls_key: Some(PathBuf::from("/tmp/key.pem")),
            tls_auto: true,
            ..Default::default()
        };
        assert!(conflicting_tls.validate().is_err());
    }

    #[test]
    fn resolve_spawn_executable_prefers_node_entrypoint_over_native_bin_when_js_host_enabled() {
        let dir = tempfile::tempdir().unwrap();
        let fake_native = dir.path().join("pi-native");
        fs::write(&fake_native, "#!/bin/sh\n").unwrap();
        let fake_node = dir.path().join("node");
        fs::write(&fake_node, "#!/bin/sh\n").unwrap();

        let (exe_js, args_js) = resolve_spawn_executable_with_inputs(
            true,
            Some(fake_native.to_string_lossy().as_ref()),
            Some("/opt/pi/dist/bin/pi.js"),
            &fake_node,
        );
        assert_eq!(exe_js, fake_node);
        assert_eq!(args_js, vec!["/opt/pi/dist/bin/pi.js".to_owned()]);

        let (exe_native, args_native) = resolve_spawn_executable_with_inputs(
            false,
            Some(fake_native.to_string_lossy().as_ref()),
            Some("/opt/pi/dist/bin/pi.js"),
            &fake_node,
        );
        assert_eq!(exe_native, fake_native);
        assert!(args_native.is_empty());
    }

    #[test]
    fn collect_known_secrets_redacts_catalog_provider_env_vars_and_models_json_refs() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            dir.path().join("models.json"),
            serde_json::json!({
                "providers": {
                    "custom-env": {
                        "baseUrl": "https://api.example.com/v1",
                        "apiKey": "${CUSTOM_GATEWAY_TOKEN}",
                        "headers": {
                            "X-Extra-Auth": "Bearer $EXTRA_HEADER_SECRET"
                        }
                    },
                    "custom-name": {
                        "baseUrl": "https://api.example.com/v1",
                        "apiKey": "NAMED_PROVIDER_KEY"
                    },
                    "custom-inline": {
                        "baseUrl": "https://api.example.com/v1",
                        "apiKey": "sk-inline-secret-value"
                    }
                }
            })
            .to_string(),
        )
        .unwrap();

        let env_map = std::collections::HashMap::from([
            ("ANTHROPIC_API_KEY", "sk-ant-secret-1"),
            ("GEMINI_API_KEY", "gem-secret-2"),
            ("OPENROUTER_API_KEY", "or-secret-3"),
            ("PI_API_KEY_OVERRIDE", "override-secret-4"),
            ("GITHUB_TOKEN", "ghp-secret-5"),
            ("CUSTOM_GATEWAY_TOKEN", "gw-secret-6"),
            ("EXTRA_HEADER_SECRET", "hdr-secret-7"),
            ("NAMED_PROVIDER_KEY", "named-secret-8"),
            ("TYPESAFE_API_KEY", "ts-secret-9"),
            ("CEREBRAS_API_KEY", "csk-secret-10"),
            ("NVIDIA_API_KEY", "nvapi-secret-11"),
            ("FIREWORKS_API_KEY", "fw-secret-12"),
            ("TOGETHER_API_KEY", "tog-secret-13"),
        ]);

        let secrets = collect_known_secrets_with_env(dir.path(), None, None, |key| {
            env_map.get(key).map(|v| (*v).to_owned())
        });

        for expected in [
            "sk-ant-secret-1",
            "gem-secret-2",
            "or-secret-3",
            "override-secret-4",
            "ghp-secret-5",
            "gw-secret-6",
            "hdr-secret-7",
            "named-secret-8",
            "ts-secret-9",
            "csk-secret-10",
            "nvapi-secret-11",
            "fw-secret-12",
            "tog-secret-13",
            "sk-inline-secret-value",
        ] {
            assert!(
                secrets.iter().any(|s| s == expected),
                "expected `{expected}` in collected secrets: {secrets:?}"
            );
        }
    }
}
