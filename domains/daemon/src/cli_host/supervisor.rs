use std::fs;
use std::io::Read;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::{Duration, Instant};

use crate::{
    DaemonError, DaemonIpcClient, DaemonLogOptions, DaemonLogWriter, DaemonRuntime,
    DaemonRuntimeConfig, DaemonSessionHost, DaemonSessionRunner, DaemonStore, DreamingConfig,
    EXIT_FATAL_STORAGE, EXIT_INSECURE_PATH, EXIT_INVALID_INPUT, GlobalTimerTicker,
    InteractiveSessionManager, LOCAL_WEBHOOK_CHANNEL_ID, LocalWebhookChannelPlugin,
    OwnerPermissionMode, PairingService, PermissionConfig, PermissionRuleSet, PrivateDaemonDir,
    RemoteAuthService, RemoteGateway, SignalRouter, SupervisorOptions, WorkerExit,
    exit_code_for_daemon_error, redact_sensitive_text, run_supervisor_with_options,
};
use pi_channel_sdk::{
    ChannelLogLevel, ChannelLogSink, ChannelPlugin, ChannelPluginDriver, ThreadKey,
};
use pi_coding::{CodingHostContext, WorkspaceSpec, attach_coding_environment};
use pi_core::Environment;
use pi_plugin::{AbortHandle, PrepareContext};
use pi_plugin_memory::WikiMemoryConfig;
use pi_settings::SettingsManager;

use super::daemon::{
    ChannelDiscoveryConfig, RemoteStartOptions, StagedChannelReload, collect_known_secrets,
    write_stderr_line,
};
use super::{DaemonCliEnv, evaluate_noninteractive_project_trust, resolve_app_config};

const STARTUP_WAIT_TIMEOUT: Duration = Duration::from_secs(10);
const STARTUP_STDERR_MAX_BYTES: usize = 64 * 1024;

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
pub(super) async fn run_start(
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

#[allow(clippy::too_many_arguments)]
pub(super) async fn run_foreground(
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
    let tracked_channels: Arc<Mutex<Vec<Weak<dyn ChannelPlugin>>>> =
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
        tracked_channels: Arc::clone(&tracked_channels),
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

#[cfg(test)]
mod tests {
    use super::*;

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
}
