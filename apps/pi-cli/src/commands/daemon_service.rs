use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use pi_daemon::{
    DaemonError, DaemonIpcClient, EXIT_ALREADY_RUNNING, EXIT_FATAL_STORAGE, EXIT_INSECURE_PATH,
    EXIT_INVALID_INPUT, OwnerPermissionMode, PrivateDaemonDir, exit_code_for_daemon_error,
    redact_sensitive_text,
};
use serde::Serialize;

use super::daemon::{
    parse_optional_permission_mode, resolve_agent_dir_only, resolve_spawn_executable,
};
use crate::cli::{Cli, DaemonServiceCommand};

const SERVICE_READY_TIMEOUT: Duration = Duration::from_secs(10);
const SERVICE_STOP_TIMEOUT: Duration = Duration::from_secs(5);
const SERVICE_ERROR_MAX_BYTES: u64 = 64 * 1024;
const SAFE_SERVICE_ENV_KEYS: &[&str] = &["PATH", "HOME", "LANG"];

static SERVICE_FILE_NONCE: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ServiceSpec {
    pub(crate) label: String,
    pub(crate) plist_path: PathBuf,
    pub(crate) systemd_unit_name: String,
    pub(crate) systemd_unit_path: PathBuf,
    pub(crate) is_default_instance: bool,
    pub(crate) agent_dir: PathBuf,
}

impl ServiceSpec {
    pub(crate) fn for_agent_dir(agent_dir: &Path, default_agent_dir: Option<&Path>) -> Self {
        Self::for_agent_dir_with_roots(
            agent_dir,
            default_agent_dir,
            user_home_dir().as_deref(),
            xdg_config_home().as_deref(),
        )
    }

    pub(crate) fn for_agent_dir_with_roots(
        agent_dir: &Path,
        default_agent_dir: Option<&Path>,
        home_dir: Option<&Path>,
        xdg_config_dir: Option<&Path>,
    ) -> Self {
        let normalized_agent = normalize_service_path(agent_dir);
        let normalized_default = default_agent_dir.map(normalize_service_path);
        let is_default_instance = normalized_default
            .as_ref()
            .is_some_and(|default_path| default_path == &normalized_agent);

        let (label, systemd_unit_name) = if is_default_instance {
            ("io.pi-rs.daemon".to_owned(), "pi-daemon.service".to_owned())
        } else {
            let short = short_path_hash(&normalized_agent);
            (
                format!("io.pi-rs.daemon.{short}"),
                format!("pi-daemon-{short}.service"),
            )
        };

        let home = home_dir
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."));
        let plist_path = home
            .join("Library")
            .join("LaunchAgents")
            .join(format!("{label}.plist"));
        let config_root = xdg_config_dir
            .map(Path::to_path_buf)
            .unwrap_or_else(|| home.join(".config"));
        let systemd_unit_path = config_root
            .join("systemd")
            .join("user")
            .join(&systemd_unit_name);

        Self {
            label,
            plist_path,
            systemd_unit_name,
            systemd_unit_path,
            is_default_instance,
            agent_dir: normalized_agent,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ServiceInstallParams {
    pub(crate) spec: ServiceSpec,
    pub(crate) executable_path: PathBuf,
    pub(crate) executable_prefix_args: Vec<String>,
    pub(crate) agent_dir: PathBuf,
    pub(crate) permission_mode: Option<OwnerPermissionMode>,
    pub(crate) idle_ttl_ms: Option<u64>,
    pub(crate) env_vars: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LingerStatus {
    pub(crate) user: String,
    pub(crate) enabled: bool,
    pub(crate) raw_output: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) remediation: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ServiceStatusReport {
    pub(crate) platform: &'static str,
    pub(crate) agent_dir: PathBuf,
    pub(crate) service_name: String,
    pub(crate) unit_path: PathBuf,
    pub(crate) installed: bool,
    pub(crate) loaded: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) installed_binary: Option<PathBuf>,
    pub(crate) current_binary: PathBuf,
    pub(crate) binary_exists: bool,
    pub(crate) binary_matches_current: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) running_pid: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) socket_path: Option<PathBuf>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) linger: Option<LingerStatus>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) service_error: Option<String>,
}

pub(crate) fn canonical_default_agent_dir() -> Option<PathBuf> {
    user_home_dir().map(|home| home.join(".pi").join("agent"))
}

pub(crate) fn is_service_installed(agent_dir: &Path) -> bool {
    let spec = ServiceSpec::for_agent_dir(agent_dir, canonical_default_agent_dir().as_deref());
    let path = active_platform_unit_path(&spec);
    path.is_some_and(|p| fs::symlink_metadata(p).is_ok_and(|meta| meta.is_file()))
}

fn active_platform_unit_path(spec: &ServiceSpec) -> Option<&Path> {
    if cfg!(target_os = "macos") {
        Some(&spec.plist_path)
    } else if cfg!(target_os = "linux") {
        Some(&spec.systemd_unit_path)
    } else {
        None
    }
}

pub(crate) fn render_launchd_plist(params: &ServiceInstallParams) -> String {
    let mut args = Vec::new();
    args.push(params.executable_path.to_string_lossy().into_owned());
    args.extend(params.executable_prefix_args.iter().cloned());
    args.push("--agent-dir".to_owned());
    args.push(params.agent_dir.to_string_lossy().into_owned());
    args.push("daemon".to_owned());
    args.push("run".to_owned());
    args.push("--service-managed".to_owned());
    if let Some(mode) = params.permission_mode {
        args.push("--permission-mode".to_owned());
        args.push(mode.as_str().to_owned());
    }
    if let Some(ttl) = params.idle_ttl_ms {
        args.push("--idle-ttl-ms".to_owned());
        args.push(ttl.to_string());
    }

    let safe_env = collect_safe_service_env(&params.env_vars, &params.agent_dir);

    let mut out = String::new();
    out.push_str("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
    out.push_str(
        "<!DOCTYPE plist PUBLIC \"-//Apple//DTD PLIST 1.0//EN\" \"http://www.apple.com/DTDs/PropertyList-1.0.dtd\">\n",
    );
    out.push_str("<plist version=\"1.0\">\n");
    out.push_str("<dict>\n");
    out.push_str("    <key>Label</key>\n");
    out.push_str(&format!(
        "    <string>{}</string>\n",
        escape_xml(&params.spec.label)
    ));
    out.push_str("    <key>ProgramArguments</key>\n");
    out.push_str("    <array>\n");
    for arg in &args {
        out.push_str(&format!("        <string>{}</string>\n", escape_xml(arg)));
    }
    out.push_str("    </array>\n");
    out.push_str("    <key>RunAtLoad</key>\n");
    out.push_str("    <true/>\n");
    out.push_str("    <key>KeepAlive</key>\n");
    out.push_str("    <dict>\n");
    out.push_str("        <key>SuccessfulExit</key><false/>\n");
    out.push_str("    </dict>\n");
    out.push_str("    <key>ThrottleInterval</key><integer>30</integer>\n");
    out.push_str("    <key>EnvironmentVariables</key>\n");
    out.push_str("    <dict>\n");
    for (key, value) in &safe_env {
        out.push_str(&format!(
            "        <key>{}</key>\n        <string>{}</string>\n",
            escape_xml(key),
            escape_xml(value)
        ));
    }
    out.push_str("    </dict>\n");
    out.push_str("    <key>StandardOutPath</key>\n");
    out.push_str("    <string>/dev/null</string>\n");
    out.push_str("    <key>StandardErrorPath</key>\n");
    out.push_str("    <string>/dev/null</string>\n");
    out.push_str("</dict>\n");
    out.push_str("</plist>\n");
    out
}

pub(crate) fn render_systemd_unit(params: &ServiceInstallParams) -> String {
    let mut args = Vec::new();
    args.push(params.executable_path.to_string_lossy().into_owned());
    args.extend(params.executable_prefix_args.iter().cloned());
    args.push("--agent-dir".to_owned());
    args.push(params.agent_dir.to_string_lossy().into_owned());
    args.push("daemon".to_owned());
    args.push("run".to_owned());
    if let Some(mode) = params.permission_mode {
        args.push("--permission-mode".to_owned());
        args.push(mode.as_str().to_owned());
    }
    if let Some(ttl) = params.idle_ttl_ms {
        args.push("--idle-ttl-ms".to_owned());
        args.push(ttl.to_string());
    }

    let exec_start = args
        .iter()
        .map(|arg| quote_systemd_exec_arg(arg))
        .collect::<Vec<_>>()
        .join(" ");
    let safe_env = collect_safe_service_env(&params.env_vars, &params.agent_dir);

    let mut out = String::new();
    out.push_str("[Unit]\n");
    out.push_str("Description=pi-rs Always-On Daemon\n");
    out.push_str("After=network-online.target\n");
    out.push_str("Wants=network-online.target\n\n");
    out.push_str("[Service]\n");
    out.push_str("Type=simple\n");
    out.push_str(&format!("ExecStart={exec_start}\n"));
    out.push_str("Restart=on-failure\n");
    out.push_str("RestartSec=3\n");
    out.push_str("RestartPreventExitStatus=64 75 77 78\n");
    for (key, value) in &safe_env {
        out.push_str(&quote_systemd_env_assignment(key, value));
        out.push('\n');
    }
    out.push_str("\n[Install]\n");
    out.push_str("WantedBy=default.target\n");
    out
}

pub(crate) fn write_private_service_file(path: &Path, contents: &str) -> Result<(), String> {
    let raw_path = path.as_os_str().to_string_lossy();
    if raw_path.ends_with('/') || (cfg!(windows) && raw_path.ends_with('\\')) {
        return Err(format!(
            "service file path {} must not end with a directory separator",
            path.display()
        ));
    }
    if matches!(path.components().next_back(), Some(Component::CurDir)) {
        return Err(format!(
            "service file path {} must name a regular file",
            path.display()
        ));
    }
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or_else(|| {
            format!(
                "service file path {} has no parent directory",
                path.display()
            )
        })?;
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .filter(|name| !name.is_empty())
        .ok_or_else(|| format!("service file path {} has invalid file name", path.display()))?;

    validate_no_symlink_target(path)?;
    ensure_service_parent_dir(parent)?;

    let pid = std::process::id();
    let nonce = SERVICE_FILE_NONCE.fetch_add(1, Ordering::Relaxed);
    let stage_path = parent.join(format!(".{file_name}.tmp-{pid}-{nonce}"));

    let mut file = open_private_new_file(&stage_path)?;
    let write_res = (|| -> Result<(), String> {
        file.write_all(contents.as_bytes())
            .map_err(|err| format!("failed writing {}: {err}", stage_path.display()))?;
        file.flush()
            .map_err(|err| format!("failed flushing {}: {err}", stage_path.display()))?;
        file.sync_all()
            .map_err(|err| format!("failed syncing {}: {err}", stage_path.display()))?;
        enforce_opened_file_0600(&file, &stage_path)?;
        Ok(())
    })();
    drop(file);

    if let Err(err) = write_res {
        let _ = fs::remove_file(&stage_path);
        return Err(err);
    }

    if let Err(err) = validate_no_symlink_target(path) {
        let _ = fs::remove_file(&stage_path);
        return Err(err);
    }

    if let Err(err) = fs::rename(&stage_path, path) {
        let _ = fs::remove_file(&stage_path);
        return Err(format!(
            "failed installing private service file {}: {err}",
            path.display()
        ));
    }

    verify_private_regular_file_0600(path)?;
    Ok(())
}

pub(crate) fn service_error_path(agent_dir: &Path) -> PathBuf {
    agent_dir.join("daemon").join("service-error.txt")
}

pub(crate) fn write_service_error(
    agent_dir: &Path,
    message: &str,
    secrets: &[String],
) -> Result<(), String> {
    let normalized_agent = validate_safe_service_error_agent_dir(agent_dir)?;
    let daemon_dir = normalized_agent.join("daemon");
    ensure_private_dir_0700(&daemon_dir)?;

    let redacted = redact_sensitive_text(message.trim(), secrets);
    let body = if redacted.is_empty() {
        "fatal daemon error\n".to_owned()
    } else {
        format!("{redacted}\n")
    };
    write_private_service_file(&service_error_path(&normalized_agent), &body)
}

pub(crate) fn read_service_error(agent_dir: &Path) -> Option<String> {
    let normalized_agent = validate_safe_service_error_agent_dir(agent_dir).ok()?;
    let path = service_error_path(&normalized_agent);
    let meta = fs::symlink_metadata(&path).ok()?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return None;
    }

    let mut opts = OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32);
    }
    let file = opts.open(&path).ok()?;
    let mut raw = Vec::new();
    file.take(SERVICE_ERROR_MAX_BYTES)
        .read_to_end(&mut raw)
        .ok()?;
    let text = String::from_utf8_lossy(&raw);
    let trimmed = text.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(redact_sensitive_text(trimmed, &[]))
    }
}

pub(crate) fn clear_service_error(agent_dir: &Path) -> Result<(), String> {
    let normalized_agent = validate_safe_service_error_agent_dir(agent_dir)?;
    let path = service_error_path(&normalized_agent);
    match fs::symlink_metadata(&path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(format!(
                    "refusing to remove {}: path is a symbolic link",
                    path.display()
                ));
            }
            if !meta.is_file() {
                return Err(format!(
                    "refusing to remove {}: expected a regular file",
                    path.display()
                ));
            }
            fs::remove_file(&path)
                .map_err(|err| format!("failed removing {}: {err}", path.display()))
        }
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(format!("failed inspecting {}: {err}", path.display())),
    }
}

pub(crate) fn handle_service_managed_exit(
    agent_dir: &Path,
    err: &DaemonError,
    secrets: &[String],
) -> i32 {
    let code = exit_code_for_daemon_error(err);
    if matches!(
        code,
        EXIT_INVALID_INPUT | EXIT_ALREADY_RUNNING | EXIT_INSECURE_PATH | EXIT_FATAL_STORAGE
    ) {
        let message = format!("fatal daemon exit (code {code}): {err}");
        let _ = write_service_error(agent_dir, &message, secrets);
        0
    } else {
        code
    }
}

pub(crate) fn parse_linger_status(stdout: &str, user: &str) -> Option<LingerStatus> {
    for line in stdout.lines() {
        let trimmed = line.trim();
        if let Some((key, value)) = trimmed.split_once('=')
            && key.trim().eq_ignore_ascii_case("linger")
        {
            let normalized = value.trim().to_ascii_lowercase();
            let enabled = matches!(normalized.as_str(), "yes" | "true" | "1");
            let remediation = (!enabled).then(|| {
                format!(
                    "Linger is disabled for user `{user}`; systemd --user services stop on logout. Enable with: loginctl enable-linger {user}"
                )
            });
            return Some(LingerStatus {
                user: user.to_owned(),
                enabled,
                raw_output: trimmed.to_owned(),
                remediation,
            });
        }
    }
    None
}

pub(crate) async fn run_daemon_service(
    cli: &Cli,
    command: &DaemonServiceCommand,
) -> Result<i32, String> {
    match command {
        DaemonServiceCommand::Install {
            permission_mode,
            idle_ttl_ms,
            json,
        } => {
            let parsed_mode = parse_optional_permission_mode(permission_mode.as_deref())?;
            run_service_install(cli, parsed_mode, *idle_ttl_ms, *json).await
        }
        DaemonServiceCommand::Uninstall { json } => run_service_uninstall(cli, *json).await,
        DaemonServiceCommand::Start { json } => run_service_start(cli, *json).await,
        DaemonServiceCommand::Restart { json } => run_service_restart(cli, *json).await,
        DaemonServiceCommand::Status { json } => run_service_status(cli, *json).await,
    }
}

pub(crate) async fn inspect_service_status(agent_dir: &Path) -> ServiceStatusReport {
    let spec = ServiceSpec::for_agent_dir(agent_dir, canonical_default_agent_dir().as_deref());
    let current_binary = resolve_canonical_current_binary();

    let (platform, service_name, unit_path, installed, installed_binary, loaded, linger) =
        if cfg!(target_os = "macos") {
            let installed = fs::symlink_metadata(&spec.plist_path).is_ok_and(|m| m.is_file());
            let installed_binary = if installed {
                fs::read_to_string(&spec.plist_path)
                    .ok()
                    .and_then(|raw| extract_launchd_program_arg0(&raw))
            } else {
                None
            };
            let loaded = installed && is_launchd_service_loaded(&spec.label);
            (
                "launchd",
                spec.label.clone(),
                spec.plist_path.clone(),
                installed,
                installed_binary,
                loaded,
                None,
            )
        } else if cfg!(target_os = "linux") {
            let installed =
                fs::symlink_metadata(&spec.systemd_unit_path).is_ok_and(|m| m.is_file());
            let installed_binary = if installed {
                fs::read_to_string(&spec.systemd_unit_path)
                    .ok()
                    .and_then(|raw| extract_systemd_exec_start_bin(&raw))
            } else {
                None
            };
            let loaded = installed && is_systemd_service_loaded(&spec.systemd_unit_name);
            let linger = query_linux_linger_status();
            (
                "systemd-user",
                spec.systemd_unit_name.clone(),
                spec.systemd_unit_path.clone(),
                installed,
                installed_binary,
                loaded,
                linger,
            )
        } else {
            (
                "unsupported",
                spec.label.clone(),
                spec.plist_path.clone(),
                false,
                None,
                false,
                None,
            )
        };

    let binary_exists = installed_binary.as_ref().is_some_and(|p| p.is_file());
    let binary_matches_current = installed_binary
        .as_ref()
        .is_some_and(|installed_bin| paths_refer_to_same_binary(installed_bin, &current_binary));

    let client = DaemonIpcClient::for_agent_dir(agent_dir);
    let (running_pid, socket_path) = match client.status().await {
        Ok(status) => (Some(status.pid), Some(status.socket_path)),
        Err(_) => (None, None),
    };
    let service_error = read_service_error(agent_dir);

    ServiceStatusReport {
        platform,
        agent_dir: spec.agent_dir,
        service_name,
        unit_path,
        installed,
        loaded,
        installed_binary,
        current_binary,
        binary_exists,
        binary_matches_current,
        running_pid,
        socket_path,
        linger,
        service_error,
    }
}

pub(crate) async fn run_service_install(
    cli: &Cli,
    permission_mode: Option<OwnerPermissionMode>,
    idle_ttl_ms: Option<u64>,
    json_output: bool,
) -> Result<i32, String> {
    ensure_supported_service_platform()?;

    let agent_dir = resolve_agent_dir_only(cli)?;

    // Stop any currently running daemon (e.g. unmanaged `pi daemon start`) and wait up to 5s
    // for `daemon.lock` release before handing off ownership to launchd / systemd.
    stop_existing_daemon_and_wait(&agent_dir).await?;

    // Validate `<agent_dir>` security and verify `daemon.lock` is unheld, then drop immediately.
    let validated_agent_dir = {
        let dir = PrivateDaemonDir::open(&agent_dir).map_err(|err| err.to_string())?;
        dir.agent_dir().to_path_buf()
    };

    let mut warnings = Vec::new();
    if let Some(secret_warning) = detect_feishu_env_secret_warning(&validated_agent_dir) {
        warnings.push(secret_warning);
    }

    let (exe, prefix_args) = resolve_spawn_executable()?;
    let canonical_exe = fs::canonicalize(&exe).unwrap_or(exe);
    let spec = ServiceSpec::for_agent_dir(
        &validated_agent_dir,
        canonical_default_agent_dir().as_deref(),
    );
    let env_vars: BTreeMap<String, String> = std::env::vars().collect();
    let params = ServiceInstallParams {
        spec: spec.clone(),
        executable_path: canonical_exe,
        executable_prefix_args: prefix_args,
        agent_dir: validated_agent_dir.clone(),
        permission_mode,
        idle_ttl_ms,
        env_vars,
    };

    let _ = clear_service_error(&validated_agent_dir);

    if cfg!(target_os = "macos") {
        let plist = render_launchd_plist(&params);
        write_private_service_file(&spec.plist_path, &plist)?;

        let uid = current_uid_string()?;
        let service_target = format!("gui/{uid}/{}", spec.label);
        if run_command_checked("launchctl", &["bootout", &service_target]).is_ok() {
            wait_for_daemon_stop(&validated_agent_dir).await;
        }
        let status = start_macos_service(&spec, &validated_agent_dir, false).await?;
        emit_warnings(&warnings, json_output);
        if json_output {
            let payload = serde_json::json!({
                "installed": true,
                "platform": "launchd",
                "serviceName": spec.label,
                "unitPath": spec.plist_path,
                "agentDir": validated_agent_dir,
                "started": true,
                "pid": status.pid,
                "socketPath": status.socket_path,
                "warnings": warnings,
            });
            println!(
                "{}",
                serde_json::to_string_pretty(&payload).map_err(|e| e.to_string())?
            );
        } else {
            println!(
                "Installed and started launchd service `{}` ({})",
                spec.label,
                spec.plist_path.display()
            );
            println!(
                "  Daemon running (pid {}, socket {}, channels: [{}])",
                status.pid,
                status.socket_path.display(),
                status.active_channels.join(", ")
            );
        }
        return Ok(0);
    }

    // Linux `systemd --user`
    let unit = render_systemd_unit(&params);
    write_private_service_file(&spec.systemd_unit_path, &unit)?;

    let mut linger_status: Option<LingerStatus> = None;
    let mut started_status = None;
    match run_command_checked("systemctl", &["--user", "daemon-reload"]) {
        Ok(_) => {
            run_command_checked(
                "systemctl",
                &["--user", "enable", "--now", &spec.systemd_unit_name],
            )?;

            linger_status = query_linux_linger_status();
            if let Some(ref linger) = linger_status
                && let Some(ref hint) = linger.remediation
            {
                warnings.push(hint.clone());
            }
            let status =
                wait_for_service_ready(&validated_agent_dir, &spec, "systemd-user").await?;
            started_status = Some(status);
        }
        Err(dbus_err) if is_systemd_dbus_unavailable(&dbus_err) => {
            warnings.push(format!(
                "systemd --user D-Bus is unavailable in this environment ({dbus_err}); wrote unit file only. Enable manually when systemd user session is active: `systemctl --user daemon-reload && systemctl --user enable --now {}`",
                spec.systemd_unit_name
            ));
        }
        Err(err) => return Err(err),
    }

    emit_warnings(&warnings, json_output);
    if json_output {
        let payload = serde_json::json!({
            "installed": true,
            "platform": "systemd-user",
            "serviceName": spec.systemd_unit_name,
            "unitPath": spec.systemd_unit_path,
            "agentDir": validated_agent_dir,
            "started": started_status.is_some(),
            "pid": started_status.as_ref().map(|s| s.pid),
            "socketPath": started_status.as_ref().map(|s| &s.socket_path),
            "linger": linger_status,
            "warnings": warnings,
        });
        println!(
            "{}",
            serde_json::to_string_pretty(&payload).map_err(|e| e.to_string())?
        );
    } else if let Some(status) = started_status {
        println!(
            "Installed and started systemd --user service `{}` ({})",
            spec.systemd_unit_name,
            spec.systemd_unit_path.display()
        );
        println!(
            "  Daemon running (pid {}, socket {}, channels: [{}])",
            status.pid,
            status.socket_path.display(),
            status.active_channels.join(", ")
        );
    } else {
        println!(
            "Wrote systemd --user unit `{}` ({}); systemd user session not active in this environment.",
            spec.systemd_unit_name,
            spec.systemd_unit_path.display()
        );
    }
    Ok(0)
}

pub(crate) async fn run_service_uninstall(cli: &Cli, json_output: bool) -> Result<i32, String> {
    ensure_supported_service_platform()?;

    let agent_dir = resolve_agent_dir_only(cli)?;
    let spec = ServiceSpec::for_agent_dir(&agent_dir, canonical_default_agent_dir().as_deref());
    let mut warnings = Vec::new();

    if cfg!(target_os = "macos") {
        let uid = current_uid_string()?;
        let service_target = format!("gui/{uid}/{}", spec.label);
        if run_command_checked("launchctl", &["bootout", &service_target]).is_ok() {
            wait_for_daemon_stop(&agent_dir).await;
        }
        remove_non_symlink_file_if_present(&spec.plist_path)?;
        let _ = clear_service_error(&agent_dir);

        if json_output {
            let payload = serde_json::json!({
                "uninstalled": true,
                "platform": "launchd",
                "serviceName": spec.label,
                "unitPath": spec.plist_path,
                "warnings": warnings,
            });
            println!(
                "{}",
                serde_json::to_string_pretty(&payload).map_err(|e| e.to_string())?
            );
        } else {
            println!(
                "Uninstalled launchd service `{}` ({}).",
                spec.label,
                spec.plist_path.display()
            );
        }
        return Ok(0);
    }

    // Linux `systemd --user`
    if let Err(err) = run_command_checked(
        "systemctl",
        &["--user", "disable", "--now", &spec.systemd_unit_name],
    ) && is_systemd_dbus_unavailable(&err)
    {
        warnings.push(format!(
            "systemd --user D-Bus unavailable while disabling unit ({err}); removed unit file directly"
        ));
    }
    remove_non_symlink_file_if_present(&spec.systemd_unit_path)?;
    let _ = run_command_checked("systemctl", &["--user", "daemon-reload"]);
    let _ = clear_service_error(&agent_dir);

    emit_warnings(&warnings, json_output);
    if json_output {
        let payload = serde_json::json!({
            "uninstalled": true,
            "platform": "systemd-user",
            "serviceName": spec.systemd_unit_name,
            "unitPath": spec.systemd_unit_path,
            "warnings": warnings,
        });
        println!(
            "{}",
            serde_json::to_string_pretty(&payload).map_err(|e| e.to_string())?
        );
    } else {
        println!(
            "Uninstalled systemd --user service `{}` ({}).",
            spec.systemd_unit_name,
            spec.systemd_unit_path.display()
        );
    }
    Ok(0)
}

pub(crate) async fn run_service_start(cli: &Cli, json_output: bool) -> Result<i32, String> {
    ensure_supported_service_platform()?;

    let agent_dir = resolve_agent_dir_only(cli)?;
    let spec = load_installed_service_spec(&agent_dir)?;

    let client = DaemonIpcClient::for_agent_dir(&agent_dir);
    if let Ok(existing) = client.status().await {
        return Err(format!(
            "daemon is already running (pid {}, socket {})",
            existing.pid,
            existing.socket_path.display()
        ));
    }

    let _ = clear_service_error(&agent_dir);

    let status = if cfg!(target_os = "macos") {
        start_macos_service(&spec, &agent_dir, false).await?
    } else {
        run_command_checked("systemctl", &["--user", "start", &spec.systemd_unit_name])?;
        wait_for_service_ready(&agent_dir, &spec, "systemd-user").await?
    };

    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(&status).map_err(|e| e.to_string())?
        );
    } else {
        println!(
            "Daemon started via OS service (pid {}, socket {}, channels: [{}])",
            status.pid,
            status.socket_path.display(),
            status.active_channels.join(", ")
        );
    }
    Ok(0)
}

pub(crate) async fn run_service_restart(cli: &Cli, json_output: bool) -> Result<i32, String> {
    ensure_supported_service_platform()?;

    let agent_dir = resolve_agent_dir_only(cli)?;
    let spec = load_installed_service_spec(&agent_dir)?;

    // Drain gracefully over IPC if currently active so in-flight turns & outbox flush cleanly.
    stop_existing_daemon_and_wait(&agent_dir).await?;
    let _ = clear_service_error(&agent_dir);

    let status = if cfg!(target_os = "macos") {
        start_macos_service(&spec, &agent_dir, true).await?
    } else {
        run_command_checked("systemctl", &["--user", "restart", &spec.systemd_unit_name])?;
        wait_for_service_ready(&agent_dir, &spec, "systemd-user").await?
    };

    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(&status).map_err(|e| e.to_string())?
        );
    } else {
        println!(
            "Daemon restarted via OS service (pid {}, socket {}, channels: [{}])",
            status.pid,
            status.socket_path.display(),
            status.active_channels.join(", ")
        );
    }
    Ok(0)
}

fn ensure_supported_service_platform() -> Result<(), String> {
    if !cfg!(any(target_os = "macos", target_os = "linux")) {
        return Err(
            "OS daemon service management is only supported on macOS (launchd) and Linux (systemd --user)"
                .to_owned(),
        );
    }
    Ok(())
}

fn load_installed_service_spec(agent_dir: &Path) -> Result<ServiceSpec, String> {
    let spec = ServiceSpec::for_agent_dir(agent_dir, canonical_default_agent_dir().as_deref());
    let unit_path = active_platform_unit_path(&spec)
        .ok_or_else(|| "unsupported OS service platform".to_owned())?;
    if !fs::symlink_metadata(unit_path).is_ok_and(|m| m.is_file()) {
        return Err(format!(
            "OS daemon service is not installed at {}; run `pi daemon service install` first",
            unit_path.display()
        ));
    }
    Ok(spec)
}

async fn start_macos_service(
    spec: &ServiceSpec,
    agent_dir: &Path,
    kill_existing: bool,
) -> Result<pi_daemon::DaemonStatusReport, String> {
    let uid = current_uid_string()?;
    let domain_target = format!("gui/{uid}");
    let service_target = format!("{domain_target}/{}", spec.label);
    let _ = run_command_checked("launchctl", &["enable", &service_target]);
    if is_launchd_service_loaded(&spec.label) {
        if kill_existing {
            run_command_checked("launchctl", &["kickstart", "-k", &service_target])?;
        } else {
            run_command_checked("launchctl", &["kickstart", &service_target])?;
        }
    } else {
        launchctl_bootstrap_with_retry(&domain_target, &spec.plist_path)?;
    }
    wait_for_service_ready(agent_dir, spec, "launchd").await
}

pub(crate) async fn run_service_status(cli: &Cli, json_output: bool) -> Result<i32, String> {
    let agent_dir = resolve_agent_dir_only(cli)?;
    let report = inspect_service_status(&agent_dir).await;

    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
        );
    } else {
        println!(
            "Daemon OS Service ({}): {}",
            report.platform, report.service_name
        );
        println!("  Agent dir:      {}", report.agent_dir.display());
        println!(
            "  Installed:      {} ({})",
            if report.installed { "yes" } else { "no" },
            report.unit_path.display()
        );
        if report.installed {
            println!(
                "  Loaded:         {}",
                if report.loaded { "yes" } else { "no" }
            );
            match &report.installed_binary {
                Some(bin) => {
                    let match_note = if !report.binary_exists {
                        "MISSING on disk — run `pi daemon service install` to update"
                    } else if report.binary_matches_current {
                        "matches current pi binary"
                    } else {
                        "differs from current pi binary — run `pi daemon service install` to refresh"
                    };
                    println!("  Binary:         {} ({match_note})", bin.display());
                }
                None => println!("  Binary:         unknown (could not parse unit file)"),
            }
        }
        if let Some(pid) = report.running_pid {
            let sock = report
                .socket_path
                .as_ref()
                .map(|p| p.display().to_string())
                .unwrap_or_else(|| "-".to_owned());
            println!("  Process:        running (pid {pid}, socket {sock})");
        } else {
            println!("  Process:        not running");
        }
        if let Some(ref linger) = report.linger {
            if linger.enabled {
                println!("  Linux Linger:   enabled (user `{}`)", linger.user);
            } else {
                println!("  Linux Linger:   DISABLED (user `{}`)", linger.user);
                if let Some(ref hint) = linger.remediation {
                    println!("    warning: {hint}");
                }
            }
        }
        if let Some(ref err) = report.service_error {
            println!("  Last fatal err: {err}");
        }
    }
    Ok(0)
}

async fn stop_existing_daemon_and_wait(agent_dir: &Path) -> Result<(), String> {
    let client = DaemonIpcClient::for_agent_dir(agent_dir);
    if client.status().await.is_ok() {
        client
            .stop()
            .await
            .map_err(|err| format!("failed stopping running daemon before handoff: {err}"))?;
        wait_for_daemon_stop(agent_dir).await;
    }
    Ok(())
}

async fn wait_for_daemon_stop(agent_dir: &Path) {
    let client = DaemonIpcClient::for_agent_dir(agent_dir);
    let sock_path = client.socket_path().to_path_buf();
    let deadline = Instant::now() + SERVICE_STOP_TIMEOUT;

    while Instant::now() < deadline {
        if !sock_path.exists() {
            match PrivateDaemonDir::open(agent_dir) {
                Ok(dir) => {
                    drop(dir);
                    return;
                }
                Err(DaemonError::AlreadyRunning { .. }) => {}
                Err(_) => return,
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_for_service_ready(
    agent_dir: &Path,
    spec: &ServiceSpec,
    platform: &str,
) -> Result<pi_daemon::DaemonStatusReport, String> {
    let client = DaemonIpcClient::for_agent_dir(agent_dir);
    let deadline = Instant::now() + SERVICE_READY_TIMEOUT;

    loop {
        if let Some(service_err) = read_service_error(agent_dir) {
            return Err(format!(
                "OS daemon service `{}` failed during startup: {service_err}",
                spec.label
            ));
        }

        if let Ok(status) = client.status().await {
            return Ok(status);
        }

        if platform == "systemd-user" && is_systemd_service_failed(&spec.systemd_unit_name) {
            let log_tail = tail_file_lines(&agent_dir.join("daemon").join("daemon.log"), 15);
            return Err(format!(
                "systemd --user service `{}` entered failed state (check `journalctl --user -u {}`){}",
                spec.systemd_unit_name,
                spec.systemd_unit_name,
                if log_tail.is_empty() {
                    String::new()
                } else {
                    format!(":\n{log_tail}")
                }
            ));
        }

        if Instant::now() >= deadline {
            if let Some(service_err) = read_service_error(agent_dir) {
                return Err(format!(
                    "OS daemon service `{}` failed during startup: {service_err}",
                    spec.label
                ));
            }
            let log_tail = tail_file_lines(&agent_dir.join("daemon").join("daemon.log"), 15);
            return Err(format!(
                "timed out waiting for daemon.sock readiness via {platform}{}",
                if log_tail.is_empty() {
                    String::new()
                } else {
                    format!(" (daemon.log tail):\n{log_tail}")
                }
            ));
        }

        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn collect_safe_service_env(
    env_vars: &BTreeMap<String, String>,
    agent_dir: &Path,
) -> BTreeMap<String, String> {
    let mut safe = BTreeMap::new();
    for &key in SAFE_SERVICE_ENV_KEYS {
        if let Some(val) = env_vars.get(key) {
            let cleaned = strip_control_chars(val);
            if !cleaned.is_empty() {
                safe.insert(key.to_owned(), cleaned);
            }
        }
    }
    let agent_str = strip_control_chars(&agent_dir.to_string_lossy());
    if !agent_str.is_empty() {
        safe.insert("PI_AGENT_DIR".to_owned(), agent_str);
    }
    safe
}

fn strip_control_chars(raw: &str) -> String {
    raw.chars()
        .filter(|ch| !matches!(ch, '\0' | '\r' | '\n'))
        .collect()
}

fn escape_xml(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            '\0' | '\r' | '\n' => {}
            other => out.push(other),
        }
    }
    out
}

fn unescape_xml(raw: &str) -> String {
    raw.replace("&apos;", "'")
        .replace("&quot;", "\"")
        .replace("&gt;", ">")
        .replace("&lt;", "<")
        .replace("&amp;", "&")
}

fn quote_systemd_exec_arg(raw: &str) -> String {
    let is_plain_safe = !raw.is_empty()
        && raw
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '.' | '/' | ':' | '-'));
    if is_plain_safe {
        return raw.to_owned();
    }
    let mut out = String::with_capacity(raw.len() + 2);
    out.push('"');
    for ch in raw.chars() {
        match ch {
            '\0' => {}
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '$' => out.push_str("$$"),
            '%' => out.push_str("%%"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            other => out.push(other),
        }
    }
    out.push('"');
    out
}

fn quote_systemd_env_assignment(key: &str, value: &str) -> String {
    let mut out = String::with_capacity(key.len() + value.len() + 16);
    out.push_str("Environment=\"");
    out.push_str(key);
    out.push('=');
    for ch in value.chars() {
        match ch {
            '\0' | '\r' | '\n' => {}
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '%' => out.push_str("%%"),
            other => out.push(other),
        }
    }
    out.push('"');
    out
}

pub(crate) fn extract_launchd_program_arg0(plist: &str) -> Option<PathBuf> {
    let key_idx = plist.find("<key>ProgramArguments</key>")?;
    let after_key = &plist[key_idx..];
    let array_start = after_key.find("<array>")?;
    let after_array = &after_key[array_start + "<array>".len()..];
    let array_end = after_array.find("</array>")?;
    let array_body = &after_array[..array_end];
    let str_start = array_body.find("<string>")?;
    let after_str = &array_body[str_start + "<string>".len()..];
    let str_end = after_str.find("</string>")?;
    let unescaped = unescape_xml(after_str[..str_end].trim());
    (!unescaped.is_empty()).then(|| PathBuf::from(unescaped))
}

pub(crate) fn extract_systemd_exec_start_bin(unit: &str) -> Option<PathBuf> {
    for line in unit.lines() {
        let trimmed = line.trim();
        let Some(rest) = trimmed.strip_prefix("ExecStart=") else {
            continue;
        };
        let rest = rest.trim_start();
        if let Some(after_open_quote) = rest.strip_prefix('"') {
            let mut parsed = String::new();
            let mut chars = after_open_quote.chars().peekable();
            while let Some(ch) = chars.next() {
                match ch {
                    '"' => return (!parsed.is_empty()).then(|| PathBuf::from(parsed)),
                    '\\' => match chars.next() {
                        Some('n') => parsed.push('\n'),
                        Some('r') => parsed.push('\r'),
                        Some('t') => parsed.push('\t'),
                        Some(escaped) => parsed.push(escaped),
                        None => break,
                    },
                    '$' => {
                        if chars.peek() == Some(&'$') {
                            chars.next();
                        }
                        parsed.push('$');
                    }
                    '%' => {
                        if chars.peek() == Some(&'%') {
                            chars.next();
                        }
                        parsed.push('%');
                    }
                    other => parsed.push(other),
                }
            }
            return (!parsed.is_empty()).then(|| PathBuf::from(parsed));
        }
        let token = rest.split_whitespace().next().unwrap_or_default();
        return (!token.is_empty()).then(|| PathBuf::from(token));
    }
    None
}

fn short_path_hash(normalized: &Path) -> String {
    let full = pi_daemon::canonical_args_hash(&serde_json::Value::String(
        normalized.to_string_lossy().into_owned(),
    ));
    full[..8].to_owned()
}

fn normalize_service_path(path: &Path) -> PathBuf {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(path)
    };
    let mut normalized = PathBuf::new();
    for component in abs.components() {
        match component {
            Component::Prefix(prefix) => normalized.push(prefix.as_os_str()),
            Component::RootDir => normalized.push(Component::RootDir.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                let _ = normalized.pop();
            }
            Component::Normal(seg) => normalized.push(seg),
        }
    }
    canonicalize_existing_prefix_with_tail(&normalized).unwrap_or(normalized)
}

fn canonicalize_existing_prefix_with_tail(path: &Path) -> Option<PathBuf> {
    for ancestor in path.ancestors() {
        if let Ok(canonical_ancestor) = fs::canonicalize(ancestor)
            && let Ok(tail) = path.strip_prefix(ancestor)
        {
            return Some(if tail.as_os_str().is_empty() {
                canonical_ancestor
            } else {
                canonical_ancestor.join(tail)
            });
        }
    }
    None
}

fn user_home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .filter(|val| !val.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("USERPROFILE")
                .filter(|val| !val.is_empty())
                .map(PathBuf::from)
        })
}

fn xdg_config_home() -> Option<PathBuf> {
    std::env::var_os("XDG_CONFIG_HOME")
        .filter(|val| !val.is_empty())
        .map(PathBuf::from)
}

fn validate_no_symlink_target(path: &Path) -> Result<(), String> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(format!(
                    "refusing to write {}: path is a symbolic link",
                    path.display()
                ));
            }
            if !meta.is_file() {
                return Err(format!(
                    "refusing to write {}: path exists and is not a regular file",
                    path.display()
                ));
            }
            Ok(())
        }
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(format!("failed inspecting {}: {err}", path.display())),
    }
}

fn ensure_service_parent_dir(parent: &Path) -> Result<(), String> {
    let normalized_parent = normalize_agent_dir_lexically(parent)?;
    validate_non_top_level_ancestors(&normalized_parent)?;
    match fs::symlink_metadata(&normalized_parent) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(format!(
                    "refusing to write service file inside symlinked directory {}",
                    normalized_parent.display()
                ));
            }
            if !meta.is_dir() {
                return Err(format!(
                    "service parent path {} is not a directory",
                    normalized_parent.display()
                ));
            }
            Ok(())
        }
        Err(err) if err.kind() == ErrorKind::NotFound => fs::create_dir_all(&normalized_parent)
            .map_err(|create_err| {
                format!(
                    "failed creating {}: {create_err}",
                    normalized_parent.display()
                )
            }),
        Err(err) => Err(format!(
            "failed inspecting {}: {err}",
            normalized_parent.display()
        )),
    }
}

/// Validates all strict ancestors of `target` (`target.ancestors().skip(1)`) against
/// symlink traversal (skipping top-level OS entries like `/var` or `/tmp` on macOS).
fn validate_non_top_level_ancestors(target: &Path) -> Result<(), String> {
    for ancestor in target.ancestors().skip(1) {
        match fs::symlink_metadata(ancestor) {
            Ok(meta) => {
                let is_top_level = ancestor
                    .parent()
                    .is_some_and(|parent| parent.parent().is_none());
                if meta.file_type().is_symlink() && !is_top_level {
                    return Err(format!(
                        "refusing to traverse symlinked ancestor {}",
                        ancestor.display()
                    ));
                }
                if !meta.file_type().is_symlink() && !meta.is_dir() {
                    return Err(format!(
                        "ancestor path {} is not a directory",
                        ancestor.display()
                    ));
                }
            }
            Err(err) if err.kind() == ErrorKind::NotFound => continue,
            Err(err) => return Err(format!("failed inspecting {}: {err}", ancestor.display())),
        }
    }
    Ok(())
}

/// Resolves `path` from current directory, strips `.` (`Component::CurDir`) and trailing
/// slashes by rebuilding a `PathBuf` from components (so `symlink_metadata` inspects any
/// leaf symlink itself rather than dereferencing `symlink/` or `symlink/.`), and rejects `..`.
fn normalize_agent_dir_lexically(path: &Path) -> Result<PathBuf, String> {
    if path.as_os_str().is_empty() {
        return Err("agent_dir must not be empty".to_owned());
    }
    for component in path.components() {
        if matches!(component, Component::ParentDir) {
            return Err(format!(
                "refusing service-error access under `..` path {}",
                path.display()
            ));
        }
    }

    let resolved = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(path)
    };
    let mut normalized = PathBuf::new();
    for component in resolved.components() {
        match component {
            Component::Prefix(prefix) => normalized.push(prefix.as_os_str()),
            Component::RootDir => normalized.push(Component::RootDir.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                return Err(format!(
                    "refusing service-error access under `..` path {}",
                    path.display()
                ));
            }
            Component::Normal(segment) => normalized.push(segment),
        }
    }
    if normalized.as_os_str().is_empty() {
        return Err("agent_dir normalized to empty".to_owned());
    }
    Ok(normalized)
}

fn validate_safe_service_error_agent_dir(agent_dir: &Path) -> Result<PathBuf, String> {
    let normalized = normalize_agent_dir_lexically(agent_dir)?;

    if normalized.parent().is_none() {
        return Err(format!(
            "refusing service-error access at filesystem root {}",
            normalized.display()
        ));
    }
    let projected_canonical = canonicalize_existing_prefix_with_tail(&normalized);
    if projected_canonical
        .as_ref()
        .is_some_and(|canon| canon.parent().is_none())
    {
        return Err(format!(
            "refusing service-error access at filesystem root {}",
            normalized.display()
        ));
    }
    if let Some(home) = user_home_dir() {
        if let Ok(lex_home) = normalize_agent_dir_lexically(&home)
            && normalized == lex_home
        {
            return Err(format!(
                "refusing service-error access directly under $HOME ({})",
                normalized.display()
            ));
        }
        let canon_home = fs::canonicalize(&home)
            .ok()
            .or_else(|| canonicalize_existing_prefix_with_tail(&home));
        if let (Some(projected), Some(canon_home)) = (&projected_canonical, canon_home)
            && *projected == canon_home
        {
            return Err(format!(
                "refusing service-error access directly under $HOME ({})",
                canon_home.display()
            ));
        }
    }

    validate_non_top_level_ancestors(&normalized)?;

    if let Ok(meta) = fs::symlink_metadata(&normalized)
        && (meta.file_type().is_symlink() || !meta.is_dir())
    {
        return Err(format!(
            "refusing service-error access under non-directory/symlink {}",
            normalized.display()
        ));
    }

    let daemon_dir = normalized.join("daemon");
    if let Ok(meta) = fs::symlink_metadata(&daemon_dir)
        && (meta.file_type().is_symlink() || !meta.is_dir())
    {
        return Err(format!(
            "refusing service-error access under symlinked daemon directory {}",
            daemon_dir.display()
        ));
    }

    Ok(normalized)
}

fn ensure_private_dir_0700(path: &Path) -> Result<(), String> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(format!(
                    "refusing to use symlinked directory {}",
                    path.display()
                ));
            }
            if !meta.is_dir() {
                return Err(format!("{} is not a directory", path.display()));
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = meta.permissions().mode() & 0o777;
                if (mode & 0o022) != 0 {
                    return Err(format!(
                        "directory {} has group/world-writable permissions ({mode:04o})",
                        path.display()
                    ));
                }
                if mode != 0o700 {
                    fs::set_permissions(path, fs::Permissions::from_mode(0o700))
                        .map_err(|err| format!("failed hardening {}: {err}", path.display()))?;
                }
            }
            Ok(())
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
                let mut builder = fs::DirBuilder::new();
                builder.recursive(true).mode(0o700);
                builder
                    .create(path)
                    .map_err(|err| format!("failed creating {}: {err}", path.display()))?;
                fs::set_permissions(path, fs::Permissions::from_mode(0o700))
                    .map_err(|err| format!("failed hardening {}: {err}", path.display()))?;
            }
            #[cfg(not(unix))]
            {
                fs::create_dir_all(path)
                    .map_err(|err| format!("failed creating {}: {err}", path.display()))?;
            }
            Ok(())
        }
        Err(err) => Err(format!("failed inspecting {}: {err}", path.display())),
    }
}

fn open_private_new_file(path: &Path) -> Result<File, String> {
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
        opts.custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32);
    }
    opts.open(path)
        .map_err(|err| format!("failed creating private file {}: {err}", path.display()))
}

fn enforce_opened_file_0600(file: &File, path: &Path) -> Result<(), String> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let meta = file
            .metadata()
            .map_err(|err| format!("failed inspecting {}: {err}", path.display()))?;
        if (meta.permissions().mode() & 0o777) != 0o600 {
            file.set_permissions(fs::Permissions::from_mode(0o600))
                .map_err(|err| format!("failed setting 0600 on {}: {err}", path.display()))?;
        }
    }
    #[cfg(not(unix))]
    let _ = (file, path);
    Ok(())
}

fn verify_private_regular_file_0600(path: &Path) -> Result<(), String> {
    let meta = fs::symlink_metadata(path)
        .map_err(|err| format!("failed verifying {}: {err}", path.display()))?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(format!(
            "service file {} is not a regular non-symlink file",
            path.display()
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode() & 0o777;
        if mode != 0o600 {
            fs::set_permissions(path, fs::Permissions::from_mode(0o600))
                .map_err(|err| format!("failed setting 0600 on {}: {err}", path.display()))?;
        }
    }
    Ok(())
}

fn remove_non_symlink_file_if_present(path: &Path) -> Result<(), String> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(format!(
                    "refusing to remove {}: path is a symbolic link",
                    path.display()
                ));
            }
            if !meta.is_file() {
                return Err(format!(
                    "refusing to remove {}: path is not a regular file",
                    path.display()
                ));
            }
            fs::remove_file(path)
                .map_err(|err| format!("failed removing {}: {err}", path.display()))
        }
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(format!("failed inspecting {}: {err}", path.display())),
    }
}

fn detect_feishu_env_secret_warning(agent_dir: &Path) -> Option<String> {
    let env_secret_present = std::env::var("FEISHU_APP_SECRET")
        .ok()
        .is_some_and(|v| !v.trim().is_empty());
    detect_feishu_env_secret_warning_with_flag(agent_dir, env_secret_present)
}

fn detect_feishu_env_secret_warning_with_flag(
    agent_dir: &Path,
    env_secret_present: bool,
) -> Option<String> {
    let channels_path = agent_dir.join("channels.json");
    match fs::symlink_metadata(&channels_path) {
        Ok(meta) if !meta.file_type().is_symlink() && meta.is_file() => {
            let mut opts = OpenOptions::new();
            opts.read(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32);
            }
            if let Ok(file) = opts.open(&channels_path)
                && let Ok(root) =
                    serde_json::from_reader::<_, serde_json::Value>(file.take(1024 * 1024))
                && let Some(feishu) = root.get("feishu").and_then(serde_json::Value::as_object)
            {
                if feishu.get("enabled").and_then(serde_json::Value::as_bool) == Some(false) {
                    return None;
                }
                let has_inline = feishu
                    .get("appSecret")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|s| !s.trim().is_empty());
                let uses_env = feishu
                    .get("appSecretEnv")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|s| !s.trim().is_empty());
                if uses_env && !has_inline {
                    return Some(format!(
                        "Feishu configuration relies on `appSecretEnv`, which OS user services do not inherit from your shell; consider storing `feishu.appSecret` in `0600` {}.",
                        channels_path.display()
                    ));
                }
                return None;
            }
        }
        _ => {}
    }

    if env_secret_present {
        return Some(format!(
            "FEISHU_APP_SECRET is set in your shell environment, which OS user services do not inherit; store Feishu credentials in `0600` {} before relying on unattended restarts.",
            channels_path.display()
        ));
    }
    None
}

fn emit_warnings(warnings: &[String], json_output: bool) {
    if json_output {
        return;
    }
    for warning in warnings {
        eprintln!("warning: {warning}");
    }
}

fn resolve_canonical_current_binary() -> PathBuf {
    let resolved = resolve_spawn_executable()
        .map(|(path, _)| path)
        .or_else(|_| std::env::current_exe().map_err(|e| e.to_string()))
        .unwrap_or_else(|_| PathBuf::from("pi"));
    fs::canonicalize(&resolved).unwrap_or(resolved)
}

fn paths_refer_to_same_binary(left: &Path, right: &Path) -> bool {
    let left_canon = fs::canonicalize(left).unwrap_or_else(|_| normalize_service_path(left));
    let right_canon = fs::canonicalize(right).unwrap_or_else(|_| normalize_service_path(right));
    left_canon == right_canon
}

fn current_uid_string() -> Result<String, String> {
    #[cfg(unix)]
    {
        Ok(rustix::process::getuid().as_raw().to_string())
    }
    #[cfg(not(unix))]
    {
        Err("UID lookup is only supported on Unix".to_owned())
    }
}

fn current_username() -> Option<String> {
    std::env::var("USER")
        .ok()
        .or_else(|| std::env::var("LOGNAME").ok())
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
}

fn run_command_checked(program: &str, args: &[&str]) -> Result<String, String> {
    let output = Command::new(program)
        .args(args)
        .output()
        .map_err(|err| format!("failed spawning `{program} {}`: {err}", args.join(" ")))?;
    if output.status.success() {
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    } else {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        let detail = if !stderr.trim().is_empty() {
            stderr.trim()
        } else {
            stdout.trim()
        };
        Err(format!(
            "`{program} {}` exited with {}{}",
            args.join(" "),
            output.status,
            if detail.is_empty() {
                String::new()
            } else {
                format!(": {detail}")
            }
        ))
    }
}

fn launchctl_bootstrap_with_retry(domain_target: &str, plist_path: &Path) -> Result<(), String> {
    let plist_str = plist_path.to_string_lossy();
    let mut last_err = String::new();
    for attempt in 0..3 {
        match run_command_checked("launchctl", &["bootstrap", domain_target, &plist_str]) {
            Ok(_) => return Ok(()),
            Err(err) => {
                last_err = err;
                if attempt < 2 {
                    std::thread::sleep(Duration::from_millis(200));
                }
            }
        }
    }
    Err(last_err)
}

fn is_launchd_service_loaded(label: &str) -> bool {
    let Ok(uid) = current_uid_string() else {
        return false;
    };
    let target = format!("gui/{uid}/{label}");
    Command::new("launchctl")
        .args(["print", &target])
        .output()
        .is_ok_and(|out| out.status.success())
}

fn is_systemd_service_loaded(unit_name: &str) -> bool {
    Command::new("systemctl")
        .args(["--user", "is-enabled", unit_name])
        .output()
        .is_ok_and(|out| out.status.success())
        || Command::new("systemctl")
            .args(["--user", "is-active", unit_name])
            .output()
            .is_ok_and(|out| out.status.success())
}

fn is_systemd_service_failed(unit_name: &str) -> bool {
    Command::new("systemctl")
        .args(["--user", "is-failed", "--quiet", unit_name])
        .status()
        .is_ok_and(|status| status.success())
}

fn query_linux_linger_status() -> Option<LingerStatus> {
    let user = current_username()?;
    let out = Command::new("loginctl")
        .args(["show-user", &user, "-p", "Linger"])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    parse_linger_status(&stdout, &user)
}

fn is_systemd_dbus_unavailable(err: &str) -> bool {
    let lower = err.to_ascii_lowercase();
    lower.contains("failed to connect to bus")
        || lower.contains("no medium found")
        || lower.contains("dbus")
        || lower.contains("system has not been booted with systemd")
        || lower.contains("no such file or directory")
}

fn tail_file_lines(path: &Path, max_lines: usize) -> String {
    let Ok(raw) = fs::read_to_string(path) else {
        return String::new();
    };
    raw.lines()
        .rev()
        .take(max_lines)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::fs;
    use std::path::{Path, PathBuf};

    use pi_daemon::{DaemonError, OwnerPermissionMode};

    use super::{
        ServiceInstallParams, ServiceSpec, clear_service_error,
        detect_feishu_env_secret_warning_with_flag, extract_launchd_program_arg0,
        extract_systemd_exec_start_bin, handle_service_managed_exit, parse_linger_status,
        read_service_error, render_launchd_plist, render_systemd_unit, service_error_path,
        write_private_service_file, write_service_error,
    };
    use crate::cli::{Cli, CliCommand, DaemonCommand, DaemonServiceCommand, split_extension_flags};

    #[test]
    fn service_spec_uses_canonical_name_for_default_and_8_hex_hash_for_custom_agent_dir() {
        let home = PathBuf::from("/Users/alice");
        let default_agent = home.join(".pi/agent");

        let default_spec = ServiceSpec::for_agent_dir_with_roots(
            &default_agent,
            Some(&default_agent),
            Some(&home),
            None,
        );
        assert!(default_spec.is_default_instance);
        assert_eq!(default_spec.label, "io.pi-rs.daemon");
        assert_eq!(default_spec.systemd_unit_name, "pi-daemon.service");
        assert_eq!(
            default_spec.plist_path,
            home.join("Library/LaunchAgents/io.pi-rs.daemon.plist")
        );
        assert_eq!(
            default_spec.systemd_unit_path,
            home.join(".config/systemd/user/pi-daemon.service")
        );

        // Trailing slash / `.` normalizes to the canonical default too.
        let default_with_slash =
            ServiceSpec::for_agent_dir(&home.join(".pi/./agent/"), Some(&default_agent));
        assert_eq!(default_with_slash.label, "io.pi-rs.daemon");
        assert_eq!(default_with_slash.systemd_unit_name, "pi-daemon.service");

        let custom_a = Path::new("/Users/alice/work/agent-a");
        let custom_b = Path::new("/Users/alice/work/agent-b");
        let spec_a = ServiceSpec::for_agent_dir(custom_a, Some(&default_agent));
        let spec_b = ServiceSpec::for_agent_dir(custom_b, Some(&default_agent));

        assert!(!spec_a.is_default_instance);
        assert!(!spec_b.is_default_instance);
        assert!(spec_a.label.starts_with("io.pi-rs.daemon."));
        let suffix_a = spec_a.label.strip_prefix("io.pi-rs.daemon.").unwrap();
        assert_eq!(suffix_a.len(), 8);
        assert!(suffix_a.chars().all(|c| c.is_ascii_hexdigit()));
        assert_eq!(
            spec_a.systemd_unit_name,
            format!("pi-daemon-{suffix_a}.service")
        );
        assert_ne!(spec_a.label, spec_b.label);
        assert_ne!(spec_a.systemd_unit_name, spec_b.systemd_unit_name);
        assert_ne!(spec_a.plist_path, spec_b.plist_path);
        assert_ne!(spec_a.systemd_unit_path, spec_b.systemd_unit_path);
    }

    #[test]
    fn render_launchd_plist_escapes_xml_paths_with_spaces_and_never_embeds_secrets() {
        let exe = PathBuf::from("/Applications/My Pi & Friends <v2>/bin/pi");
        let agent_dir = PathBuf::from("/Users/A & B/my pi <agent>");
        let default_agent = PathBuf::from("/Users/A & B/.pi/agent");
        let spec = ServiceSpec::for_agent_dir(&agent_dir, Some(&default_agent));

        let mut env_vars = BTreeMap::new();
        env_vars.insert("PATH".to_owned(), "/usr/local/bin:/usr/bin".to_owned());
        env_vars.insert("HOME".to_owned(), "/Users/A & B".to_owned());
        env_vars.insert("LANG".to_owned(), "en_US.UTF-8".to_owned());
        env_vars.insert("FEISHU_APP_SECRET".to_owned(), "sec123".to_owned());
        env_vars.insert("PI_DAEMON_WEBHOOK_SECRET".to_owned(), "wh123".to_owned());
        env_vars.insert("OPENAI_API_KEY".to_owned(), "sk-abc".to_owned());

        let params = ServiceInstallParams {
            spec,
            executable_path: exe.clone(),
            executable_prefix_args: Vec::new(),
            agent_dir,
            permission_mode: Some(OwnerPermissionMode::Bypass),
            idle_ttl_ms: Some(120_000),
            env_vars,
        };

        let plist = render_launchd_plist(&params);
        assert!(plist.contains("--service-managed"), "plist: {plist}");
        assert!(
            plist.contains("<key>ThrottleInterval</key><integer>30</integer>"),
            "plist: {plist}"
        );
        assert!(
            plist.contains("<key>SuccessfulExit</key><false/>"),
            "plist: {plist}"
        );
        assert!(
            plist.contains("/Applications/My Pi &amp; Friends &lt;v2&gt;/bin/pi"),
            "executable XML escaping failed: {plist}"
        );
        assert!(
            plist.contains("/Users/A &amp; B/my pi &lt;agent&gt;"),
            "agent_dir XML escaping failed: {plist}"
        );
        assert!(plist.contains("<key>PATH</key>"));
        assert!(plist.contains("<key>HOME</key>"));
        assert!(plist.contains("<key>LANG</key>"));
        assert!(plist.contains("<key>PI_AGENT_DIR</key>"));
        assert!(plist.contains("--permission-mode"));
        assert!(plist.contains("<string>bypass</string>"));
        assert!(plist.contains("--idle-ttl-ms"));
        assert!(plist.contains("<string>120000</string>"));
        // Single-writer daemon.log invariant: plist must NOT redirect stdout/stderr to daemon.log.
        assert!(!plist.contains("daemon.log"));
        assert_eq!(extract_launchd_program_arg0(&plist), Some(exe));

        for forbidden in [
            "sec123",
            "wh123",
            "sk-abc",
            "FEISHU_APP_SECRET",
            "PI_DAEMON_WEBHOOK_SECRET",
            "OPENAI_API_KEY",
        ] {
            assert!(
                !plist.contains(forbidden),
                "plist must NEVER contain {forbidden}: {plist}"
            );
        }
    }

    #[test]
    fn render_systemd_unit_quotes_paths_with_spaces_includes_restart_prevent_exit_status_and_omits_secrets()
     {
        let exe = PathBuf::from("/opt/my pi/bin/pi");
        let agent_dir = PathBuf::from("/home/A & B/my pi agent");
        let default_agent = PathBuf::from("/home/A & B/.pi/agent");
        let spec = ServiceSpec::for_agent_dir(&agent_dir, Some(&default_agent));

        let mut env_vars = BTreeMap::new();
        env_vars.insert("PATH".to_owned(), "/usr/local/bin:/usr/bin".to_owned());
        env_vars.insert("HOME".to_owned(), "/home/A & B".to_owned());
        env_vars.insert("LANG".to_owned(), "en_US.UTF-8".to_owned());
        env_vars.insert("FEISHU_APP_SECRET".to_owned(), "sec123".to_owned());
        env_vars.insert("PI_DAEMON_WEBHOOK_SECRET".to_owned(), "wh123".to_owned());
        env_vars.insert("OPENAI_API_KEY".to_owned(), "sk-abc".to_owned());

        let params = ServiceInstallParams {
            spec,
            executable_path: exe.clone(),
            executable_prefix_args: Vec::new(),
            agent_dir,
            permission_mode: Some(OwnerPermissionMode::Auto),
            idle_ttl_ms: Some(300_000),
            env_vars,
        };

        let unit = render_systemd_unit(&params);
        assert!(
            unit.contains("RestartPreventExitStatus=64 75 77 78"),
            "unit: {unit}"
        );
        assert!(unit.contains("Restart=on-failure"), "unit: {unit}");
        assert!(unit.contains("RestartSec=3"), "unit: {unit}");
        assert!(
            unit.contains(
                "ExecStart=\"/opt/my pi/bin/pi\" --agent-dir \"/home/A & B/my pi agent\" daemon run"
            ),
            "ExecStart quoting failed: {unit}"
        );
        assert!(unit.contains("--permission-mode auto"));
        assert!(unit.contains("--idle-ttl-ms 300000"));
        assert!(!unit.contains("--service-managed"));
        assert!(!unit.contains("daemon.log"));
        assert_eq!(extract_systemd_exec_start_bin(&unit), Some(exe));

        for forbidden in [
            "sec123",
            "wh123",
            "sk-abc",
            "FEISHU_APP_SECRET",
            "PI_DAEMON_WEBHOOK_SECRET",
            "OPENAI_API_KEY",
        ] {
            assert!(
                !unit.contains(forbidden),
                "systemd unit must NEVER contain {forbidden}: {unit}"
            );
        }
    }

    #[test]
    fn write_private_service_file_refuses_symlinks_and_sets_0600() {
        let temp = tempfile::tempdir().unwrap();
        let target = temp.path().join("service.plist");
        write_private_service_file(&target, "<plist>ok</plist>\n")
            .expect("write regular private service file");
        assert_eq!(fs::read_to_string(&target).unwrap(), "<plist>ok</plist>\n");

        #[cfg(unix)]
        {
            use std::os::unix::fs::{PermissionsExt, symlink};

            let mode = fs::symlink_metadata(&target).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);

            // Overwriting looser 0644 regular file hardens it back to 0600.
            fs::set_permissions(&target, fs::Permissions::from_mode(0o644)).unwrap();
            write_private_service_file(&target, "<plist>updated</plist>\n")
                .expect("overwrite regular file");
            let updated_mode = fs::symlink_metadata(&target).unwrap().permissions().mode() & 0o777;
            assert_eq!(updated_mode, 0o600);

            // Live symlink target must be refused without modifying the pointed-to file.
            let real_victim = temp.path().join("victim.txt");
            fs::write(&real_victim, "untouched").unwrap();
            let live_link = temp.path().join("live-link.plist");
            symlink(&real_victim, &live_link).unwrap();
            let err = write_private_service_file(&live_link, "overwrite attempt")
                .expect_err("live symlink must be refused");
            assert!(
                err.contains("symlink") || err.contains("symbolic link"),
                "{err}"
            );
            assert_eq!(fs::read_to_string(&real_victim).unwrap(), "untouched");

            // Dangling symlink must also be refused.
            let dangling_link = temp.path().join("dangling.plist");
            symlink(temp.path().join("does-not-exist"), &dangling_link).unwrap();
            let dangling_err = write_private_service_file(&dangling_link, "overwrite attempt")
                .expect_err("dangling symlink must be refused");
            assert!(
                dangling_err.contains("symlink") || dangling_err.contains("symbolic link"),
                "{dangling_err}"
            );
        }
    }

    #[test]
    fn service_managed_fatal_exit_writes_redacted_service_error_and_exits_zero_then_clears_on_recovery()
     {
        let temp = tempfile::tempdir().unwrap();
        let agent_dir = fs::canonicalize(temp.path()).unwrap().join("agent");
        fs::create_dir_all(&agent_dir).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&agent_dir, fs::Permissions::from_mode(0o700)).unwrap();
        }

        let secrets = vec!["sec_top_secret_999".to_owned()];

        for err in [
            DaemonError::InvalidInput("bad channels.json with sec_top_secret_999".to_owned()),
            DaemonError::AlreadyRunning {
                lock_path: agent_dir.join("daemon/daemon.lock"),
            },
            DaemonError::InsecurePath("permissions 0644 on sec_top_secret_999".to_owned()),
            DaemonError::FatalStorage("corrupt sqlite db Bearer tok_xyz".to_owned()),
        ] {
            let code = handle_service_managed_exit(&agent_dir, &err, &secrets);
            assert_eq!(
                code, 0,
                "fatal error {err:?} must return 0 under --service-managed"
            );
            let err_path = service_error_path(&agent_dir);
            assert!(err_path.is_file());
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = fs::symlink_metadata(&err_path)
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777;
                assert_eq!(mode, 0o600);
            }
            let recorded =
                read_service_error(&agent_dir).expect("service-error.txt must be readable");
            assert!(!recorded.contains("sec_top_secret_999"));
            assert!(!recorded.contains("tok_xyz"));
            assert!(
                recorded.contains("<redacted>")
                    || matches!(err, DaemonError::AlreadyRunning { .. })
            );
        }

        // Transient failure must still return non-zero so launchd restarts after ThrottleInterval.
        clear_service_error(&agent_dir).unwrap();
        assert!(read_service_error(&agent_dir).is_none());
        let transient_code = handle_service_managed_exit(
            &agent_dir,
            &DaemonError::TransientStorage("busy lock".to_owned()),
            &secrets,
        );
        assert_ne!(transient_code, 0);
        assert!(read_service_error(&agent_dir).is_none());

        // Recovery clears stale service-error.txt.
        let _ = handle_service_managed_exit(
            &agent_dir,
            &DaemonError::InvalidInput("broken config".to_owned()),
            &secrets,
        );
        assert!(service_error_path(&agent_dir).exists());
        clear_service_error(&agent_dir).unwrap();
        assert!(!service_error_path(&agent_dir).exists());
        assert!(read_service_error(&agent_dir).is_none());
    }

    #[test]
    fn parse_linger_status_detects_no_and_emits_loginctl_hint() {
        let disabled = parse_linger_status("Linger=no\n", "alice").expect("parse Linger=no");
        assert!(!disabled.enabled);
        let hint = disabled.remediation.expect("must emit loginctl hint");
        assert!(
            hint.contains("loginctl enable-linger alice"),
            "unexpected hint: {hint}"
        );

        let enabled = parse_linger_status("Linger=yes\n", "alice").expect("parse Linger=yes");
        assert!(enabled.enabled);
        assert!(enabled.remediation.is_none());

        assert!(parse_linger_status("Other=1\n", "alice").is_none());
    }

    #[test]
    fn cli_parses_daemon_service_subcommands_and_start_direct_and_run_service_managed() {
        let (install_args, install_ext) = split_extension_flags(vec![
            "daemon".to_owned(),
            "service".to_owned(),
            "install".to_owned(),
            "--permission-mode".to_owned(),
            "bypass".to_owned(),
            "--idle-ttl-ms".to_owned(),
            "60000".to_owned(),
            "--json".to_owned(),
        ]);
        assert!(install_ext.is_empty());
        let parsed_install = Cli::try_parse_pi_from(install_args).expect("parse service install");
        assert!(matches!(
            parsed_install.command,
            Some(CliCommand::Daemon {
                command: DaemonCommand::Service {
                    command: DaemonServiceCommand::Install {
                        permission_mode: Some(ref mode),
                        idle_ttl_ms: Some(60_000),
                        json: true,
                    }
                }
            }) if mode == "bypass"
        ));

        for (sub, expected_check) in [
            ("uninstall", "uninstall"),
            ("start", "start"),
            ("restart", "restart"),
            ("status", "status"),
        ] {
            let (args, ext) = split_extension_flags(vec![
                "daemon".to_owned(),
                "service".to_owned(),
                sub.to_owned(),
                "--json".to_owned(),
            ]);
            assert!(ext.is_empty());
            let parsed = Cli::try_parse_pi_from(args).expect("parse service subcommand");
            match (expected_check, parsed.command) {
                (
                    "uninstall",
                    Some(CliCommand::Daemon {
                        command:
                            DaemonCommand::Service {
                                command: DaemonServiceCommand::Uninstall { json: true },
                            },
                    }),
                )
                | (
                    "start",
                    Some(CliCommand::Daemon {
                        command:
                            DaemonCommand::Service {
                                command: DaemonServiceCommand::Start { json: true },
                            },
                    }),
                )
                | (
                    "restart",
                    Some(CliCommand::Daemon {
                        command:
                            DaemonCommand::Service {
                                command: DaemonServiceCommand::Restart { json: true },
                            },
                    }),
                )
                | (
                    "status",
                    Some(CliCommand::Daemon {
                        command:
                            DaemonCommand::Service {
                                command: DaemonServiceCommand::Status { json: true },
                            },
                    }),
                ) => {}
                other => panic!("unexpected parse for {sub}: {other:?}"),
            }
        }

        let (start_args, start_ext) = split_extension_flags(vec![
            "daemon".to_owned(),
            "start".to_owned(),
            "--direct".to_owned(),
            "--json".to_owned(),
        ]);
        assert!(start_ext.is_empty());
        let parsed_start = Cli::try_parse_pi_from(start_args).expect("parse daemon start --direct");
        assert!(matches!(
            parsed_start.command,
            Some(CliCommand::Daemon {
                command: DaemonCommand::Start {
                    direct: true,
                    json: true,
                    ..
                }
            })
        ));

        let parsed_run = Cli::try_parse_pi_from(vec![
            "daemon".to_owned(),
            "run".to_owned(),
            "--service-managed".to_owned(),
        ])
        .expect("parse daemon run --service-managed");
        assert!(matches!(
            parsed_run.command,
            Some(CliCommand::Daemon {
                command: DaemonCommand::Run {
                    service_managed: true,
                    ..
                }
            })
        ));
    }

    #[test]
    fn extractors_roundtrip_special_characters_and_systemd_quotes() {
        let exe = PathBuf::from("/Applications/Pi & Co <v2> 'test' $100 %u/bin/pi");
        let agent_dir = PathBuf::from("/Users/A & B/agent <1>");
        let spec = ServiceSpec::for_agent_dir(&agent_dir, None);
        let params = ServiceInstallParams {
            spec,
            executable_path: exe.clone(),
            executable_prefix_args: Vec::new(),
            agent_dir,
            permission_mode: None,
            idle_ttl_ms: None,
            env_vars: BTreeMap::new(),
        };

        let plist = render_launchd_plist(&params);
        assert_eq!(extract_launchd_program_arg0(&plist), Some(exe.clone()));

        let unit = render_systemd_unit(&params);
        assert!(unit.contains("$$100"));
        assert!(unit.contains("%%u"));
        assert_eq!(extract_systemd_exec_start_bin(&unit), Some(exe));
    }

    #[test]
    fn write_service_error_refuses_root_and_symlink_daemon_dir() {
        assert!(write_service_error(Path::new("/"), "boom", &[]).is_err());
        assert!(write_service_error(Path::new("../escape"), "boom", &[]).is_err());

        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            let temp = tempfile::tempdir().unwrap();
            let root = fs::canonicalize(temp.path()).unwrap();
            let agent = root.join("agent");
            let real_dir = root.join("real-target");
            fs::create_dir_all(&agent).unwrap();
            fs::create_dir_all(&real_dir).unwrap();
            symlink(&real_dir, agent.join("daemon")).unwrap();

            let err = write_service_error(&agent, "should not traverse", &[])
                .expect_err("symlinked daemon dir must be refused");
            assert!(err.contains("symlink"), "{err}");
            assert!(!real_dir.join("service-error.txt").exists());
        }
    }

    #[cfg(unix)]
    #[test]
    fn write_read_clear_service_error_refuses_trailing_slash_leaf_symlink() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let real_target = root.join("real-agent-target");
        fs::create_dir_all(&real_target).unwrap();

        let link_agent = root.join("link-agent");
        symlink(&real_target, &link_agent).unwrap();
        let trailing_slash_link = PathBuf::from(format!("{}/", link_agent.display()));
        let dot_link = link_agent.join(".");

        for candidate in [&trailing_slash_link, &dot_link] {
            let err = write_service_error(candidate, "should not traverse", &[])
                .expect_err("trailing-slash or `.` leaf symlink must be refused");
            assert!(err.contains("symlink"), "{err}");
            assert!(
                !real_target.join("daemon").exists(),
                "must not create daemon/ inside symlink target for {}",
                candidate.display()
            );

            let clear_err = clear_service_error(candidate)
                .expect_err("clear_service_error must refuse trailing-slash leaf symlink");
            assert!(clear_err.contains("symlink"), "{clear_err}");
            assert!(read_service_error(candidate).is_none());
        }

        // Even if the target legitimately has `daemon/service-error.txt`, reading/clearing
        // through the symlink with trailing `/` must refuse.
        write_service_error(&real_target, "real error", &[]).unwrap();
        assert!(read_service_error(&trailing_slash_link).is_none());
        let clear_err = clear_service_error(&trailing_slash_link)
            .expect_err("clear_service_error must not remove through trailing-slash symlink");
        assert!(clear_err.contains("symlink"), "{clear_err}");
        assert!(
            service_error_path(&real_target).exists(),
            "target service-error.txt must remain intact"
        );
    }

    #[cfg(unix)]
    #[test]
    fn write_read_clear_service_error_refuses_existing_dir_under_symlinked_ancestor() {
        use std::os::unix::fs::symlink;

        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let real_parent = root.join("real-parent");
        let existing_agent = real_parent.join("agent");
        fs::create_dir_all(&existing_agent).unwrap();

        let sym_parent = root.join("sym-parent");
        symlink(&real_parent, &sym_parent).unwrap();

        let existing_under_symlink = sym_parent.join("agent");
        assert!(existing_under_symlink.is_dir());

        let err = write_service_error(&existing_under_symlink, "should not traverse", &[])
            .expect_err("existing agent_dir under symlinked ancestor must be refused");
        assert!(err.contains("symlink"), "{err}");
        assert!(
            !existing_agent.join("daemon").exists(),
            "must not create daemon/ inside symlinked ancestor target"
        );

        let clear_err = clear_service_error(&existing_under_symlink)
            .expect_err("clear_service_error must refuse existing dir under symlinked ancestor");
        assert!(clear_err.contains("symlink"), "{clear_err}");

        write_service_error(&existing_agent, "real error", &[]).unwrap();
        assert!(read_service_error(&existing_under_symlink).is_none());
        assert!(service_error_path(&existing_agent).exists());
    }

    #[test]
    fn detect_feishu_env_secret_warning_checks_channels_json_and_env() {
        let temp = tempfile::tempdir().unwrap();
        let agent = temp.path();

        assert!(detect_feishu_env_secret_warning_with_flag(agent, false).is_none());
        let env_warn = detect_feishu_env_secret_warning_with_flag(agent, true)
            .expect("warn when FEISHU_APP_SECRET env is used without channels.json");
        assert!(env_warn.contains("channels.json"));

        fs::write(
            agent.join("channels.json"),
            r#"{"feishu":{"enabled":true,"appId":"cli_1","appSecretEnv":"FEISHU_APP_SECRET"}}"#,
        )
        .unwrap();
        let app_secret_env_warn = detect_feishu_env_secret_warning_with_flag(agent, false)
            .expect("warn when channels.json uses appSecretEnv");
        assert!(app_secret_env_warn.contains("appSecretEnv"));

        fs::write(
            agent.join("channels.json"),
            r#"{"feishu":{"enabled":true,"appId":"cli_1","appSecret":"inline_sec"}}"#,
        )
        .unwrap();
        assert!(detect_feishu_env_secret_warning_with_flag(agent, true).is_none());
    }
}
