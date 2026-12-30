use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::{
    DaemonError, DaemonIpcClient, EXIT_ALREADY_RUNNING, EXIT_FATAL_STORAGE, EXIT_INSECURE_PATH,
    EXIT_INVALID_INPUT, OwnerPermissionMode, PrivateDaemonDir, exit_code_for_daemon_error,
    redact_sensitive_text,
};
use serde::Serialize;

use super::daemon::{parse_optional_permission_mode, resolve_agent_dir_only};
use super::service_platform::{
    SAFE_SERVICE_ENV_KEYS, active_platform_unit_path, collect_safe_service_env, current_uid_string,
    detect_channel_env_secret_warnings, emit_warnings, enforce_opened_file_0600,
    ensure_private_dir_0700, ensure_service_parent_dir, ensure_supported_service_platform,
    escape_xml, extract_launchd_program_arg0, extract_systemd_exec_start_bin,
    is_launchd_service_loaded, is_systemd_dbus_unavailable, is_systemd_service_loaded,
    load_installed_service_spec, normalize_service_path, open_private_new_file,
    paths_refer_to_same_binary, query_linux_linger_status, quote_systemd_env_assignment,
    quote_systemd_exec_arg, remove_non_symlink_file_if_present, resolve_canonical_current_binary,
    run_command_checked, short_path_hash, start_macos_service, stop_existing_daemon_and_wait,
    user_home_dir, validate_no_symlink_target, validate_safe_service_error_agent_dir,
    verify_private_regular_file_0600, wait_for_daemon_stop, wait_for_service_ready,
    xdg_config_home,
};
use super::supervisor::resolve_spawn_executable;
use super::{DaemonCliEnv, DaemonServiceAction};

const SERVICE_ERROR_MAX_BYTES: u64 = 64 * 1024;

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
    cli: &DaemonCliEnv,
    command: &DaemonServiceAction,
) -> Result<i32, String> {
    match command {
        DaemonServiceAction::Install {
            permission_mode,
            idle_ttl_ms,
            json,
        } => {
            let parsed_mode = parse_optional_permission_mode(permission_mode.as_deref())?;
            run_service_install(cli, parsed_mode, *idle_ttl_ms, *json).await
        }
        DaemonServiceAction::Uninstall { json } => run_service_uninstall(cli, *json).await,
        DaemonServiceAction::Start { json } => run_service_start(cli, *json).await,
        DaemonServiceAction::Restart { json } => run_service_restart(cli, *json).await,
        DaemonServiceAction::Status { json } => run_service_status(cli, *json).await,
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
    cli: &DaemonCliEnv,
    permission_mode: Option<OwnerPermissionMode>,
    idle_ttl_ms: Option<u64>,
    json_output: bool,
) -> Result<i32, String> {
    ensure_supported_service_platform()?;

    let agent_dir = resolve_agent_dir_only(cli)?;

    stop_existing_daemon_and_wait(&agent_dir).await?;

    let validated_agent_dir = {
        let dir = PrivateDaemonDir::open(&agent_dir).map_err(|err| err.to_string())?;
        dir.agent_dir().to_path_buf()
    };

    let mut warnings = detect_channel_env_secret_warnings(&validated_agent_dir);

    let (exe, prefix_args) = resolve_spawn_executable(!cli.no_extensions)?;
    let canonical_exe = fs::canonicalize(&exe).unwrap_or(exe);
    let spec = ServiceSpec::for_agent_dir(
        &validated_agent_dir,
        canonical_default_agent_dir().as_deref(),
    );
    let env_vars: BTreeMap<String, String> = SAFE_SERVICE_ENV_KEYS
        .iter()
        .filter_map(|&key| std::env::var(key).ok().map(|val| (key.to_owned(), val)))
        .collect();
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

pub(crate) async fn run_service_uninstall(
    cli: &DaemonCliEnv,
    json_output: bool,
) -> Result<i32, String> {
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

pub(crate) async fn run_service_start(
    cli: &DaemonCliEnv,
    json_output: bool,
) -> Result<i32, String> {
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

pub(crate) async fn run_service_restart(
    cli: &DaemonCliEnv,
    json_output: bool,
) -> Result<i32, String> {
    ensure_supported_service_platform()?;

    let agent_dir = resolve_agent_dir_only(cli)?;
    let spec = load_installed_service_spec(&agent_dir)?;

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

pub(crate) async fn run_service_status(
    cli: &DaemonCliEnv,
    json_output: bool,
) -> Result<i32, String> {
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

#[cfg(test)]
#[path = "service_tests.rs"]
mod tests;
