use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use crate::{DaemonError, DaemonIpcClient, PrivateDaemonDir};

use super::daemon::{
    BUILT_IN_CHANNEL_ADAPTERS, CHANNELS_CONFIG_FILE_NAME, read_channels_root_for_inspection,
};
use super::service::{
    LingerStatus, ServiceSpec, canonical_default_agent_dir, parse_linger_status, read_service_error,
};
use super::supervisor::resolve_spawn_executable;

const SERVICE_READY_TIMEOUT: Duration = Duration::from_secs(10);
const SERVICE_STOP_TIMEOUT: Duration = Duration::from_secs(5);
pub(super) const SAFE_SERVICE_ENV_KEYS: &[&str] = &["PATH", "HOME", "LANG"];

pub(super) fn active_platform_unit_path(spec: &ServiceSpec) -> Option<&Path> {
    if cfg!(target_os = "macos") {
        Some(&spec.plist_path)
    } else if cfg!(target_os = "linux") {
        Some(&spec.systemd_unit_path)
    } else {
        None
    }
}

pub(super) fn ensure_supported_service_platform() -> Result<(), String> {
    if !cfg!(any(target_os = "macos", target_os = "linux")) {
        return Err(
            "OS daemon service management is only supported on macOS (launchd) and Linux (systemd --user)"
                .to_owned(),
        );
    }
    Ok(())
}

pub(super) fn load_installed_service_spec(agent_dir: &Path) -> Result<ServiceSpec, String> {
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

pub(super) async fn start_macos_service(
    spec: &ServiceSpec,
    agent_dir: &Path,
    kill_existing: bool,
) -> Result<crate::DaemonStatusReport, String> {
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

pub(super) async fn stop_existing_daemon_and_wait(agent_dir: &Path) -> Result<(), String> {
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

pub(super) async fn wait_for_daemon_stop(agent_dir: &Path) {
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

pub(super) async fn wait_for_service_ready(
    agent_dir: &Path,
    spec: &ServiceSpec,
    platform: &str,
) -> Result<crate::DaemonStatusReport, String> {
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

pub(super) fn collect_safe_service_env(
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

pub(super) fn escape_xml(raw: &str) -> String {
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

pub(super) fn quote_systemd_exec_arg(raw: &str) -> String {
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

pub(super) fn quote_systemd_env_assignment(key: &str, value: &str) -> String {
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

pub(super) fn short_path_hash(normalized: &Path) -> String {
    let full = crate::canonical_args_hash(&serde_json::Value::String(
        normalized.to_string_lossy().into_owned(),
    ));
    full[..8].to_owned()
}

pub(super) fn normalize_service_path(path: &Path) -> PathBuf {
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

pub(super) fn user_home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .filter(|val| !val.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("USERPROFILE")
                .filter(|val| !val.is_empty())
                .map(PathBuf::from)
        })
}

pub(super) fn xdg_config_home() -> Option<PathBuf> {
    std::env::var_os("XDG_CONFIG_HOME")
        .filter(|val| !val.is_empty())
        .map(PathBuf::from)
}

pub(super) fn validate_no_symlink_target(path: &Path) -> Result<(), String> {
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

pub(super) fn ensure_service_parent_dir(parent: &Path) -> Result<(), String> {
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

pub(super) fn validate_safe_service_error_agent_dir(agent_dir: &Path) -> Result<PathBuf, String> {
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

pub(super) fn ensure_private_dir_0700(path: &Path) -> Result<(), String> {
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

pub(super) fn open_private_new_file(path: &Path) -> Result<File, String> {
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

pub(super) fn enforce_opened_file_0600(file: &File, path: &Path) -> Result<(), String> {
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

pub(super) fn verify_private_regular_file_0600(path: &Path) -> Result<(), String> {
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

pub(super) fn remove_non_symlink_file_if_present(path: &Path) -> Result<(), String> {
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

pub(super) fn detect_channel_env_secret_warnings(agent_dir: &Path) -> Vec<String> {
    detect_channel_env_secret_warnings_with_env(agent_dir, |key| std::env::var(key).ok())
}

pub(super) fn detect_channel_env_secret_warnings_with_env<F>(
    agent_dir: &Path,
    get_env: F,
) -> Vec<String>
where
    F: Fn(&str) -> Option<String>,
{
    let channels_path = agent_dir.join(CHANNELS_CONFIG_FILE_NAME);
    let channels_root = read_channels_root_for_inspection(agent_dir);
    let mut warnings = Vec::new();
    for adapter in BUILT_IN_CHANNEL_ADAPTERS {
        if let Some(warning) =
            (adapter.service_env_secret_warning)(&channels_path, channels_root.as_ref(), &get_env)
        {
            warnings.push(warning);
        }
    }
    warnings
}

pub(super) fn emit_warnings(warnings: &[String], json_output: bool) {
    if json_output {
        return;
    }
    for warning in warnings {
        eprintln!("warning: {warning}");
    }
}

pub(super) fn resolve_canonical_current_binary() -> PathBuf {
    let resolved = resolve_spawn_executable(true)
        .map(|(path, _)| path)
        .or_else(|_| std::env::current_exe().map_err(|e| e.to_string()))
        .unwrap_or_else(|_| PathBuf::from("pi"));
    fs::canonicalize(&resolved).unwrap_or(resolved)
}

pub(super) fn paths_refer_to_same_binary(left: &Path, right: &Path) -> bool {
    let left_canon = fs::canonicalize(left).unwrap_or_else(|_| normalize_service_path(left));
    let right_canon = fs::canonicalize(right).unwrap_or_else(|_| normalize_service_path(right));
    left_canon == right_canon
}

pub(super) fn current_uid_string() -> Result<String, String> {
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

pub(super) fn run_command_checked(program: &str, args: &[&str]) -> Result<String, String> {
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

pub(super) fn is_launchd_service_loaded(label: &str) -> bool {
    let Ok(uid) = current_uid_string() else {
        return false;
    };
    let target = format!("gui/{uid}/{label}");
    Command::new("launchctl")
        .args(["print", &target])
        .output()
        .is_ok_and(|out| out.status.success())
}

pub(super) fn is_systemd_service_loaded(unit_name: &str) -> bool {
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

pub(super) fn query_linux_linger_status() -> Option<LingerStatus> {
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

pub(super) fn is_systemd_dbus_unavailable(err: &str) -> bool {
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
