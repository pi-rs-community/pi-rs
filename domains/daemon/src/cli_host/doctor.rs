use std::fs;
use std::io::ErrorKind;
use std::path::Path;
use std::time::Duration;

use crate::{
    DaemonError, DaemonIpcClient, DaemonStore, SCHEMA_VERSION, SIGNALS_CONFIG_FILE_NAME,
    load_signals_config, redact_sensitive_text,
};
use pi_coding::load_offline_model_catalog;
use pi_plugin::AbortHandle;
use serde::Serialize;

use super::daemon::{
    BUILT_IN_CHANNEL_ADAPTERS, CHANNELS_CONFIG_FILE_NAME, collect_known_secrets,
    load_channels_config,
};
use super::doctor_budget::check_budget;
use super::service::inspect_service_status;
use super::{DaemonCliEnv, resolve_app_config};

const ONLINE_PROBE_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CheckLevel {
    Pass,
    Warn,
    Fail,
}

impl CheckLevel {
    fn label(self) -> &'static str {
        match self {
            Self::Pass => "PASS",
            Self::Warn => "WARN",
            Self::Fail => "FAIL",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DoctorCheck {
    pub(crate) id: std::borrow::Cow<'static, str>,
    pub(crate) status: CheckLevel,
    pub(crate) summary: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) details: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DoctorReport {
    pub(crate) overall: CheckLevel,
    pub(crate) checks: Vec<DoctorCheck>,
}

pub(crate) async fn run_doctor(
    cli: &DaemonCliEnv,
    online: bool,
    json_output: bool,
) -> Result<i32, String> {
    let config = resolve_app_config(cli)?;
    let report = collect_doctor_report(&config, online).await;

    if json_output {
        println!(
            "{}",
            serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
        );
    } else {
        print!("{}", render_doctor_report_text(&report));
    }

    Ok(if report.overall == CheckLevel::Fail {
        1
    } else {
        0
    })
}

pub(crate) async fn collect_doctor_report(
    config: &pi_coding::Config,
    online: bool,
) -> DoctorReport {
    let agent_dir = &config.agent_dir;
    let known_secrets = collect_known_secrets(agent_dir, None, config.api_key.as_deref());

    let mut checks = Vec::with_capacity(if online {
        7 + BUILT_IN_CHANNEL_ADAPTERS.len()
    } else {
        7
    });
    checks.push(check_permissions(agent_dir));
    checks.push(check_channels_config(agent_dir, &known_secrets));
    checks.push(check_state_db(agent_dir, &known_secrets));
    checks.push(check_budget(agent_dir, &known_secrets));
    checks.push(check_models(config, &known_secrets));
    checks.push(check_os_service(agent_dir, &known_secrets).await);
    checks.push(check_runtime_process(agent_dir, &known_secrets).await);

    if online {
        checks.extend(check_channel_adapters_online(config, &known_secrets).await);
    }

    let overall = checks
        .iter()
        .map(|c| c.status)
        .max()
        .unwrap_or(CheckLevel::Pass);

    DoctorReport { overall, checks }
}

pub(super) fn escalate(current: &mut CheckLevel, next: CheckLevel) {
    if next > *current {
        *current = next;
    }
}

fn check_private_path(
    path: &Path,
    label: &str,
    expect_dir: bool,
    expected_mode: u32,
    required: bool,
    status: &mut CheckLevel,
    details: &mut Vec<String>,
) {
    match fs::symlink_metadata(path) {
        Err(err) if err.kind() == ErrorKind::NotFound => {
            if required {
                escalate(status, CheckLevel::Warn);
                details.push(format!(
                    "{label} ({}) does not exist yet (created on first daemon start)",
                    path.display()
                ));
            } else {
                details.push(format!("{label} ({}) not created yet", path.display()));
            }
        }
        Err(err) => {
            escalate(status, CheckLevel::Fail);
            details.push(format!(
                "failed inspecting {label} ({}): {err}",
                path.display()
            ));
        }
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                escalate(status, CheckLevel::Fail);
                details.push(format!(
                    "{label} ({}) must not be a symbolic link",
                    path.display()
                ));
                return;
            }
            if expect_dir && !meta.is_dir() {
                escalate(status, CheckLevel::Fail);
                details.push(format!("{label} ({}) is not a directory", path.display()));
                return;
            }
            if !expect_dir && !meta.is_file() {
                #[cfg(unix)]
                let is_socket = {
                    use std::os::unix::fs::FileTypeExt;
                    meta.file_type().is_socket()
                };
                #[cfg(not(unix))]
                let is_socket = false;

                if !(label == "daemon.sock" && is_socket) {
                    escalate(status, CheckLevel::Fail);
                    details.push(format!(
                        "{label} ({}) is not a regular file",
                        path.display()
                    ));
                    return;
                }
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = meta.permissions().mode() & 0o777;
                if (mode & 0o077) != 0 {
                    escalate(status, CheckLevel::Fail);
                    details.push(format!(
                        "{label} ({}) has overly permissive mode {:04o}; fix with `chmod {:03o} {}`",
                        path.display(),
                        mode,
                        expected_mode,
                        path.display()
                    ));
                } else if mode != expected_mode {
                    escalate(status, CheckLevel::Warn);
                    details.push(format!(
                        "{label} ({}) has mode {:04o} (expected {:04o})",
                        path.display(),
                        mode,
                        expected_mode
                    ));
                } else {
                    details.push(format!("{label}: ok ({:04o})", mode));
                }
            }
            #[cfg(not(unix))]
            {
                let _ = expected_mode;
                details.push(format!("{label}: ok"));
            }
        }
    }
}

fn check_permissions(agent_dir: &Path) -> DoctorCheck {
    let mut status = CheckLevel::Pass;
    let mut details = Vec::new();

    match fs::symlink_metadata(agent_dir) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                escalate(&mut status, CheckLevel::Fail);
                details.push(format!(
                    "agent_dir ({}) must not be a symbolic link",
                    agent_dir.display()
                ));
            } else if !meta.is_dir() {
                escalate(&mut status, CheckLevel::Fail);
                details.push(format!(
                    "agent_dir ({}) is not a directory",
                    agent_dir.display()
                ));
            } else {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let mode = meta.permissions().mode() & 0o777;
                    if (mode & 0o022) != 0 {
                        escalate(&mut status, CheckLevel::Fail);
                        details.push(format!(
                            "agent_dir ({}) has group/world-writable mode {:04o}",
                            agent_dir.display(),
                            mode
                        ));
                    }
                }
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {
            escalate(&mut status, CheckLevel::Warn);
            details.push(format!(
                "agent_dir ({}) does not exist yet",
                agent_dir.display()
            ));
        }
        Err(err) => {
            escalate(&mut status, CheckLevel::Fail);
            details.push(format!(
                "failed inspecting agent_dir ({}): {err}",
                agent_dir.display()
            ));
        }
    }

    let daemon_dir = agent_dir.join("daemon");
    check_private_path(
        &daemon_dir,
        "daemon",
        true,
        0o700,
        true,
        &mut status,
        &mut details,
    );
    check_private_path(
        &daemon_dir.join("home"),
        "daemon/home",
        true,
        0o700,
        false,
        &mut status,
        &mut details,
    );
    check_private_path(
        &daemon_dir.join("daemon.log"),
        "daemon.log",
        false,
        0o600,
        false,
        &mut status,
        &mut details,
    );
    check_private_path(
        &daemon_dir.join("state.db"),
        "state.db",
        false,
        0o600,
        false,
        &mut status,
        &mut details,
    );
    check_private_path(
        &daemon_dir.join("daemon.sock"),
        "daemon.sock",
        false,
        0o600,
        false,
        &mut status,
        &mut details,
    );

    let signals_path = agent_dir.join(SIGNALS_CONFIG_FILE_NAME);
    if !matches!(fs::symlink_metadata(&signals_path), Err(ref err) if err.kind() == ErrorKind::NotFound)
    {
        check_private_path(
            &signals_path,
            SIGNALS_CONFIG_FILE_NAME,
            false,
            0o600,
            false,
            &mut status,
            &mut details,
        );
    }
    let playbooks_dir = daemon_dir.join("home").join("playbooks");
    if !matches!(fs::symlink_metadata(&playbooks_dir), Err(ref err) if err.kind() == ErrorKind::NotFound)
    {
        check_private_path(
            &playbooks_dir,
            "daemon/home/playbooks",
            true,
            0o700,
            false,
            &mut status,
            &mut details,
        );
    }

    let summary = match status {
        CheckLevel::Pass => format!(
            "private daemon permissions verified under {}",
            daemon_dir.display()
        ),
        CheckLevel::Warn => format!("daemon permissions warnings under {}", daemon_dir.display()),
        CheckLevel::Fail => format!(
            "insecure or invalid daemon paths under {}",
            daemon_dir.display()
        ),
    };

    DoctorCheck {
        id: "permissions".into(),
        status,
        summary,
        details,
    }
}

fn check_channels_config(agent_dir: &Path, known_secrets: &[String]) -> DoctorCheck {
    let channels_path = agent_dir.join(CHANNELS_CONFIG_FILE_NAME);
    let mut details = Vec::new();
    let mut file_present = false;
    let mut mode_warn = false;

    if let Ok(meta) = fs::symlink_metadata(&channels_path) {
        file_present = true;
        if !meta.file_type().is_symlink() && meta.is_file() {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = meta.permissions().mode() & 0o777;
                if mode == 0o600 {
                    details.push(format!("{} permissions: 0600", channels_path.display()));
                } else if (mode & 0o077) == 0 {
                    mode_warn = true;
                    details.push(format!(
                        "{} permissions: {:04o} (expected 0600)",
                        channels_path.display(),
                        mode
                    ));
                }
            }
        }
    }

    let signals_path = agent_dir.join(SIGNALS_CONFIG_FILE_NAME);
    let mut signals_present = false;
    let mut signals_mode_warn = false;
    match fs::symlink_metadata(&signals_path) {
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Ok(meta) => {
            signals_present = true;
            if !meta.file_type().is_symlink() && meta.is_file() {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let mode = meta.permissions().mode() & 0o777;
                    if mode == 0o600 {
                        details.push(format!("{} permissions: 0600", signals_path.display()));
                    } else if (mode & 0o077) == 0 {
                        signals_mode_warn = true;
                        details.push(format!(
                            "{} permissions: {:04o} (expected 0600)",
                            signals_path.display(),
                            mode
                        ));
                    }
                }
            }
        }
        Err(_) => {
            signals_present = true;
        }
    }
    let signals_validation = if signals_present {
        Some(load_signals_config(agent_dir))
    } else {
        None
    };

    match load_channels_config(agent_dir) {
        Err(err) => {
            let safe_err = redact_sensitive_text(&err, known_secrets);
            if let Some(Err(sig_err)) = signals_validation {
                let safe_sig = redact_sensitive_text(&sig_err.to_string(), known_secrets);
                details.push(format!("{SIGNALS_CONFIG_FILE_NAME}: invalid ({safe_sig})"));
            }
            DoctorCheck {
                id: "channels_config".into(),
                status: CheckLevel::Fail,
                summary: format!("invalid channel configuration: {safe_err}"),
                details,
            }
        }
        Ok(loaded) => {
            if let Some(Err(sig_err)) = signals_validation {
                let safe_err = redact_sensitive_text(&sig_err.to_string(), known_secrets);
                return DoctorCheck {
                    id: "channels_config".into(),
                    status: CheckLevel::Fail,
                    summary: format!(
                        "invalid {SIGNALS_CONFIG_FILE_NAME} configuration: {safe_err}"
                    ),
                    details,
                };
            }
            if let Some(Ok(Some(sig_cfg))) = signals_validation {
                let enabled_rules = sig_cfg.rules.iter().filter(|r| r.enabled).count();
                details.push(format!(
                    "{SIGNALS_CONFIG_FILE_NAME}: valid ({} rule(s), {enabled_rules} enabled)",
                    sig_cfg.rules.len()
                ));
            }
            let mut effective_mode_warn = mode_warn || signals_mode_warn;

            if loaded.dreaming_fallback.is_some()
                && !pi_plugin_memory::memory_json_has_explicit_wiki_dreaming(agent_dir)
                    .unwrap_or(false)
            {
                effective_mode_warn = true;
                details.push(
                    "legacy `daemon.dreaming` found in channels.json; migrate Dreaming settings to `<agent-dir>/memory.json` under `providers.wiki.dreaming`".to_owned(),
                );
            }

            if let Some(mode) = loaded.daemon_permission_mode {
                details.push(format!("daemon.permissionMode: {}", mode.as_str()));
            }
            details.push(format!(
                "daemon.dreaming.enabled: {}",
                loaded.dreaming.enabled
            ));

            if !loaded.channels.is_empty() {
                let mut summaries = Vec::with_capacity(loaded.channels.len());
                for entry in &loaded.channels {
                    details.extend(entry.prepared.config_details.iter().cloned());
                    summaries.push(entry.prepared.config_summary.clone());
                }
                let status = if effective_mode_warn {
                    CheckLevel::Warn
                } else {
                    CheckLevel::Pass
                };
                DoctorCheck {
                    id: "channels_config".into(),
                    status,
                    summary: summaries.join("; "),
                    details,
                }
            } else if file_present {
                let status = if effective_mode_warn {
                    CheckLevel::Warn
                } else {
                    CheckLevel::Pass
                };
                DoctorCheck {
                    id: "channels_config".into(),
                    status,
                    summary: loaded
                        .disabled_file_summary
                        .unwrap_or("channels.json valid; external channels disabled/unconfigured")
                        .to_owned(),
                    details,
                }
            } else {
                DoctorCheck {
                    id: "channels_config".into(),
                    status: CheckLevel::Warn,
                    summary: loaded
                        .absent_env_summary
                        .unwrap_or(
                            "channels.json absent (only local-webhook available if configured)",
                        )
                        .to_owned(),
                    details,
                }
            }
        }
    }
}

fn check_state_db(agent_dir: &Path, known_secrets: &[String]) -> DoctorCheck {
    let daemon_dir = agent_dir.join("daemon");
    match DaemonStore::inspect_readonly(&daemon_dir) {
        Err(err) => {
            let safe_err = redact_sensitive_text(&err.to_string(), known_secrets);
            let details = match err {
                DaemonError::InsecurePath(_) | DaemonError::FatalStorage(_) => {
                    vec![format!("path: {}", daemon_dir.join("state.db").display())]
                }
                _ => Vec::new(),
            };
            DoctorCheck {
                id: "state_db".into(),
                status: CheckLevel::Fail,
                summary: format!("state.db inspection failed: {safe_err}"),
                details,
            }
        }
        Ok(info) => {
            if !info.exists {
                return DoctorCheck {
                    id: "state_db".into(),
                    status: CheckLevel::Warn,
                    summary: format!(
                        "state.db not created yet at {} (initialized on first daemon start)",
                        info.db_path.display()
                    ),
                    details: Vec::new(),
                };
            }
            if !info.quick_check.eq_ignore_ascii_case("ok") {
                return DoctorCheck {
                    id: "state_db".into(),
                    status: CheckLevel::Fail,
                    summary: format!("SQLite PRAGMA quick_check failed: {}", info.quick_check),
                    details: vec![format!("path: {}", info.db_path.display())],
                };
            }
            if info.schema_version > SCHEMA_VERSION {
                return DoctorCheck {
                    id: "state_db".into(),
                    status: CheckLevel::Fail,
                    summary: format!(
                        "unsupported state.db schema v{} (supported <= v{SCHEMA_VERSION})",
                        info.schema_version
                    ),
                    details: vec![format!("path: {}", info.db_path.display())],
                };
            }

            let mut details = vec![format!("path: {}", info.db_path.display())];
            if info.paired_channels.is_empty() {
                details.push(
                    "paired owners: 0 (run `pi daemon pair <channel>` to bind an owner)".to_owned(),
                );
            } else {
                details.push(format!(
                    "paired channels ({}): {}",
                    info.paired_owners,
                    info.paired_channels.join(", ")
                ));
            }

            if info.schema_version < SCHEMA_VERSION {
                DoctorCheck {
                    id: "state_db".into(),
                    status: CheckLevel::Warn,
                    summary: format!(
                        "SQLite quick_check ok, schema v{} < v{SCHEMA_VERSION} (will migrate on next start), {} paired owner(s)",
                        info.schema_version, info.paired_owners
                    ),
                    details,
                }
            } else {
                DoctorCheck {
                    id: "state_db".into(),
                    status: CheckLevel::Pass,
                    summary: format!(
                        "SQLite quick_check ok (schema v{}, {} paired owner(s))",
                        info.schema_version, info.paired_owners
                    ),
                    details,
                }
            }
        }
    }
}

fn check_models(config: &pi_coding::Config, known_secrets: &[String]) -> DoctorCheck {
    let models_path = config.agent_dir.join("models.json");
    match fs::symlink_metadata(&models_path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return DoctorCheck {
                    id: "models".into(),
                    status: CheckLevel::Fail,
                    summary: format!(
                        "models.json ({}) must not be a symbolic link",
                        models_path.display()
                    ),
                    details: Vec::new(),
                };
            }
            if !meta.is_file() {
                return DoctorCheck {
                    id: "models".into(),
                    status: CheckLevel::Fail,
                    summary: format!(
                        "models.json ({}) is not a regular file",
                        models_path.display()
                    ),
                    details: Vec::new(),
                };
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {}
        Err(err) => {
            return DoctorCheck {
                id: "models".into(),
                status: CheckLevel::Fail,
                summary: format!(
                    "failed inspecting models.json ({}): {err}",
                    models_path.display()
                ),
                details: Vec::new(),
            };
        }
    }

    let snapshot = load_offline_model_catalog(config);
    let diagnostics: Vec<String> = snapshot
        .diagnostics
        .iter()
        .map(|d| redact_sensitive_text(d, known_secrets))
        .collect();
    let default_model = snapshot
        .default_provider
        .as_ref()
        .zip(snapshot.default_model.as_ref())
        .map(|(p, m)| format!("{p}/{m}"));

    let mut details = Vec::new();
    if !snapshot.scoped_models.is_empty() {
        details.push(format!("scoped models: {}", snapshot.scoped_models.len()));
    }
    details.extend(diagnostics.iter().cloned());

    if snapshot.entries.is_empty() {
        let has_models_file_error = models_path.is_file()
            && diagnostics.iter().any(|d| {
                let lower = d.to_ascii_lowercase();
                lower.contains("models.json")
                    || lower.contains("failed to read")
                    || lower.contains("json")
            });
        return DoctorCheck {
            id: "models".into(),
            status: if has_models_file_error {
                CheckLevel::Fail
            } else {
                CheckLevel::Warn
            },
            summary: if has_models_file_error {
                "models.json failed offline validation (0 models available)".to_owned()
            } else {
                "no offline models available with configured credentials".to_owned()
            },
            details,
        };
    }

    if !diagnostics.is_empty() {
        return DoctorCheck {
            id: "models".into(),
            status: CheckLevel::Warn,
            summary: format!(
                "{} offline model(s) loaded with diagnostics{}",
                snapshot.entries.len(),
                default_model
                    .as_deref()
                    .map(|m| format!("; default `{m}`"))
                    .unwrap_or_default()
            ),
            details,
        };
    }

    match default_model {
        Some(default) => DoctorCheck {
            id: "models".into(),
            status: CheckLevel::Pass,
            summary: format!(
                "{} offline model(s) available; default `{default}`",
                snapshot.entries.len()
            ),
            details,
        },
        None => DoctorCheck {
            id: "models".into(),
            status: CheckLevel::Warn,
            summary: format!(
                "{} offline model(s) available, but no default model resolved",
                snapshot.entries.len()
            ),
            details,
        },
    }
}

async fn check_os_service(agent_dir: &Path, known_secrets: &[String]) -> DoctorCheck {
    let report = inspect_service_status(agent_dir).await;
    let mut status = CheckLevel::Pass;
    let mut details = vec![
        format!("platform: {}", report.platform),
        format!(
            "service: {} ({})",
            report.service_name,
            report.unit_path.display()
        ),
    ];

    if let Some(ref err) = report.service_error {
        escalate(&mut status, CheckLevel::Fail);
        let safe_err = redact_sensitive_text(err, known_secrets);
        details.push(format!("service-error.txt: {safe_err}"));
    }

    if report.installed {
        details.push(format!("loaded: {}", report.loaded));
        if !report.loaded {
            escalate(&mut status, CheckLevel::Warn);
        }
        match &report.installed_binary {
            Some(bin) => {
                if !report.binary_exists {
                    escalate(&mut status, CheckLevel::Fail);
                    details.push(format!(
                        "installed binary missing on disk: {} (run `pi daemon service install`)",
                        bin.display()
                    ));
                } else if !report.binary_matches_current {
                    escalate(&mut status, CheckLevel::Warn);
                    details.push(format!(
                        "installed binary {} differs from current binary {}",
                        bin.display(),
                        report.current_binary.display()
                    ));
                } else {
                    details.push(format!("binary matches current: {}", bin.display()));
                }
            }
            None => {
                escalate(&mut status, CheckLevel::Warn);
                details.push("could not parse installed binary path from service unit".to_owned());
            }
        }
        if let Some(ref linger) = report.linger {
            details.push(format!(
                "Linux Linger ({}): {}",
                linger.user, linger.enabled
            ));
            if !linger.enabled {
                escalate(&mut status, CheckLevel::Warn);
                if let Some(ref hint) = linger.remediation {
                    details.push(hint.clone());
                }
            }
        }
    } else {
        details.push(
            "OS user service not installed (optional; install with `pi daemon service install`)"
                .to_owned(),
        );
    }

    let summary = if let Some(ref err) = report.service_error {
        let safe_err = redact_sensitive_text(err, known_secrets);
        format!("OS service recorded fatal error: {safe_err}")
    } else if !report.installed {
        format!(
            "OS user service not installed ({}, manual/direct mode)",
            report.platform
        )
    } else if status == CheckLevel::Fail {
        format!("OS service `{}` has fatal issues", report.service_name)
    } else if status == CheckLevel::Warn {
        format!(
            "OS service `{}` installed with warnings (loaded: {})",
            report.service_name, report.loaded
        )
    } else {
        format!(
            "OS service `{}` installed and healthy (loaded: {})",
            report.service_name, report.loaded
        )
    };

    DoctorCheck {
        id: "os_service".into(),
        status,
        summary,
        details,
    }
}

async fn check_runtime_process(agent_dir: &Path, known_secrets: &[String]) -> DoctorCheck {
    let client = DaemonIpcClient::for_agent_dir(agent_dir);
    let sock_path = client.socket_path().to_path_buf();

    if let Ok(meta) = fs::symlink_metadata(&sock_path)
        && meta.file_type().is_symlink()
    {
        return DoctorCheck {
            id: "runtime_process".into(),
            status: CheckLevel::Fail,
            summary: format!(
                "daemon.sock ({}) must not be a symbolic link",
                sock_path.display()
            ),
            details: vec![format!("socket: {}", sock_path.display())],
        };
    }

    match client.status().await {
        Ok(status) => {
            let mut check_status = CheckLevel::Pass;
            let mut details = vec![
                format!("socket: {}", status.socket_path.display()),
                format!("channelGeneration: {}", status.channel_generation),
                format!(
                    "inbox: {} pending, {} claimed, {} completed",
                    status.inbox.pending, status.inbox.claimed, status.inbox.completed
                ),
                format!(
                    "outbox: {} pending, {} quiet-held, {} delivered, {} local-retained, {} dead-letter",
                    status.outbox.pending,
                    status.outbox.held_for_quiet_hours,
                    status.outbox.delivered,
                    status.outbox.local_retained,
                    status.outbox.dead_letter
                ),
                format!(
                    "activeInMemorySessions: {}",
                    status.active_in_memory_sessions
                ),
            ];
            if let Some(mode) = status.permission_mode {
                details.push(format!("permissionMode: {mode}"));
            }
            if status.outbox.dead_letter > 0 {
                escalate(&mut check_status, CheckLevel::Warn);
            }
            for diag in &status.channel_diagnostics {
                escalate(&mut check_status, CheckLevel::Warn);
                let msg = redact_sensitive_text(&diag.message, known_secrets);
                details.push(format!("channel diagnostic [{}]: {msg}", diag.channel_id));
            }
            let summary = format!(
                "daemon running (pid {}, uptime {}s, channels: [{}], pending approvals: {}, dead letters: {})",
                status.pid,
                status.uptime_ms / 1_000,
                status.active_channels.join(", "),
                status.pending_approvals,
                status.outbox.dead_letter
            );
            DoctorCheck {
                id: "runtime_process".into(),
                status: check_status,
                summary,
                details,
            }
        }
        Err(DaemonError::Io(io_err))
            if matches!(
                io_err.kind(),
                ErrorKind::NotFound | ErrorKind::ConnectionRefused
            ) =>
        {
            let (check_status, stale_note) = match fs::symlink_metadata(&sock_path) {
                Ok(meta) if meta.file_type().is_symlink() => (
                    CheckLevel::Fail,
                    " (daemon.sock is a symbolic link — symlinks are not allowed)",
                ),
                Ok(_) => (CheckLevel::Warn, " (stale daemon.sock present)"),
                Err(_) => (CheckLevel::Warn, ""),
            };
            DoctorCheck {
                id: "runtime_process".into(),
                status: check_status,
                summary: format!("daemon is not running{stale_note}; start with `pi daemon start`"),
                details: vec![format!("socket: {}", sock_path.display())],
            }
        }
        Err(err) => {
            let safe_err = redact_sensitive_text(&err.to_string(), known_secrets);
            DoctorCheck {
                id: "runtime_process".into(),
                status: CheckLevel::Fail,
                summary: format!("failed querying daemon runtime over IPC: {safe_err}"),
                details: vec![format!("socket: {}", sock_path.display())],
            }
        }
    }
}

async fn check_channel_adapters_online(
    config: &pi_coding::Config,
    known_secrets: &[String],
) -> Vec<DoctorCheck> {
    let agent_dir = &config.agent_dir;
    let loaded = match load_channels_config(agent_dir) {
        Ok(cfg) => cfg,
        Err(err) => {
            let safe_err = redact_sensitive_text(&err, known_secrets);
            return BUILT_IN_CHANNEL_ADAPTERS
                .iter()
                .map(|adapter| DoctorCheck {
                    id: adapter.online_check_id.into(),
                    status: CheckLevel::Fail,
                    summary: format!(
                        "cannot run online {} probe: {safe_err}",
                        adapter.display_name
                    ),
                    details: Vec::new(),
                })
                .collect();
        }
    };

    let mut out = Vec::with_capacity(BUILT_IN_CHANNEL_ADAPTERS.len());
    for adapter in BUILT_IN_CHANNEL_ADAPTERS {
        let Some(entry) = loaded
            .channels
            .iter()
            .find(|item| item.adapter.channel_id == adapter.channel_id)
        else {
            out.push(DoctorCheck {
                id: adapter.online_check_id.into(),
                status: CheckLevel::Warn,
                summary: format!(
                    "{} channel not configured or disabled; skipped online probe",
                    adapter.display_name
                ),
                details: Vec::new(),
            });
            continue;
        };

        let mut all_secrets = known_secrets.to_vec();
        for sec in entry.prepared.plugin.secret_values_to_redact() {
            if !all_secrets.iter().any(|existing| existing == &sec) {
                all_secrets.push(sec);
            }
        }

        let (abort_handle, cancel_signal) = AbortHandle::new();
        let probe_res = tokio::time::timeout(
            ONLINE_PROBE_TIMEOUT,
            entry.prepared.plugin.doctor_probe(cancel_signal),
        )
        .await;

        let maybe_report = match probe_res {
            Ok(report) => report,
            Err(_) => {
                abort_handle.abort();
                out.push(DoctorCheck {
                    id: adapter.online_check_id.into(),
                    status: CheckLevel::Fail,
                    summary: format!(
                        "{} online probe timed out after {}s",
                        adapter.display_name,
                        ONLINE_PROBE_TIMEOUT.as_secs()
                    ),
                    details: Vec::new(),
                });
                continue;
            }
        };

        let Some(report) = maybe_report else {
            out.push(DoctorCheck {
                id: adapter.online_check_id.into(),
                status: CheckLevel::Warn,
                summary: format!(
                    "{} online probe not supported; skipped",
                    adapter.display_name
                ),
                details: Vec::new(),
            });
            continue;
        };

        let details: Vec<String> = report
            .steps
            .iter()
            .map(|step| {
                let clean_detail = redact_sensitive_text(&step.detail, &all_secrets);
                let outcome = if step.ok { "ok" } else { "FAILED" };
                format!(
                    "{}: {outcome} ({}ms) — {clean_detail}",
                    step.name, step.latency_ms
                )
            })
            .collect();
        let (status, raw_summary) = if report.ok {
            (CheckLevel::Pass, &report.summary_pass)
        } else {
            (CheckLevel::Fail, &report.summary_fail)
        };
        let summary = redact_sensitive_text(raw_summary, &all_secrets);
        out.push(DoctorCheck {
            id: adapter.online_check_id.into(),
            status,
            summary,
            details,
        });
    }

    let settings = pi_settings::SettingsManager::new(agent_dir);
    let project_trusted =
        super::evaluate_noninteractive_project_trust(agent_dir, &config.cwd, None, &settings)
            .map(|(_, trusted)| trusted)
            .unwrap_or(false);
    let mut loader_opts = pi_plugin_manager::NativePluginLoaderOptions::new(&config.cwd, agent_dir);
    loader_opts.project_trusted = project_trusted;
    loader_opts
        .explicit_paths
        .clone_from(&config.native_plugins);
    let native_discovery =
        pi_plugin_manager::NativePluginLoader::new(loader_opts).discover_with_diagnostics();
    let prep = pi_plugin::PrepareContext::new(pi_core::Environment::default());
    for native_factory in native_discovery.plugins.channel_factories() {
        let Ok(Some(plugin)) = native_factory.create(&prep) else {
            continue;
        };
        let check_id = format!("{}_online", plugin.channel_id());
        let mut all_secrets = known_secrets.to_vec();
        for sec in plugin.secret_values_to_redact() {
            if !all_secrets.iter().any(|existing| existing == &sec) {
                all_secrets.push(sec);
            }
        }
        let (abort_handle, cancel_signal) = AbortHandle::new();
        let probe_res =
            tokio::time::timeout(ONLINE_PROBE_TIMEOUT, plugin.doctor_probe(cancel_signal)).await;
        let maybe_report = match probe_res {
            Ok(report) => report,
            Err(_) => {
                abort_handle.abort();
                out.push(DoctorCheck {
                    id: check_id.into(),
                    status: CheckLevel::Fail,
                    summary: format!(
                        "{} online probe timed out after {}s",
                        plugin.channel_id(),
                        ONLINE_PROBE_TIMEOUT.as_secs()
                    ),
                    details: Vec::new(),
                });
                continue;
            }
        };
        let Some(report) = maybe_report else {
            continue;
        };
        let details: Vec<String> = report
            .steps
            .iter()
            .map(|step| {
                let clean_detail = redact_sensitive_text(&step.detail, &all_secrets);
                let outcome = if step.ok { "ok" } else { "FAILED" };
                format!(
                    "{}: {outcome} ({}ms) — {clean_detail}",
                    step.name, step.latency_ms
                )
            })
            .collect();
        let (status, raw_summary) = if report.ok {
            (CheckLevel::Pass, &report.summary_pass)
        } else {
            (CheckLevel::Fail, &report.summary_fail)
        };
        let summary = redact_sensitive_text(raw_summary, &all_secrets);
        out.push(DoctorCheck {
            id: report.check_id,
            status,
            summary,
            details,
        });
    }
    out
}

pub(crate) fn render_doctor_report_text(report: &DoctorReport) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "pi daemon doctor — overall: {}\n",
        report.overall.label()
    ));
    for check in &report.checks {
        out.push_str(&format!(
            "[{}] {}: {}\n",
            check.status.label(),
            check.id,
            check.summary
        ));
        for detail in &check.details {
            out.push_str(&format!("      - {detail}\n"));
        }
    }
    out
}

#[cfg(test)]
#[path = "doctor_tests.rs"]
mod tests;
