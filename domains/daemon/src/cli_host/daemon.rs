use std::fs;
use std::io::{Read, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};

use crate::{
    DaemonError, DaemonIpcClient, DaemonLogWriter, DaemonReloadController, DreamingConfig,
    LocalWebhookChannelPlugin, LocalWebhookOptions, OwnerPermissionMode, PermissionConfig,
    PermissionRuleSet, RemoteGatewayConfig, RemoteTlsConfig, SignalConfig, StagedDaemonReload,
    load_signals_config,
};
use pi_channel_sdk::{
    ChannelAdapterDescriptor, ChannelConfigLoadOutcome, ChannelPlugin, ChannelPluginFactory,
    PreparedChannelAdapter, ThreadKey,
};
use pi_plugin::{PrepareContext, PrepareError};
use pi_plugin_manager::loader::{NativePluginLoader, NativePluginLoaderOptions};
use pi_plugin_memory::{DreamingConfigOverrides, WikiMemoryConfig, load_wiki_memory_config};
use pi_settings::{SettingsContext, SettingsManager};
use serde_json::json;

use super::{DaemonCliEnv, DaemonHostCommand};

pub(super) const BUILT_IN_CHANNEL_ADAPTERS: &[ChannelAdapterDescriptor] =
    &[pi_plugin_feishu::feishu_channel_adapter()];

pub(super) const CHANNELS_CONFIG_FILE_NAME: &str = "channels.json";
pub(super) const MAX_CHANNELS_CONFIG_BYTES: u64 = 1024 * 1024;

#[derive(Debug, Clone, Default)]
pub(super) struct RemoteStartOptions {
    pub(super) addr: Option<SocketAddr>,
    pub(super) tls_cert: Option<PathBuf>,
    pub(super) tls_key: Option<PathBuf>,
    pub(super) tls_auto: bool,
    pub(super) no_bonjour: bool,
    pub(super) routes: Vec<String>,
    pub(super) allow_roots: Vec<PathBuf>,
}

impl RemoteStartOptions {
    pub(super) fn validate(&self) -> Result<(), String> {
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

    pub(super) fn to_gateway_config(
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
            super::supervisor::run_start(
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
            super::supervisor::run_foreground(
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
        DaemonHostCommand::Status { json } => super::pairing::run_status(cli, *json).await,
        DaemonHostCommand::Stop { json } => super::pairing::run_stop(cli, *json).await,
        DaemonHostCommand::Reload { json } => super::pairing::run_reload(cli, *json).await,
        DaemonHostCommand::Pair {
            channel_id,
            device,
            role,
            allow_admin_pair,
            list,
            json,
        } => {
            super::pairing::run_pair(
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
        } => super::pairing::run_devices(cli, command.as_ref(), *include_revoked, *json).await,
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
            super::pairing::run_handoff(cli, session, raw_thread, *json).await
        }
        DaemonHostCommand::Worktree { command, json } => {
            super::pairing::run_worktree(cli, command.as_ref(), *json).await
        }
        DaemonHostCommand::Dream {
            subcommand,
            force,
            focus,
            dry_run,
            json,
        } => {
            super::pairing::run_dream_command(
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
            super::doctor::run_doctor(cli, *online, *json).await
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

pub(super) fn open_private_channels_file(path: &Path) -> Result<fs::File, String> {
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

pub(super) struct LoadedChannelEntry {
    pub(super) adapter: &'static ChannelAdapterDescriptor,
    pub(super) prepared: PreparedChannelAdapter,
}

#[derive(Default)]
pub(super) struct LoadedChannelsConfig {
    pub(super) channels: Vec<LoadedChannelEntry>,
    pub(super) disabled_file_summary: Option<&'static str>,
    pub(super) absent_env_summary: Option<&'static str>,
    pub(super) daemon_permission_mode: Option<OwnerPermissionMode>,
    pub(super) dreaming: DreamingConfig,
    pub(super) dreaming_fallback: Option<DreamingConfigOverrides>,
}

pub(super) fn load_channels_config(agent_dir: &Path) -> Result<LoadedChannelsConfig, String> {
    load_channels_config_with_env(agent_dir, |key| std::env::var(key).ok())
}

pub(super) fn load_channels_config_with_env<F>(
    agent_dir: &Path,
    get_env: F,
) -> Result<LoadedChannelsConfig, String>
where
    F: Fn(&str) -> Option<String>,
{
    let path = agent_dir.join(CHANNELS_CONFIG_FILE_NAME);
    let mut daemon_permission_mode = None;
    let mut daemon_dreaming = DreamingConfig::default();
    let mut daemon_dreaming_fallback: Option<DreamingConfigOverrides> = None;
    let mut root_obj_owned: Option<serde_json::Map<String, serde_json::Value>> = None;
    let mut file_present = false;

    match fs::symlink_metadata(&path) {
        Ok(meta) => {
            file_present = true;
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
            root_obj_owned = Some(root_obj.clone());
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            return Err(format!("failed inspecting {}: {err}", path.display()));
        }
    }

    let mut channels = Vec::new();
    let mut disabled_file_summary = None;
    let mut absent_env_summary = None;
    for adapter in BUILT_IN_CHANNEL_ADAPTERS {
        match (adapter.load_config)(agent_dir, root_obj_owned.as_ref(), file_present, &get_env)? {
            ChannelConfigLoadOutcome::Enabled(prepared) => {
                channels.push(LoadedChannelEntry { adapter, prepared });
            }
            ChannelConfigLoadOutcome::Disabled {
                unconfigured_file_summary,
                absent_env_summary: absent_summary,
            } => {
                disabled_file_summary.get_or_insert(unconfigured_file_summary);
                absent_env_summary.get_or_insert(absent_summary);
            }
        }
    }

    Ok(LoadedChannelsConfig {
        channels,
        disabled_file_summary,
        absent_env_summary,
        daemon_permission_mode,
        dreaming: daemon_dreaming,
        dreaming_fallback: daemon_dreaming_fallback,
    })
}

const KNOWN_SECRET_ENV_VARS: &[&str] = &[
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

    let channels_root = read_channels_root_for_inspection(agent_dir);
    for adapter in BUILT_IN_CHANNEL_ADAPTERS {
        for secret in (adapter.extract_raw_secrets)(channels_root.as_ref(), &get_env) {
            push_secret(Some(&secret));
        }
    }

    secrets
}

pub(super) fn read_channels_root_for_inspection(
    agent_dir: &Path,
) -> Option<serde_json::Map<String, serde_json::Value>> {
    let channels_path = agent_dir.join(CHANNELS_CONFIG_FILE_NAME);
    let meta = fs::symlink_metadata(&channels_path).ok()?;
    if meta.file_type().is_symlink() || !meta.is_file() || meta.len() > MAX_CHANNELS_CONFIG_BYTES {
        return None;
    }
    let file = open_private_channels_file(&channels_path).ok()?;
    let mut raw = String::new();
    file.take(MAX_CHANNELS_CONFIG_BYTES + 1)
        .read_to_string(&mut raw)
        .ok()?;
    if raw.len() as u64 > MAX_CHANNELS_CONFIG_BYTES {
        return None;
    }
    serde_json::from_str::<serde_json::Value>(&raw)
        .ok()?
        .as_object()
        .cloned()
}

pub(super) fn write_stderr_line(line: &str) {
    let mut stderr = std::io::stderr().lock();
    let _ = writeln!(stderr, "{line}");
}

#[derive(Clone)]
pub(super) struct StagedChannelReload {
    pub(super) signal_config: SignalConfig,
    pub(super) permission_config: PermissionConfig,
    pub(super) dreaming_config: DreamingConfig,
    pub(super) wiki_config: WikiMemoryConfig,
    pub(super) candidate_channels: Vec<Weak<dyn ChannelPlugin>>,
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
    pub(super) tracked_channels: Arc<Mutex<Vec<Weak<dyn ChannelPlugin>>>>,
    pub(super) staged_reload: Arc<Mutex<Option<StagedChannelReload>>>,
    pub(super) log_writer: Option<Arc<DaemonLogWriter>>,
}

impl ChannelDiscoveryConfig {
    fn prepare_reload_daemon(
        &self,
        _ctx: &PrepareContext,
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

        let mut candidate_channels =
            Vec::with_capacity(loaded_channels.channels.len() + loaded.channel_factories().len());
        let native_prep = PrepareContext::new(pi_core::Environment::default());
        let mut factories: Vec<ChannelPluginFactory> = Vec::with_capacity(
            loaded.channel_factories().len() + loaded_channels.channels.len() + 1,
        );
        for native_factory in loaded.channel_factories() {
            match native_factory.create(&native_prep) {
                Ok(Some(mut plugin)) => {
                    let watch = signal_config.watch_conversations_for_channel(plugin.channel_id());
                    if !watch.is_empty()
                        && let Some(plugin_mut) = Arc::get_mut(&mut plugin)
                    {
                        plugin_mut.merge_watch_conversations(&watch);
                    }
                    if let Some(ref writer) = self.log_writer {
                        for secret in plugin.secret_values_to_redact() {
                            writer.register_secret(secret);
                        }
                    }
                    candidate_channels.push(Arc::downgrade(&plugin));
                    factories.push(ChannelPluginFactory::pinned(plugin));
                }
                Ok(None) => {}
                Err(err) => {
                    let native_factory = native_factory.clone();
                    let signal_cfg = signal_config.clone();
                    let log_writer = self.log_writer.clone();
                    write_stderr_line(&format!("pi: [Native channel prepare deferred] {err}"));
                    factories.push(ChannelPluginFactory::new(move |ctx: &PrepareContext| {
                        let Some(mut plugin) = native_factory
                            .create(ctx)
                            .map_err(|e| PrepareError::initialization(e.to_string()))?
                        else {
                            return Ok(None);
                        };
                        let watch = signal_cfg.watch_conversations_for_channel(plugin.channel_id());
                        if !watch.is_empty()
                            && let Some(plugin_mut) = Arc::get_mut(&mut plugin)
                        {
                            plugin_mut.merge_watch_conversations(&watch);
                        }
                        if let Some(ref writer) = log_writer {
                            for secret in plugin.secret_values_to_redact() {
                                writer.register_secret(secret);
                            }
                        }
                        Ok(Some(plugin))
                    }));
                }
            }
        }

        for mut entry in loaded_channels.channels {
            let watch = signal_config.watch_conversations_for_channel(&entry.prepared.channel_id);
            entry.prepared.plugin.merge_watch_conversations(&watch);
            if let Some(ref writer) = self.log_writer {
                for secret in entry.prepared.plugin.secret_values_to_redact() {
                    writer.register_secret(secret);
                }
            }
            let arc: Arc<dyn ChannelPlugin> = Arc::from(entry.prepared.plugin);
            candidate_channels.push(Arc::downgrade(&arc));
            factories.push(ChannelPluginFactory::pinned(arc));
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
            candidate_channels,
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

        if !staged.candidate_channels.is_empty() {
            let mut guard = self
                .tracked_channels
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.retain(|weak| weak.strong_count() > 0);
            guard.extend(staged.candidate_channels);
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

    pub(super) fn build_initial_factories_daemon(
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
    pub(super) fn active_channel_plugin(&self, channel_id: &str) -> Option<Arc<dyn ChannelPlugin>> {
        let mut guard = self
            .tracked_channels
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.retain(|weak| weak.strong_count() > 0);
        guard
            .iter()
            .rev()
            .filter_map(Weak::upgrade)
            .find(|plugin| plugin.channel_id() == channel_id)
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

#[cfg(test)]
#[path = "daemon_tests.rs"]
mod tests;
