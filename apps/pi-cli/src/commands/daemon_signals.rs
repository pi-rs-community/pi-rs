use std::path::{Path, PathBuf};

use pi_daemon::{
    DaemonIpcClient, OwnerPermissionMode, SIGNALS_CONFIG_FILE_NAME, SignalDispatch,
    SignalIsolation, SignalRuleStatusSnapshot, SignalTestInput, SignalTestResult,
    intersect_permission_mode, load_signals_config, redact_sensitive_text,
};
use pi_settings::{SettingsContext, SettingsManager};
use serde::Serialize;

use super::daemon::{format_ipc_error, load_channels_config, resolve_agent_dir_only};
use crate::cli::{Cli, DaemonSignalsCommand};

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct SignalTestEvaluation {
    #[serde(flatten)]
    pub(super) result: SignalTestResult,
    pub(super) global_permission_mode: OwnerPermissionMode,
    pub(super) effective_permission_mode: OwnerPermissionMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) playbook_path: Option<PathBuf>,
    pub(super) playbook_exists: bool,
}

fn resolve_playbook_path_offline(
    agent_dir: &Path,
    raw_file: &str,
) -> Result<(PathBuf, bool), String> {
    let trimmed = raw_file.trim();
    if trimmed.is_empty()
        || trimmed.starts_with('/')
        || trimmed.starts_with('\\')
        || trimmed.ends_with('/')
        || trimmed.ends_with('\\')
        || trimmed.contains('\\')
        || trimmed.contains('\0')
    {
        return Err(format!(
            "invalid signal playbook path `{raw_file}`: must be relative inside daemon/home/playbooks"
        ));
    }
    let rel_str = trimmed.strip_prefix("playbooks/").unwrap_or(trimmed);
    if rel_str.is_empty() {
        return Err(format!(
            "invalid signal playbook path `{raw_file}`: missing filename"
        ));
    }
    let mut target = agent_dir.join("daemon").join("home").join("playbooks");
    for seg in rel_str.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." {
            return Err(format!(
                "invalid signal playbook path `{raw_file}`: must not contain empty, `.`, or `..` segments"
            ));
        }
        target.push(seg);
    }
    let exists = std::fs::symlink_metadata(&target)
        .map(|meta| !meta.file_type().is_symlink() && meta.is_file())
        .unwrap_or(false);
    Ok((target, exists))
}

fn resolve_global_permission_mode_offline(
    agent_dir: &Path,
    cwd: &Path,
) -> Result<OwnerPermissionMode, String> {
    let channels_mode = load_channels_config(agent_dir)?.daemon_permission_mode;
    let settings = SettingsManager::new(agent_dir).load(&SettingsContext::new(cwd, false));
    let settings_mode = match settings.global().permissions.default_mode.as_deref() {
        Some(raw) => Some(raw.parse::<OwnerPermissionMode>()?),
        None => None,
    };
    Ok(channels_mode.or(settings_mode).unwrap_or_default())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn evaluate_signal_test_offline_with_origin(
    agent_dir: &Path,
    cwd: &Path,
    rule_id: &str,
    title: Option<&str>,
    text: &str,
    sender_is_bot: bool,
    sender_ids: &[String],
    guest_mention_bot: bool,
) -> Result<SignalTestEvaluation, String> {
    let cfg = load_signals_config(agent_dir)
        .map_err(|err| err.to_string())?
        .ok_or_else(|| {
            format!(
                "signals configuration not found at {}",
                agent_dir.join(SIGNALS_CONFIG_FILE_NAME).display()
            )
        })?;
    let sample = SignalTestInput {
        title: title.map(str::to_owned),
        body: text.to_owned(),
        sender_is_bot,
        sender_ids: sender_ids.to_vec(),
        guest_mention_bot,
    };
    let result = cfg
        .test_rule(rule_id, &sample)
        .map_err(|err| err.to_string())?;
    let global_permission_mode = resolve_global_permission_mode_offline(agent_dir, cwd)?;
    let effective_permission_mode =
        intersect_permission_mode(global_permission_mode, result.ceiling.permission_mode);

    let (playbook_path, playbook_exists) = match result
        .playbook
        .as_ref()
        .and_then(|playbook| playbook.file.as_deref())
    {
        Some(file) => {
            let (path, exists) = resolve_playbook_path_offline(agent_dir, file)?;
            (Some(path), exists)
        }
        None => (None, false),
    };

    Ok(SignalTestEvaluation {
        result,
        global_permission_mode,
        effective_permission_mode,
        playbook_path,
        playbook_exists,
    })
}

#[cfg(test)]
pub(super) fn evaluate_signal_test_offline(
    agent_dir: &Path,
    cwd: &Path,
    rule_id: &str,
    title: Option<&str>,
    text: &str,
    sender_is_bot: bool,
    sender_ids: &[String],
) -> Result<SignalTestEvaluation, String> {
    evaluate_signal_test_offline_with_origin(
        agent_dir,
        cwd,
        rule_id,
        title,
        text,
        sender_is_bot,
        sender_ids,
        false,
    )
}

fn format_rule_status_line(rule: &SignalRuleStatusSnapshot) -> String {
    let state = if !rule.enabled {
        "disabled"
    } else if rule.paused {
        "paused"
    } else {
        "active"
    };
    let dispatch = match rule.dispatch {
        SignalDispatch::Forward => "forward",
        SignalDispatch::Wake => "wake",
    };
    let label = rule
        .source
        .label
        .as_deref()
        .map(|lbl| format!(" ({})", redact_sensitive_text(lbl, &[])))
        .unwrap_or_default();
    let cooldown = if rule.cooldown_remaining_ms > 0 {
        format!(
            "{}s remaining",
            rule.cooldown_remaining_ms.saturating_add(999) / 1000
        )
    } else if rule.limits.cooldown_seconds > 0 {
        format!("{}s (ready)", rule.limits.cooldown_seconds)
    } else {
        "0s".to_owned()
    };
    let workspace = rule
        .ceiling
        .workspace
        .as_deref()
        .map(|ws| format!(":{ws}"))
        .unwrap_or_default();
    let isolation = match rule.ceiling.isolation {
        SignalIsolation::Standard => String::new(),
        SignalIsolation::Guest => " [guest]".to_owned(),
    };
    let allow_ro = if rule.ceiling.allow_read_only.is_empty() {
        String::new()
    } else {
        format!("  allow: {}", rule.ceiling.allow_read_only.len())
    };
    let model_info = rule
        .ceiling
        .model
        .as_deref()
        .map(|m| format!("  model: {}", redact_sensitive_text(m, &[])))
        .unwrap_or_default();
    let escalate_info = rule
        .ceiling
        .escalate_to_rule
        .as_deref()
        .map(|target| format!("  escalate: {}", redact_sensitive_text(target, &[])))
        .unwrap_or_default();
    format!(
        "{:<20} {:<8} {:<8} {}:{} {label}{isolation}\n  ceiling: {} / {:?}{workspace}{allow_ro}{model_info}{escalate_info}  target: {:?}  wakes: {}/{}  cooldown: {cooldown}",
        redact_sensitive_text(&rule.rule_id, &[]),
        state,
        dispatch,
        redact_sensitive_text(&rule.source.channel, &[]),
        redact_sensitive_text(&rule.source.conversation_id, &[]),
        rule.ceiling.permission_mode.as_str(),
        rule.ceiling.workspace_access,
        rule.ceiling.output_target,
        rule.wakes_today,
        rule.limits.max_wakes_per_day,
    )
}

pub(crate) async fn run_daemon_signals(
    cli: &Cli,
    command: &DaemonSignalsCommand,
) -> Result<i32, String> {
    let agent_dir = resolve_agent_dir_only(cli)?;
    match command {
        DaemonSignalsCommand::List { json } => {
            let client = DaemonIpcClient::for_agent_dir(&agent_dir);
            let signals = client
                .list_signals()
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            if *json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&signals).map_err(|e| e.to_string())?
                );
            } else if signals.is_empty() {
                println!(
                    "No signal rules loaded (`{}` absent or empty).",
                    agent_dir.join(SIGNALS_CONFIG_FILE_NAME).display()
                );
            } else {
                println!("Loaded signal rules ({}):", signals.len());
                for rule in &signals {
                    println!("{}", format_rule_status_line(rule));
                }
            }
            Ok(0)
        }
        DaemonSignalsCommand::Test {
            rule_id,
            text,
            title,
            sender_bot,
            sender_ids,
            guest_mention_bot,
            json,
        } => {
            let cwd = cli
                .cwd
                .clone()
                .or_else(|| std::env::current_dir().ok())
                .unwrap_or_else(|| PathBuf::from("."));
            let eval = evaluate_signal_test_offline_with_origin(
                &agent_dir,
                &cwd,
                rule_id,
                title.as_deref(),
                text,
                *sender_bot,
                sender_ids,
                *guest_mention_bot,
            )?;
            if *json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&eval).map_err(|e| e.to_string())?
                );
            } else {
                println!("Rule:                 {}", eval.result.rule_id);
                println!("Enabled:              {}", eval.result.enabled);
                println!("Matched:              {}", eval.result.matched);
                if let Some(ref reason) = eval.result.reject_reason {
                    println!("Reject reason:        {reason}");
                }
                if let Some(ref key) = eval.result.coalesce_key {
                    println!("Coalesce key:         {key}");
                }
                println!("Dispatch:             {:?}", eval.result.dispatch);
                let isolation_str = match eval.result.ceiling.isolation {
                    SignalIsolation::Standard => "standard",
                    SignalIsolation::Guest => "guest",
                };
                println!("Isolation:            {isolation_str}");
                println!(
                    "Effective ceiling:    {} (global={}, rule={}, workspace={:?})",
                    eval.effective_permission_mode.as_str(),
                    eval.global_permission_mode.as_str(),
                    eval.result.ceiling.permission_mode.as_str(),
                    eval.result.ceiling.workspace_access,
                );
                if let Some(ref model) = eval.result.ceiling.model {
                    println!("Model:                {model}");
                }
                if let Some(ref target_rule) = eval.result.ceiling.escalate_to_rule {
                    println!("Escalate to rule:     {target_rule}");
                }
                if !eval.result.ceiling.allow_read_only.is_empty() {
                    println!(
                        "Allow read-only:      {}",
                        eval.result.ceiling.allow_read_only.join(", ")
                    );
                }
                if let Some(ref path) = eval.playbook_path {
                    println!(
                        "Playbook path:        {} ({})",
                        path.display(),
                        if eval.playbook_exists {
                            "exists"
                        } else {
                            "missing"
                        }
                    );
                }
            }
            Ok(0)
        }
        DaemonSignalsCommand::Pause { rule_id, json } => {
            let client = DaemonIpcClient::for_agent_dir(&agent_dir);
            let updated = client
                .set_signal_paused(rule_id, true)
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            if *json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&updated).map_err(|e| e.to_string())?
                );
            } else {
                println!(
                    "Signal rule `{}` paused (persisted in SQLite; `{}` unchanged).",
                    updated.rule_id, SIGNALS_CONFIG_FILE_NAME
                );
            }
            Ok(0)
        }
        DaemonSignalsCommand::Resume { rule_id, json } => {
            let client = DaemonIpcClient::for_agent_dir(&agent_dir);
            let updated = client
                .set_signal_paused(rule_id, false)
                .await
                .map_err(|err| format_ipc_error(&agent_dir, err))?;
            if *json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&updated).map_err(|e| e.to_string())?
                );
            } else {
                println!("Signal rule `{}` resumed.", updated.rule_id);
            }
            Ok(0)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::atomic::AtomicU64;
    use std::sync::{Arc, Mutex, RwLock};
    use std::time::Duration;

    use pi_daemon::{
        DaemonEngine, DaemonEngineOptions, DaemonIpcClient, DaemonSessionHost, DaemonStore,
        DreamingConfig, DurableInbox, DurableOutbox, PairingService, PermissionConfig,
        PrivateDaemonDir, SignalRouter,
    };
    use pi_plugin::PrepareContext;
    use pi_plugin::channel::ChannelPluginDriver;
    use serde_json::json;

    use crate::cli::{Cli, CliCommand, DaemonCommand, DaemonSignalsCommand, split_extension_flags};
    use crate::commands::daemon::ChannelDiscoveryConfig;

    fn write_0600(path: &std::path::Path, contents: &str) {
        fs::write(path, contents).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
        }
    }

    #[tokio::test]
    async fn channel_discovery_derives_feishu_watch_groups_from_signals_json_and_rolls_back_invalid_reload()
     {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let agent_dir = root.join("agent");
        let cwd = root.join("cwd");
        fs::create_dir_all(&agent_dir).unwrap();
        fs::create_dir_all(&cwd).unwrap();

        write_0600(
            &agent_dir.join("channels.json"),
            &serde_json::to_string_pretty(&json!({
                "feishu": {
                    "enabled": true,
                    "domain": "http://127.0.0.1:9",
                    "appId": "cli_sync_app",
                    "appSecret": "sec_sync_app",
                    "watchGroups": ["oc_explicit_only"]
                }
            }))
            .unwrap(),
        );
        write_0600(
            &agent_dir.join("signals.json"),
            &serde_json::to_string_pretty(&json!({
                "schema": 1,
                "rules": [
                    {
                        "id": "feishu-argos",
                        "enabled": true,
                        "source": { "channel": "feishu", "conversationId": "oc_group_alpha" },
                        "match": { "keywordsAny": ["P0"] },
                        "dispatch": "forward"
                    },
                    {
                        "id": "feishu-disabled",
                        "enabled": false,
                        "source": { "channel": "feishu", "conversationId": "oc_group_disabled" },
                        "match": { "keywordsAny": ["P0"] },
                        "dispatch": "forward"
                    },
                    {
                        "id": "feishu-dup-explicit",
                        "enabled": true,
                        "source": { "channel": "feishu", "conversationId": "oc_explicit_only" },
                        "match": { "keywordsAny": ["P1"] },
                        "dispatch": "forward"
                    },
                    {
                        "id": "webhook-rule",
                        "enabled": true,
                        "source": { "channel": "local-webhook", "conversationId": "ci" },
                        "match": { "keywordsAny": ["FAIL"] },
                        "dispatch": "forward"
                    }
                ]
            }))
            .unwrap(),
        );

        let discovery = ChannelDiscoveryConfig {
            cwd: cwd.clone(),
            agent_dir: agent_dir.clone(),
            project_trusted: false,
            explicit_native_plugins: Vec::new(),
            webhook_addr: None,
            webhook_secret: None,
            permission_mode_override: None,
            shared_permission_config: Arc::new(RwLock::new(PermissionConfig::default())),
            permission_config_reload_epoch: Arc::new(AtomicU64::new(0)),
            shared_dreaming_config: Arc::new(RwLock::new(DreamingConfig::default())),
            shared_wiki_config: Arc::new(RwLock::new(
                pi_plugin_memory::WikiMemoryConfig::default_for_agent_dir(&agent_dir).unwrap(),
            )),
            tracked_webhooks: Arc::new(Mutex::new(Vec::new())),
            tracked_feishu: Arc::new(Mutex::new(Vec::new())),
            staged_reload: Arc::new(Mutex::new(None)),
            log_writer: None,
        };

        let ctx = PrepareContext::default();
        let (initial_factories, initial_signals) = discovery
            .build_initial_factories(&ctx)
            .expect("initial build");
        let driver = Arc::new(ChannelPluginDriver::prepare(&ctx, initial_factories).unwrap());
        let initial_feishu = discovery.active_feishu_plugin().expect("feishu active");
        assert_eq!(
            initial_feishu.options().watch_groups,
            vec!["oc_explicit_only".to_owned(), "oc_group_alpha".to_owned()]
        );

        let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
        let store = DaemonStore::open(&daemon_dir).unwrap();
        let pairing = PairingService::new(store.clone());
        let inbox = DurableInbox::new(store.clone(), pairing.clone());
        let outbox = DurableOutbox::new(store.clone(), pairing);
        let router = Arc::new(SignalRouter::new(initial_signals, inbox, outbox));

        struct NoopHost;
        #[async_trait::async_trait]
        impl DaemonSessionHost for NoopHost {
            async fn execute_claim(
                &self,
                _claim: pi_daemon::InboxClaim,
            ) -> Result<pi_daemon::HostClaimOutcome, pi_daemon::DaemonError> {
                unreachable!()
            }
            async fn evict_idle_sessions(&self) -> usize {
                0
            }
            fn active_in_memory_session_count(&self) -> usize {
                0
            }
            fn thread_for_session(
                &self,
                _session_id: &str,
            ) -> Option<pi_plugin::channel::ThreadKey> {
                None
            }
            async fn list_sessions(
                &self,
                _now_ms: i64,
            ) -> Result<Vec<pi_daemon::DaemonSessionSummary>, pi_daemon::DaemonError> {
                Ok(Vec::new())
            }
            async fn session_snapshot(
                &self,
                target: &str,
                _now_ms: i64,
            ) -> Result<pi_daemon::DaemonSessionSnapshot, pi_daemon::DaemonError> {
                Err(pi_daemon::DaemonError::InvalidInput(target.to_owned()))
            }
            async fn steer_or_resolve_idle_session(
                &self,
                target: &str,
                _text: &str,
            ) -> Result<(String, pi_plugin::channel::ThreadKey, bool), pi_daemon::DaemonError>
            {
                Err(pi_daemon::DaemonError::InvalidInput(target.to_owned()))
            }
            async fn interrupt_session(
                &self,
                _target: &str,
            ) -> Result<(String, bool), pi_daemon::DaemonError> {
                Ok((String::new(), false))
            }
            async fn release_session_lease(
                &self,
                target: &str,
            ) -> Result<pi_daemon::SessionLeaseRelease, pi_daemon::DaemonError> {
                Err(pi_daemon::DaemonError::InvalidInput(target.to_owned()))
            }
            async fn handoff_session(
                &self,
                thread: &pi_plugin::channel::ThreadKey,
                session_id_or_path: &str,
            ) -> Result<pi_daemon::DaemonHandoffReport, pi_daemon::DaemonError> {
                Ok(pi_daemon::DaemonHandoffReport {
                    session_id: session_id_or_path.to_owned(),
                    thread: thread.clone(),
                    session_jsonl_path: std::path::PathBuf::from("/tmp/unused.jsonl"),
                })
            }
            fn list_worktrees(
                &self,
            ) -> Result<Vec<pi_daemon::DaemonWorktreeInfo>, pi_daemon::DaemonError> {
                Ok(Vec::new())
            }
            fn prune_worktrees(
                &self,
                _max_idle_ms: i64,
            ) -> Result<Vec<pi_daemon::DaemonWorktreeInfo>, pi_daemon::DaemonError> {
                Ok(Vec::new())
            }
            async fn shutdown(&self) -> Result<(), pi_daemon::DaemonError> {
                Ok(())
            }
        }

        let (channel_reload_fn, signal_reload_fn, reload_commit_fn) = discovery.reload_hooks();
        let bound = DaemonEngine::bind_with_dir(
            daemon_dir,
            store,
            driver,
            Arc::new(NoopHost),
            None,
            DaemonEngineOptions {
                channel_drain_timeout: Duration::from_millis(200),
                prepare_context: ctx,
                channel_reload_fn: Some(channel_reload_fn),
                signal_reload_fn: Some(signal_reload_fn),
                reload_commit_fn: Some(reload_commit_fn),
                signal_router: Some(Arc::clone(&router)),
                ..DaemonEngineOptions::default()
            },
        )
        .unwrap();
        let spawned = bound.spawn();
        let client = DaemonIpcClient::for_agent_dir(&agent_dir);

        // 1. Corrupt regex in signals.json -> reload fails atomically, preserving previous SignalConfig & watch_groups.
        write_0600(
            &agent_dir.join("signals.json"),
            &serde_json::to_string_pretty(&json!({
                "schema": 1,
                "rules": [{
                    "id": "bad-regex-rule",
                    "enabled": true,
                    "source": { "channel": "feishu", "conversationId": "oc_group_beta" },
                    "match": { "regex": "([unclosed" },
                    "dispatch": "forward"
                }]
            }))
            .unwrap(),
        );
        let bad_regex_err = client
            .reload()
            .await
            .expect_err("invalid regex must fail reload");
        assert!(bad_regex_err.to_string().contains("invalid regex"));
        assert_eq!(
            router
                .config_snapshot()
                .rules
                .iter()
                .map(|r| r.id.as_str())
                .collect::<Vec<_>>(),
            vec![
                "feishu-argos",
                "feishu-disabled",
                "feishu-dup-explicit",
                "webhook-rule"
            ]
        );
        assert_eq!(
            discovery
                .active_feishu_plugin()
                .unwrap()
                .options()
                .watch_groups,
            vec!["oc_explicit_only".to_owned(), "oc_group_alpha".to_owned()]
        );

        // 2. Permissive 0644 signals.json -> reload fails atomically, preserving previous generation.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            write_0600(
                &agent_dir.join("signals.json"),
                &serde_json::to_string_pretty(&json!({
                    "schema": 1,
                    "rules": [{
                        "id": "new-rule",
                        "enabled": true,
                        "source": { "channel": "feishu", "conversationId": "oc_group_gamma" },
                        "match": { "keywordsAny": ["P0"] },
                        "dispatch": "forward"
                    }]
                }))
                .unwrap(),
            );
            fs::set_permissions(
                agent_dir.join("signals.json"),
                fs::Permissions::from_mode(0o644),
            )
            .unwrap();
            let perm_err = client
                .reload()
                .await
                .expect_err("0644 signals.json must fail reload");
            assert!(perm_err.to_string().contains("chmod 600"));
            assert_eq!(
                router
                    .config_snapshot()
                    .rules
                    .iter()
                    .map(|r| r.id.as_str())
                    .collect::<Vec<_>>(),
                vec![
                    "feishu-argos",
                    "feishu-disabled",
                    "feishu-dup-explicit",
                    "webhook-rule"
                ]
            );
            assert_eq!(
                discovery
                    .active_feishu_plugin()
                    .unwrap()
                    .options()
                    .watch_groups,
                vec!["oc_explicit_only".to_owned(), "oc_group_alpha".to_owned()]
            );

            // Restore 0600 -> reload succeeds and syncs both SignalConfig and FeishuOptions.watch_groups.
            fs::set_permissions(
                agent_dir.join("signals.json"),
                fs::Permissions::from_mode(0o600),
            )
            .unwrap();
            let report = client.reload().await.expect("valid reload succeeds");
            assert_eq!(report.channel_generation, 2);
            assert_eq!(
                router
                    .config_snapshot()
                    .rules
                    .iter()
                    .map(|r| r.id.as_str())
                    .collect::<Vec<_>>(),
                vec!["new-rule"]
            );
            assert_eq!(
                discovery
                    .active_feishu_plugin()
                    .unwrap()
                    .options()
                    .watch_groups,
                vec!["oc_explicit_only".to_owned(), "oc_group_gamma".to_owned()]
            );

            // 3. Valid signals.json update paired with invalid channels.json -> reload fails atomically, preserving both previous SignalConfig and watch_groups.
            write_0600(
                &agent_dir.join("signals.json"),
                &serde_json::to_string_pretty(&json!({
                    "schema": 1,
                    "rules": [{
                        "id": "rollback-channel-fail",
                        "enabled": true,
                        "source": { "channel": "feishu", "conversationId": "oc_group_delta" },
                        "match": { "keywordsAny": ["P0"] },
                        "dispatch": "forward"
                    }]
                }))
                .unwrap(),
            );
            write_0600(
                &agent_dir.join("channels.json"),
                &serde_json::to_string_pretty(&json!({
                    "feishu": {
                        "enabled": true,
                        "domain": "http://127.0.0.1:9",
                        "appId": "",
                        "appSecret": "sec_sync_app"
                    }
                }))
                .unwrap(),
            );
            let channel_err = client
                .reload()
                .await
                .expect_err("invalid channels.json must roll back staged SignalConfig too");
            assert!(
                channel_err.to_string().contains("appId must not be empty"),
                "unexpected channel error: {channel_err}"
            );
            assert_eq!(
                router
                    .config_snapshot()
                    .rules
                    .iter()
                    .map(|r| r.id.as_str())
                    .collect::<Vec<_>>(),
                vec!["new-rule"]
            );
            assert_eq!(
                discovery
                    .active_feishu_plugin()
                    .unwrap()
                    .options()
                    .watch_groups,
                vec!["oc_explicit_only".to_owned(), "oc_group_gamma".to_owned()]
            );
        }

        spawned.stop_and_join().await.unwrap();
    }

    #[test]
    fn cli_signals_test_evaluates_offline_with_zero_network_or_db_writes() {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let agent_dir = root.join("agent");
        let cwd = root.join("cwd");
        fs::create_dir_all(&agent_dir).unwrap();
        fs::create_dir_all(&cwd).unwrap();

        write_0600(
            &agent_dir.join("signals.json"),
            &serde_json::to_string_pretty(&json!({
                "schema": 1,
                "rules": [{
                    "id": "argos-p0",
                    "enabled": true,
                    "source": { "channel": "feishu", "conversationId": "oc_argos" },
                    "match": {
                        "senderKind": "botOnly",
                        "senderIds": ["cli_argos"],
                        "keywordsAny": ["P0"],
                        "excludeRegex": "(?i)RESOLVED"
                    },
                    "coalesce": {
                        "windowSeconds": 15,
                        "keyRegex": "alert_id=([A-Za-z0-9_-]+)"
                    },
                    "dispatch": "wake",
                    "ceiling": {
                        "permissionMode": "plan",
                        "workspaceAccess": "readOnly",
                        "workspace": "core-repo"
                    },
                    "playbook": {
                        "skill": "argos",
                        "file": "playbooks/argos.md"
                    }
                }]
            }))
            .unwrap(),
        );

        let (args, ext) = split_extension_flags(vec![
            "--agent-dir".to_owned(),
            agent_dir.to_string_lossy().into_owned(),
            "daemon".to_owned(),
            "signals".to_owned(),
            "test".to_owned(),
            "argos-p0".to_owned(),
            "--title".to_owned(),
            "Argos P0".to_owned(),
            "--text".to_owned(),
            "alert_id=inc_42 error spike".to_owned(),
            "--sender-bot".to_owned(),
            "--sender-id".to_owned(),
            "cli_argos".to_owned(),
            "--json".to_owned(),
        ]);
        assert!(ext.is_empty());
        let parsed = Cli::try_parse_pi_from(args).expect("parse daemon signals test");
        assert!(matches!(
            parsed.command,
            Some(CliCommand::Daemon {
                command: DaemonCommand::Signals {
                    command: DaemonSignalsCommand::Test { .. }
                }
            })
        ));

        let eval_match = super::evaluate_signal_test_offline(
            &agent_dir,
            &cwd,
            "argos-p0",
            Some("Argos P0"),
            "alert_id=inc_42 error spike",
            true,
            &["cli_argos".to_owned()],
        )
        .expect("offline eval match");
        assert!(eval_match.result.matched);
        assert_eq!(
            eval_match.result.coalesce_key.as_deref(),
            Some("signal:argos-p0:inc_42")
        );
        assert_eq!(
            eval_match.effective_permission_mode,
            pi_daemon::OwnerPermissionMode::Plan
        );
        assert_eq!(
            eval_match.playbook_path,
            Some(agent_dir.join("daemon/home/playbooks/argos.md"))
        );

        let eval_excluded = super::evaluate_signal_test_offline(
            &agent_dir,
            &cwd,
            "argos-p0",
            Some("Argos P0"),
            "alert_id=inc_42 RESOLVED",
            true,
            &["cli_argos".to_owned()],
        )
        .expect("offline eval excluded");
        assert!(!eval_excluded.result.matched);
        assert_eq!(
            eval_excluded.result.reject_reason.as_deref(),
            Some("excluded by excludeRegex")
        );
        assert!(
            !agent_dir.join("daemon").exists(),
            "offline test must never write daemon/ or state.db"
        );

        // Broken channels.json must surface an error instead of silently falling back.
        write_0600(&agent_dir.join("channels.json"), "{invalid json");
        let broken_err = super::evaluate_signal_test_offline(
            &agent_dir,
            &cwd,
            "argos-p0",
            Some("Argos P0"),
            "alert_id=inc_42 error spike",
            true,
            &["cli_argos".to_owned()],
        )
        .expect_err("broken channels.json must propagate parse error");
        assert!(
            broken_err.contains("channels.json"),
            "unexpected error for broken channels.json: {broken_err}"
        );

        // Valid channels.json daemon.permissionMode is respected cleanly.
        write_0600(
            &agent_dir.join("channels.json"),
            &json!({ "daemon": { "permissionMode": "dontAsk" } }).to_string(),
        );
        let eval_dont_ask = super::evaluate_signal_test_offline(
            &agent_dir,
            &cwd,
            "argos-p0",
            Some("Argos P0"),
            "alert_id=inc_42 error spike",
            true,
            &["cli_argos".to_owned()],
        )
        .expect("offline eval with channels.json");
        assert_eq!(
            eval_dont_ask.global_permission_mode,
            pi_daemon::OwnerPermissionMode::DontAsk
        );
        assert_eq!(
            eval_dont_ask.effective_permission_mode,
            pi_daemon::OwnerPermissionMode::Plan
        );
    }

    #[test]
    fn format_rule_status_line_and_test_eval_display_allow_read_only() {
        let sandbox = tempfile::tempdir().expect("tempdir");
        let agent_dir = sandbox.path().join("agent");
        let cwd = sandbox.path().join("repo");
        fs::create_dir_all(&agent_dir).unwrap();
        fs::create_dir_all(&cwd).unwrap();

        let signals_json = json!({
            "schema": 1,
            "rules": [{
                "id": "mention-me",
                "source": {
                    "channel": "feishu",
                    "conversationId": "oc_team",
                    "label": "Team"
                },
                "match": {
                    "senderKind": "humanOnly",
                    "keywordsAny": ["@Alice"]
                },
                "ceiling": {
                    "permissionMode": "plan",
                    "workspaceAccess": "readOnly",
                    "allowReadOnly": [
                        "Bash(lark-cli calendar +agenda *)",
                        "Bash(lark-cli task +get-my-tasks *)"
                    ]
                }
            }]
        });
        write_0600(&agent_dir.join("signals.json"), &signals_json.to_string());

        let eval = super::evaluate_signal_test_offline(
            &agent_dir,
            &cwd,
            "mention-me",
            None,
            "@Alice what meetings are tomorrow?",
            false,
            &[],
        )
        .expect("offline eval with allowReadOnly");
        assert_eq!(
            eval.result.ceiling.allow_read_only,
            vec![
                "Bash(lark-cli calendar +agenda *)".to_owned(),
                "Bash(lark-cli task +get-my-tasks *)".to_owned(),
            ]
        );

        let snap = pi_daemon::SignalRuleStatusSnapshot {
            rule_id: "mention-me".to_owned(),
            enabled: true,
            paused: false,
            source: pi_daemon::SignalSource {
                channel: "feishu".to_owned(),
                conversation_id: "oc_team".to_owned(),
                label: Some("Team".to_owned()),
            },
            dispatch: pi_daemon::SignalDispatch::Wake,
            forward_level: pi_plugin::channel::OutboundLevel::Digest,
            ceiling: eval.result.ceiling.clone(),
            limits: pi_daemon::SignalLimits::default(),
            wakes_today: 0,
            wake_date_local: None,
            last_matched_at_ms: None,
            last_triggered_at_ms: None,
            cooldown_remaining_ms: 0,
        };
        let status_line = super::format_rule_status_line(&snap);
        assert!(
            status_line.contains("allow: 2"),
            "status line should summarize allowReadOnly count: {status_line}"
        );
    }

    #[test]
    fn signals_test_cli_parses_guest_mention_bot_and_formats_guest_model_and_escalation() {
        use clap::Parser as _;

        let parsed = Cli::try_parse_from([
            "pi",
            "daemon",
            "signals",
            "test",
            "yanggu-guest-chat",
            "--text",
            "hi bot",
            "--guest-mention-bot",
        ])
        .expect("parse --guest-mention-bot flag");
        match parsed.command {
            Some(CliCommand::Daemon {
                command:
                    DaemonCommand::Signals {
                        command:
                            DaemonSignalsCommand::Test {
                                rule_id,
                                guest_mention_bot,
                                ..
                            },
                    },
            }) => {
                assert_eq!(rule_id, "yanggu-guest-chat");
                assert!(guest_mention_bot);
            }
            other => panic!("unexpected parsed CLI command: {other:?}"),
        }

        let sandbox = tempfile::tempdir().expect("tempdir");
        let agent_dir = sandbox.path().join("agent");
        let cwd = sandbox.path().join("repo");
        fs::create_dir_all(&agent_dir).unwrap();
        fs::create_dir_all(&cwd).unwrap();

        let signals_json = json!({
            "schema": 1,
            "rules": [
                {
                    "id": "owner-triage",
                    "source": { "channel": "feishu", "conversationId": "oc_team" },
                    "match": { "senderKind": "humanOnly", "keywordsAny": ["@Owner"] },
                    "dispatch": "wake",
                    "ceiling": { "permissionMode": "plan", "outputTarget": "ownerDm" }
                },
                {
                    "id": "yanggu-guest-chat",
                    "source": { "channel": "feishu", "conversationId": "oc_team", "label": "Team" },
                    "match": { "senderKind": "humanOnly", "guestMentionBot": true },
                    "dispatch": "wake",
                    "ceiling": {
                        "isolation": "guest",
                        "permissionMode": "plan",
                        "workspaceAccess": "none",
                        "outputTarget": "sourceThread",
                        "replyPolicy": "alwaysReport",
                        "model": "ferry-anthropic/claude-deepseek-v4-1-flash",
                        "escalateToRule": "owner-triage"
                    }
                }
            ]
        });
        write_0600(&agent_dir.join("signals.json"), &signals_json.to_string());

        let eval_without_flag = super::evaluate_signal_test_offline_with_origin(
            &agent_dir,
            &cwd,
            "yanggu-guest-chat",
            None,
            "hi bot",
            false,
            &[],
            false,
        )
        .expect("offline eval without guest flag");
        assert!(!eval_without_flag.result.matched);

        let eval_with_flag = super::evaluate_signal_test_offline_with_origin(
            &agent_dir,
            &cwd,
            "yanggu-guest-chat",
            None,
            "hi bot",
            false,
            &[],
            true,
        )
        .expect("offline eval with guest flag");
        assert!(eval_with_flag.result.matched);
        assert_eq!(
            eval_with_flag.result.ceiling.isolation,
            pi_daemon::SignalIsolation::Guest
        );
        assert_eq!(
            eval_with_flag.result.ceiling.model.as_deref(),
            Some("ferry-anthropic/claude-deepseek-v4-1-flash")
        );
        assert_eq!(
            eval_with_flag.result.ceiling.escalate_to_rule.as_deref(),
            Some("owner-triage")
        );

        let snap = pi_daemon::SignalRuleStatusSnapshot {
            rule_id: "yanggu-guest-chat".to_owned(),
            enabled: true,
            paused: false,
            source: pi_daemon::SignalSource {
                channel: "feishu".to_owned(),
                conversation_id: "oc_team".to_owned(),
                label: Some("Team".to_owned()),
            },
            dispatch: pi_daemon::SignalDispatch::Wake,
            forward_level: pi_plugin::channel::OutboundLevel::Digest,
            ceiling: eval_with_flag.result.ceiling.clone(),
            limits: pi_daemon::SignalLimits::default(),
            wakes_today: 0,
            wake_date_local: None,
            last_matched_at_ms: None,
            last_triggered_at_ms: None,
            cooldown_remaining_ms: 0,
        };
        let status_line = super::format_rule_status_line(&snap);
        assert!(
            status_line.contains("guest")
                && status_line.contains("model: ferry-anthropic/claude-deepseek-v4-1-flash")
                && status_line.contains("escalate: owner-triage"),
            "status line must display guest isolation, model, and escalateToRule: {status_line}"
        );
    }
}
