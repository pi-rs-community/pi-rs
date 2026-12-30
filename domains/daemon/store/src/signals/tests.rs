use std::sync::Arc;

use async_trait::async_trait;
use jiff::tz::TimeZone;
use pi_channel_sdk::{
    ChannelDeliveryError, ChannelPlugin, ChannelPluginDriver, ChannelPrincipal, InboundEnvelope,
    InboundKind, OutboundDelivery, OutboundLevel, OutboundReceipt, ThreadKey,
};
use pi_plugin::AbortSignal;
use serde_json::json;

use super::*;
use crate::{
    AdmitOutcome, DaemonError, DaemonStore, DurableInbox, DurableOutbox, OutboxDispatcher,
    OutboxEnqueueRequest, OwnerPermissionMode, PairingService, PrivateDaemonDir,
};

struct RecordingChannel {
    channel_id: &'static str,
    next_msg_id: std::sync::Mutex<Option<String>>,
    delivered: std::sync::Mutex<Vec<OutboundDelivery>>,
}

impl RecordingChannel {
    fn new(channel_id: &'static str) -> Self {
        Self {
            channel_id,
            next_msg_id: std::sync::Mutex::new(None),
            delivered: std::sync::Mutex::new(Vec::new()),
        }
    }

    fn set_next_msg_id(&self, id: Option<&str>) {
        *self.next_msg_id.lock().unwrap() = id.map(str::to_owned);
    }

    fn deliveries(&self) -> Vec<OutboundDelivery> {
        self.delivered.lock().unwrap().clone()
    }
}

#[async_trait]
impl ChannelPlugin for RecordingChannel {
    type Options = ();

    fn channel_id(&self) -> &str {
        self.channel_id
    }

    async fn deliver(
        &self,
        item: OutboundDelivery,
        _signal: AbortSignal,
    ) -> Result<OutboundReceipt, ChannelDeliveryError> {
        self.delivered.lock().unwrap().push(item);
        let msg_id = self
            .next_msg_id
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| "om_default_1".to_owned());
        Ok(OutboundReceipt::with_message_id(msg_id))
    }
}

#[cfg(unix)]
fn write_signals_json(agent_dir: &std::path::Path, content: &str, mode: u32) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    std::fs::create_dir_all(agent_dir).expect("create agent dir");
    let path = agent_dir.join("signals.json");
    std::fs::write(&path, content).expect("write signals.json");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).expect("chmod");
    path
}

fn shanghai_tz() -> TimeZone {
    TimeZone::get("Asia/Shanghai").expect("Asia/Shanghai")
}

fn shanghai_ms(year: i32, month: u32, day: u32, hour: u32, min: u32) -> i64 {
    jiff::civil::date(year as i16, month as i8, day as i8)
        .at(hour as i8, min as i8, 0, 0)
        .to_zoned_datetime(shanghai_tz())
        .expect("valid Shanghai timestamp")
        .timestamp()
        .as_millisecond()
}

fn observed_signal(
    channel_id: &str,
    conversation_id: &str,
    sender_id: &str,
    sender_is_bot: bool,
    sender_ids: Vec<&str>,
    title: Option<&str>,
    body: &str,
) -> InboundEnvelope {
    InboundEnvelope::new(
        ThreadKey::new(channel_id, conversation_id),
        ChannelPrincipal::new(sender_id),
        InboundKind::ObservedSignal {
            title: title.map(str::to_owned),
            body: body.to_owned(),
            sender_is_bot,
            sender_ids: sender_ids.into_iter().map(str::to_owned).collect(),
            message_type: Some("interactive".to_owned()),
            source_label: Some("Ops Watch".to_owned()),
        },
    )
}

#[test]
fn load_signals_config_enforces_0600_no_symlink_preset_union_and_fail_fast_validation() {
    let sandbox = tempfile::tempdir().expect("create tempdir");
    let absent_dir = sandbox.path().join("absent-agent");
    assert_eq!(
        load_signals_config(&absent_dir).expect("missing signals.json returns Ok(None)"),
        None
    );

    let valid_json = json!({
        "schema": 1,
        "presets": {
            "readonly-triage": {
                "dispatch": "wake",
                "ceiling": {
                    "permissionMode": "plan",
                    "workspaceAccess": "readOnly",
                    "extraDeny": ["codemode", "Bash(rm:*)"],
                    "extraAsk": ["Bash(curl:*)"],
                    "replyPolicy": "silentUnlessActionable",
                    "outputTarget": "ownerDm"
                },
                "limits": {
                    "cooldownSeconds": 600,
                    "maxWakesPerDay": 20
                }
            }
        },
        "rules": [
            {
                "id": "prod-alert-1",
                "enabled": true,
                "preset": "readonly-triage",
                "source": {
                    "channel": "feishu",
                    "conversationId": "oc_group_b",
                    "label": "Prod Watch B"
                },
                "match": {
                    "senderKind": "botOnly",
                    "keywordsAny": ["P0", "ERROR"],
                    "regex": "(?i)(timeout|panic)",
                    "excludeRegex": "RESOLVED"
                },
                "coalesce": {
                    "windowSeconds": 15,
                    "keyRegex": "alert_id[:=]\\s*([A-Za-z0-9_-]+)"
                },
                "ceiling": {
                    "workspace": "repo-a",
                    "extraDeny": ["Write", "codemode"],
                    "extraAsk": ["Bash(git push:*)"]
                },
                "limits": {
                    "maxWakesPerDay": 10
                },
                "playbook": {
                    "skill": "diag",
                    "file": "playbooks/triage.md",
                    "instructions": "Inspect recent deploys first."
                }
            },
            {
                "id": "prod-alert-2",
                "enabled": true,
                "source": {
                    "channel": "feishu",
                    "conversationId": "oc_group_a"
                },
                "match": {},
                "dispatch": "forward",
                "forwardLevel": "digest"
            },
            {
                "id": "disabled-group",
                "enabled": false,
                "source": {
                    "channel": "feishu",
                    "conversationId": "oc_group_disabled"
                },
                "match": {},
                "dispatch": "forward"
            },
            {
                "id": "webhook-rule",
                "enabled": true,
                "source": {
                    "channel": "local-webhook",
                    "conversationId": "ci"
                },
                "match": {
                    "keywordsAny": ["FAILED"]
                },
                "dispatch": "forward"
            },
            {
                "id": "dup-group-b",
                "enabled": true,
                "source": {
                    "channel": "feishu",
                    "conversationId": "oc_group_b"
                },
                "match": {},
                "dispatch": "forward"
            }
        ]
    });

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;

        // 0644 rejected
        let agent_0644 = sandbox.path().join("agent-0644");
        write_signals_json(&agent_0644, &valid_json.to_string(), 0o644);
        assert!(matches!(
            load_signals_config(&agent_0644),
            Err(DaemonError::InsecurePath(_))
        ));

        // 0640 rejected
        let agent_0640 = sandbox.path().join("agent-0640");
        write_signals_json(&agent_0640, &valid_json.to_string(), 0o640);
        assert!(matches!(
            load_signals_config(&agent_0640),
            Err(DaemonError::InsecurePath(_))
        ));

        // Directory named signals.json rejected
        let agent_dir_file = sandbox.path().join("agent-dir-file");
        std::fs::create_dir_all(agent_dir_file.join("signals.json")).unwrap();
        assert!(matches!(
            load_signals_config(&agent_dir_file),
            Err(DaemonError::InsecurePath(_))
        ));

        // Symlink rejected even if target is 0600
        let real_dir = sandbox.path().join("real-target");
        let real_file = write_signals_json(&real_dir, &valid_json.to_string(), 0o600);
        let symlink_agent = sandbox.path().join("agent-symlink");
        std::fs::create_dir_all(&symlink_agent).unwrap();
        symlink(&real_file, symlink_agent.join("signals.json")).unwrap();
        assert!(matches!(
            load_signals_config(&symlink_agent),
            Err(DaemonError::InsecurePath(_))
        ));
    }

    // Valid 0600 config loads, merges preset scalars, unions extraDeny/extraAsk, and deduplicates watch conversations.
    let valid_agent = sandbox.path().join("agent-valid");
    #[cfg(unix)]
    write_signals_json(&valid_agent, &valid_json.to_string(), 0o600);
    #[cfg(not(unix))]
    {
        std::fs::create_dir_all(&valid_agent).unwrap();
        std::fs::write(valid_agent.join("signals.json"), valid_json.to_string()).unwrap();
    }

    let cfg = load_signals_config(&valid_agent)
        .expect("valid 0600 signals.json must load")
        .expect("config present");
    let rule = &cfg.rules[0];
    assert_eq!(rule.id, "prod-alert-1");
    assert_eq!(rule.dispatch, SignalDispatch::Wake);
    assert_eq!(rule.ceiling.permission_mode, OwnerPermissionMode::Plan);
    assert_eq!(
        rule.ceiling.workspace_access,
        SignalWorkspaceAccess::ReadOnly
    );
    assert_eq!(rule.ceiling.workspace.as_deref(), Some("repo-a"));
    assert_eq!(
        rule.ceiling.reply_policy,
        SignalReplyPolicy::SilentUnlessActionable
    );
    assert_eq!(rule.ceiling.output_target, SignalOutputTarget::OwnerDm);
    assert_eq!(rule.limits.cooldown_seconds, 600);
    assert_eq!(rule.limits.max_wakes_per_day, 10);
    assert_eq!(
        rule.ceiling.extra_deny,
        vec![
            "codemode".to_owned(),
            "Bash(rm:*)".to_owned(),
            "Write".to_owned()
        ]
    );
    assert_eq!(
        rule.ceiling.extra_ask,
        vec!["Bash(curl:*)".to_owned(), "Bash(git push:*)".to_owned()]
    );
    assert_eq!(
        cfg.watch_conversations_for_channel("feishu"),
        vec!["oc_group_a".to_owned(), "oc_group_b".to_owned()]
    );
    assert_eq!(
        cfg.watch_conversations_for_channel("local-webhook"),
        vec!["ci".to_owned()]
    );

    // Unknown field (including forbidden `extraAllow`) rejected
    for bad_payload in [
        json!({
            "schema": 1,
            "unknownRoot": true,
            "rules": []
        }),
        json!({
            "schema": 1,
            "rules": [{
                "id": "bad-extra-allow",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "keywordsAny": ["x"] },
                "dispatch": "wake",
                "ceiling": { "extraAllow": ["Write"] }
            }]
        }),
        // Invalid regex
        json!({
            "schema": 1,
            "rules": [{
                "id": "bad-regex",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "regex": "([unclosed" },
                "dispatch": "forward"
            }]
        }),
        // Overly long (> 10 KiB) regex
        json!({
            "schema": 1,
            "rules": [{
                "id": "huge-regex",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "regex": "a".repeat(10 * 1024 + 1) },
                "dispatch": "forward"
            }]
        }),
        // Empty match on dispatch: wake without allowMatchAll: true
        json!({
            "schema": 1,
            "rules": [{
                "id": "empty-wake",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": {},
                "dispatch": "wake"
            }]
        }),
        // Unknown preset reference
        json!({
            "schema": 1,
            "rules": [{
                "id": "bad-preset",
                "preset": "does-not-exist",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "keywordsAny": ["P0"] }
            }]
        }),
        // Duplicate rule IDs
        json!({
            "schema": 1,
            "rules": [
                {
                    "id": "dup-id",
                    "source": { "channel": "feishu", "conversationId": "oc_1" },
                    "match": { "keywordsAny": ["P0"] }
                },
                {
                    "id": "dup-id",
                    "source": { "channel": "feishu", "conversationId": "oc_2" },
                    "match": { "keywordsAny": ["P1"] }
                }
            ]
        }),
        // Path-segment rule IDs "." and ".."
        json!({
            "schema": 1,
            "rules": [{
                "id": ".",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "keywordsAny": ["P0"] }
            }]
        }),
        json!({
            "schema": 1,
            "rules": [{
                "id": "..",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "keywordsAny": ["P0"] }
            }]
        }),
    ] {
        let bad_agent = sandbox
            .path()
            .join(format!("agent-bad-{}", uuid::Uuid::now_v7().as_simple()));
        #[cfg(unix)]
        write_signals_json(&bad_agent, &bad_payload.to_string(), 0o600);
        #[cfg(not(unix))]
        {
            std::fs::create_dir_all(&bad_agent).unwrap();
            std::fs::write(bad_agent.join("signals.json"), bad_payload.to_string()).unwrap();
        }
        let err = load_signals_config(&bad_agent)
            .expect_err(&format!("invalid config must fail fast: {bad_payload}"));
        assert!(
            matches!(err, DaemonError::InvalidInput(_)),
            "expected InvalidInput, got {err:?} for {bad_payload}"
        );
    }

    // Over 1 MiB file rejected
    let huge_agent = sandbox.path().join("agent-huge");
    let huge_payload = format!(
        "{{\"schema\":1,\"rules\":[{{\"id\":\"huge\",\"source\":{{\"channel\":\"feishu\",\"conversationId\":\"oc_1\"}},\"match\":{{\"keywordsAny\":[\"{}\"]}},\"dispatch\":\"forward\"}}]}}",
        "x".repeat((MAX_SIGNALS_CONFIG_BYTES as usize) + 64)
    );
    #[cfg(unix)]
    write_signals_json(&huge_agent, &huge_payload, 0o600);
    #[cfg(not(unix))]
    {
        std::fs::create_dir_all(&huge_agent).unwrap();
        std::fs::write(huge_agent.join("signals.json"), huge_payload).unwrap();
    }
    assert!(matches!(
        load_signals_config(&huge_agent),
        Err(DaemonError::InvalidInput(_))
    ));

    // Empty match on dispatch: wake WITH allowMatchAll: true succeeds
    let allow_all_agent = sandbox.path().join("agent-allow-all");
    let allow_all_json = json!({
        "schema": 1,
        "rules": [{
            "id": "wake-all",
            "source": { "channel": "feishu", "conversationId": "oc_1" },
            "match": { "allowMatchAll": true },
            "dispatch": "wake"
        }]
    });
    #[cfg(unix)]
    write_signals_json(&allow_all_agent, &allow_all_json.to_string(), 0o600);
    #[cfg(not(unix))]
    {
        std::fs::create_dir_all(&allow_all_agent).unwrap();
        std::fs::write(
            allow_all_agent.join("signals.json"),
            allow_all_json.to_string(),
        )
        .unwrap();
    }
    assert!(
        load_signals_config(&allow_all_agent)
            .expect("allowMatchAll wake rule must succeed")
            .is_some()
    );
}

#[test]
fn signal_router_first_match_wins_zero_db_drop_coalescing_cooldown_and_daily_cap() {
    let sandbox = tempfile::tempdir().expect("create tempdir");
    let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
    let store = DaemonStore::open(&dir).expect("open store");
    let pairing = PairingService::new(store.clone());
    let owner_dm = ThreadKey::new("feishu", "oc_owner_dm");
    pairing
        .bind_owner("feishu", "ou_owner", &owner_dm, true, 1_000)
        .expect("bind owner");

    let inbox = DurableInbox::new(store.clone(), pairing.clone());
    let outbox = DurableOutbox::new(store.clone(), pairing);

    let cfg: SignalConfig = serde_json::from_value(json!({
        "schema": 1,
        "rules": [
            {
                "id": "rule-primary",
                "enabled": true,
                "source": {
                    "channel": "feishu",
                    "conversationId": "oc_ops",
                    "label": "Ops Alerts"
                },
                "match": {
                    "senderKind": "botOnly",
                    "senderIds": ["cli_bot_a"],
                    "keywordsAny": ["P0", "5xx"],
                    "excludeRegex": "RESOLVED"
                },
                "coalesce": {
                    "windowSeconds": 15,
                    "keyRegex": "alert_id[:=]\\s*([A-Za-z0-9_-]+)"
                },
                "dispatch": "wake",
                "ceiling": {
                    "permissionMode": "plan",
                    "workspaceAccess": "readOnly",
                    "outputTarget": "ownerDm"
                },
                "limits": {
                    "cooldownSeconds": 60,
                    "maxWakesPerDay": 2
                }
            },
            {
                "id": "rule-catchall-forward",
                "enabled": true,
                "source": {
                    "channel": "feishu",
                    "conversationId": "oc_ops"
                },
                "match": {},
                "dispatch": "forward",
                "forwardLevel": "digest",
                "limits": {
                    "cooldownSeconds": 0,
                    "maxWakesPerDay": 50
                }
            }
        ]
    }))
    .expect("parse signal config");

    let router =
        SignalRouter::new(cfg.clone(), inbox.clone(), outbox.clone()).with_timezone(shanghai_tz());

    let t0 = shanghai_ms(2026, 12, 12, 10, 0);

    // 1. Unmatched chat in another group -> Dropped with 0 rows in inbox_events & signal_rule_state.
    let unmatched = observed_signal(
        "feishu",
        "oc_random_chat",
        "ou_colleague",
        false,
        vec![],
        None,
        "Anyone up for lunch?",
    );
    let drop_res = router
        .route_observed_signal(unmatched, t0)
        .expect("route unmatched");
    assert!(drop_res.admit_outcome.is_dropped());
    assert_eq!(drop_res.matched_rule_id, None);
    let counts = inbox.queue_counts().expect("queue counts");
    assert_eq!(counts.pending + counts.claimed + counts.completed, 0);

    // 2. senderIds check: matching bot via `ObservedSignal.sender_ids` (even if `external_user_id` differs)
    //    AND 5 burst signals within 15s coalesce into 1 inbox_events batch with key `signal:rule-primary:A1`.
    for i in 0..5 {
        let mut sig = observed_signal(
            "feishu",
            "oc_ops",
            "ou_bot_ephemeral",
            true,
            vec!["cli_bot_a"],
            Some("Prod P0"),
            &format!("5xx spike alert_id=A1 sample={i}"),
        );
        sig.dedupe_key = Some(format!("msg-{i}"));
        let outcome = router
            .route_observed_signal(sig, t0 + i * 2_000)
            .expect("route burst signal");
        assert_eq!(outcome.matched_rule_id.as_deref(), Some("rule-primary"));
        if i == 0 {
            assert!(matches!(outcome.admit_outcome, AdmitOutcome::Queued { .. }));
        } else {
            assert!(matches!(
                outcome.admit_outcome,
                AdmitOutcome::Coalesced { batch_len, .. } if batch_len == (i as usize + 1)
            ));
        }
    }

    // Duplicate dedupe_key is deduplicated without incrementing batch or wakes.
    let mut dup_sig = observed_signal(
        "feishu",
        "oc_ops",
        "ou_bot_ephemeral",
        true,
        vec!["cli_bot_a"],
        Some("Prod P0"),
        "5xx spike alert_id=A1 duplicate",
    );
    dup_sig.dedupe_key = Some("msg-0".to_owned());
    let dup_res = router
        .route_observed_signal(dup_sig, t0 + 9_000)
        .expect("dedupe");
    assert!(matches!(
        dup_res.admit_outcome,
        AdmitOutcome::Deduplicated { .. }
    ));

    // Before ready_at_ms (15s), claim_next_ready returns None; at t0 + 15_000 returns 1 batch of 5.
    assert_eq!(inbox.claim_next_ready(t0 + 14_999, 4).unwrap(), None);
    let claim = inbox
        .claim_next_ready(t0 + 15_000, 4)
        .unwrap()
        .expect("coalesced signal claim ready");
    assert_eq!(claim.envelopes.len(), 5);
    assert_eq!(claim.thread.channel_id, "signal");
    assert_eq!(claim.thread.conversation_id, "rule-primary");
    let bucket_id = claim.thread.thread_id.clone().expect("bucket id");
    let policy = claim.signal_policy.clone().expect("signal policy attached");
    assert_eq!(policy.rule_id, "rule-primary");
    assert_eq!(
        policy.coalesce_key.as_deref(),
        Some("signal:rule-primary:A1")
    );
    assert_eq!(
        policy.coalesce_bucket_id.as_deref(),
        Some(bucket_id.as_str())
    );
    assert_eq!(
        claim.coalesce_key.as_deref(),
        Some("signal:rule-primary:A1")
    );
    inbox.complete_claim(&claim.claim_id, t0 + 15_100).unwrap();

    // 3. Cooldown absorbs rapid re-trigger (at t0 + 30s < t0 + 60s) at 0-Token AND stops First-Match Wins
    //    (must NOT fall through to `rule-catchall-forward`!).
    let retrigger = observed_signal(
        "feishu",
        "oc_ops",
        "cli_bot_a",
        true,
        vec![],
        None,
        "P0 alert_id=A2 during cooldown",
    );
    let cd_res = router
        .route_observed_signal(retrigger, t0 + 30_000)
        .expect("cooldown route");
    assert!(cd_res.admit_outcome.is_dropped());
    assert_eq!(cd_res.matched_rule_id.as_deref(), Some("rule-primary"));
    assert_eq!(inbox.queue_counts().unwrap().pending, 0);

    // 4. After cooldown (t0 + 61s), second wake succeeds (`wakes_today` = 2 / 2).
    let wake2 = observed_signal(
        "feishu",
        "oc_ops",
        "cli_bot_a",
        true,
        vec![],
        None,
        "P0 alert_id=A2 after cooldown",
    );
    let wake2_res = router
        .route_observed_signal(wake2, t0 + 61_000)
        .expect("second wake after cooldown");
    assert!(matches!(
        wake2_res.admit_outcome,
        AdmitOutcome::Queued { .. }
    ));
    let claim2 = inbox
        .claim_next_ready(t0 + 61_000 + 15_000, 4)
        .unwrap()
        .expect("claim 2");
    assert_ne!(claim2.thread.thread_id, Some(bucket_id.clone()));
    inbox.complete_claim(&claim2.claim_id, t0 + 76_100).unwrap();

    // Re-open SignalRuleStore / SignalRouter to verify daily count & state persist across restarts.
    let reopened_router =
        SignalRouter::new(cfg.clone(), inbox.clone(), outbox.clone()).with_timezone(shanghai_tz());
    let snapshots = reopened_router
        .list_rule_statuses(t0 + 130_000)
        .expect("snapshot statuses");
    assert_eq!(snapshots[0].wakes_today, 2);

    // 5. Third wake on same day (t0 + 130s, past cooldown) hits maxWakesPerDay=2:
    //    - Drops at 0-Token (stops First-Match Wins, 0 pending inbox_events)
    //    - Emits EXACTLY 1 Digest reminder to Owner DM on first hit; subsequent hit emits 0 more.
    let wake3 = observed_signal(
        "feishu",
        "oc_ops",
        "cli_bot_a",
        true,
        vec![],
        None,
        "P0 alert_id=A3 hits daily cap",
    );
    let cap_hit_1 = reopened_router
        .route_observed_signal(wake3.clone(), t0 + 130_000)
        .expect("cap hit 1");
    assert!(cap_hit_1.admit_outcome.is_dropped());
    assert!(cap_hit_1.cap_reminder_enqueued);
    assert_eq!(inbox.queue_counts().unwrap().pending, 0);
    let records_after_1 = outbox.list_records().unwrap();
    assert_eq!(records_after_1.len(), 1);
    assert_eq!(records_after_1[0].level, OutboundLevel::Digest);
    assert_eq!(records_after_1[0].target.as_ref(), Some(&owner_dm));
    assert!(records_after_1[0].body.contains("rule-primary"));

    let cap_hit_2 = reopened_router
        .route_observed_signal(wake3.clone(), t0 + 200_000)
        .expect("cap hit 2");
    assert!(cap_hit_2.admit_outcome.is_dropped());
    assert!(!cap_hit_2.cap_reminder_enqueued);
    assert_eq!(outbox.list_records().unwrap().len(), 1);

    // 6. Local date change (next day in Asia/Shanghai) resets wakes_today -> succeeds again!
    let t_next_day = shanghai_ms(2026, 12, 13, 0, 5);
    let next_day_res = reopened_router
        .route_observed_signal(wake3, t_next_day)
        .expect("next day reset");
    assert!(matches!(
        next_day_res.admit_outcome,
        AdmitOutcome::Queued { .. }
    ));
    let next_day_claim = inbox
        .claim_next_ready(t_next_day + 15_000, 4)
        .unwrap()
        .expect("next day claim ready");
    inbox
        .complete_claim(&next_day_claim.claim_id, t_next_day + 15_100)
        .unwrap();
    let next_day_snaps = reopened_router
        .list_rule_statuses(t_next_day + 15_200)
        .expect("snapshot next day");
    assert_eq!(next_day_snaps[0].wakes_today, 1);

    // 7. Pausing `rule-primary` stops First-Match Wins without falling through to `rule-catchall-forward`.
    reopened_router
        .rule_store()
        .set_paused("rule-primary", true, t_next_day + 1_000)
        .expect("pause rule");
    let paused_res = reopened_router
        .route_observed_signal(
            observed_signal(
                "feishu",
                "oc_ops",
                "cli_bot_a",
                true,
                vec![],
                None,
                "P0 while paused",
            ),
            t_next_day + 120_000,
        )
        .expect("paused route");
    assert!(paused_res.admit_outcome.is_dropped());
    assert_eq!(paused_res.matched_rule_id.as_deref(), Some("rule-primary"));

    // 8. A signal matching `rule-catchall-forward` routes onto `signal-forward` virtual thread
    //    with `SignalDispatch::Forward` and coalesces cleanly.
    let forward_sig = observed_signal(
        "feishu",
        "oc_ops",
        "ou_human",
        false,
        vec![],
        Some("Deploy Notice"),
        "Release v2.1.0 rolled out",
    );
    let fwd_res = reopened_router
        .route_observed_signal(forward_sig, t_next_day + 121_000)
        .expect("route forward signal");
    assert_eq!(
        fwd_res.matched_rule_id.as_deref(),
        Some("rule-catchall-forward")
    );
    assert_eq!(fwd_res.dispatch, Some(SignalDispatch::Forward));
    assert!(matches!(fwd_res.admit_outcome, AdmitOutcome::Queued { .. }));
    let fwd_claim = inbox
        .claim_next_ready(t_next_day + 121_000 + 15_000, 4)
        .unwrap()
        .expect("forward claim ready");
    assert_eq!(fwd_claim.thread.channel_id, "signal-forward");
    assert_eq!(fwd_claim.thread.conversation_id, "rule-catchall-forward");
    assert_eq!(
        fwd_claim.thread.thread_id.as_deref(),
        Some("signal:rule-catchall-forward")
    );
    let fwd_policy = fwd_claim
        .signal_policy
        .as_ref()
        .expect("forward claim policy");
    assert_eq!(fwd_policy.dispatch, SignalDispatch::Forward);
    assert_eq!(fwd_policy.forward_level, OutboundLevel::Digest);
    inbox
        .complete_claim(&fwd_claim.claim_id, t_next_day + 136_100)
        .unwrap();

    // 9. Hot-reloading SignalRouter swaps config atomically and 24h bucket reuses then expires.
    let updated_cfg: SignalConfig = serde_json::from_value(json!({
        "schema": 1,
        "rules": [
            {
                "id": "disabled-skip",
                "enabled": false,
                "source": { "channel": "local-webhook", "conversationId": "ci" },
                "match": {},
                "dispatch": "forward"
            },
            {
                "id": "webhook-ci",
                "enabled": true,
                "source": { "channel": "local-webhook", "conversationId": "ci" },
                "match": { "keywordsAny": ["FAILED"] },
                "dispatch": "wake",
                "coalesce": { "windowSeconds": 15, "keyRegex": "mr/([0-9]+)" },
                "limits": { "cooldownSeconds": 0, "maxWakesPerDay": 20 }
            }
        ]
    }))
    .expect("parse updated config");
    reopened_router.reload(updated_cfg);

    let t_bucket_0 = shanghai_ms(2026, 12, 14, 9, 0);
    let wh_1 = observed_signal(
        "local-webhook",
        "ci",
        "ci-bot",
        true,
        vec![],
        None,
        "Pipeline FAILED on mr/99",
    );
    assert!(matches!(
        reopened_router
            .route_observed_signal(wh_1.clone(), t_bucket_0)
            .unwrap()
            .admit_outcome,
        AdmitOutcome::Queued { .. }
    ));
    let c_b1 = inbox
        .claim_next_ready(t_bucket_0 + 15_000, 4)
        .unwrap()
        .unwrap();
    inbox
        .complete_claim(&c_b1.claim_id, t_bucket_0 + 15_100)
        .unwrap();

    // Within 24h: reuses exact same bucket_id
    reopened_router
        .route_observed_signal(wh_1.clone(), t_bucket_0 + 3_600_000)
        .unwrap();
    let c_b2 = inbox
        .claim_next_ready(t_bucket_0 + 3_615_000, 4)
        .unwrap()
        .unwrap();
    assert_eq!(c_b2.thread, c_b1.thread);
    inbox
        .complete_claim(&c_b2.claim_id, t_bucket_0 + 3_615_100)
        .unwrap();

    // After 24h (`SIGNAL_COALESCE_BUCKET_TTL_MS`): allocates a new bucket_id
    reopened_router
        .route_observed_signal(wh_1, t_bucket_0 + SIGNAL_COALESCE_BUCKET_TTL_MS + 1_000)
        .unwrap();
    let c_b3 = inbox
        .claim_next_ready(t_bucket_0 + SIGNAL_COALESCE_BUCKET_TTL_MS + 16_000, 4)
        .unwrap()
        .unwrap();
    assert_ne!(c_b3.thread, c_b1.thread);
    inbox
        .complete_claim(
            &c_b3.claim_id,
            t_bucket_0 + SIGNAL_COALESCE_BUCKET_TTL_MS + 16_100,
        )
        .unwrap();
}

#[test]
fn signal_config_test_rule_evaluates_offline_without_state_mutation() {
    let cfg: SignalConfig = serde_json::from_value(json!({
        "schema": 1,
        "rules": [
            {
                "id": "ci-fail",
                "enabled": true,
                "source": { "channel": "feishu", "conversationId": "oc_ci" },
                "match": {
                    "senderKind": "botOnly",
                    "keywordsAll": ["Pipeline", "FAILED"],
                    "excludeRegex": "CANCELLED"
                },
                "coalesce": {
                    "windowSeconds": 15,
                    "keyRegex": "mr/([0-9]+)"
                },
                "dispatch": "wake",
                "ceiling": {
                    "permissionMode": "default",
                    "workspaceAccess": "isolatedWorktree",
                    "workspace": "pi-rs",
                    "extraDeny": ["codemode"]
                },
                "playbook": {
                    "skill": "ci-triage",
                    "file": "playbooks/ci-fix.md",
                    "instructions": "Run cargo check only."
                }
            }
        ]
    }))
    .expect("parse config");

    let hit = cfg
        .test_rule(
            "ci-fail",
            &SignalTestInput {
                title: Some("Pipeline Alert".to_owned()),
                body: "Build FAILED on mr/428".to_owned(),
                sender_is_bot: true,
                sender_ids: vec![],
                guest_mention_bot: false,
            },
        )
        .expect("evaluate matching sample");
    assert!(hit.matched);
    assert_eq!(hit.reject_reason, None);
    assert_eq!(hit.coalesce_key.as_deref(), Some("signal:ci-fail:428"));
    assert_eq!(hit.ceiling.workspace.as_deref(), Some("pi-rs"));
    assert_eq!(
        hit.ceiling.workspace_access,
        SignalWorkspaceAccess::IsolatedWorktree
    );
    assert_eq!(
        hit.playbook.as_ref().and_then(|p| p.file.as_deref()),
        Some("playbooks/ci-fix.md")
    );

    let excluded = cfg
        .test_rule(
            "ci-fail",
            &SignalTestInput {
                title: Some("Pipeline Alert".to_owned()),
                body: "Build FAILED on mr/428 CANCELLED".to_owned(),
                sender_is_bot: true,
                sender_ids: vec![],
                guest_mention_bot: false,
            },
        )
        .expect("evaluate excluded sample");
    assert!(!excluded.matched);
    assert!(excluded.reject_reason.is_some());
    assert_eq!(excluded.coalesce_key, None);

    assert!(matches!(
        cfg.test_rule("missing-rule", &SignalTestInput::default()),
        Err(DaemonError::InvalidInput(_))
    ));
}

#[tokio::test]
async fn outbox_dispatcher_records_signal_card_handoff_on_owner_dm_delivery() {
    let sandbox = tempfile::tempdir().expect("create tempdir");
    let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
    let store = DaemonStore::open(&dir).expect("open store");
    let pairing = PairingService::new(store.clone());
    let owner_dm = ThreadKey::new("feishu", "oc_dm");
    pairing
        .bind_owner("feishu", "ou_owner", &owner_dm, true, 1_000)
        .expect("bind owner");

    let outbox = DurableOutbox::new(store.clone(), pairing);
    let dispatcher = OutboxDispatcher::new(outbox.clone());
    let rule_store = SignalRuleStore::new(store);
    let channel = Arc::new(RecordingChannel::new("feishu"));
    let driver = ChannelPluginDriver::new(vec![channel.clone()]).expect("driver");

    // Seed bucket-1 in signal_rule_state so rotation can be verified too.
    let allocated = rule_store
        .resolve_or_allocate_coalesce_bucket("prod-alert-p0", "signal:prod-alert-p0:A1", 1_500)
        .expect("allocate bucket");
    let signal_thread = ThreadKey::thread("signal", "prod-alert-p0", allocated.clone());
    let handoff_meta = SignalHandoffMetadata {
        signal_thread: signal_thread.clone(),
        rule_id: "prod-alert-p0".to_owned(),
        coalesce_key: Some("signal:prod-alert-p0:A1".to_owned()),
    };

    // 1. Approval card + Result card for same signal session -> both record handoffs atomically on delivery.
    channel.set_next_msg_id(Some("om_card_1"));
    outbox
        .enqueue(
            OutboxEnqueueRequest::to_default_owner(OutboundLevel::ApprovalRequest, "Approve?")
                .with_source_session_id("sess-sig-1")
                .with_signal_handoff(handoff_meta.clone()),
            2_000,
        )
        .expect("enqueue approval card");
    let r1 = dispatcher.dispatch_due(&driver, 2_100).await.unwrap();
    assert_eq!(r1.delivered, 1);

    channel.set_next_msg_id(Some("om_card_2"));
    outbox
        .enqueue(
            OutboxEnqueueRequest::to_default_owner(OutboundLevel::Urgent, "Root cause report")
                .with_source_session_id("sess-sig-1")
                .with_signal_handoff(handoff_meta),
            2_200,
        )
        .expect("enqueue report card");
    let r2 = dispatcher.dispatch_due(&driver, 2_300).await.unwrap();
    assert_eq!(r2.delivered, 1);

    // 2. Plain non-signal outbox item records NO handoff.
    channel.set_next_msg_id(Some("om_plain_1"));
    outbox
        .enqueue(
            OutboxEnqueueRequest::to_default_owner(OutboundLevel::DirectReply, "Hello owner"),
            2_400,
        )
        .expect("enqueue plain");
    dispatcher.dispatch_due(&driver, 2_500).await.unwrap();
    assert_eq!(channel.deliveries().len(), 3);

    let h1 = rule_store
        .lookup_handoff("feishu", "oc_dm", "om_card_1")
        .expect("lookup card 1")
        .expect("card 1 handoff present");
    assert_eq!(h1.signal_thread, signal_thread);
    assert_eq!(h1.source_session_id, "sess-sig-1");
    assert_eq!(h1.rule_id, "prod-alert-p0");
    assert_eq!(h1.coalesce_key.as_deref(), Some("signal:prod-alert-p0:A1"));
    assert_eq!(h1.consumed_at_ms, None);
    assert!(
        rule_store
            .lookup_handoff("feishu", "oc_dm", "om_plain_1")
            .unwrap()
            .is_none()
    );

    // 3. Consuming card 1 atomically consumes ALL sibling handoffs on `signal_thread` (Ruling #3)
    //    AND rotates the coalesce bucket for `(rule_id, coalesce_key)`.
    let consumed = rule_store
        .consume_handoff_and_rotate_bucket("feishu", "oc_dm", "om_card_1", 3_000)
        .expect("consume handoff")
        .expect("handoff consumed");
    assert_eq!(consumed.consumed_at_ms, Some(3_000));
    assert!(
        rule_store
            .lookup_handoff("feishu", "oc_dm", "om_card_1")
            .unwrap()
            .is_none()
    );
    assert!(
        rule_store
            .lookup_handoff("feishu", "oc_dm", "om_card_2")
            .unwrap()
            .is_none(),
        "sibling card from the same signal session must also be marked consumed"
    );
    let next_bucket = rule_store
        .resolve_or_allocate_coalesce_bucket("prod-alert-p0", "signal:prod-alert-p0:A1", 3_100)
        .expect("allocate rotated bucket");
    assert_ne!(next_bucket, allocated);
}

#[test]
fn dropped_wake_signals_during_cooldown_or_daily_cap_never_allocate_or_evict_buckets() {
    let sandbox = tempfile::tempdir().expect("create tempdir");
    let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
    let store = DaemonStore::open(&dir).expect("open store");
    let pairing = PairingService::new(store.clone());
    pairing
        .bind_owner(
            "feishu",
            "ou_owner",
            &ThreadKey::new("feishu", "oc_owner_dm"),
            true,
            1_000,
        )
        .expect("bind owner");

    let inbox = DurableInbox::new(store.clone(), pairing.clone());
    let outbox = DurableOutbox::new(store.clone(), pairing);
    let cfg: SignalConfig = serde_json::from_value(json!({
        "schema": 1,
        "rules": [{
            "id": "r-cap",
            "enabled": true,
            "source": { "channel": "feishu", "conversationId": "oc_ops" },
            "match": { "keywordsAny": ["P0"] },
            "coalesce": { "windowSeconds": 15, "keyRegex": "alert_id=([A-Za-z0-9_-]+)" },
            "dispatch": "wake",
            "limits": { "cooldownSeconds": 60, "maxWakesPerDay": 2 }
        }]
    }))
    .expect("parse config");

    let router = SignalRouter::new(cfg, inbox.clone(), outbox).with_timezone(shanghai_tz());
    let t0 = shanghai_ms(2026, 12, 12, 10, 0);

    // Pre-populate 512 active buckets so any new allocation would LRU-evict `signal:r-cap:seed-0`.
    let seed_0 = router
        .rule_store()
        .resolve_or_allocate_coalesce_bucket("r-cap", "signal:r-cap:seed-0", t0)
        .expect("seed 0");
    for idx in 1..512 {
        router
            .rule_store()
            .resolve_or_allocate_coalesce_bucket(
                "r-cap",
                &format!("signal:r-cap:seed-{idx}"),
                t0 + idx,
            )
            .expect("seed bucket");
    }

    // Trigger 1 with an existing seed key (`seed-511`) so `wakes_today = 1` and cooldown starts.
    let res1 = router
        .route_observed_signal(
            observed_signal(
                "feishu",
                "oc_ops",
                "bot",
                true,
                vec![],
                None,
                "P0 alert_id=seed-511",
            ),
            t0 + 1_000,
        )
        .expect("route trigger 1");
    assert!(matches!(res1.admit_outcome, AdmitOutcome::Queued { .. }));

    // Helper to read raw `coalesce_buckets_json` keys from SQLite.
    let read_bucket_keys = || -> std::collections::BTreeMap<String, serde_json::Value> {
        let raw: String = store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT coalesce_buckets_json FROM signal_rule_state WHERE rule_id = 'r-cap'",
                    [],
                    |row| row.get(0),
                )
                .map_err(crate::storage::classify_sqlite_error)
            })
            .expect("query coalesce_buckets_json");
        serde_json::from_str(&raw).expect("parse coalesce_buckets_json")
    };

    // During cooldown (t0 + 10s..t0 + 20s): 5 distinct new keys drop and must NOT allocate or evict `seed-0`.
    for i in 0..5 {
        let dropped = router
            .route_observed_signal(
                observed_signal(
                    "feishu",
                    "oc_ops",
                    "bot",
                    true,
                    vec![],
                    None,
                    &format!("P0 alert_id=cd-noise-{i}"),
                ),
                t0 + 10_000 + i * 1_000,
            )
            .expect("cooldown drop");
        assert!(dropped.admit_outcome.is_dropped());
    }
    let after_cooldown = read_bucket_keys();
    assert_eq!(after_cooldown.len(), 512);
    assert_eq!(
        after_cooldown["signal:r-cap:seed-0"]["bucketId"].as_str(),
        Some(seed_0.as_str()),
        "cooldown-dropped signals must not evict active bucket `seed-0`"
    );
    assert!(!after_cooldown.contains_key("signal:r-cap:cd-noise-0"));

    // After cooldown expires, trigger 2 (`seed-510`) hits maxWakesPerDay=2.
    let res2 = router
        .route_observed_signal(
            observed_signal(
                "feishu",
                "oc_ops",
                "bot",
                true,
                vec![],
                None,
                "P0 alert_id=seed-510",
            ),
            t0 + 62_000,
        )
        .expect("route trigger 2");
    assert!(matches!(res2.admit_outcome, AdmitOutcome::Queued { .. }));

    // Past daily cap (t0 + 130s): 5 distinct new keys drop and must NOT allocate or evict `seed-0`.
    for i in 0..5 {
        let dropped = router
            .route_observed_signal(
                observed_signal(
                    "feishu",
                    "oc_ops",
                    "bot",
                    true,
                    vec![],
                    None,
                    &format!("P0 alert_id=cap-noise-{i}"),
                ),
                t0 + 130_000 + i * 1_000,
            )
            .expect("cap drop");
        assert!(dropped.admit_outcome.is_dropped());
    }
    let after_cap = read_bucket_keys();
    assert_eq!(after_cap.len(), 512);
    assert_eq!(
        after_cap["signal:r-cap:seed-0"]["bucketId"].as_str(),
        Some(seed_0.as_str()),
        "daily-cap-dropped signals must not evict active bucket `seed-0`"
    );
    assert!(!after_cap.contains_key("signal:r-cap:cap-noise-0"));
}

#[test]
fn daily_cap_reminder_propagates_fatal_storage_and_stamps_only_after_enqueue_succeeds() {
    let sandbox = tempfile::tempdir().expect("create tempdir");
    let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
    let store = DaemonStore::open(&dir).expect("open store");
    let pairing = PairingService::new(store.clone());
    let owner_dm = ThreadKey::new("feishu", "oc_owner_dm");
    pairing
        .bind_owner("feishu", "ou_owner", &owner_dm, true, 1_000)
        .expect("bind owner");

    let inbox = DurableInbox::new(store.clone(), pairing.clone());
    let outbox = DurableOutbox::new(store.clone(), pairing.clone());
    let cfg: SignalConfig = serde_json::from_value(json!({
        "schema": 1,
        "rules": [{
            "id": "r-cap-err",
            "enabled": true,
            "source": { "channel": "feishu", "conversationId": "oc_ops" },
            "match": { "keywordsAny": ["P0"] },
            "coalesce": { "windowSeconds": 0 },
            "dispatch": "wake",
            "limits": { "cooldownSeconds": 0, "maxWakesPerDay": 1 }
        }]
    }))
    .expect("parse config");

    let router = SignalRouter::new(cfg, inbox, outbox.clone()).with_timezone(shanghai_tz());
    let t0 = shanghai_ms(2026, 12, 12, 10, 0);

    // 1. First wake consumes the daily quota (1/1).
    let res1 = router
        .route_observed_signal(
            observed_signal("feishu", "oc_ops", "bot", true, vec![], None, "P0 first"),
            t0,
        )
        .expect("first wake");
    assert!(matches!(res1.admit_outcome, AdmitOutcome::Queued { .. }));

    // 2. Corrupt `default_owner_route` in `daemon_meta` so `outbox.enqueue` returns `FatalStorage`.
    store
        .with_immediate_tx(|tx| {
            tx.execute(
                "INSERT INTO daemon_meta (key, value_json, updated_at_ms)
                 VALUES ('default_owner_route', '{bad-json', ?1)
                 ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json",
                rusqlite::params![t0 + 500],
            )
            .map_err(crate::storage::classify_sqlite_error)?;
            Ok(())
        })
        .unwrap();

    let fatal_err = router
        .route_observed_signal(
            observed_signal("feishu", "oc_ops", "bot", true, vec![], None, "P0 cap 1"),
            t0 + 1_000,
        )
        .expect_err("FatalStorage from outbox.enqueue must propagate");
    assert!(fatal_err.is_fatal_storage());

    let notified_after_err: Option<String> = store
        .with_conn(|conn| {
            Ok(conn
                .query_row(
                    "SELECT cap_notified_date_local FROM signal_rule_state WHERE rule_id = 'r-cap-err'",
                    [],
                    |row| row.get(0),
                )
                .unwrap())
        })
        .unwrap();
    assert_eq!(
        notified_after_err, None,
        "cap_notified_date_local must not be stamped when outbox.enqueue fails"
    );

    // 3. Restore valid owner route -> next cap hit delivers single Digest reminder and stamps date.
    pairing
        .bind_owner("feishu", "ou_owner", &owner_dm, true, t0 + 1_500)
        .expect("restore owner");
    let cap_ok = router
        .route_observed_signal(
            observed_signal("feishu", "oc_ops", "bot", true, vec![], None, "P0 cap 2"),
            t0 + 2_000,
        )
        .expect("cap hit after restore");
    assert!(cap_ok.admit_outcome.is_dropped());
    assert!(cap_ok.cap_reminder_enqueued);
    assert_eq!(outbox.list_records().unwrap().len(), 1);

    let cap_repeat = router
        .route_observed_signal(
            observed_signal("feishu", "oc_ops", "bot", true, vec![], None, "P0 cap 3"),
            t0 + 3_000,
        )
        .expect("repeat cap hit");
    assert!(cap_repeat.admit_outcome.is_dropped());
    assert!(!cap_repeat.cap_reminder_enqueued);
    assert_eq!(outbox.list_records().unwrap().len(), 1);
}

#[test]
fn allow_read_only_merges_preset_and_rule_union_and_propagates_to_execution_policy() {
    let raw = json!({
        "schema": 1,
        "presets": {
            "assist": {
                "dispatch": "wake",
                "ceiling": {
                    "permissionMode": "plan",
                    "workspaceAccess": "readOnly",
                    "allowReadOnly": ["Bash(team-cli calendar +agenda *)"]
                }
            }
        },
        "rules": [
            {
                "id": "mention-me",
                "preset": "assist",
                "source": {
                    "channel": "feishu",
                    "conversationId": "oc_group_1",
                    "label": "Test Group"
                },
                "match": {
                    "senderKind": "humanOnly",
                    "keywordsAny": ["@Alice"]
                },
                "ceiling": {
                    "allowReadOnly": [
                        "Bash(team-cli calendar +agenda *)",
                        "Bash(team-cli task +get-my-tasks *)",
                        "mcp__pulse__*"
                    ]
                }
            }
        ]
    });

    let cfg = SignalConfig::from_json_str(&raw.to_string()).expect("valid allowReadOnly config");
    let rule = cfg.rule("mention-me").expect("rule present");
    let expected = vec![
        "Bash(team-cli calendar +agenda *)".to_owned(),
        "Bash(team-cli task +get-my-tasks *)".to_owned(),
        "mcp__pulse__*".to_owned(),
    ];
    assert_eq!(rule.ceiling.allow_read_only, expected);

    let policy = rule.build_execution_policy(
        ThreadKey::thread("feishu", "oc_group_1", "om_1"),
        None,
        "signal:mention-me".to_owned(),
        Some("b1".to_owned()),
    );
    assert_eq!(policy.allow_read_only, expected);
}

#[test]
fn allow_read_only_rejects_mutating_tools_broad_wildcards_compound_ops_and_shell_interpreters() {
    let forbidden_rules = [
        "*",
        "mcp__*",
        "Write",
        "Edit(src/**)",
        "HashlineEdit",
        "ApplyPatch",
        "Codemode",
        "Schedule(list)",
        "OutboxSend",
        "WikiNoteSave",
        "WorkspaceEnter",
        "SpawnAgent",
        "CheckpointSave",
        "InterruptAgent",
        "Memory",
        "PowerShell(Get-Date *)",
        "powershell({\"command\":\"Get-Date *\"})",
        "Bash",
        "Bash(*)",
        "Bash(**)",
        "Bash(*foo*)",
        "Bash(sh *)",
        "Bash(bash *)",
        "Bash(zsh *)",
        "Bash(env *)",
        "Bash(xargs *)",
        "Bash(command *)",
        "Bash(builtin *)",
        "Bash(nohup *)",
        "Bash(time *)",
        "Bash(\"sh\" *)",
        "Bash('bash' *)",
        "Bash(\\sh *)",
        "Bash(team-cli calendar +agenda * && id)",
        "Bash(team-cli calendar +agenda $(whoami))",
        "Bash(team-cli calendar +agenda > /tmp/x)",
        "Bash(team-cli calendar +agenda $'\\'' *)",
        "Bash(team-cli calendar +agenda # comment)",
    ];

    for bad in forbidden_rules {
        let raw = json!({
            "schema": 1,
            "rules": [
                {
                    "id": "bad-allow",
                    "source": { "channel": "feishu", "conversationId": "oc_1" },
                    "match": { "keywordsAny": ["P0"] },
                    "ceiling": {
                        "permissionMode": "plan",
                        "allowReadOnly": [bad]
                    }
                }
            ]
        });
        let err = SignalConfig::from_json_str(&raw.to_string()).unwrap_err();
        assert!(
            matches!(err, DaemonError::InvalidInput(_)),
            "expected InvalidInput rejecting allowReadOnly rule `{bad}`, got: {err:?}"
        );
    }
}

#[test]
fn legacy_signal_execution_policy_json_without_allow_read_only_deserializes_empty() {
    let legacy = json!({
        "ruleId": "legacy-rule",
        "sourceThread": {
            "channelId": "feishu",
            "conversationId": "oc_ops",
            "threadId": "om_1"
        },
        "dispatch": "wake",
        "forwardLevel": "digest",
        "permissionMode": "plan",
        "workspaceAccess": "readOnly",
        "replyPolicy": "silentUnlessActionable",
        "outputTarget": "ownerDm"
    });
    let policy: SignalExecutionPolicy =
        serde_json::from_value(legacy).expect("legacy SignalExecutionPolicy must deserialize");
    assert!(policy.allow_read_only.is_empty());
}

#[test]
fn guest_facade_rule_parses_validates_preset_model_and_isolates_coalesce_key_per_thread() {
    let raw = json!({
        "schema": 1,
        "presets": {
            "fast-guest": {
                "dispatch": "wake",
                "ceiling": {
                    "isolation": "guest",
                    "permissionMode": "plan",
                    "workspaceAccess": "none",
                    "outputTarget": "sourceThread",
                    "replyPolicy": "alwaysReport",
                    "model": "ferry-anthropic/claude-deepseek-v4-1-flash"
                },
                "limits": {
                    "cooldownSeconds": 5,
                    "maxWakesPerDay": 40
                }
            }
        },
        "rules": [
            {
                "id": "team-mention-me",
                "enabled": true,
                "source": {
                    "channel": "feishu",
                    "conversationId": "oc_team_chat",
                    "label": "研发讨论群"
                },
                "match": {
                    "senderKind": "humanOnly",
                    "keywordsAny": ["@Owner"]
                },
                "dispatch": "wake",
                "ceiling": {
                    "permissionMode": "plan",
                    "workspaceAccess": "readOnly",
                    "outputTarget": "ownerDm",
                    "model": "ferry-openai/ferry-gpt-6-1-sol"
                }
            },
            {
                "id": "team-guest-chat",
                "enabled": true,
                "preset": "fast-guest",
                "source": {
                    "channel": "feishu",
                    "conversationId": "oc_team_chat",
                    "label": "研发讨论群"
                },
                "match": {
                    "senderKind": "humanOnly",
                    "guestMentionBot": true
                },
                "ceiling": {
                    "escalateToRule": "team-mention-me"
                },
                "playbook": {
                    "file": "playbooks/guest-persona.md"
                }
            }
        ]
    });

    let cfg = SignalConfig::from_json_str(&raw.to_string()).expect("valid guest + model config");
    let guest_rule = cfg.rule("team-guest-chat").expect("guest rule present");
    assert!(guest_rule.matcher.guest_mention_bot);
    assert_eq!(guest_rule.ceiling.isolation, SignalIsolation::Guest);
    assert_eq!(
        guest_rule.ceiling.model.as_deref(),
        Some("ferry-anthropic/claude-deepseek-v4-1-flash")
    );
    assert_eq!(
        guest_rule.ceiling.escalate_to_rule.as_deref(),
        Some("team-mention-me")
    );

    // Guest coalesce key defaults to per-thread isolation when keyRegex is omitted.
    let mut env_a = observed_signal(
        "feishu",
        "oc_team_chat",
        "ou_colleague_a",
        false,
        vec![],
        None,
        "你是什么成分",
    );
    env_a.thread = ThreadKey::thread("feishu", "oc_team_chat", "om_thread_a");
    let mut env_b = observed_signal(
        "feishu",
        "oc_team_chat",
        "ou_colleague_b",
        false,
        vec![],
        None,
        "帮我总结群聊",
    );
    env_b.thread = ThreadKey::thread("feishu", "oc_team_chat", "om_thread_b");
    assert_eq!(
        guest_rule.extract_coalesce_key(&env_a),
        "signal:team-guest-chat:om_thread_a"
    );
    assert_eq!(
        guest_rule.extract_coalesce_key(&env_b),
        "signal:team-guest-chat:om_thread_b"
    );

    // Non-guest `find_first_matching_rule` MUST NOT match `guestMentionBot: true` rules.
    assert!(cfg.find_first_matching_rule(&env_a).is_none());
    // Origin-aware guest lookup matches `team-guest-chat` and NOT standard rules.
    let guest_matched = cfg
        .find_first_matching_rule_with_origin(&env_a, true)
        .expect("guest mention bot matches guest rule");
    assert_eq!(guest_matched.id, "team-guest-chat");

    let exec_policy = guest_rule.build_execution_policy(
        env_a.thread.clone(),
        None,
        guest_rule.extract_coalesce_key(&env_a),
        Some("b1".to_owned()),
    );
    assert_eq!(exec_policy.isolation, SignalIsolation::Guest);
    assert_eq!(
        exec_policy.model.as_deref(),
        Some("ferry-anthropic/claude-deepseek-v4-1-flash")
    );
    assert_eq!(
        exec_policy.escalate_to_rule.as_deref(),
        Some("team-mention-me")
    );
}

#[test]
fn guest_facade_and_model_validation_fails_fast_on_unsafe_combinations() {
    let base_owner_target = json!({
        "id": "owner-triage",
        "enabled": true,
        "source": { "channel": "feishu", "conversationId": "oc_1" },
        "match": { "keywordsAny": ["@Owner"] },
        "dispatch": "wake",
        "ceiling": { "permissionMode": "plan", "outputTarget": "ownerDm" }
    });
    let disabled_target = json!({
        "id": "disabled-triage",
        "enabled": false,
        "source": { "channel": "feishu", "conversationId": "oc_1" },
        "match": { "keywordsAny": ["@Owner"] },
        "dispatch": "wake",
        "ceiling": { "permissionMode": "plan", "outputTarget": "ownerDm" }
    });
    let source_thread_target = json!({
        "id": "group-reply-target",
        "enabled": true,
        "source": { "channel": "feishu", "conversationId": "oc_1" },
        "match": { "keywordsAny": ["@Owner"] },
        "dispatch": "wake",
        "ceiling": { "permissionMode": "plan", "outputTarget": "sourceThread" }
    });
    let forward_target = json!({
        "id": "forward-target",
        "enabled": true,
        "source": { "channel": "feishu", "conversationId": "oc_1" },
        "match": { "keywordsAny": ["FWD"] },
        "dispatch": "forward"
    });
    let other_guest = json!({
        "id": "other-guest",
        "enabled": true,
        "source": { "channel": "feishu", "conversationId": "oc_2" },
        "match": { "guestMentionBot": true },
        "dispatch": "wake",
        "ceiling": { "isolation": "guest", "permissionMode": "plan", "workspaceAccess": "none" }
    });

    let bad_rules: Vec<(&str, serde_json::Value)> = vec![
        (
            "guest with non-plan permissionMode",
            json!({
                "id": "bad-1",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "guestMentionBot": true },
                "ceiling": { "isolation": "guest", "permissionMode": "default" }
            }),
        ),
        (
            "guest with readOnly workspaceAccess",
            json!({
                "id": "bad-2",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "guestMentionBot": true },
                "ceiling": { "isolation": "guest", "permissionMode": "plan", "workspaceAccess": "readOnly" }
            }),
        ),
        (
            "guest with workspace set",
            json!({
                "id": "bad-3",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "guestMentionBot": true },
                "ceiling": { "isolation": "guest", "permissionMode": "plan", "workspace": "repo-a" }
            }),
        ),
        (
            "guest with allowReadOnly",
            json!({
                "id": "bad-4",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "guestMentionBot": true },
                "ceiling": { "isolation": "guest", "permissionMode": "plan", "allowReadOnly": ["Bash(team-cli calendar +agenda *)"] }
            }),
        ),
        (
            "guest with dispatch forward",
            json!({
                "id": "bad-5",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "guestMentionBot": true },
                "dispatch": "forward",
                "ceiling": { "isolation": "guest" }
            }),
        ),
        (
            "guest with playbook.skill",
            json!({
                "id": "bad-6",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "guestMentionBot": true },
                "ceiling": { "isolation": "guest" },
                "playbook": { "skill": "pulse" }
            }),
        ),
        (
            "guestMentionBot without isolation=guest",
            json!({
                "id": "bad-7",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "guestMentionBot": true },
                "ceiling": { "permissionMode": "plan" }
            }),
        ),
        (
            "guestMentionBot with senderKind=botOnly",
            json!({
                "id": "bad-8",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "senderKind": "botOnly", "guestMentionBot": true },
                "ceiling": { "isolation": "guest" }
            }),
        ),
        (
            "escalateToRule on non-guest rule",
            json!({
                "id": "bad-9",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "keywordsAny": ["P0"] },
                "ceiling": { "escalateToRule": "owner-triage" }
            }),
        ),
        (
            "escalateToRule targeting missing rule",
            json!({
                "id": "bad-10",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "guestMentionBot": true },
                "ceiling": { "isolation": "guest", "escalateToRule": "does-not-exist" }
            }),
        ),
        (
            "escalateToRule targeting self",
            json!({
                "id": "bad-11",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "guestMentionBot": true },
                "ceiling": { "isolation": "guest", "escalateToRule": "bad-11" }
            }),
        ),
        (
            "escalateToRule targeting disabled rule",
            json!({
                "id": "bad-12",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "guestMentionBot": true },
                "ceiling": { "isolation": "guest", "escalateToRule": "disabled-triage" }
            }),
        ),
        (
            "escalateToRule targeting guest rule",
            json!({
                "id": "bad-13",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "guestMentionBot": true },
                "ceiling": { "isolation": "guest", "escalateToRule": "other-guest" }
            }),
        ),
        (
            "escalateToRule targeting sourceThread rule",
            json!({
                "id": "bad-14",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "guestMentionBot": true },
                "ceiling": { "isolation": "guest", "escalateToRule": "group-reply-target" }
            }),
        ),
        (
            "escalateToRule targeting forward rule",
            json!({
                "id": "bad-15",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "guestMentionBot": true },
                "ceiling": { "isolation": "guest", "escalateToRule": "forward-target" }
            }),
        ),
        (
            "invalid model missing slash",
            json!({
                "id": "bad-16",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "keywordsAny": ["P0"] },
                "ceiling": { "model": "gpt-6-2-sol" }
            }),
        ),
        (
            "invalid model empty provider",
            json!({
                "id": "bad-17",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "keywordsAny": ["P0"] },
                "ceiling": { "model": "/gpt-6-2-sol" }
            }),
        ),
        (
            "invalid model with whitespace",
            json!({
                "id": "bad-18",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "keywordsAny": ["P0"] },
                "ceiling": { "model": "ferry-openai/gpt 6" }
            }),
        ),
        (
            "guest rejects explicit silentUnlessActionable",
            json!({
                "id": "bad-19",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "guestMentionBot": true },
                "ceiling": {
                    "isolation": "guest",
                    "replyPolicy": "silentUnlessActionable"
                }
            }),
        ),
        (
            "guest rejects explicit ownerDm outputTarget",
            json!({
                "id": "bad-20",
                "source": { "channel": "feishu", "conversationId": "oc_1" },
                "match": { "guestMentionBot": true },
                "ceiling": {
                    "isolation": "guest",
                    "outputTarget": "ownerDm"
                }
            }),
        ),
    ];

    // Minimal Guest rule omitting replyPolicy & outputTarget must default to AlwaysReport + SourceThread,
    // and `test_rule` must report the per-thread coalesce bucket pattern.
    let minimal_guest = SignalConfig::from_json_str(
        &json!({
            "schema": 1,
            "rules": [{
                "id": "minimal-guest",
                "source": { "channel": "feishu", "conversationId": "oc_min" },
                "match": { "guestMentionBot": true },
                "ceiling": { "isolation": "guest" }
            }]
        })
        .to_string(),
    )
    .expect("minimal guest rule must parse with safe defaults");
    assert_eq!(
        minimal_guest.rules[0].ceiling.reply_policy,
        SignalReplyPolicy::AlwaysReport
    );
    assert_eq!(
        minimal_guest.rules[0].ceiling.output_target,
        SignalOutputTarget::SourceThread
    );
    let tested = minimal_guest
        .test_rule(
            "minimal-guest",
            &SignalTestInput {
                title: None,
                body: "hello".to_owned(),
                sender_is_bot: false,
                sender_ids: Vec::new(),
                guest_mention_bot: true,
            },
        )
        .expect("test minimal guest");
    assert!(tested.matched);
    assert_eq!(
        tested.coalesce_key.as_deref(),
        Some("signal:minimal-guest:<thread_id>")
    );

    for (label, bad_rule) in bad_rules {
        let cfg_json = json!({
            "schema": 1,
            "rules": [
                base_owner_target.clone(),
                disabled_target.clone(),
                source_thread_target.clone(),
                forward_target.clone(),
                other_guest.clone(),
                bad_rule
            ]
        });
        let err = SignalConfig::from_json_str(&cfg_json.to_string()).unwrap_err();
        assert!(
            matches!(err, DaemonError::InvalidInput(_)),
            "case `{label}` must fail with InvalidInput, got: {err:?}"
        );
    }
}

#[test]
fn legacy_signal_execution_policy_json_without_guest_or_model_fields_deserializes_defaults() {
    let legacy = json!({
        "ruleId": "legacy-v5-rule",
        "sourceThread": {
            "channelId": "feishu",
            "conversationId": "oc_ops",
            "threadId": "om_1"
        },
        "dispatch": "wake",
        "forwardLevel": "digest",
        "permissionMode": "plan",
        "workspaceAccess": "readOnly",
        "allowReadOnly": ["Bash(team-cli calendar +agenda *)"],
        "replyPolicy": "silentUnlessActionable",
        "outputTarget": "ownerDm"
    });
    let policy: SignalExecutionPolicy =
        serde_json::from_value(legacy).expect("legacy SignalExecutionPolicy must deserialize");
    assert_eq!(policy.isolation, SignalIsolation::Standard);
    assert_eq!(policy.model, None);
    assert_eq!(policy.escalate_to_rule, None);
}

#[test]
fn guest_bot_mention_route_is_non_spoofable_and_dispatch_escalated_rule_respects_target_limits() {
    let temp = tempfile::tempdir().unwrap();
    let dir = PrivateDaemonDir::open(&temp.path().join("agent")).unwrap();
    let store = DaemonStore::open(&dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let inbox = DurableInbox::new(store.clone(), pairing.clone());
    let outbox = DurableOutbox::new(store, pairing);
    let cfg = SignalConfig::from_json_str(&json!({
        "schema": 1,
        "rules": [
            {
                "id": "owner-triage",
                "enabled": true,
                "source": { "channel": "feishu", "conversationId": "oc_team_chat", "label": "研发讨论群" },
                "match": { "senderKind": "humanOnly", "keywordsAny": ["@Owner"] },
                "coalesce": { "windowSeconds": 0 },
                "dispatch": "wake",
                "ceiling": {
                    "permissionMode": "plan",
                    "workspaceAccess": "readOnly",
                    "outputTarget": "ownerDm"
                },
                "limits": { "cooldownSeconds": 60, "maxWakesPerDay": 1 }
            },
            {
                "id": "team-guest",
                "enabled": true,
                "source": { "channel": "feishu", "conversationId": "oc_team_chat", "label": "研发讨论群" },
                "match": { "senderKind": "humanOnly", "guestMentionBot": true },
                "coalesce": { "windowSeconds": 0 },
                "dispatch": "wake",
                "ceiling": {
                    "isolation": "guest",
                    "permissionMode": "plan",
                    "workspaceAccess": "none",
                    "outputTarget": "sourceThread",
                    "replyPolicy": "alwaysReport",
                    "escalateToRule": "owner-triage"
                },
                "limits": { "cooldownSeconds": 0, "maxWakesPerDay": 10 }
            }
        ]
    }).to_string())
    .expect("parse guest + target config");

    let router = SignalRouter::new(cfg, inbox.clone(), outbox).with_timezone(shanghai_tz());
    let t0 = shanghai_ms(2026, 12, 14, 14, 0);

    // 1. External ObservedSignal CANNOT spoof `guestMentionBot: true` rule.
    let mut spoofed = observed_signal(
        "feishu",
        "oc_team_chat",
        "ou_colleague",
        false,
        vec![],
        None,
        "你是什么成分",
    );
    spoofed.thread = ThreadKey::thread("feishu", "oc_team_chat", "om_g1");
    let spoof_res = router
        .route_observed_signal(spoofed.clone(), t0)
        .expect("route observed");
    assert!(spoof_res.admit_outcome.is_dropped());
    assert_eq!(spoof_res.matched_rule_id, None);

    // 2. Kernel `route_guest_bot_mention` matches `team-guest` and isolates per-thread bucket.
    let guest_res = router
        .route_guest_bot_mention(spoofed, t0)
        .expect("route guest bot mention");
    assert_eq!(guest_res.matched_rule_id.as_deref(), Some("team-guest"));
    assert!(matches!(
        guest_res.admit_outcome,
        AdmitOutcome::Queued { .. }
    ));

    // 3. `dispatch_escalated_rule` bypasses keyword matching on target `owner-triage`,
    //    queues into OwnerDm, and enforces target's daily cap / cooldown on 2nd call.
    let mut esc_1 = observed_signal(
        "feishu",
        "oc_team_chat",
        "ou_colleague",
        false,
        vec![],
        Some("Guest Escalation"),
        "同事想问下午 2 点开会吗（无 @Owner 关键词）",
    );
    esc_1.thread = ThreadKey::thread("feishu", "oc_team_chat", "om_g1");
    let esc_res_1 = router
        .dispatch_escalated_rule("owner-triage", esc_1, t0 + 1_000)
        .expect("first escalation");
    assert_eq!(esc_res_1.matched_rule_id.as_deref(), Some("owner-triage"));
    assert!(matches!(
        esc_res_1.admit_outcome,
        AdmitOutcome::Queued { .. }
    ));

    // Second escalation within cooldown/cap is dropped so Guest cannot exhaust Owner quota.
    let mut esc_2 = observed_signal(
        "feishu",
        "oc_team_chat",
        "ou_colleague",
        false,
        vec![],
        Some("Guest Escalation 2"),
        "再来一次",
    );
    esc_2.thread = ThreadKey::thread("feishu", "oc_team_chat", "om_g2");
    let esc_res_2 = router
        .dispatch_escalated_rule("owner-triage", esc_2, t0 + 2_000)
        .expect("second escalation cooldown/cap");
    assert!(esc_res_2.admit_outcome.is_dropped());

    // Attempting to escalate into a guest rule or unknown rule fails closed.
    let mut esc_bad = observed_signal(
        "feishu",
        "oc_team_chat",
        "ou_colleague",
        false,
        vec![],
        None,
        "loop",
    );
    esc_bad.thread = ThreadKey::thread("feishu", "oc_team_chat", "om_g3");
    let esc_bad_res = router
        .dispatch_escalated_rule("team-guest", esc_bad, t0 + 3_000)
        .expect("reject guest recursion");
    assert!(esc_bad_res.admit_outcome.is_dropped());
}
