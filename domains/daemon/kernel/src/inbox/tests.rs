use pi_plugin::channel::{
    ApprovalAction, ChannelPrincipal, InboundEnvelope, InboundKind, InboxAdmitError, InboxSink,
    ReplyPolicy, ThreadKey,
};

use super::*;
use crate::{DaemonStore, PrivateDaemonDir};

#[test]
fn pairing_code_expires_after_ten_minute_ttl() {
    let sandbox = tempfile::tempdir().expect("create tempdir");
    let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open dir");
    let store = DaemonStore::open(&dir).expect("open store");
    let pairing = PairingService::new(store);

    let issued_at = 50_000;
    let code = pairing
        .issue_code("feishu", issued_at)
        .expect("issue 6-digit code");
    let dm = ThreadKey::new("feishu", "dm-user");

    assert!(
        !pairing
            .redeem_code(
                "feishu",
                "user-1",
                &dm,
                &code,
                issued_at + PAIRING_CODE_TTL_MS
            )
            .expect("expired redeem"),
        "code must expire right at 10-minute TTL boundary"
    );
    assert!(!pairing.is_owner("feishu", "user-1").expect("not owner"));
    assert_eq!(
        pairing.default_owner_route().expect("no default route"),
        None
    );
}

#[test]
fn pairing_code_invalidates_after_repeated_failed_guesses() {
    let sandbox = tempfile::tempdir().expect("create tempdir");
    let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open dir");
    let store = DaemonStore::open(&dir).expect("open store");
    let pairing = PairingService::new(store);

    let code = pairing.issue_code("feishu", 1_000).expect("issue code");
    let wrong_code = if code == "000000" { "999999" } else { "000000" };
    let attacker_dm = ThreadKey::new("feishu", "dm-attacker");

    for attempt in 0..MAX_PAIRING_CODE_ATTEMPTS {
        assert!(
            !pairing
                .redeem_code(
                    "feishu",
                    "attacker",
                    &attacker_dm,
                    wrong_code,
                    1_100 + attempt
                )
                .expect("wrong guess")
        );
    }

    let owner_dm = ThreadKey::new("feishu", "dm-owner");
    assert!(
        !pairing
            .redeem_code("feishu", "owner", &owner_dm, &code, 2_000)
            .expect("redeem after lockout"),
        "active pairing code must be invalidated once failed guesses reach MAX_PAIRING_CODE_ATTEMPTS"
    );
}

fn prompt_envelope(thread: ThreadKey, sender: ChannelPrincipal, text: &str) -> InboundEnvelope {
    InboundEnvelope::new(
        thread,
        sender,
        InboundKind::Prompt {
            text: text.to_owned(),
            attachments: Vec::new(),
            workspace_hint: None,
            reply_policy: ReplyPolicy::Conversational,
        },
    )
}

#[tokio::test]
async fn inbox_ignores_spoofed_owner_flag_and_drops_unallowlisted_non_owner_messages() {
    let sandbox = tempfile::tempdir().expect("create tempdir");
    let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
    let store = DaemonStore::open(&dir).expect("open store");
    let pairing = PairingService::new(store.clone());
    let inbox = DurableInbox::new(store, pairing.clone());

    // 1. Unpaired sender spoofing `is_verified_owner: true` in DM or group is downgraded & dropped.
    let spoofed_sender = ChannelPrincipal::new("user-mallory").with_verified_owner(true);
    let dm_thread = ThreadKey::new("feishu", "dm-mallory");
    let outcome = inbox
        .admit(
            prompt_envelope(dm_thread.clone(), spoofed_sender.clone(), "rm -rf /"),
            1_000,
        )
        .expect("admit spoofed message");
    assert!(
        matches!(outcome, AdmitOutcome::Dropped { .. }),
        "spoofed unpaired sender must be dropped, got: {outcome:?}"
    );
    assert_eq!(
        inbox.claim_next_ready(1_000, 4).expect("claim"),
        None,
        "dropped message must never queue a session run"
    );

    // Also verify via `InboxSink::admit` trait delegation that dropped returns ignored receipt,
    // and malformed empty channel_id maps to `InboxAdmitError::Rejected`.
    let sink_receipt = InboxSink::admit(
        &inbox,
        prompt_envelope(dm_thread, spoofed_sender.clone(), "still spoofed"),
    )
    .await
    .expect("sink admit");
    assert!(sink_receipt.ignored);

    let rejected_err = InboxSink::admit(
        &inbox,
        prompt_envelope(ThreadKey::new("  ", "conv"), spoofed_sender.clone(), "bad"),
    )
    .await
    .expect_err("empty channel_id must be rejected");
    assert!(matches!(rejected_err, InboxAdmitError::Rejected(_)));

    // 2. Issue 6-digit pairing code and intercept pairing message inside `admit`.
    let code = pairing
        .issue_code("feishu", 2_000)
        .expect("issue 6-digit pairing code");
    assert_eq!(code.len(), 6);
    assert!(code.bytes().all(|b| b.is_ascii_digit()));

    let owner_dm = ThreadKey::new("feishu", "dm-alice");
    let pair_outcome = inbox
        .admit(
            prompt_envelope(
                owner_dm.clone(),
                ChannelPrincipal::new("user-alice").with_verified_owner(false),
                &format!("  {code}  "),
            ),
            3_000,
        )
        .expect("admit pairing code message");
    assert!(
        matches!(
            pair_outcome,
            AdmitOutcome::Paired {
                ref channel_id,
                ref owner_user_id,
                ref default_route,
                ..
            } if channel_id == "feishu" && owner_user_id == "user-alice" && default_route == &owner_dm
        ),
        "active 6-digit code must pair owner, got: {pair_outcome:?}"
    );
    assert!(pairing.is_owner("feishu", "user-alice").expect("is_owner"));
    assert_eq!(
        pairing.default_owner_route().expect("default_owner_route"),
        Some(owner_dm.clone())
    );
    assert_eq!(
        inbox
            .claim_next_ready(3_000, 4)
            .expect("claim after pairing"),
        None,
        "pairing interception must not wake an LLM run"
    );
    assert!(
        !pairing
            .redeem_code(
                "feishu",
                "user-mallory",
                &ThreadKey::new("feishu", "dm-mallory"),
                &code,
                3_500,
            )
            .expect("second redeem"),
        "redeemed pairing code must be strictly one-time use"
    );

    // Paired owner is upgraded to verified owner even when adapter passes `is_verified_owner: false`.
    let owner_outcome = inbox
        .admit(
            prompt_envelope(
                owner_dm.clone(),
                ChannelPrincipal::new("user-alice").with_verified_owner(false),
                "check service health",
            ),
            4_000,
        )
        .expect("admit paired owner prompt");
    assert!(matches!(
        owner_outcome,
        AdmitOutcome::Queued {
            access_profile: AccessProfile::Owner {
                in_isolated_worktree: false,
                ..
            },
            ..
        }
    ));
    let owner_claim = inbox
        .claim_next_ready(4_000, 4)
        .expect("claim owner")
        .expect("owner claim present");
    assert!(owner_claim.envelopes[0].sender.is_verified_owner);
    inbox
        .complete_claim(&owner_claim.claim_id, 4_100)
        .expect("complete owner claim");

    // 3. After pairing Alice, Mallory spoofing `is_verified_owner: true` in any group or
    //    approval callback is STILL dropped.
    let group_thread = ThreadKey::new("feishu", "chat-random-group");
    let non_owner_prompt = inbox
        .admit(
            prompt_envelope(group_thread.clone(), spoofed_sender.clone(), "@bot help"),
            5_000,
        )
        .expect("admit non-owner group prompt");
    assert!(matches!(non_owner_prompt, AdmitOutcome::Dropped { .. }));

    let spoofed_approval = InboundEnvelope::new(
        group_thread,
        spoofed_sender,
        InboundKind::ApprovalDecision {
            approval_id: "appr-1".to_owned(),
            decision: ApprovalAction::Approve,
            actor_id: "user-mallory".to_owned(),
        },
    );
    let approval_outcome = inbox
        .admit(spoofed_approval, 6_100)
        .expect("admit spoofed approval");
    assert!(
        matches!(approval_outcome, AdmitOutcome::Dropped { .. }),
        "non-owner must never be allowed to submit ApprovalDecision"
    );
}

#[test]
fn inbox_dedupes_24h_keys_coalesces_burst_alerts_and_serializes_same_session_claims() {
    let sandbox = tempfile::tempdir().expect("create tempdir");
    let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
    let store = DaemonStore::open(&dir).expect("open store");
    let pairing = PairingService::new(store.clone());
    let inbox = DurableInbox::new(store, pairing.clone());

    let owner_dm = ThreadKey::new("webhook", "owner-main");
    let code = pairing.issue_code("webhook", 0).expect("issue code");
    assert!(
        pairing
            .redeem_code("webhook", "owner-1", &owner_dm, &code, 100)
            .expect("redeem code")
    );
    let owner = ChannelPrincipal::new("owner-1");

    // 1. 24-hour `dedupe_key` idempotency window.
    let first_deduped = inbox
        .admit(
            prompt_envelope(owner_dm.clone(), owner.clone(), "ping").with_dedupe_key("delivery-1"),
            1_000,
        )
        .expect("admit initial delivery-1");
    let first_receipt = first_deduped.receipt_id().unwrap().to_owned();

    let duplicate_within_24h = inbox
        .admit(
            prompt_envelope(owner_dm.clone(), owner.clone(), "ping retry")
                .with_dedupe_key("delivery-1"),
            1_000 + DEDUPE_TTL_MS - 1,
        )
        .expect("admit duplicate within 24h");
    assert_eq!(
        duplicate_within_24h,
        AdmitOutcome::Deduplicated {
            receipt_id: first_receipt.clone(),
        }
    );
    let dedupe_claim = inbox
        .claim_next_ready(1_000 + DEDUPE_TTL_MS - 1, 4)
        .expect("claim deduped")
        .expect("single claim");
    assert_eq!(dedupe_claim.event_id, first_receipt);
    assert_eq!(
        inbox
            .claim_next_ready(1_000 + DEDUPE_TTL_MS - 1, 4)
            .expect("no duplicate second row"),
        None
    );
    inbox
        .complete_claim(&dedupe_claim.claim_id, 1_000 + DEDUPE_TTL_MS)
        .expect("complete deduped claim");

    // After 24h TTL expires, the same `dedupe_key` is accepted again.
    let after_24h = inbox
        .admit(
            prompt_envelope(owner_dm.clone(), owner.clone(), "ping next day")
                .with_dedupe_key("delivery-1"),
            1_000 + DEDUPE_TTL_MS + 1,
        )
        .expect("admit after 24h expiry");
    assert!(matches!(after_24h, AdmitOutcome::Queued { .. }));
    let next_day_claim = inbox
        .claim_next_ready(1_000 + DEDUPE_TTL_MS + 1, 4)
        .expect("claim next day")
        .expect("next day claim");
    inbox
        .complete_claim(&next_day_claim.claim_id, 1_000 + DEDUPE_TTL_MS + 2)
        .expect("complete next day claim");

    // 2. 3 `Alert`s sharing `coalesce_key` within 15s fold into 1 `InboxClaim` batch.
    let alert_thread = ThreadKey::new("webhook", "ci-alerts");
    let t0 = 100_000_000;
    let make_alert = |job: &str| {
        InboundEnvelope::new(
            alert_thread.clone(),
            owner.clone(),
            InboundKind::Alert {
                title: format!("CI job failed: {job}"),
                body: format!("{job} exited with code 1"),
                coalesce_key: Some("ci:pi-rs:pr-482".to_owned()),
                workspace_hint: Some("pi-rs".to_owned()),
            },
        )
    };

    let a1 = inbox.admit(make_alert("lint"), t0).expect("admit alert 1");
    let batch_receipt = a1.receipt_id().unwrap().to_owned();
    assert!(
        matches!(a1, AdmitOutcome::Queued { ready_at_ms, .. } if ready_at_ms == t0 + DEFAULT_ALERT_COALESCE_WINDOW_MS)
    );

    let a2 = inbox
        .admit(make_alert("unit-test"), t0 + 5_000)
        .expect("admit alert 2");
    assert_eq!(
        a2,
        AdmitOutcome::Coalesced {
            receipt_id: batch_receipt.clone(),
            access_profile: AccessProfile::owner(),
            batch_len: 2,
            ready_at_ms: t0 + DEFAULT_ALERT_COALESCE_WINDOW_MS,
        }
    );

    let a3 = inbox
        .admit(make_alert("clippy"), t0 + 12_000)
        .expect("admit alert 3");
    assert_eq!(
        a3,
        AdmitOutcome::Coalesced {
            receipt_id: batch_receipt.clone(),
            access_profile: AccessProfile::owner(),
            batch_len: 3,
            ready_at_ms: t0 + DEFAULT_ALERT_COALESCE_WINDOW_MS,
        }
    );

    // Still inside the 15s debounce window -> not claimable yet.
    assert_eq!(
        inbox
            .claim_next_ready(t0 + DEFAULT_ALERT_COALESCE_WINDOW_MS - 1, 4)
            .expect("before 15s window"),
        None
    );

    // At t0 + 15s -> folds into 1 single InboxClaim batch with all 3 alerts in order!
    let alert_claim = inbox
        .claim_next_ready(t0 + DEFAULT_ALERT_COALESCE_WINDOW_MS, 4)
        .expect("claim coalesced batch")
        .expect("coalesced batch ready");
    assert_eq!(alert_claim.event_id, batch_receipt);
    assert_eq!(alert_claim.coalesce_key.as_deref(), Some("ci:pi-rs:pr-482"));
    assert_eq!(alert_claim.envelopes.len(), 3);
    inbox
        .complete_claim(
            &alert_claim.claim_id,
            t0 + DEFAULT_ALERT_COALESCE_WINDOW_MS + 100,
        )
        .expect("complete alert batch");

    // 3. 2 concurrent `Prompt`s on the same `ThreadKey` yield 1 active claim while
    //    different `ThreadKey`s claim in parallel up to `max_active = 4`.
    //    Also include colon-bearing `conversation_id` vs `thread_id` to prove injective keying.
    let t1 = 200_000_000;
    let thread_a = ThreadKey::new("webhook", "group-dev:topic-a");
    let thread_b = ThreadKey::thread("webhook", "group-dev", "topic-a");
    let thread_c = ThreadKey::thread("webhook", "group-dev", "topic-c");
    let thread_d = ThreadKey::thread("webhook", "group-dev", "topic-d");
    let thread_e = ThreadKey::thread("webhook", "group-dev", "topic-e");

    inbox
        .admit(prompt_envelope(thread_a.clone(), owner.clone(), "a-1"), t1)
        .expect("admit a-1");
    inbox
        .admit(prompt_envelope(thread_b.clone(), owner.clone(), "b-1"), t1)
        .expect("admit b-1");
    inbox
        .admit(prompt_envelope(thread_c.clone(), owner.clone(), "c-1"), t1)
        .expect("admit c-1");
    inbox
        .admit(prompt_envelope(thread_d.clone(), owner.clone(), "d-1"), t1)
        .expect("admit d-1");
    inbox
        .admit(prompt_envelope(thread_e.clone(), owner.clone(), "e-1"), t1)
        .expect("admit e-1");

    let claim_1 = inbox
        .claim_next_ready(t1, 4)
        .expect("claim 1")
        .expect("claim 1 some");
    // Arrive `a-2` while `claim_1` (`a-1`) already holds the active lease on `thread_a`.
    inbox
        .admit(prompt_envelope(thread_a.clone(), owner.clone(), "a-2"), t1)
        .expect("admit a-2");
    let claim_2 = inbox
        .claim_next_ready(t1, 4)
        .expect("claim 2")
        .expect("claim 2 some");
    let claim_3 = inbox
        .claim_next_ready(t1, 4)
        .expect("claim 3")
        .expect("claim 3 some");
    let claim_4 = inbox
        .claim_next_ready(t1, 4)
        .expect("claim 4")
        .expect("claim 4 some");

    assert_eq!(claim_1.thread, thread_a);
    assert_eq!(claim_2.thread, thread_b);
    assert_eq!(claim_3.thread, thread_c);
    assert_eq!(claim_4.thread, thread_d);
    assert!(
        matches!(
            &claim_1.envelopes[0].kind,
            InboundKind::Prompt { text, .. } if text == "a-1"
        ),
        "first prompt on thread_a must run first"
    );

    // `max_active = 4` ceiling reached -> `thread_e` and `a-2` must wait.
    assert_eq!(inbox.claim_next_ready(t1, 4).expect("claim 5 capped"), None);

    // Even when `thread_b` finishes (active = 3 < 4), `a-2` on `thread_a` MUST NOT start
    // while `claim_1` on `thread_a` is still active; `thread_e` claims the free slot instead!
    inbox
        .complete_claim(&claim_2.claim_id, t1 + 50)
        .expect("complete b-1");
    let claim_5 = inbox
        .claim_next_ready(t1 + 50, 4)
        .expect("claim 5 after b-1")
        .expect("thread_e claims free slot");
    assert_eq!(claim_5.thread, thread_e);

    // Free another slot (`thread_c`): active = 3 < 4, and the ONLY pending item is `a-2` on `thread_a`.
    // Since `claim_1` on `thread_a` is still active, `claim_next_ready` must return `None`!
    inbox
        .complete_claim(&claim_3.claim_id, t1 + 60)
        .expect("complete c-1");
    assert_eq!(
        inbox
            .claim_next_ready(t1 + 60, 4)
            .expect("a-2 still serialized behind a-1"),
        None
    );

    // Once `claim_1` (`a-1`) completes, `a-2` on `thread_a` becomes immediately claimable!
    inbox
        .complete_claim(&claim_1.claim_id, t1 + 70)
        .expect("complete a-1");
    let claim_a2 = inbox
        .claim_next_ready(t1 + 70, 4)
        .expect("claim a-2")
        .expect("a-2 now claimable");
    assert_eq!(claim_a2.thread, thread_a);
    assert!(matches!(
        &claim_a2.envelopes[0].kind,
        InboundKind::Prompt { text, .. } if text == "a-2"
    ));

    // 4. Simulate daemon crash with `claim_4`, `claim_5`, `claim_a2` still active (`claimed`),
    //    then verify `recover_orphaned_claims` transitions all 3 back to ready recovery state.
    let recovered = inbox
        .recover_orphaned_claims(t1 + 500)
        .expect("recover orphaned claims");
    assert_eq!(recovered, 3);

    let reclaimed = inbox
        .claim_next_ready(t1 + 500, 4)
        .expect("reclaim after crash")
        .expect("reclaimed item");
    assert!(reclaimed.recovered_from_crash);
    assert_eq!(reclaimed.attempt_count, 2);
}

#[tokio::test]
async fn concurrent_tasks_claiming_same_thread_never_double_lease() {
    let sandbox = tempfile::tempdir().expect("create tempdir");
    let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
    let store = DaemonStore::open(&dir).expect("open store");
    let pairing = PairingService::new(store.clone());
    let inbox = DurableInbox::new(store, pairing);

    let hot_thread = ThreadKey::new("local", "hot-session");
    for idx in 0..8 {
        inbox
            .admit_trusted(
                prompt_envelope(
                    hot_thread.clone(),
                    ChannelPrincipal::new("owner"),
                    &format!("msg-{idx}"),
                ),
                1_000 + idx,
            )
            .expect("admit_trusted");
    }

    let mut tasks = Vec::new();
    for _ in 0..8 {
        let inbox = inbox.clone();
        tasks.push(tokio::spawn(async move {
            inbox.claim_next_ready(2_000, 4).expect("claim_next_ready")
        }));
    }

    let mut claimed = Vec::new();
    for task in tasks {
        if let Some(claim) = task.await.expect("join claim task") {
            claimed.push(claim);
        }
    }
    assert_eq!(
        claimed.len(),
        1,
        "concurrent tasks targeting the same ThreadKey must yield at most 1 active lease"
    );
}

#[test]
fn inbox_drops_unrouted_observed_signal_even_for_paired_owner() {
    let sandbox = tempfile::tempdir().expect("create tempdir");
    let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
    let store = DaemonStore::open(&dir).expect("open store");
    let pairing = PairingService::new(store.clone());
    let inbox = DurableInbox::new(store, pairing.clone());

    let thread = ThreadKey::new("local-webhook", "ci");
    pairing
        .bind_owner("local-webhook", "local-owner", &thread, true, 1_000)
        .expect("bind owner");

    let outcome = inbox
        .admit(
            InboundEnvelope::new(
                thread,
                ChannelPrincipal::new("local-owner").with_verified_owner(true),
                InboundKind::ObservedSignal {
                    title: Some("Signal".to_owned()),
                    body: "must not become a prompt".to_owned(),
                    sender_is_bot: true,
                    sender_ids: vec!["local-owner".to_owned()],
                    message_type: Some("webhook".to_owned()),
                    source_label: Some("ci".to_owned()),
                },
            ),
            2_000,
        )
        .expect("admit ObservedSignal");

    assert_eq!(
        outcome,
        AdmitOutcome::Dropped {
            reason: "unrouted observed signal".to_owned(),
        }
    );
    assert_eq!(inbox.claim_next_ready(2_000, 4).expect("claim"), None);
    let counts = inbox.queue_counts().expect("queue counts");
    assert_eq!(counts.pending, 0);
    assert_eq!(counts.claimed, 0);
    assert_eq!(counts.completed, 0);
}

#[test]
fn claim_next_ready_coalesces_same_thread_prompt_backlog_without_crossing_control_or_approval() {
    use pi_plugin::channel::{ApprovalAction, ControlAction};

    let sandbox = tempfile::tempdir().expect("create tempdir");
    let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
    let store = DaemonStore::open(&dir).expect("open store");
    let pairing = PairingService::new(store.clone());
    let inbox = DurableInbox::new(store, pairing.clone());

    let thread = ThreadKey::new("feishu", "oc_dm");
    let other_thread = ThreadKey::new("feishu", "oc_other");
    let owner = ChannelPrincipal::new("ou_owner");
    pairing
        .bind_owner("feishu", "ou_owner", &thread, true, 1_000)
        .expect("bind owner");

    // 1. First prompt starts running immediately (`claim_1`).
    let t0 = 10_000;
    inbox
        .admit(prompt_envelope(thread.clone(), owner.clone(), "p-1"), t0)
        .expect("admit p-1");
    let claim_1 = inbox
        .claim_next_ready(t0, 2)
        .expect("claim p-1")
        .expect("p-1 active");
    assert_eq!(claim_1.envelopes.len(), 1);

    // 2. While `p-1` is running, 2 follow-up prompts arrive, followed by an ApprovalDecision,
    //    followed by another prompt.
    inbox
        .admit(
            prompt_envelope(thread.clone(), owner.clone(), "p-2").with_dedupe_key("msg-p2"),
            t0 + 100,
        )
        .expect("admit p-2");
    inbox
        .admit(
            prompt_envelope(thread.clone(), owner.clone(), "p-3").with_dedupe_key("msg-p3"),
            t0 + 200,
        )
        .expect("admit p-3");
    inbox
        .admit(
            InboundEnvelope::new(
                thread.clone(),
                owner.clone(),
                InboundKind::ApprovalDecision {
                    approval_id: "appr-1".to_owned(),
                    decision: ApprovalAction::Approve,
                    actor_id: "ou_owner".to_owned(),
                },
            )
            .with_dedupe_key("msg-appr"),
            t0 + 300,
        )
        .expect("admit approval");
    inbox
        .admit(
            prompt_envelope(thread.clone(), owner.clone(), "p-4").with_dedupe_key("msg-p4"),
            t0 + 400,
        )
        .expect("admit p-4");
    inbox
        .admit(
            InboundEnvelope::new(
                thread.clone(),
                owner.clone(),
                InboundKind::Control {
                    action: ControlAction::AdoptSession {
                        session_id: "sess-x".to_owned(),
                    },
                },
            ),
            t0 + 500,
        )
        .expect("admit control");
    inbox
        .admit(
            prompt_envelope(other_thread.clone(), owner.clone(), "other-1"),
            t0 + 600,
        )
        .expect("admit other");

    // While `p-1` holds the lease, nothing on `thread` can be claimed.
    inbox.complete_claim(&claim_1.claim_id, t0 + 1_000).unwrap();

    // Next claim coalesces ONLY `[p-2, p-3]` and stops right before `ApprovalDecision`.
    let claim_2 = inbox
        .claim_next_ready(t0 + 1_000, 2)
        .expect("claim batch")
        .expect("batch present");
    assert_eq!(claim_2.thread, thread);
    let texts: Vec<&str> = claim_2
        .envelopes
        .iter()
        .map(|e| match &e.kind {
            InboundKind::Prompt { text, .. } => text.as_str(),
            other => panic!("unexpected envelope in prompt batch: {other:?}"),
        })
        .collect();
    assert_eq!(texts, vec!["p-2", "p-3"]);

    // Claimed count MUST be 1 (not 2), so `other_thread` still gets the 2nd concurrency slot!
    assert_eq!(inbox.queue_counts().unwrap().claimed, 1);
    let claim_other = inbox
        .claim_next_ready(t0 + 1_000, 2)
        .expect("claim other")
        .expect("other thread gets 2nd slot");
    assert_eq!(claim_other.thread, other_thread);
    inbox
        .complete_claim(&claim_other.claim_id, t0 + 1_100)
        .unwrap();

    // Simulate crash recovery of the merged batch: `p-2` and `p-3` stay intact on the single row!
    assert!(
        inbox
            .release_claim_for_recovery(&claim_2.claim_id, t0 + 1_200)
            .unwrap()
    );
    let reclaimed = inbox
        .claim_next_ready(t0 + 1_200, 2)
        .unwrap()
        .expect("reclaimed merged batch");
    assert!(reclaimed.recovered_from_crash);
    assert_eq!(reclaimed.envelopes.len(), 2);
    inbox
        .complete_claim(&reclaimed.claim_id, t0 + 1_300)
        .unwrap();

    // Next claim is `ApprovalDecision` alone (not merged with `p-4`).
    let claim_3 = inbox
        .claim_next_ready(t0 + 1_300, 2)
        .unwrap()
        .expect("approval claim");
    assert_eq!(claim_3.envelopes.len(), 1);
    assert!(matches!(
        claim_3.envelopes[0].kind,
        InboundKind::ApprovalDecision { .. }
    ));
    inbox.complete_claim(&claim_3.claim_id, t0 + 1_400).unwrap();

    // Next claim is `p-4` alone (stops before `Control::AdoptSession`).
    let claim_4 = inbox
        .claim_next_ready(t0 + 1_400, 2)
        .unwrap()
        .expect("p-4 claim");
    assert_eq!(claim_4.envelopes.len(), 1);
    assert!(matches!(
        &claim_4.envelopes[0].kind,
        InboundKind::Prompt { text, .. } if text == "p-4"
    ));
    inbox.complete_claim(&claim_4.claim_id, t0 + 1_500).unwrap();

    // Finally `Control::AdoptSession`.
    let claim_5 = inbox
        .claim_next_ready(t0 + 1_500, 2)
        .unwrap()
        .expect("control claim");
    assert!(matches!(
        claim_5.envelopes[0].kind,
        InboundKind::Control {
            action: ControlAction::AdoptSession { .. }
        }
    ));
}

#[test]
fn prompt_debounce_coalesces_idle_burst_without_reordering_past_intervening_events() {
    use pi_plugin::channel::ApprovalAction;

    let sandbox = tempfile::tempdir().expect("create tempdir");
    let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
    let store = DaemonStore::open(&dir).expect("open store");
    let pairing = PairingService::new(store.clone());
    let inbox = DurableInbox::new(store, pairing.clone());

    let thread = ThreadKey::new("feishu", "oc_dm");
    let owner = ChannelPrincipal::new("ou_owner");
    pairing
        .bind_owner("feishu", "ou_owner", &thread, true, 1_000)
        .expect("bind owner");

    let t0 = 50_000;
    let o1 = inbox
        .admit_with_prompt_debounce(
            prompt_envelope(thread.clone(), owner.clone(), "m-1"),
            1_000,
            t0,
        )
        .unwrap();
    assert!(matches!(o1, AdmitOutcome::Queued { ready_at_ms, .. } if ready_at_ms == t0 + 1_000));
    let o2 = inbox
        .admit_with_prompt_debounce(
            prompt_envelope(thread.clone(), owner.clone(), "m-2"),
            1_000,
            t0 + 400,
        )
        .unwrap();
    assert!(matches!(
        o2,
        AdmitOutcome::Coalesced {
            batch_len: 2,
            ready_at_ms,
            ..
        } if ready_at_ms == t0 + 1_000
    ));

    // Intervening approval arrives at t0 + 500 (`ready_at_ms = t0 + 500`).
    inbox
        .admit(
            InboundEnvelope::new(
                thread.clone(),
                owner.clone(),
                InboundKind::ApprovalDecision {
                    approval_id: "appr-2".to_owned(),
                    decision: ApprovalAction::Approve,
                    actor_id: "ou_owner".to_owned(),
                },
            ),
            t0 + 500,
        )
        .unwrap();

    // Prompt `m-3` arrives at t0 + 600 — must NOT merge backward across the approval!
    let o3 = inbox
        .admit_with_prompt_debounce(
            prompt_envelope(thread.clone(), owner.clone(), "m-3"),
            1_000,
            t0 + 600,
        )
        .unwrap();
    assert!(matches!(o3, AdmitOutcome::Queued { .. }));

    // Before t0 + 1_000 only the approval is ready.
    let c1 = inbox.claim_next_ready(t0 + 700, 4).unwrap().unwrap();
    assert!(matches!(
        c1.envelopes[0].kind,
        InboundKind::ApprovalDecision { .. }
    ));
    inbox.complete_claim(&c1.claim_id, t0 + 750).unwrap();

    // At t0 + 1_000 `[m-1, m-2]` is ready while `m-3` (`ready_at_ms = t0 + 1_600`) waits.
    let c2 = inbox.claim_next_ready(t0 + 1_000, 4).unwrap().unwrap();
    assert_eq!(c2.envelopes.len(), 2);
    inbox.complete_claim(&c2.claim_id, t0 + 1_050).unwrap();
    assert_eq!(inbox.claim_next_ready(t0 + 1_599, 4).unwrap(), None);

    let c3 = inbox.claim_next_ready(t0 + 1_600, 4).unwrap().unwrap();
    assert_eq!(c3.envelopes.len(), 1);
}
