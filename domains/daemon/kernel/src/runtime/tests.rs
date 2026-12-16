mod supervisor_tests {
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use pi_plugin::AbortHandle;

    use super::super::supervisor::*;
    use crate::DaemonError;

    #[tokio::test]
    async fn supervisor_restarts_transient_worker_exit_with_backoff_but_stops_on_fatal_storage_code()
     {
        // Verify exact default exponential backoff schedule: 1s, 2s, 4s, 8s, 16s, 30s (capped at 30s).
        let default_opts = SupervisorOptions::default();
        let default_schedule: Vec<u64> = (1..=7)
            .map(|n| default_opts.backoff_for_failure(n).as_secs())
            .collect();
        assert_eq!(default_schedule, vec![1, 2, 4, 8, 16, 30, 30]);

        // Run fast deterministic supervision (`base = 1ms`, `max = 30ms`):
        // Attempts 1..=6 exit transiently (`1, 2, 4, 8, 16, 30ms`), Attempt 7 exits with `EXIT_FATAL_STORAGE` (78)
        // and MUST stop immediately without scheduling a 7th backoff or an 8th attempt!
        let observed_backoffs_ms = Arc::new(Mutex::new(Vec::new()));
        let attempts = Arc::new(Mutex::new(Vec::new()));

        let opts = SupervisorOptions::default()
            .with_backoff(Duration::from_millis(1), Duration::from_millis(30))
            .with_healthy_reset_window(Duration::from_secs(10))
            .with_backoff_observer({
                let sink = Arc::clone(&observed_backoffs_ms);
                move |consecutive, delay| {
                    sink.lock()
                        .unwrap()
                        .push((consecutive, delay.as_millis() as u64));
                }
            });

        let (_abort, signal) = AbortHandle::new();
        let err = run_supervisor_with_options(opts, signal, {
            let attempts = Arc::clone(&attempts);
            move |attempt| {
                let attempts = Arc::clone(&attempts);
                async move {
                    attempts.lock().unwrap().push(attempt);
                    if attempt <= 6 {
                        WorkerExit::from_exit_code(1, Some(format!("transient crash #{attempt}")))
                    } else {
                        WorkerExit::from_exit_code(
                            EXIT_FATAL_STORAGE,
                            Some("SQLite state.db corrupt".to_owned()),
                        )
                    }
                }
            }
        })
        .await
        .expect_err("fatal storage code must terminate supervisor with FatalStorage");

        assert!(
            err.is_fatal_storage(),
            "expected FatalStorage error, got: {err:?}"
        );
        assert_eq!(*attempts.lock().unwrap(), vec![1, 2, 3, 4, 5, 6, 7]);
        assert_eq!(
            *observed_backoffs_ms.lock().unwrap(),
            vec![(1, 1), (2, 2), (3, 4), (4, 8), (5, 16), (6, 30)],
            "supervisor must apply exponential backoff 1,2,4,8,16,30 and stop immediately on fatal storage"
        );
    }

    #[tokio::test]
    async fn supervisor_resets_backoff_after_healthy_window_and_stops_on_clean_or_already_running()
    {
        let observed_backoffs_ms = Arc::new(Mutex::new(Vec::new()));
        let opts = SupervisorOptions::default()
            .with_backoff(Duration::from_millis(2), Duration::from_millis(30))
            .with_healthy_reset_window(Duration::from_millis(15))
            .with_backoff_observer({
                let sink = Arc::clone(&observed_backoffs_ms);
                move |consecutive, delay| {
                    sink.lock()
                        .unwrap()
                        .push((consecutive, delay.as_millis() as u64));
                }
            });

        let (_abort, signal) = AbortHandle::new();
        run_supervisor_with_options(opts, signal, |attempt| async move {
            match attempt {
                1 => WorkerExit::from_result(Err(DaemonError::TransientStorage("err-1".into()))),
                2 => WorkerExit::from_result(Err(DaemonError::TransientStorage("err-2".into()))),
                3 => {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    WorkerExit::from_result(Err(DaemonError::TransientStorage(
                        "err-after-healthy".into(),
                    )))
                }
                _ => WorkerExit::CleanShutdown,
            }
        })
        .await
        .expect("clean shutdown on attempt 4 must return Ok(())");

        assert_eq!(
            *observed_backoffs_ms.lock().unwrap(),
            vec![(1, 2), (2, 4), (1, 2)],
            "healthy run >= healthy_reset_window must reset consecutive backoff to base"
        );

        let already_err = run_supervisor(|_attempt| async move {
            WorkerExit::from_result(Err(DaemonError::AlreadyRunning {
                lock_path: PathBuf::from("/tmp/daemon.lock"),
            }))
        })
        .await
        .expect_err("AlreadyRunning must stop immediately without restarting");
        assert!(already_err.is_already_running());
    }

    #[tokio::test]
    async fn supervisor_stops_immediately_without_retrying_on_invalid_input() {
        let attempts = Arc::new(Mutex::new(Vec::new()));
        let observed_backoffs = Arc::new(Mutex::new(Vec::new()));
        let opts = SupervisorOptions::default()
            .with_backoff(Duration::from_millis(1), Duration::from_millis(30))
            .with_max_restarts(5)
            .with_backoff_observer({
                let sink = Arc::clone(&observed_backoffs);
                move |consecutive, delay| {
                    sink.lock().unwrap().push((consecutive, delay));
                }
            });

        let (_abort, signal) = AbortHandle::new();
        let err = run_supervisor_with_options(opts, signal, {
            let attempts = Arc::clone(&attempts);
            move |attempt| {
                let attempts = Arc::clone(&attempts);
                async move {
                    attempts.lock().unwrap().push(attempt);
                    WorkerExit::from_result(Err(DaemonError::InvalidInput(
                        "native plugin uses ABI 44; host requires ABI 45".to_owned(),
                    )))
                }
            }
        })
        .await
        .expect_err("InvalidInput must terminate supervisor immediately");

        assert!(
            matches!(err, DaemonError::InvalidInput(ref msg) if msg.contains("ABI 45")),
            "expected InvalidInput error, got: {err:?}"
        );
        assert_eq!(
            *attempts.lock().unwrap(),
            vec![1],
            "InvalidInput must fail fast on attempt 1 without retry loop"
        );
        assert!(
            observed_backoffs.lock().unwrap().is_empty(),
            "InvalidInput must never schedule backoff retries"
        );
    }
}

mod webhook_channel_tests {
    use std::net::SocketAddr;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use pi_plugin::channel::{
        ChannelPluginDriver, ChannelPrincipal, ChannelRuntimeContext, InboundKind, InboxReceipt,
        OutboundLevel, ThreadContextMessage, ThreadKey,
    };
    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    use super::super::webhook_channel::*;
    use crate::{
        DaemonError, DaemonStore, DurableInbox, DurableOutbox, OutboxDispatcher,
        OutboxEnqueueRequest, PairingService, PrivateDaemonDir, RunOutboxContext,
    };

    async fn send_http_post(
        addr: SocketAddr,
        path: &str,
        bearer: Option<&str>,
        body: &serde_json::Value,
    ) -> (u16, String) {
        let payload = serde_json::to_vec(body).expect("serialize request body");
        let auth_header = match bearer {
            Some(token) => format!("Authorization: Bearer {token}\r\n"),
            None => String::new(),
        };
        let request = format!(
            "POST {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\n{auth_header}Content-Length: {}\r\nConnection: close\r\n\r\n",
            payload.len()
        );

        let mut stream = TcpStream::connect(addr).await.expect("connect loopback");
        stream
            .write_all(request.as_bytes())
            .await
            .expect("write headers");
        stream.write_all(&payload).await.expect("write body");
        stream.flush().await.expect("flush request");

        let mut raw = Vec::new();
        stream
            .read_to_end(&mut raw)
            .await
            .expect("read http response");
        let text = String::from_utf8_lossy(&raw);
        let (head, resp_body) = text
            .split_once("\r\n\r\n")
            .expect("HTTP response header/body separator");
        let status_line = head.lines().next().expect("HTTP status line");
        let code: u16 = status_line
            .split_whitespace()
            .nth(1)
            .expect("HTTP status code")
            .parse()
            .expect("parse u16 status code");
        (code, resp_body.to_owned())
    }

    #[tokio::test]
    async fn local_webhook_channel_authenticates_bearer_and_roundtrips_through_channel_driver() {
        let sandbox = tempfile::tempdir().expect("create tempdir");
        let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
        let store = DaemonStore::open(&dir).expect("open store");
        let pairing = PairingService::new(store.clone());
        let inbox = DurableInbox::new(store.clone(), pairing.clone());
        let outbox = DurableOutbox::new(store, pairing.clone());
        let dispatcher = OutboxDispatcher::new(outbox.clone());

        // Non-loopback bind address is rejected upfront.
        let public_bind_err = LocalWebhookChannelPlugin::new(
            LocalWebhookOptions::loopback("secret").with_bind_addr("0.0.0.0:9988".parse().unwrap()),
        );
        assert!(
            matches!(public_bind_err, Err(DaemonError::InvalidInput(_))),
            "non-loopback bind_addr must be rejected"
        );

        let t0 = pi_utils::time::unix_timestamp_ms();
        let webhook_thread = ThreadKey::new(LOCAL_WEBHOOK_CHANNEL_ID, "ci-pipeline");
        pairing
            .bind_owner(
                LOCAL_WEBHOOK_CHANNEL_ID,
                "local-owner",
                &webhook_thread,
                true,
                t0,
            )
            .expect("bind local-webhook owner");

        let callback_captured = Arc::new(Mutex::new(Vec::new()));
        let plugin = Arc::new(
            LocalWebhookChannelPlugin::new(LocalWebhookOptions::loopback(
                "super-secret-bearer-token",
            ))
            .expect("construct local-webhook")
            .with_delivery_callback({
                let sink = Arc::clone(&callback_captured);
                move |delivery| {
                    sink.lock().unwrap().push(delivery.clone());
                }
            }),
        );

        let driver = ChannelPluginDriver::new(vec![plugin.clone()]).expect("build channel driver");
        driver
            .start_all(ChannelRuntimeContext::new(Arc::new(inbox.clone())))
            .await;

        let addr = tokio::time::timeout(Duration::from_secs(2), plugin.wait_until_listening())
            .await
            .expect("local-webhook must start listening");

        // 1. Missing and wrong Bearer tokens are rejected with 401 Unauthorized.
        let (no_auth_status, _) = send_http_post(
            addr,
            "/v1/inbox/ci-pipeline",
            None,
            &json!({ "title": "Unauthorized", "body": "should be rejected" }),
        )
        .await;
        assert_eq!(no_auth_status, 401);

        let (wrong_auth_status, _) = send_http_post(
            addr,
            "/v1/inbox/ci-pipeline",
            Some("wrong-token"),
            &json!({ "title": "Wrong token", "body": "should be rejected" }),
        )
        .await;
        assert_eq!(wrong_auth_status, 401);
        assert_eq!(
            inbox
                .claim_next_ready(pi_utils::time::unix_timestamp_ms(), 4)
                .expect("claim after unauthorized"),
            None
        );

        // 2. Valid Bearer token admits inbound event into DurableInbox and returns receipt.
        let (ok_status, resp_json) = send_http_post(
            addr,
            "/v1/inbox/ci-pipeline",
            Some("super-secret-bearer-token"),
            &json!({
                "text": "Investigate failed deploy #812",
                "dedupeKey": "deploy-812",
                "externalMessageId": "wh-msg-812"
            }),
        )
        .await;
        assert!(
            ok_status == 200 || ok_status == 202,
            "expected 200/202, got {ok_status}: {resp_json}"
        );
        let receipt: InboxReceipt = serde_json::from_str(&resp_json).expect("decode InboxReceipt");
        assert!(!receipt.receipt_id.is_empty());
        assert!(!receipt.ignored);

        let now_ms = pi_utils::time::unix_timestamp_ms();
        let claim = inbox
            .claim_next_ready(now_ms, 4)
            .expect("claim admitted webhook event")
            .expect("claim must exist");
        assert_eq!(claim.thread, webhook_thread);
        assert!(matches!(
            claim.envelopes[0].kind,
            InboundKind::Prompt { ref text, .. } if text == "Investigate failed deploy #812"
        ));

        // 3. Round-trip outbound delivery through Outbox -> OutboxDispatcher -> ChannelPluginDriver -> LocalWebhookChannelPlugin.
        let run_ctx = RunOutboxContext::from_claim(&claim);
        outbox
            .finalize_run_output(
                &run_ctx,
                Some("Root cause: missing DB migration 042 on staging."),
                now_ms + 10,
            )
            .expect("finalize conversational webhook reply");
        outbox
            .enqueue(
                OutboxEnqueueRequest::to_default_owner(
                    OutboundLevel::Urgent,
                    "Rollback recommended for deploy #812.",
                )
                .with_title("Deploy #812 Triage"),
                now_ms + 20,
            )
            .expect("enqueue urgent follow-up");

        let report = dispatcher
            .dispatch_due(&driver, now_ms + 20)
            .await
            .expect("dispatch webhook outbox");
        assert_eq!(report.delivered, 2);

        let captured = plugin.deliveries();
        assert_eq!(captured.len(), 2);
        assert_eq!(captured[0].target, webhook_thread);
        assert_eq!(captured[0].level, OutboundLevel::DirectReply);
        assert_eq!(
            captured[0].body,
            "Root cause: missing DB migration 042 on staging."
        );
        assert_eq!(captured[1].level, OutboundLevel::Urgent);
        assert_eq!(captured[1].body, "Rollback recommended for deploy #812.");
        assert_eq!(callback_captured.lock().unwrap().len(), 2);

        inbox
            .complete_claim(&claim.claim_id, now_ms + 30)
            .expect("complete claim");
        driver.shutdown(Duration::from_secs(2)).await;
        assert_eq!(
            plugin.local_addr(),
            None,
            "bound_addr must reset after graceful shutdown"
        );
    }

    #[tokio::test]
    async fn webhook_excludes_dropped_and_deduplicated_prompts_from_thread_history_and_bounds_buffers()
     {
        let sandbox = tempfile::tempdir().expect("create tempdir");
        let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
        let store = DaemonStore::open(&dir).expect("open store");
        let pairing = PairingService::new(store.clone());
        let inbox = DurableInbox::new(store, pairing.clone());

        let webhook_thread = ThreadKey::new(LOCAL_WEBHOOK_CHANNEL_ID, "ci-pipeline");
        pairing
            .bind_owner(
                LOCAL_WEBHOOK_CHANNEL_ID,
                "local-owner",
                &webhook_thread,
                true,
                pi_utils::time::unix_timestamp_ms(),
            )
            .expect("bind owner");

        let plugin = Arc::new(
            LocalWebhookChannelPlugin::new(LocalWebhookOptions::loopback("secret-xyz"))
                .expect("construct plugin"),
        );
        let driver = ChannelPluginDriver::new(vec![plugin.clone()]).expect("build driver");
        driver
            .start_all(ChannelRuntimeContext::new(Arc::new(inbox)))
            .await;
        let addr = tokio::time::timeout(Duration::from_secs(2), plugin.wait_until_listening())
            .await
            .expect("listening");

        // 1. Unallowlisted non-owner prompt is dropped by `DurableInbox` (`ignored: true`)
        //    and MUST NOT pollute `thread_history`.
        let (drop_status, drop_body) = send_http_post(
            addr,
            "/v1/inbox/ci-pipeline",
            Some("secret-xyz"),
            &json!({
                "senderId": "unpaired-mallory",
                "text": "spoofed non-owner message"
            }),
        )
        .await;
        assert_eq!(drop_status, 202);
        let drop_receipt: InboxReceipt = serde_json::from_str(&drop_body).unwrap();
        assert!(drop_receipt.ignored);

        let (_abort, signal) = pi_plugin::AbortHandle::new();
        let history_after_drop = driver
            .read_thread_context(&webhook_thread, 50, signal.clone())
            .await
            .expect("read thread history after dropped prompt");
        assert!(
            history_after_drop.is_empty(),
            "dropped prompts must not be recorded in thread_history, got: {history_after_drop:?}"
        );

        // 2. Duplicate prompt with same `dedupeKey` (`deduplicated: true`) MUST NOT be recorded twice.
        for _ in 0..2 {
            let (status, _) = send_http_post(
                addr,
                "/v1/inbox/ci-pipeline",
                Some("secret-xyz"),
                &json!({
                    "text": "once-only prompt",
                    "dedupeKey": "dedupe-key-1"
                }),
            )
            .await;
            assert_eq!(status, 202);
        }
        let history_after_dup = driver
            .read_thread_context(&webhook_thread, 50, signal)
            .await
            .expect("read thread history after duplicate prompt");
        assert_eq!(
            history_after_dup.len(),
            1,
            "deduplicated prompt replay must not duplicate thread_history entries"
        );

        // 3. Thread history ring buffer caps at `MAX_WEBHOOK_THREAD_HISTORY`, evicting oldest first.
        let mut overflow = Vec::with_capacity(MAX_WEBHOOK_THREAD_HISTORY + 10);
        for idx in 0..(MAX_WEBHOOK_THREAD_HISTORY + 10) {
            overflow.push(ThreadContextMessage {
                external_message_id: format!("seed-{idx}"),
                sender: ChannelPrincipal::new("local-owner"),
                text: format!("msg-{idx}"),
                timestamp_ms: Some(idx as i64),
            });
        }
        plugin.seed_thread_context(webhook_thread.clone(), overflow);
        let (_abort2, signal2) = pi_plugin::AbortHandle::new();
        let bounded = driver
            .read_thread_context(&webhook_thread, MAX_WEBHOOK_THREAD_HISTORY + 50, signal2)
            .await
            .expect("read bounded thread context");
        assert_eq!(bounded.len(), MAX_WEBHOOK_THREAD_HISTORY);
        assert_eq!(bounded[0].external_message_id, "seed-10");

        driver.shutdown(Duration::from_secs(2)).await;
    }

    #[tokio::test]
    async fn webhook_signals_endpoint_requires_bearer_emits_observed_signal_and_keeps_legacy_inbox_unchanged()
     {
        use async_trait::async_trait;
        use pi_plugin::channel::{InboundEnvelope, InboxAdmitError, InboxSink};

        struct RecordingInbox {
            inner: DurableInbox,
            captured: Mutex<Vec<InboundEnvelope>>,
        }

        #[async_trait]
        impl InboxSink for RecordingInbox {
            async fn admit(
                &self,
                envelope: InboundEnvelope,
            ) -> Result<InboxReceipt, InboxAdmitError> {
                self.captured.lock().unwrap().push(envelope.clone());
                InboxSink::admit(&self.inner, envelope).await
            }
        }

        let sandbox = tempfile::tempdir().expect("create tempdir");
        let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
        let store = DaemonStore::open(&dir).expect("open store");
        let pairing = PairingService::new(store.clone());
        let inbox = DurableInbox::new(store, pairing.clone());

        let webhook_thread = ThreadKey::new(LOCAL_WEBHOOK_CHANNEL_ID, "ci");
        pairing
            .bind_owner(
                LOCAL_WEBHOOK_CHANNEL_ID,
                "local-owner",
                &webhook_thread,
                true,
                pi_utils::time::unix_timestamp_ms(),
            )
            .expect("bind local-webhook owner");

        let recording = Arc::new(RecordingInbox {
            inner: inbox.clone(),
            captured: Mutex::new(Vec::new()),
        });

        let plugin = Arc::new(
            LocalWebhookChannelPlugin::new(LocalWebhookOptions::loopback("signal-secret"))
                .expect("construct local-webhook"),
        );
        let driver = ChannelPluginDriver::new(vec![plugin.clone()]).expect("build channel driver");
        driver
            .start_all(ChannelRuntimeContext::new(recording.clone()))
            .await;

        let addr = tokio::time::timeout(Duration::from_secs(2), plugin.wait_until_listening())
            .await
            .expect("local-webhook must start listening");

        // 1. Unauthenticated / wrong Bearer requests to `/v1/signals/{source}` return 401.
        let (no_auth_status, _) = send_http_post(
            addr,
            "/v1/signals/ci",
            None,
            &json!({ "body": "unauthorized signal" }),
        )
        .await;
        assert_eq!(no_auth_status, 401);

        let (wrong_auth_status, _) = send_http_post(
            addr,
            "/v1/signals/ci",
            Some("wrong-secret"),
            &json!({ "body": "wrong secret signal" }),
        )
        .await;
        assert_eq!(wrong_auth_status, 401);
        assert!(recording.captured.lock().unwrap().is_empty());

        // 2. Empty/whitespace signal body is rejected with 400 Bad Request.
        let (empty_status, _) = send_http_post(
            addr,
            "/v1/signals/ci",
            Some("signal-secret"),
            &json!({ "title": "Only title", "body": "   " }),
        )
        .await;
        assert_eq!(empty_status, 400);
        assert!(recording.captured.lock().unwrap().is_empty());

        // 3. Valid Bearer POST `/v1/signals/ci` emits untrusted `InboundKind::ObservedSignal`
        //    and fails closed with 202 `{ "status": "dropped", "ignored": true }` when dropped
        //    by `DurableInbox`.
        let (sig_status, sig_resp) = send_http_post(
            addr,
            "/v1/signals/ci",
            Some("signal-secret"),
            &json!({
                "title": "Pipeline #42 failed",
                "body": "cargo test failed in pi-daemon-kernel",
                "senderId": "ci-bot",
                "senderIsBot": true,
                "sourceLabel": "CI Pipeline",
                "dedupeKey": "sig-42"
            }),
        )
        .await;
        assert_eq!(
            sig_status, 202,
            "unexpected status {sig_status}: {sig_resp}"
        );
        let sig_json: serde_json::Value =
            serde_json::from_str(&sig_resp).expect("decode signal response JSON");
        assert_eq!(sig_json["status"], "dropped");
        assert_eq!(sig_json["ignored"], true);
        assert_eq!(sig_json["deduplicated"], false);
        assert_eq!(sig_json["coalesced"], false);

        {
            let captured = recording.captured.lock().unwrap();
            assert_eq!(captured.len(), 1);
            let env = &captured[0];
            assert_eq!(env.thread, webhook_thread);
            assert_eq!(env.sender.external_user_id, "ci-bot");
            assert!(!env.sender.is_verified_owner);
            assert_eq!(env.dedupe_key.as_deref(), Some("sig-42"));
            assert_eq!(
                env.kind,
                InboundKind::ObservedSignal {
                    title: Some("Pipeline #42 failed".to_owned()),
                    body: "cargo test failed in pi-daemon-kernel".to_owned(),
                    sender_is_bot: true,
                    sender_ids: vec!["ci-bot".to_owned()],
                    message_type: Some("webhook".to_owned()),
                    source_label: Some("CI Pipeline".to_owned()),
                }
            );
        }
        assert_eq!(
            inbox
                .claim_next_ready(pi_utils::time::unix_timestamp_ms(), 4)
                .expect("claim after dropped signal"),
            None,
            "dropped ObservedSignal must never enqueue an inbox claim"
        );

        // 4. Even if `senderId` names the paired owner or is omitted, `/v1/signals/ci` keeps
        //    `is_verified_owner = false` and still fails closed in `DurableInbox`.
        let (owner_spoof_status, owner_spoof_resp) = send_http_post(
            addr,
            "/v1/signals/ci",
            Some("signal-secret"),
            &json!({
                "senderId": "local-owner",
                "body": "minimal signal"
            }),
        )
        .await;
        assert_eq!(owner_spoof_status, 202);
        let owner_spoof_json: serde_json::Value = serde_json::from_str(&owner_spoof_resp).unwrap();
        assert_eq!(owner_spoof_json["status"], "dropped");
        assert_eq!(owner_spoof_json["ignored"], true);

        let (omitted_sender_status, omitted_sender_resp) = send_http_post(
            addr,
            "/v1/signals/ci",
            Some("signal-secret"),
            &json!({ "body": "anonymous webhook ping" }),
        )
        .await;
        assert_eq!(omitted_sender_status, 202);
        let omitted_json: serde_json::Value = serde_json::from_str(&omitted_sender_resp).unwrap();
        assert_eq!(omitted_json["status"], "dropped");
        {
            let captured = recording.captured.lock().unwrap();
            assert_eq!(captured.len(), 3);
            assert!(!captured[1].sender.is_verified_owner);
            assert!(!captured[2].sender.is_verified_owner);
            assert!(!captured[2].sender.external_user_id.trim().is_empty());
            assert_eq!(
                captured[2].kind,
                InboundKind::ObservedSignal {
                    title: None,
                    body: "anonymous webhook ping".to_owned(),
                    sender_is_bot: false,
                    sender_ids: Vec::new(),
                    message_type: Some("webhook".to_owned()),
                    source_label: None,
                }
            );
        }

        // 5. Legacy `POST /v1/inbox/ci` with `{ "title", "body" }` stays 100% unchanged and
        //    emits trusted `InboundKind::Alert`.
        let (legacy_status, legacy_resp) = send_http_post(
            addr,
            "/v1/inbox/ci",
            Some("signal-secret"),
            &json!({
                "title": "Disk Full",
                "body": "/var/log at 95%"
            }),
        )
        .await;
        assert_eq!(legacy_status, 202, "legacy inbox failed: {legacy_resp}");
        let legacy_receipt: InboxReceipt =
            serde_json::from_str(&legacy_resp).expect("decode legacy InboxReceipt");
        assert!(!legacy_receipt.ignored);
        assert!(!legacy_receipt.receipt_id.is_empty());

        let claim = inbox
            .claim_next_ready(pi_utils::time::unix_timestamp_ms(), 4)
            .expect("claim legacy alert")
            .expect("legacy alert must be queued");
        assert_eq!(claim.thread, webhook_thread);
        assert!(matches!(
            &claim.envelopes[0].kind,
            InboundKind::Alert { title, body, .. }
                if title == "Disk Full" && body == "/var/log at 95%"
        ));

        driver.shutdown(Duration::from_secs(2)).await;
    }

    #[tokio::test]
    async fn webhook_signals_endpoint_maps_queued_coalesced_deduplicated_and_dropped_statuses() {
        use std::collections::VecDeque;

        use async_trait::async_trait;
        use pi_plugin::channel::{InboundEnvelope, InboxAdmitError, InboxSink};

        struct ScriptedInbox {
            receipts: Mutex<VecDeque<InboxReceipt>>,
        }

        #[async_trait]
        impl InboxSink for ScriptedInbox {
            async fn admit(
                &self,
                _envelope: InboundEnvelope,
            ) -> Result<InboxReceipt, InboxAdmitError> {
                Ok(self
                    .receipts
                    .lock()
                    .unwrap()
                    .pop_front()
                    .unwrap_or_else(InboxReceipt::ignored))
            }
        }

        let scripted = Arc::new(ScriptedInbox {
            receipts: Mutex::new(VecDeque::from([
                InboxReceipt::accepted("rcpt-queued"),
                InboxReceipt {
                    receipt_id: "rcpt-coalesced".to_owned(),
                    deduplicated: false,
                    coalesced: true,
                    ignored: false,
                    sync_reply: None,
                },
                InboxReceipt {
                    receipt_id: "rcpt-dedup".to_owned(),
                    deduplicated: true,
                    coalesced: false,
                    ignored: false,
                    sync_reply: None,
                },
                InboxReceipt::ignored(),
            ])),
        });

        let plugin = Arc::new(
            LocalWebhookChannelPlugin::new(LocalWebhookOptions::loopback("status-secret"))
                .expect("construct local-webhook"),
        );
        let driver = ChannelPluginDriver::new(vec![plugin.clone()]).expect("build channel driver");
        driver.start_all(ChannelRuntimeContext::new(scripted)).await;

        let addr = tokio::time::timeout(Duration::from_secs(2), plugin.wait_until_listening())
            .await
            .expect("local-webhook must start listening");

        for (expected_status, expected_id, expected_flags) in [
            ("queued", "rcpt-queued", (false, false, false)),
            ("coalesced", "rcpt-coalesced", (false, true, false)),
            ("deduplicated", "rcpt-dedup", (true, false, false)),
            ("dropped", "", (false, false, true)),
        ] {
            let (code, raw) = send_http_post(
                addr,
                "/v1/signals/ci",
                Some("status-secret"),
                &json!({ "body": "signal payload" }),
            )
            .await;
            assert_eq!(code, 202);
            let parsed: serde_json::Value = serde_json::from_str(&raw).unwrap();
            assert_eq!(parsed["status"], expected_status);
            assert_eq!(parsed["receiptId"], expected_id);
            assert_eq!(parsed["deduplicated"], expected_flags.0);
            assert_eq!(parsed["coalesced"], expected_flags.1);
            assert_eq!(parsed["ignored"], expected_flags.2);
            let receipt: InboxReceipt =
                serde_json::from_str(&raw).expect("response must also decode as InboxReceipt");
            assert_eq!(receipt.receipt_id, expected_id);
        }

        driver.shutdown(Duration::from_secs(2)).await;
    }
}

mod engine_tests {
    use std::path::PathBuf;
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use pi_plugin::channel::{
        ChannelPrincipal, ControlAction, InboundEnvelope, InboundKind, InboxSink, ThreadKey,
    };
    use tokio::sync::Notify;

    use super::super::*;

    #[derive(Default)]
    struct InterruptSpyHost {
        interrupted_targets: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl DaemonSessionHost for InterruptSpyHost {
        async fn execute_claim(&self, claim: InboxClaim) -> Result<HostClaimOutcome, DaemonError> {
            Ok(HostClaimOutcome {
                claim_id: claim.claim_id,
                thread: claim.thread,
                session_id: "sess-spy".to_owned(),
                session_jsonl_path: None,
                active_cwd: PathBuf::from("/tmp"),
                active_workspace: None,
                deferred_for_approval: false,
                diagnostics: Vec::new(),
            })
        }

        async fn evict_idle_sessions(&self) -> usize {
            0
        }

        fn active_in_memory_session_count(&self) -> usize {
            0
        }

        fn thread_for_session(&self, _session_id: &str) -> Option<ThreadKey> {
            None
        }

        async fn list_sessions(
            &self,
            _now_ms: i64,
        ) -> Result<Vec<DaemonSessionSummary>, DaemonError> {
            Ok(Vec::new())
        }

        async fn session_snapshot(
            &self,
            target: &str,
            _now_ms: i64,
        ) -> Result<DaemonSessionSnapshot, DaemonError> {
            Err(DaemonError::InvalidInput(format!("unknown {target}")))
        }

        async fn steer_or_resolve_idle_session(
            &self,
            target: &str,
            _text: &str,
        ) -> Result<(String, ThreadKey, bool), DaemonError> {
            Err(DaemonError::InvalidInput(format!("unknown {target}")))
        }

        async fn interrupt_session(&self, target: &str) -> Result<(String, bool), DaemonError> {
            self.interrupted_targets
                .lock()
                .unwrap()
                .push(target.to_owned());
            Ok(("sess-spy".to_owned(), true))
        }

        async fn release_session_lease(
            &self,
            target: &str,
        ) -> Result<SessionLeaseRelease, DaemonError> {
            Err(DaemonError::InvalidInput(format!("unknown {target}")))
        }

        async fn handoff_session(
            &self,
            thread: &ThreadKey,
            session_id_or_path: &str,
        ) -> Result<DaemonHandoffReport, DaemonError> {
            Ok(DaemonHandoffReport {
                session_id: session_id_or_path.to_owned(),
                thread: thread.clone(),
                session_jsonl_path: PathBuf::from("/tmp/spy.jsonl"),
            })
        }

        fn list_worktrees(&self) -> Result<Vec<DaemonWorktreeInfo>, DaemonError> {
            Ok(Vec::new())
        }

        fn prune_worktrees(
            &self,
            _max_idle_ms: i64,
        ) -> Result<Vec<DaemonWorktreeInfo>, DaemonError> {
            Ok(Vec::new())
        }

        async fn shutdown(&self) -> Result<(), DaemonError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn notifying_inbox_sink_guards_interrupt_behind_auth_and_dedupe_and_trims_target() {
        let sandbox = tempfile::tempdir().expect("tempdir");
        let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
        let store = DaemonStore::open(&dir).expect("open store");
        let pairing = PairingService::new(store.clone());
        pairing
            .bind_owner(
                "feishu",
                "ou_owner",
                &ThreadKey::new("feishu", "oc_dm"),
                true,
                1_000,
            )
            .expect("bind owner");

        let host = Arc::new(InterruptSpyHost::default());
        let sink = NotifyingInboxSink::new(
            DurableInbox::new(store.clone(), pairing.clone()),
            DurableOutbox::new(store, pairing),
            host.clone(),
            Arc::new(Notify::new()),
            1_000,
            Arc::new(ChannelPluginDriver::empty()),
            None,
        );

        // 1. Non-owner ControlAction::Interrupt MUST be dropped and NEVER invoke `host.interrupt_session`.
        let non_owner_interrupt = InboundEnvelope::new(
            ThreadKey::thread("feishu", "oc_grp", "om_root_1"),
            ChannelPrincipal::new("ou_mallory").with_verified_owner(true),
            InboundKind::Control {
                action: ControlAction::Interrupt,
            },
        )
        .with_dedupe_key("ev-non-owner-stop");
        let receipt = sink
            .admit(non_owner_interrupt)
            .await
            .expect("admit non-owner");
        assert!(receipt.ignored, "non-owner interrupt must be ignored");
        assert!(
            host.interrupted_targets.lock().unwrap().is_empty(),
            "non-owner interrupt must NEVER call host.interrupt_session"
        );

        // 2. Owner-authorized queued ControlAction::Interrupt with surrounding whitespace trims
        //    channel_id, conversation_id, and thread_id before calling `host.interrupt_session`.
        let owner_interrupt = InboundEnvelope::new(
            ThreadKey::thread("  feishu  ", "  oc_grp  ", "  om_root_1  "),
            ChannelPrincipal::new("ou_owner"),
            InboundKind::Control {
                action: ControlAction::Interrupt,
            },
        )
        .with_dedupe_key("ev-owner-stop-1");
        let receipt = sink
            .admit(owner_interrupt.clone())
            .await
            .expect("admit owner");
        assert!(!receipt.ignored && !receipt.deduplicated);
        assert_eq!(
            *host.interrupted_targets.lock().unwrap(),
            vec!["feishu:oc_grp:om_root_1".to_owned()]
        );

        // 3. Deduplicated retry of the same owner interrupt MUST NOT invoke `host.interrupt_session` again.
        let dup_receipt = sink.admit(owner_interrupt).await.expect("admit duplicate");
        assert!(dup_receipt.deduplicated);
        assert_eq!(
            host.interrupted_targets.lock().unwrap().len(),
            1,
            "deduplicated interrupt must NEVER invoke host.interrupt_session again"
        );

        // 4. Owner-authorized interrupt with whitespace-only thread_id omits empty thread suffix.
        let dm_interrupt = InboundEnvelope::new(
            ThreadKey {
                channel_id: " feishu ".to_owned(),
                conversation_id: " oc_dm ".to_owned(),
                thread_id: Some("   ".to_owned()),
            },
            ChannelPrincipal::new("ou_owner"),
            InboundKind::Control {
                action: ControlAction::Interrupt,
            },
        )
        .with_dedupe_key("ev-owner-stop-2");
        let dm_receipt = sink.admit(dm_interrupt).await.expect("admit dm interrupt");
        assert!(!dm_receipt.ignored && !dm_receipt.deduplicated);
        assert_eq!(
            *host.interrupted_targets.lock().unwrap(),
            vec![
                "feishu:oc_grp:om_root_1".to_owned(),
                "feishu:oc_dm".to_owned()
            ]
        );
    }

    struct ControlSpyHost {
        control_calls: Mutex<Vec<(ThreadKey, ControlAction, DaemonControlContext, i64)>>,
        reply_to_return: Mutex<pi_plugin::channel::ControlReply>,
        delay: Duration,
    }

    impl ControlSpyHost {
        fn new(reply: pi_plugin::channel::ControlReply) -> Self {
            Self {
                control_calls: Mutex::new(Vec::new()),
                reply_to_return: Mutex::new(reply),
                delay: Duration::ZERO,
            }
        }

        fn with_delay(mut self, delay: Duration) -> Self {
            self.delay = delay;
            self
        }

        fn calls(&self) -> Vec<(ThreadKey, ControlAction, DaemonControlContext, i64)> {
            self.control_calls.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl DaemonSessionHost for ControlSpyHost {
        async fn execute_claim(&self, claim: InboxClaim) -> Result<HostClaimOutcome, DaemonError> {
            Ok(HostClaimOutcome {
                claim_id: claim.claim_id,
                thread: claim.thread,
                session_id: "sess-control-spy".to_owned(),
                session_jsonl_path: None,
                active_cwd: PathBuf::from("/tmp"),
                active_workspace: None,
                deferred_for_approval: false,
                diagnostics: Vec::new(),
            })
        }

        async fn evict_idle_sessions(&self) -> usize {
            0
        }

        fn active_in_memory_session_count(&self) -> usize {
            0
        }

        fn thread_for_session(&self, _session_id: &str) -> Option<ThreadKey> {
            None
        }

        async fn list_sessions(
            &self,
            _now_ms: i64,
        ) -> Result<Vec<DaemonSessionSummary>, DaemonError> {
            Ok(Vec::new())
        }

        async fn session_snapshot(
            &self,
            target: &str,
            _now_ms: i64,
        ) -> Result<DaemonSessionSnapshot, DaemonError> {
            Err(DaemonError::InvalidInput(format!("unknown {target}")))
        }

        async fn steer_or_resolve_idle_session(
            &self,
            target: &str,
            _text: &str,
        ) -> Result<(String, ThreadKey, bool), DaemonError> {
            Err(DaemonError::InvalidInput(format!("unknown {target}")))
        }

        async fn interrupt_session(&self, _target: &str) -> Result<(String, bool), DaemonError> {
            Ok(("sess-control-spy".to_owned(), false))
        }

        async fn release_session_lease(
            &self,
            target: &str,
        ) -> Result<SessionLeaseRelease, DaemonError> {
            Err(DaemonError::InvalidInput(format!("unknown {target}")))
        }

        async fn handoff_session(
            &self,
            thread: &ThreadKey,
            session_id_or_path: &str,
        ) -> Result<DaemonHandoffReport, DaemonError> {
            Ok(DaemonHandoffReport {
                session_id: session_id_or_path.to_owned(),
                thread: thread.clone(),
                session_jsonl_path: PathBuf::from("/tmp/spy.jsonl"),
            })
        }

        fn list_worktrees(&self) -> Result<Vec<DaemonWorktreeInfo>, DaemonError> {
            Ok(Vec::new())
        }

        fn prune_worktrees(
            &self,
            _max_idle_ms: i64,
        ) -> Result<Vec<DaemonWorktreeInfo>, DaemonError> {
            Ok(Vec::new())
        }

        async fn handle_control_action(
            &self,
            thread: &ThreadKey,
            action: ControlAction,
            ctx: &DaemonControlContext,
            now_ms: i64,
        ) -> Result<pi_plugin::channel::ControlReply, DaemonError> {
            self.control_calls
                .lock()
                .unwrap()
                .push((thread.clone(), action, ctx.clone(), now_ms));
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            Ok(self.reply_to_return.lock().unwrap().clone())
        }

        async fn shutdown(&self) -> Result<(), DaemonError> {
            Ok(())
        }
    }

    fn sample_panel(badge: &str) -> pi_plugin::channel::ControlPanel {
        use pi_plugin::channel::{
            ControlPanel, ControlPanelButton, ControlPanelRow, OutboundButtonStyle,
        };

        ControlPanel {
            title: "Pi Control Panel".to_owned(),
            badge: Some(badge.to_owned()),
            summary_markdown: "Mode: auto".to_owned(),
            rows: vec![ControlPanelRow::Buttons {
                label: Some("Mode".to_owned()),
                buttons: vec![ControlPanelButton {
                    action_id: "panel:mode".to_owned(),
                    value: Some("bypass".to_owned()),
                    label: "Bypass".to_owned(),
                    style: OutboundButtonStyle::Danger,
                    active: false,
                }],
            }],
        }
    }

    #[tokio::test]
    async fn non_owner_panel_action_and_command_are_ignored_with_zero_host_calls() {
        use pi_plugin::channel::{ControlReply, ControlToast, ControlToastLevel};

        let sandbox = tempfile::tempdir().expect("tempdir");
        let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
        let store = DaemonStore::open(&dir).expect("open store");
        let pairing = PairingService::new(store.clone());
        pairing
            .bind_owner(
                "feishu",
                "ou_owner",
                &ThreadKey::new("feishu", "oc_dm"),
                true,
                1_000,
            )
            .expect("bind owner");

        let host = Arc::new(ControlSpyHost::new(ControlReply {
            toast: Some(ControlToast {
                level: ControlToastLevel::Success,
                message: "ok".to_owned(),
            }),
            updated_panel: Some(sample_panel("auto")),
            fallback_markdown: Some("ok".to_owned()),
        }));
        let inbox = DurableInbox::new(store.clone(), pairing.clone());
        let outbox = DurableOutbox::new(store, pairing);
        let sink = NotifyingInboxSink::new(
            inbox.clone(),
            outbox.clone(),
            host.clone(),
            Arc::new(Notify::new()),
            1_000,
            Arc::new(ChannelPluginDriver::empty()),
            None,
        );

        let non_owner_panel = InboundEnvelope::new(
            ThreadKey::new("feishu", "oc_group"),
            ChannelPrincipal::new("ou_mallory").with_verified_owner(true),
            InboundKind::Control {
                action: ControlAction::PanelAction {
                    action_id: "panel:mode".to_owned(),
                    value: Some("bypass".to_owned()),
                },
            },
        )
        .with_dedupe_key("non-owner-panel-1");
        let panel_receipt = sink
            .admit(non_owner_panel)
            .await
            .expect("admit non-owner panel");
        assert!(panel_receipt.ignored);
        assert!(panel_receipt.sync_reply.is_none());

        let non_owner_cmd = InboundEnvelope::new(
            ThreadKey::new("feishu", "oc_group"),
            ChannelPrincipal::new("ou_mallory").with_verified_owner(true),
            InboundKind::Control {
                action: ControlAction::Command {
                    command: "/panel".to_owned(),
                },
            },
        )
        .with_dedupe_key("non-owner-cmd-1");
        let cmd_receipt = sink
            .admit(non_owner_cmd)
            .await
            .expect("admit non-owner command");
        assert!(cmd_receipt.ignored);
        assert!(cmd_receipt.sync_reply.is_none());

        assert!(
            host.calls().is_empty(),
            "non-owner control actions must NEVER invoke host.handle_control_action"
        );
        assert_eq!(inbox.claim_next_ready(10_000, 4).unwrap(), None);
        assert!(outbox.list_records().unwrap().is_empty());
    }

    #[tokio::test]
    async fn owner_panel_action_returns_sync_reply_without_enqueuing_inbox_and_deduplicates_within_60s()
     {
        use pi_plugin::channel::{ControlReply, ControlToast, ControlToastLevel};

        let sandbox = tempfile::tempdir().expect("tempdir");
        let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
        let store = DaemonStore::open(&dir).expect("open store");
        let pairing = PairingService::new(store.clone());
        let owner_dm = ThreadKey::new("feishu", "oc_dm");
        pairing
            .bind_owner("feishu", "ou_owner", &owner_dm, true, 1_000)
            .expect("bind owner");

        let expected_reply = ControlReply {
            toast: Some(ControlToast {
                level: ControlToastLevel::Success,
                message: "Switched to bypass".to_owned(),
            }),
            updated_panel: Some(sample_panel("bypass")),
            fallback_markdown: Some("Switched".to_owned()),
        };
        let host = Arc::new(ControlSpyHost::new(expected_reply.clone()));
        let inbox = DurableInbox::new(store.clone(), pairing.clone());
        let outbox = DurableOutbox::new(store, pairing);
        let sink = NotifyingInboxSink::new(
            inbox.clone(),
            outbox.clone(),
            host.clone(),
            Arc::new(Notify::new()),
            5_000,
            Arc::new(ChannelPluginDriver::empty()),
            None,
        );

        let env = InboundEnvelope::new(
            owner_dm.clone(),
            ChannelPrincipal::new("ou_owner"),
            InboundKind::Control {
                action: ControlAction::PanelAction {
                    action_id: "panel:mode".to_owned(),
                    value: Some("bypass".to_owned()),
                },
            },
        )
        .with_dedupe_key("panel-act-1");

        let r1 = sink.admit(env.clone()).await.expect("admit owner panel");
        assert!(!r1.ignored);
        assert!(!r1.deduplicated);
        assert!(!r1.receipt_id.is_empty());
        assert_eq!(r1.sync_reply.as_ref(), Some(&expected_reply));
        assert_eq!(host.calls().len(), 1);
        assert_eq!(host.calls()[0].2.started_at_ms, 5_000);
        assert_eq!(host.calls()[0].2.channel_generation, 1);
        assert_eq!(host.calls()[0].2.default_owner_route, Some(owner_dm));
        assert_eq!(inbox.claim_next_ready(10_000, 4).unwrap(), None);
        assert!(outbox.list_records().unwrap().is_empty());

        // Replay within 60s returns deduplicated without calling host again.
        let r2 = sink
            .admit(env.clone())
            .await
            .expect("admit duplicate panel");
        assert!(r2.deduplicated);
        assert_eq!(r2.receipt_id, r1.receipt_id);
        assert!(r2.sync_reply.is_none());
        assert_eq!(host.calls().len(), 1);

        // After 60s TTL expires, same dedupe_key is admitted again.
        let future_ms = pi_utils::time::unix_timestamp_ms() + 61_000;
        let r3 = sink
            .admit_with_now_ms(env, future_ms)
            .await
            .expect("admit after ttl");
        assert!(!r3.deduplicated);
        assert_eq!(r3.sync_reply.as_ref(), Some(&expected_reply));
        assert_eq!(host.calls().len(), 2);
    }

    #[tokio::test]
    async fn owner_control_command_enqueues_outbox_panel_directly_without_inbox_claim() {
        use pi_plugin::channel::ControlReply;

        let sandbox = tempfile::tempdir().expect("tempdir");
        let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
        let store = DaemonStore::open(&dir).expect("open store");
        let pairing = PairingService::new(store.clone());
        let owner_dm = ThreadKey::new("feishu", "oc_dm");
        pairing
            .bind_owner("feishu", "ou_owner", &owner_dm, true, 1_000)
            .expect("bind owner");

        let panel = sample_panel("auto");
        let host = Arc::new(ControlSpyHost::new(ControlReply {
            toast: None,
            updated_panel: Some(panel.clone()),
            fallback_markdown: Some("**Control Panel**\nMode: auto".to_owned()),
        }));
        let inbox = DurableInbox::new(store.clone(), pairing.clone());
        let outbox = DurableOutbox::new(store, pairing);
        let wake_notify = Arc::new(Notify::new());
        let sink = NotifyingInboxSink::new(
            inbox.clone(),
            outbox.clone(),
            host.clone(),
            wake_notify.clone(),
            2_000,
            Arc::new(ChannelPluginDriver::empty()),
            None,
        );

        let notified = wake_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let cmd_env = InboundEnvelope::new(
            owner_dm.clone(),
            ChannelPrincipal::new("ou_owner"),
            InboundKind::Control {
                action: ControlAction::Command {
                    command: "/panel".to_owned(),
                },
            },
        )
        .with_external_message_id("om_cmd_1")
        .with_dedupe_key("cmd-panel-1");

        let receipt = sink.admit(cmd_env).await.expect("admit owner command");
        assert!(!receipt.ignored);
        assert!(!receipt.deduplicated);
        assert!(receipt.sync_reply.is_none());
        assert_eq!(host.calls().len(), 1);
        assert_eq!(inbox.claim_next_ready(10_000, 4).unwrap(), None);

        tokio::time::timeout(Duration::from_millis(200), notified)
            .await
            .expect("wake_notify must be signalled for outbox dispatch");

        let outbox_records = outbox.list_records().unwrap();
        assert_eq!(outbox_records.len(), 1);
        assert_eq!(outbox_records[0].target.as_ref(), Some(&owner_dm));
        assert_eq!(outbox_records[0].level, OutboundLevel::DirectReply);
        assert_eq!(outbox_records[0].body, "**Control Panel**\nMode: auto");
        assert_eq!(
            outbox_records[0].reply_to_message_id.as_deref(),
            Some("om_cmd_1")
        );
        assert_eq!(outbox_records[0].control_panel.as_ref(), Some(&panel));
    }

    #[tokio::test]
    async fn slow_control_action_times_out_within_2_5s_returning_warning_toast() {
        use pi_plugin::channel::{ControlReply, ControlToastLevel};

        let sandbox = tempfile::tempdir().expect("tempdir");
        let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
        let store = DaemonStore::open(&dir).expect("open store");
        let pairing = PairingService::new(store.clone());
        let owner_dm = ThreadKey::new("feishu", "oc_dm");
        pairing
            .bind_owner("feishu", "ou_owner", &owner_dm, true, 1_000)
            .expect("bind owner");

        let host = Arc::new(
            ControlSpyHost::new(ControlReply::default()).with_delay(Duration::from_secs(5)),
        );
        let sink = NotifyingInboxSink::new(
            DurableInbox::new(store.clone(), pairing.clone()),
            DurableOutbox::new(store, pairing),
            host,
            Arc::new(Notify::new()),
            1_000,
            Arc::new(ChannelPluginDriver::empty()),
            None,
        );

        let env = InboundEnvelope::new(
            owner_dm,
            ChannelPrincipal::new("ou_owner"),
            InboundKind::Control {
                action: ControlAction::PanelAction {
                    action_id: "panel:refresh".to_owned(),
                    value: None,
                },
            },
        );

        let started = std::time::Instant::now();
        let receipt = sink.admit(env).await.expect("admit slow panel action");
        let elapsed = started.elapsed();

        assert!(
            elapsed >= Duration::from_millis(2_400) && elapsed < Duration::from_secs(4),
            "timeout should fire at ~2.5s (took {elapsed:?})"
        );
        let reply = receipt.sync_reply.expect("timeout must return sync_reply");
        assert!(reply.updated_panel.is_none());
        let toast = reply.toast.expect("timeout must return warning toast");
        assert_eq!(toast.level, ControlToastLevel::Warning);
        assert_eq!(toast.message, "控制指令处理超时，请稍后重试");
    }

    #[tokio::test]
    async fn daemon_engine_wires_log_writer_and_dispatches_control_command_end_to_end() {
        use pi_plugin::channel::{ChannelLogLevel, ChannelPlugin, ControlReply, OutboundDelivery};

        use crate::storage::{DaemonLogOptions, DaemonLogWriter};

        struct PanelTestChannel {
            runtime_capture: Mutex<Option<pi_plugin::channel::ChannelRuntimeContext>>,
            started: Arc<Notify>,
            delivered: Mutex<Vec<OutboundDelivery>>,
            delivered_notify: Arc<Notify>,
        }

        impl PanelTestChannel {
            fn new() -> Self {
                Self {
                    runtime_capture: Mutex::new(None),
                    started: Arc::new(Notify::new()),
                    delivered: Mutex::new(Vec::new()),
                    delivered_notify: Arc::new(Notify::new()),
                }
            }
        }

        #[async_trait]
        impl ChannelPlugin for PanelTestChannel {
            type Options = ();

            fn channel_id(&self) -> &str {
                "feishu"
            }

            async fn start(
                &self,
                runtime: pi_plugin::channel::ChannelRuntimeContext,
                cancel: AbortSignal,
            ) -> Result<(), pi_plugin::PluginError> {
                runtime.log(
                    ChannelLogLevel::Info,
                    "feishu.ws",
                    "connected with Bearer secret_ws_tok",
                );
                *self.runtime_capture.lock().unwrap() = Some(runtime);
                self.started.notify_waiters();
                cancel.wait().await;
                Ok(())
            }

            async fn deliver(
                &self,
                item: OutboundDelivery,
                _signal: AbortSignal,
            ) -> Result<pi_plugin::channel::OutboundReceipt, pi_plugin::channel::ChannelDeliveryError>
            {
                self.delivered.lock().unwrap().push(item);
                self.delivered_notify.notify_waiters();
                Ok(pi_plugin::channel::OutboundReceipt::with_message_id(
                    "om_out_1",
                ))
            }
        }

        let sandbox = tempfile::tempdir().expect("tempdir");
        let agent_dir = sandbox.path().join("agent");
        let daemon_dir = PrivateDaemonDir::open(&agent_dir).expect("open daemon dir");
        let store = DaemonStore::open(&daemon_dir).expect("open store");
        let pairing = PairingService::new(store.clone());
        let owner_dm = ThreadKey::new("feishu", "oc_owner_dm");
        pairing
            .bind_owner("feishu", "ou_owner", &owner_dm, true, 1_000)
            .expect("bind owner");

        let log_writer = Arc::new(
            DaemonLogWriter::open(&daemon_dir, DaemonLogOptions::default())
                .expect("open DaemonLogWriter"),
        );
        let channel = Arc::new(PanelTestChannel::new());
        let driver = Arc::new(ChannelPluginDriver::new(vec![channel.clone()]).unwrap());
        let panel = sample_panel("auto");
        let host: Arc<dyn DaemonSessionHost> = Arc::new(ControlSpyHost::new(ControlReply {
            toast: None,
            updated_panel: Some(panel.clone()),
            fallback_markdown: Some("Panel fallback body".to_owned()),
        }));

        let started_wait = channel.started.notified();
        tokio::pin!(started_wait);
        started_wait.as_mut().enable();

        let bound = DaemonEngine::bind_with_dir(
            daemon_dir,
            store.clone(),
            driver,
            host,
            None,
            DaemonEngineOptions {
                outbox_dispatch_interval: Duration::from_secs(60),
                log_writer: Some(Arc::clone(&log_writer)),
                ..DaemonEngineOptions::default()
            },
        )
        .expect("bind DaemonEngine");
        let spawned = bound.spawn();
        tokio::time::timeout(Duration::from_secs(2), started_wait)
            .await
            .expect("channel started");

        let runtime_ctx = channel
            .runtime_capture
            .lock()
            .unwrap()
            .clone()
            .expect("captured runtime");
        assert!(runtime_ctx.log_sink().is_some());

        let delivered_wait = channel.delivered_notify.notified();
        tokio::pin!(delivered_wait);
        delivered_wait.as_mut().enable();

        let receipt = runtime_ctx
            .admit(
                InboundEnvelope::new(
                    owner_dm.clone(),
                    ChannelPrincipal::new("ou_owner"),
                    InboundKind::Control {
                        action: ControlAction::Command {
                            command: "/panel".to_owned(),
                        },
                    },
                )
                .with_external_message_id("om_in_1")
                .with_dedupe_key("e2e-cmd-1"),
            )
            .await
            .expect("admit command");
        assert!(!receipt.ignored);
        assert!(receipt.sync_reply.is_none());

        tokio::time::timeout(Duration::from_secs(2), delivered_wait)
            .await
            .expect("command response delivered promptly via wake_notify");

        let deliveries = channel.delivered.lock().unwrap().clone();
        assert_eq!(deliveries.len(), 1);
        assert_eq!(deliveries[0].target, owner_dm);
        assert_eq!(deliveries[0].body, "Panel fallback body");
        assert_eq!(
            deliveries[0].reply_to_message_id.as_deref(),
            Some("om_in_1")
        );
        assert_eq!(deliveries[0].control_panel, Some(panel));

        spawned.stop_and_join().await.expect("stop engine cleanly");

        let log_contents =
            std::fs::read_to_string(agent_dir.join("daemon/daemon.log")).expect("read daemon.log");
        assert!(log_contents.contains("[feishu.ws] connected with Bearer <redacted>"));
        assert!(!log_contents.contains("secret_ws_tok"));
        assert!(log_contents.contains("[daemon.lifecycle] daemon engine started"));
        assert!(log_contents.contains("[daemon.control] handled command:/panel"));
        assert!(log_contents.contains("[daemon.lifecycle] daemon engine stopped"));
    }

    #[tokio::test]
    async fn daemon_engine_routes_observed_signal_forward_at_zero_llm_calls_and_coalesces_burst() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use pi_plugin::channel::{ChannelPlugin, OutboundDelivery};

        struct ForwardTestChannel {
            runtime_capture: Mutex<Option<pi_plugin::channel::ChannelRuntimeContext>>,
            started: Arc<Notify>,
            delivered: Mutex<Vec<OutboundDelivery>>,
            delivered_notify: Arc<Notify>,
        }

        impl ForwardTestChannel {
            fn new() -> Self {
                Self {
                    runtime_capture: Mutex::new(None),
                    started: Arc::new(Notify::new()),
                    delivered: Mutex::new(Vec::new()),
                    delivered_notify: Arc::new(Notify::new()),
                }
            }
        }

        #[async_trait]
        impl ChannelPlugin for ForwardTestChannel {
            type Options = ();

            fn channel_id(&self) -> &str {
                "feishu"
            }

            async fn start(
                &self,
                runtime: pi_plugin::channel::ChannelRuntimeContext,
                cancel: AbortSignal,
            ) -> Result<(), pi_plugin::PluginError> {
                *self.runtime_capture.lock().unwrap() = Some(runtime);
                self.started.notify_waiters();
                cancel.wait().await;
                Ok(())
            }

            async fn deliver(
                &self,
                item: OutboundDelivery,
                _signal: AbortSignal,
            ) -> Result<pi_plugin::channel::OutboundReceipt, pi_plugin::channel::ChannelDeliveryError>
            {
                self.delivered.lock().unwrap().push(item);
                self.delivered_notify.notify_waiters();
                Ok(pi_plugin::channel::OutboundReceipt::with_message_id(
                    "om_forward_1",
                ))
            }
        }

        struct CountingHost {
            execute_calls: AtomicUsize,
        }

        #[async_trait]
        impl DaemonSessionHost for CountingHost {
            async fn execute_claim(
                &self,
                claim: InboxClaim,
            ) -> Result<HostClaimOutcome, DaemonError> {
                self.execute_calls.fetch_add(1, Ordering::SeqCst);
                Ok(HostClaimOutcome {
                    claim_id: claim.claim_id,
                    thread: claim.thread,
                    session_id: "sess-should-not-run".to_owned(),
                    session_jsonl_path: None,
                    active_cwd: PathBuf::from("/tmp"),
                    active_workspace: None,
                    deferred_for_approval: false,
                    diagnostics: Vec::new(),
                })
            }

            async fn evict_idle_sessions(&self) -> usize {
                0
            }

            fn active_in_memory_session_count(&self) -> usize {
                0
            }

            fn thread_for_session(&self, _session_id: &str) -> Option<ThreadKey> {
                None
            }

            async fn list_sessions(
                &self,
                _now_ms: i64,
            ) -> Result<Vec<DaemonSessionSummary>, DaemonError> {
                Ok(Vec::new())
            }

            async fn session_snapshot(
                &self,
                target: &str,
                _now_ms: i64,
            ) -> Result<DaemonSessionSnapshot, DaemonError> {
                Err(DaemonError::InvalidInput(format!("unknown {target}")))
            }

            async fn steer_or_resolve_idle_session(
                &self,
                target: &str,
                _text: &str,
            ) -> Result<(String, ThreadKey, bool), DaemonError> {
                Err(DaemonError::InvalidInput(format!("unknown {target}")))
            }

            async fn interrupt_session(
                &self,
                _target: &str,
            ) -> Result<(String, bool), DaemonError> {
                Ok(("unused".to_owned(), false))
            }

            async fn release_session_lease(
                &self,
                target: &str,
            ) -> Result<SessionLeaseRelease, DaemonError> {
                Err(DaemonError::InvalidInput(format!("unknown {target}")))
            }

            async fn handoff_session(
                &self,
                thread: &ThreadKey,
                session_id_or_path: &str,
            ) -> Result<DaemonHandoffReport, DaemonError> {
                Ok(DaemonHandoffReport {
                    session_id: session_id_or_path.to_owned(),
                    thread: thread.clone(),
                    session_jsonl_path: PathBuf::from("/tmp/unused.jsonl"),
                })
            }

            fn list_worktrees(&self) -> Result<Vec<DaemonWorktreeInfo>, DaemonError> {
                Ok(Vec::new())
            }

            fn prune_worktrees(
                &self,
                _max_idle_ms: i64,
            ) -> Result<Vec<DaemonWorktreeInfo>, DaemonError> {
                Ok(Vec::new())
            }

            async fn shutdown(&self) -> Result<(), DaemonError> {
                Ok(())
            }
        }

        let sandbox = tempfile::tempdir().expect("tempdir");
        let agent_dir = sandbox.path().join("agent");
        let daemon_dir = PrivateDaemonDir::open(&agent_dir).expect("open daemon dir");
        let store = DaemonStore::open(&daemon_dir).expect("open store");
        let pairing = PairingService::new(store.clone());
        let owner_dm = ThreadKey::new("feishu", "oc_owner_dm");
        pairing
            .bind_owner("feishu", "ou_owner", &owner_dm, true, 1_000)
            .expect("bind owner");

        let config = crate::SignalConfig::from_json_str(
            r#"{
                "schema": 1,
                "rules": [
                    {
                        "id": "ci-broadcast",
                        "enabled": true,
                        "source": {
                            "channel": "feishu",
                            "conversationId": "oc_ci_group",
                            "label": "CI Group"
                        },
                        "match": {
                            "senderKind": "botOnly",
                            "keywordsAny": ["FAILED"]
                        },
                        "coalesce": {
                            "windowSeconds": 15,
                            "keyRegex": "pipeline=([A-Za-z0-9_-]+)"
                        },
                        "dispatch": "forward",
                        "forwardLevel": "urgent",
                        "limits": {
                            "cooldownSeconds": 60,
                            "maxWakesPerDay": 50
                        }
                    }
                ]
            }"#,
        )
        .expect("parse SignalConfig");

        let inbox = DurableInbox::new(store.clone(), pairing.clone());
        let outbox = DurableOutbox::new(store.clone(), pairing);
        let signal_router = Arc::new(
            crate::SignalRouter::new(config, inbox.clone(), outbox.clone())
                .with_coalesce_window_override_ms(50),
        );

        let channel = Arc::new(ForwardTestChannel::new());
        let driver = Arc::new(ChannelPluginDriver::new(vec![channel.clone()]).unwrap());
        let host = Arc::new(CountingHost {
            execute_calls: AtomicUsize::new(0),
        });

        let started_wait = channel.started.notified();
        tokio::pin!(started_wait);
        started_wait.as_mut().enable();

        let bound = DaemonEngine::bind_with_dir(
            daemon_dir,
            store.clone(),
            driver,
            host.clone(),
            None,
            DaemonEngineOptions {
                outbox_dispatch_interval: Duration::from_secs(60),
                idle_check_interval: Duration::from_millis(20),
                signal_router: Some(Arc::clone(&signal_router)),
                ..DaemonEngineOptions::default()
            },
        )
        .expect("bind DaemonEngine");
        let spawned = bound.spawn();
        tokio::time::timeout(Duration::from_secs(2), started_wait)
            .await
            .expect("channel started");

        let runtime_ctx = channel
            .runtime_capture
            .lock()
            .unwrap()
            .clone()
            .expect("captured runtime");

        let delivered_wait = channel.delivered_notify.notified();
        tokio::pin!(delivered_wait);
        delivered_wait.as_mut().enable();

        // 1. Unmatched group chatter drops with zero DB writes.
        let noise = InboundEnvelope::new(
            ThreadKey::new("feishu", "oc_ci_group"),
            ChannelPrincipal::new("ou_chatter"),
            InboundKind::ObservedSignal {
                title: None,
                body: "good morning team".to_owned(),
                sender_is_bot: false,
                sender_ids: vec!["ou_chatter".to_owned()],
                message_type: Some("text".to_owned()),
                source_label: Some("CI Group".to_owned()),
            },
        );
        let noise_receipt = runtime_ctx.admit(noise).await.expect("admit noise");
        assert!(noise_receipt.ignored);

        // 2. Admit 5 matching ObservedSignals inside the 50ms coalesce window.
        for idx in 1..=5 {
            let env = InboundEnvelope::new(
                ThreadKey::new("feishu", "oc_ci_group"),
                ChannelPrincipal::new("cli_ci_bot"),
                InboundKind::ObservedSignal {
                    title: Some(format!("Build #{idx} FAILED")),
                    body: format!("pipeline=core-42 step-{idx} failed"),
                    sender_is_bot: true,
                    sender_ids: vec!["cli_ci_bot".to_owned()],
                    message_type: Some("interactive".to_owned()),
                    source_label: Some("CI Group".to_owned()),
                },
            )
            .with_external_message_id(format!("om_sig_{idx}"))
            .with_dedupe_key(format!("sig-burst-{idx}"));
            let receipt = runtime_ctx.admit(env).await.expect("admit burst signal");
            assert!(!receipt.ignored);
            if idx == 1 {
                assert!(!receipt.coalesced);
            } else {
                assert!(receipt.coalesced);
            }
        }

        tokio::time::timeout(Duration::from_secs(3), delivered_wait)
            .await
            .expect("coalesced forward card must be delivered");
        tokio::time::sleep(Duration::from_millis(80)).await;

        assert_eq!(
            host.execute_calls.load(Ordering::SeqCst),
            0,
            "dispatch: forward MUST execute 0 LLM host calls"
        );
        let deliveries = channel.delivered.lock().unwrap().clone();
        assert_eq!(
            deliveries.len(),
            1,
            "5 burst signals must coalesce into 1 Owner DM card"
        );
        assert_eq!(deliveries[0].target, owner_dm);
        assert_eq!(deliveries[0].level, OutboundLevel::Urgent);
        for idx in 1..=5 {
            assert!(
                deliveries[0].body.contains(&format!("step-{idx} failed")),
                "coalesced card missing signal {idx}: {}",
                deliveries[0].body
            );
        }
        let outbox_records = outbox.list_records().expect("list outbox");
        assert_eq!(outbox_records.len(), 1);
        assert!(outbox_records[0].source_session_id.is_none());
        assert!(outbox_records[0].signal_handoff.is_none());

        // 3. Without a SignalRouter configured, NotifyingInboxSink fails closed on ObservedSignal.
        let unrouted_sink = NotifyingInboxSink::new(
            inbox,
            outbox,
            host.clone(),
            Arc::new(Notify::new()),
            1_000,
            Arc::new(ChannelPluginDriver::empty()),
            None,
        );
        let unrouted_receipt = unrouted_sink
            .admit(InboundEnvelope::new(
                ThreadKey::new("feishu", "oc_ci_group"),
                ChannelPrincipal::new("cli_ci_bot"),
                InboundKind::ObservedSignal {
                    title: Some("Build FAILED".to_owned()),
                    body: "pipeline=core-42 failed".to_owned(),
                    sender_is_bot: true,
                    sender_ids: vec!["cli_ci_bot".to_owned()],
                    message_type: Some("interactive".to_owned()),
                    source_label: Some("CI Group".to_owned()),
                },
            ))
            .await
            .expect("admit unrouted signal");
        assert!(unrouted_receipt.ignored);
        assert_eq!(host.execute_calls.load(Ordering::SeqCst), 0);

        spawned.stop_and_join().await.expect("stop engine cleanly");
    }

    #[tokio::test]
    async fn signal_forward_claim_error_handling_preserves_transient_and_drops_invalid_input() {
        let sandbox = tempfile::tempdir().expect("tempdir");
        let agent_dir = sandbox.path().join("agent");
        let daemon_dir = PrivateDaemonDir::open(&agent_dir).expect("open daemon dir");
        let store = DaemonStore::open(&daemon_dir).expect("open store");
        let pairing = PairingService::new(store.clone());
        let owner_dm = ThreadKey::new("feishu", "oc_owner_dm");
        pairing
            .bind_owner("feishu", "ou_owner", &owner_dm, true, 1_000)
            .expect("bind owner");

        let config = crate::SignalConfig::from_json_str(
            r#"{
                "schema": 1,
                "rules": [
                    {
                        "id": "ci-fwd-retry",
                        "enabled": true,
                        "source": { "channel": "feishu", "conversationId": "oc_ci" },
                        "match": { "keywordsAny": ["FAIL"] },
                        "coalesce": { "windowSeconds": 0 },
                        "dispatch": "forward",
                        "forwardLevel": "urgent"
                    }
                ]
            }"#,
        )
        .expect("parse config");

        let inbox = DurableInbox::new(store.clone(), pairing.clone());
        let outbox = DurableOutbox::new(store.clone(), pairing);
        let signal_router = Arc::new(crate::SignalRouter::new(
            config,
            inbox.clone(),
            outbox.clone(),
        ));

        struct NoopHost;
        #[async_trait::async_trait]
        impl DaemonSessionHost for NoopHost {
            async fn execute_claim(
                &self,
                _claim: InboxClaim,
            ) -> Result<HostClaimOutcome, DaemonError> {
                unreachable!()
            }
            async fn evict_idle_sessions(&self) -> usize {
                0
            }
            fn active_in_memory_session_count(&self) -> usize {
                0
            }
            fn thread_for_session(&self, _session_id: &str) -> Option<ThreadKey> {
                None
            }
            async fn list_sessions(
                &self,
                _now_ms: i64,
            ) -> Result<Vec<DaemonSessionSummary>, DaemonError> {
                Ok(Vec::new())
            }
            async fn session_snapshot(
                &self,
                target: &str,
                _now_ms: i64,
            ) -> Result<DaemonSessionSnapshot, DaemonError> {
                Err(DaemonError::InvalidInput(target.to_owned()))
            }
            async fn steer_or_resolve_idle_session(
                &self,
                target: &str,
                _text: &str,
            ) -> Result<(String, ThreadKey, bool), DaemonError> {
                Err(DaemonError::InvalidInput(target.to_owned()))
            }
            async fn interrupt_session(
                &self,
                _target: &str,
            ) -> Result<(String, bool), DaemonError> {
                Ok((String::new(), false))
            }
            async fn release_session_lease(
                &self,
                target: &str,
            ) -> Result<SessionLeaseRelease, DaemonError> {
                Err(DaemonError::InvalidInput(target.to_owned()))
            }
            async fn handoff_session(
                &self,
                thread: &ThreadKey,
                session_id_or_path: &str,
            ) -> Result<DaemonHandoffReport, DaemonError> {
                Ok(DaemonHandoffReport {
                    session_id: session_id_or_path.to_owned(),
                    thread: thread.clone(),
                    session_jsonl_path: PathBuf::from("/tmp/unused.jsonl"),
                })
            }
            fn list_worktrees(&self) -> Result<Vec<DaemonWorktreeInfo>, DaemonError> {
                Ok(Vec::new())
            }
            fn prune_worktrees(
                &self,
                _max_idle_ms: i64,
            ) -> Result<Vec<DaemonWorktreeInfo>, DaemonError> {
                Ok(Vec::new())
            }
            async fn shutdown(&self) -> Result<(), DaemonError> {
                Ok(())
            }
        }

        let bound = DaemonEngine::bind_with_dir(
            daemon_dir,
            store,
            Arc::new(ChannelPluginDriver::empty()),
            Arc::new(NoopHost),
            None,
            DaemonEngineOptions::default(),
        )
        .expect("bind engine");

        // 1. TransientStorage error releases Forward claim for retry (never drops it!).
        signal_router
            .route_observed_signal(
                InboundEnvelope::new(
                    ThreadKey::new("feishu", "oc_ci"),
                    ChannelPrincipal::new("cli_bot"),
                    InboundKind::ObservedSignal {
                        title: Some("FAIL #1".to_owned()),
                        body: "transient test".to_owned(),
                        sender_is_bot: true,
                        sender_ids: vec!["cli_bot".to_owned()],
                        message_type: None,
                        source_label: None,
                    },
                )
                .with_dedupe_key("fwd-transient-1"),
                2_000,
            )
            .unwrap();
        let claim_1 = inbox.claim_next_ready(2_000, 4).unwrap().unwrap();
        let policy_1 = claim_1.signal_policy.clone().unwrap();
        let should_continue = settle_signal_forward_claim_result(
            &bound.state,
            &claim_1,
            &policy_1,
            Err(DaemonError::TransientStorage("sqlite busy".to_owned())),
            2_100,
        )
        .expect("transient error is recoverable");
        assert!(
            !should_continue,
            "transient error should yield inner claim loop rather than hot-spinning"
        );
        let counts_after_transient = inbox.queue_counts().unwrap();
        assert_eq!(counts_after_transient.pending, 1);
        assert_eq!(counts_after_transient.claimed, 0);
        assert_eq!(counts_after_transient.completed, 0);

        // Retry claims the exact recovered Forward batch and delivers cleanly.
        let retried = inbox.claim_next_ready(2_200, 4).unwrap().unwrap();
        assert!(retried.recovered_from_crash);
        assert_eq!(retried.envelopes.len(), 1);
        assert_eq!(
            retried.envelopes[0].dedupe_key.as_deref(),
            Some("fwd-transient-1")
        );
        handle_signal_forward_claim(&bound.state, &retried, &policy_1, 2_250)
            .expect("retried forward succeeds");
        assert_eq!(outbox.list_records().unwrap().len(), 1);
        assert_eq!(inbox.queue_counts().unwrap().completed, 1);

        // 2. InvalidInput error completes/drops the permanent bad claim without stalling the queue.
        signal_router
            .route_observed_signal(
                InboundEnvelope::new(
                    ThreadKey::new("feishu", "oc_ci"),
                    ChannelPrincipal::new("cli_bot"),
                    InboundKind::ObservedSignal {
                        title: Some("FAIL #2".to_owned()),
                        body: "invalid input test".to_owned(),
                        sender_is_bot: true,
                        sender_ids: vec!["cli_bot".to_owned()],
                        message_type: None,
                        source_label: None,
                    },
                )
                .with_dedupe_key("fwd-invalid-2"),
                3_000,
            )
            .unwrap();
        let claim_2 = inbox.claim_next_ready(3_000, 4).unwrap().unwrap();
        let policy_2 = claim_2.signal_policy.clone().unwrap();
        let should_continue_invalid = settle_signal_forward_claim_result(
            &bound.state,
            &claim_2,
            &policy_2,
            Err(DaemonError::InvalidInput("bad source thread".to_owned())),
            3_100,
        )
        .expect("invalid input is settled");
        assert!(should_continue_invalid);
        let counts_after_invalid = inbox.queue_counts().unwrap();
        assert_eq!(counts_after_invalid.pending, 0);
        assert_eq!(counts_after_invalid.claimed, 0);
        assert_eq!(counts_after_invalid.completed, 2);

        // 3. FatalStorage error propagates directly.
        let fatal_err = settle_signal_forward_claim_result(
            &bound.state,
            &claim_2,
            &policy_2,
            Err(DaemonError::FatalStorage("disk corrupted".to_owned())),
            3_200,
        )
        .expect_err("fatal storage must propagate");
        assert!(fatal_err.is_fatal_storage());
    }

    #[tokio::test]
    async fn notifying_inbox_sink_routes_live_steer_and_falls_back_when_idle_with_dedupe() {
        use pi_plugin::channel::ReplyPolicy;
        use std::sync::atomic::AtomicBool;

        struct SteerSpyHost {
            mode: Mutex<MidRunPromptMode>,
            busy: AtomicBool,
            steered: Mutex<Vec<(ThreadKey, String)>>,
        }

        #[async_trait]
        impl DaemonSessionHost for SteerSpyHost {
            async fn execute_claim(
                &self,
                claim: InboxClaim,
            ) -> Result<HostClaimOutcome, DaemonError> {
                Ok(HostClaimOutcome {
                    claim_id: claim.claim_id,
                    thread: claim.thread,
                    session_id: "sess-steer".to_owned(),
                    session_jsonl_path: None,
                    active_cwd: PathBuf::from("/tmp"),
                    active_workspace: None,
                    deferred_for_approval: false,
                    diagnostics: Vec::new(),
                })
            }
            async fn evict_idle_sessions(&self) -> usize {
                0
            }
            fn active_in_memory_session_count(&self) -> usize {
                0
            }
            fn thread_for_session(&self, _session_id: &str) -> Option<ThreadKey> {
                None
            }
            async fn list_sessions(
                &self,
                _now_ms: i64,
            ) -> Result<Vec<DaemonSessionSummary>, DaemonError> {
                Ok(Vec::new())
            }
            async fn session_snapshot(
                &self,
                _target: &str,
                _now_ms: i64,
            ) -> Result<DaemonSessionSnapshot, DaemonError> {
                Err(DaemonError::InvalidInput("none".into()))
            }
            async fn steer_or_resolve_idle_session(
                &self,
                _target: &str,
                _text: &str,
            ) -> Result<(String, ThreadKey, bool), DaemonError> {
                Err(DaemonError::InvalidInput("none".into()))
            }
            async fn interrupt_session(
                &self,
                _target: &str,
            ) -> Result<(String, bool), DaemonError> {
                Ok(("sess-steer".into(), false))
            }
            async fn release_session_lease(
                &self,
                _target: &str,
            ) -> Result<SessionLeaseRelease, DaemonError> {
                Err(DaemonError::InvalidInput("none".into()))
            }
            async fn handoff_session(
                &self,
                _thread: &ThreadKey,
                _session_id_or_path: &str,
            ) -> Result<DaemonHandoffReport, DaemonError> {
                Err(DaemonError::InvalidInput("none".into()))
            }
            fn list_worktrees(&self) -> Result<Vec<DaemonWorktreeInfo>, DaemonError> {
                Ok(Vec::new())
            }
            fn prune_worktrees(
                &self,
                _max_idle_ms: i64,
            ) -> Result<Vec<DaemonWorktreeInfo>, DaemonError> {
                Ok(Vec::new())
            }
            fn mid_run_prompt_mode(&self) -> MidRunPromptMode {
                *self.mode.lock().unwrap()
            }
            async fn try_steer_active_thread(
                &self,
                thread: &ThreadKey,
                envelope: &InboundEnvelope,
            ) -> Result<bool, DaemonError> {
                if !self.busy.load(Ordering::SeqCst) {
                    return Ok(false);
                }
                if let InboundKind::Prompt { text, .. } = &envelope.kind {
                    self.steered
                        .lock()
                        .unwrap()
                        .push((thread.clone(), text.clone()));
                    return Ok(true);
                }
                Ok(false)
            }
            async fn shutdown(&self) -> Result<(), DaemonError> {
                Ok(())
            }
        }

        let sandbox = tempfile::tempdir().expect("tempdir");
        let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
        let store = DaemonStore::open(&dir).expect("open store");
        let pairing = PairingService::new(store.clone());
        let owner_dm = ThreadKey::new("feishu", "oc_dm");
        pairing
            .bind_owner("feishu", "ou_owner", &owner_dm, true, 1_000)
            .expect("bind owner");

        let host = Arc::new(SteerSpyHost {
            mode: Mutex::new(MidRunPromptMode::Batch),
            busy: AtomicBool::new(true),
            steered: Mutex::new(Vec::new()),
        });
        let inbox = DurableInbox::new(store.clone(), pairing.clone());
        let sink = NotifyingInboxSink::new(
            inbox.clone(),
            DurableOutbox::new(store, pairing),
            host.clone(),
            Arc::new(Notify::new()),
            1_000,
            Arc::new(ChannelPluginDriver::empty()),
            None,
        );

        // 1. In `Batch` mode, ordinary Prompt queues durably (does NOT live-steer), while explicit
        //    `/steer` (`ControlAction::Steer`) live-steers AND dedupes retries for 24h.
        let r_batch = sink
            .admit_with_now_ms(
                InboundEnvelope::new(
                    owner_dm.clone(),
                    ChannelPrincipal::new("ou_owner"),
                    InboundKind::Prompt {
                        text: "queued-in-batch".into(),
                        attachments: Vec::new(),
                        workspace_hint: None,
                        reply_policy: ReplyPolicy::Conversational,
                    },
                )
                .with_dedupe_key("d-batch"),
                2_000,
            )
            .await
            .unwrap();
        assert!(!r_batch.ignored && !r_batch.deduplicated);
        assert!(host.steered.lock().unwrap().is_empty());
        assert_eq!(inbox.queue_counts().unwrap().pending, 1);

        let steer_env = InboundEnvelope::new(
            owner_dm.clone(),
            ChannelPrincipal::new("ou_owner"),
            InboundKind::Control {
                action: ControlAction::Steer {
                    text: "pivot now".into(),
                },
            },
        )
        .with_dedupe_key("d-steer-1");
        let r_steer = sink
            .admit_with_now_ms(steer_env.clone(), 2_100)
            .await
            .unwrap();
        assert!(!r_steer.ignored && !r_steer.deduplicated);
        assert_eq!(host.steered.lock().unwrap().len(), 1);
        assert_eq!(host.steered.lock().unwrap()[0].1, "pivot now");
        // Replay with same dedupe_key MUST deduplicate without double-steering.
        let r_steer_dup = sink.admit_with_now_ms(steer_env, 2_200).await.unwrap();
        assert!(r_steer_dup.deduplicated);
        assert_eq!(host.steered.lock().unwrap().len(), 1);

        // 2. Switching to `Steer` mode routes ordinary Prompts live when busy, and falls back to
        //    durable queue when idle.
        *host.mode.lock().unwrap() = MidRunPromptMode::Steer;
        let r_auto_steer = sink
            .admit_with_now_ms(
                InboundEnvelope::new(
                    owner_dm.clone(),
                    ChannelPrincipal::new("ou_owner"),
                    InboundKind::Prompt {
                        text: "live-prompt-steer".into(),
                        attachments: Vec::new(),
                        workspace_hint: None,
                        reply_policy: ReplyPolicy::Conversational,
                    },
                )
                .with_dedupe_key("d-auto-steer"),
                2_300,
            )
            .await
            .unwrap();
        assert!(!r_auto_steer.ignored && !r_auto_steer.deduplicated);
        assert_eq!(host.steered.lock().unwrap().len(), 2);
        assert_eq!(host.steered.lock().unwrap()[1].1, "live-prompt-steer");

        // When idle, explicit `/steer` converts to a queued Prompt so it is never lost.
        host.busy.store(false, Ordering::SeqCst);
        let r_idle_steer = sink
            .admit_with_now_ms(
                InboundEnvelope::new(
                    owner_dm.clone(),
                    ChannelPrincipal::new("ou_owner"),
                    InboundKind::Control {
                        action: ControlAction::Steer {
                            text: "after-idle".into(),
                        },
                    },
                )
                .with_dedupe_key("d-idle-steer"),
                2_400,
            )
            .await
            .unwrap();
        assert!(!r_idle_steer.ignored && !r_idle_steer.deduplicated);
        assert_eq!(host.steered.lock().unwrap().len(), 2);
        let claimed = inbox.claim_next_ready(2_400, 4).unwrap().unwrap();
        assert_eq!(claimed.envelopes.len(), 2);
        let texts: Vec<&str> = claimed
            .envelopes
            .iter()
            .map(|e| match &e.kind {
                InboundKind::Prompt { text, .. } => text.as_str(),
                other => panic!("unexpected kind: {other:?}"),
            })
            .collect();
        assert_eq!(texts, vec!["queued-in-batch", "after-idle"]);
    }

    #[tokio::test]
    async fn non_owner_group_prompt_routes_to_guest_rule_while_owner_p2p_and_pairing_stay_isolated()
    {
        struct ModeHost {
            mode: Mutex<MidRunPromptMode>,
        }
        #[async_trait]
        impl DaemonSessionHost for ModeHost {
            async fn execute_claim(
                &self,
                claim: InboxClaim,
            ) -> Result<HostClaimOutcome, DaemonError> {
                Ok(HostClaimOutcome {
                    claim_id: claim.claim_id,
                    thread: claim.thread,
                    session_id: "sess-mode".to_owned(),
                    session_jsonl_path: None,
                    active_cwd: PathBuf::from("/tmp"),
                    active_workspace: None,
                    deferred_for_approval: false,
                    diagnostics: Vec::new(),
                })
            }
            async fn evict_idle_sessions(&self) -> usize {
                0
            }
            fn active_in_memory_session_count(&self) -> usize {
                0
            }
            fn thread_for_session(&self, _session_id: &str) -> Option<ThreadKey> {
                None
            }
            async fn list_sessions(
                &self,
                _now_ms: i64,
            ) -> Result<Vec<DaemonSessionSummary>, DaemonError> {
                Ok(Vec::new())
            }
            async fn session_snapshot(
                &self,
                _target: &str,
                _now_ms: i64,
            ) -> Result<DaemonSessionSnapshot, DaemonError> {
                Err(DaemonError::InvalidInput("none".into()))
            }
            async fn steer_or_resolve_idle_session(
                &self,
                _target: &str,
                _text: &str,
            ) -> Result<(String, ThreadKey, bool), DaemonError> {
                Err(DaemonError::InvalidInput("none".into()))
            }
            async fn interrupt_session(
                &self,
                _target: &str,
            ) -> Result<(String, bool), DaemonError> {
                Ok(("sess-mode".into(), false))
            }
            async fn release_session_lease(
                &self,
                _target: &str,
            ) -> Result<SessionLeaseRelease, DaemonError> {
                Err(DaemonError::InvalidInput("none".into()))
            }
            async fn handoff_session(
                &self,
                _thread: &ThreadKey,
                _session_id_or_path: &str,
            ) -> Result<DaemonHandoffReport, DaemonError> {
                Err(DaemonError::InvalidInput("none".into()))
            }
            fn list_worktrees(&self) -> Result<Vec<DaemonWorktreeInfo>, DaemonError> {
                Ok(Vec::new())
            }
            fn prune_worktrees(
                &self,
                _max_idle_ms: i64,
            ) -> Result<Vec<DaemonWorktreeInfo>, DaemonError> {
                Ok(Vec::new())
            }
            fn mid_run_prompt_mode(&self) -> MidRunPromptMode {
                *self.mode.lock().unwrap()
            }
            async fn shutdown(&self) -> Result<(), DaemonError> {
                Ok(())
            }
        }

        let sandbox = tempfile::tempdir().expect("tempdir");
        let dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).expect("open daemon dir");
        let store = DaemonStore::open(&dir).expect("open store");
        let pairing = PairingService::new(store.clone());
        let owner_dm = ThreadKey::new("feishu", "oc_owner_dm");
        pairing
            .bind_owner("feishu", "ou_owner", &owner_dm, true, 1_000)
            .expect("bind owner");
        let inbox = DurableInbox::new(store.clone(), pairing.clone());
        let outbox = DurableOutbox::new(store.clone(), pairing.clone());

        let sig_cfg = crate::SignalConfig::from_json_str(
            &serde_json::json!({
                "schema": 1,
                "rules": [{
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
                        "replyPolicy": "alwaysReport"
                    },
                    "limits": { "cooldownSeconds": 0, "maxWakesPerDay": 20 }
                }]
            })
            .to_string(),
        )
        .expect("parse guest config");
        let router = Arc::new(crate::SignalRouter::new(
            sig_cfg,
            inbox.clone(),
            outbox.clone(),
        ));
        let host = Arc::new(ModeHost {
            mode: Mutex::new(MidRunPromptMode::Batch),
        });
        let sink = NotifyingInboxSink::new(
            inbox.clone(),
            outbox,
            host.clone(),
            Arc::new(Notify::new()),
            1_000,
            Arc::new(ChannelPluginDriver::empty()),
            None,
        )
        .with_optional_signal_router(Some(router));

        // 1. Non-owner P2P DM stays silently ignored (no guest fallback for P2P).
        let p2p_res = sink
            .admit_with_now_ms(
                InboundEnvelope::new(
                    ThreadKey::new("feishu", "oc_stranger_dm"),
                    ChannelPrincipal::new("ou_colleague"),
                    InboundKind::Prompt {
                        text: "hello".into(),
                        attachments: Vec::new(),
                        workspace_hint: None,
                        reply_policy: ReplyPolicy::Conversational,
                    },
                )
                .with_dedupe_key("d-p2p"),
                2_000,
            )
            .await
            .unwrap();
        assert!(p2p_res.ignored);

        // 2. Non-owner group @Bot in unconfigured group stays silently ignored.
        let uncfg_res = sink
            .admit_with_now_ms(
                InboundEnvelope::new(
                    ThreadKey::thread("feishu", "oc_other_group", "om_other"),
                    ChannelPrincipal::new("ou_colleague"),
                    InboundKind::Prompt {
                        text: "hello".into(),
                        attachments: Vec::new(),
                        workspace_hint: None,
                        reply_policy: ReplyPolicy::Conversational,
                    },
                )
                .with_dedupe_key("d-other"),
                2_100,
            )
            .await
            .unwrap();
        assert!(uncfg_res.ignored);

        // 3. Non-owner group @Bot in `oc_team_chat` routes to `team-guest` in Batch mode
        //    AND also works in Steer mode (while explicit `/steer` stays ignored for non-owner).
        let guest_batch = sink
            .admit_with_now_ms(
                InboundEnvelope::new(
                    ThreadKey::thread("feishu", "oc_team_chat", "om_g1"),
                    ChannelPrincipal::new("ou_colleague").with_display_name("赵倍庆"),
                    InboundKind::Prompt {
                        text: "你是什么成分".into(),
                        attachments: Vec::new(),
                        workspace_hint: None,
                        reply_policy: ReplyPolicy::Conversational,
                    },
                )
                .with_dedupe_key("d-g1")
                .with_external_message_id("om_g1"),
                2_200,
            )
            .await
            .unwrap();
        assert!(!guest_batch.ignored);

        *host.mode.lock().unwrap() = MidRunPromptMode::Steer;
        let guest_steer = sink
            .admit_with_now_ms(
                InboundEnvelope::new(
                    ThreadKey::thread("feishu", "oc_team_chat", "om_g2"),
                    ChannelPrincipal::new("ou_colleague").with_display_name("赵倍庆"),
                    InboundKind::Prompt {
                        text: "再来一句".into(),
                        attachments: Vec::new(),
                        workspace_hint: None,
                        reply_policy: ReplyPolicy::Conversational,
                    },
                )
                .with_dedupe_key("d-g2")
                .with_external_message_id("om_g2"),
                2_300,
            )
            .await
            .unwrap();
        assert!(!guest_steer.ignored);

        // Explicit `/steer` from non-owner MUST stay ignored.
        let non_owner_steer = sink
            .admit_with_now_ms(
                InboundEnvelope::new(
                    ThreadKey::thread("feishu", "oc_team_chat", "om_g2"),
                    ChannelPrincipal::new("ou_colleague"),
                    InboundKind::Control {
                        action: ControlAction::Steer {
                            text: "hijack".into(),
                        },
                    },
                )
                .with_dedupe_key("d-hijack"),
                2_350,
            )
            .await
            .unwrap();
        assert!(non_owner_steer.ignored);

        // 4. Owner @Bot in `oc_team_chat` still queues as normal interactive Owner Prompt (not Guest).
        *host.mode.lock().unwrap() = MidRunPromptMode::Batch;
        let owner_group = sink
            .admit_with_now_ms(
                InboundEnvelope::new(
                    ThreadKey::thread("feishu", "oc_team_chat", "om_owner_1"),
                    ChannelPrincipal::new("ou_owner"),
                    InboundKind::Prompt {
                        text: "帮我查代码".into(),
                        attachments: Vec::new(),
                        workspace_hint: None,
                        reply_policy: ReplyPolicy::Conversational,
                    },
                )
                .with_dedupe_key("d-owner-1")
                .with_external_message_id("om_owner_1"),
                2_400,
            )
            .await
            .unwrap();
        assert!(!owner_group.ignored);

        // Drain 3 queued claims: 2 guest signals + 1 interactive owner group prompt.
        let mut guest_claims = 0usize;
        let mut owner_claims = 0usize;
        while let Some(claim) = inbox.claim_next_ready(3_000, 8).unwrap() {
            if let Some(ref sig) = claim.signal_policy {
                assert_eq!(sig.rule_id, "team-guest");
                assert_eq!(sig.isolation, crate::SignalIsolation::Guest);
                assert_eq!(
                    claim.envelopes[0].sender.display_name.as_deref(),
                    Some("赵倍庆")
                );
                guest_claims += 1;
            } else {
                assert_eq!(
                    claim.thread,
                    ThreadKey::thread("feishu", "oc_team_chat", "om_owner_1")
                );
                owner_claims += 1;
            }
            inbox.complete_claim(&claim.claim_id, 3_000).unwrap();
        }
        assert_eq!(guest_claims, 2);
        assert_eq!(owner_claims, 1);
    }

    #[tokio::test]
    async fn idle_daemon_performs_zero_sqlite_write_transactions_over_five_seconds() {
        struct IdleNoopHost;
        #[async_trait::async_trait]
        impl DaemonSessionHost for IdleNoopHost {
            async fn execute_claim(
                &self,
                _claim: InboxClaim,
            ) -> Result<HostClaimOutcome, DaemonError> {
                unreachable!()
            }
            async fn evict_idle_sessions(&self) -> usize {
                0
            }
            fn active_in_memory_session_count(&self) -> usize {
                0
            }
            fn thread_for_session(&self, _session_id: &str) -> Option<ThreadKey> {
                None
            }
            async fn list_sessions(
                &self,
                _now_ms: i64,
            ) -> Result<Vec<DaemonSessionSummary>, DaemonError> {
                Ok(Vec::new())
            }
            async fn session_snapshot(
                &self,
                target: &str,
                _now_ms: i64,
            ) -> Result<DaemonSessionSnapshot, DaemonError> {
                Err(DaemonError::InvalidInput(target.to_owned()))
            }
            async fn steer_or_resolve_idle_session(
                &self,
                target: &str,
                _text: &str,
            ) -> Result<(String, ThreadKey, bool), DaemonError> {
                Err(DaemonError::InvalidInput(target.to_owned()))
            }
            async fn interrupt_session(
                &self,
                _target: &str,
            ) -> Result<(String, bool), DaemonError> {
                Ok((String::new(), false))
            }
            async fn release_session_lease(
                &self,
                target: &str,
            ) -> Result<SessionLeaseRelease, DaemonError> {
                Err(DaemonError::InvalidInput(target.to_owned()))
            }
            async fn handoff_session(
                &self,
                thread: &ThreadKey,
                session_id_or_path: &str,
            ) -> Result<DaemonHandoffReport, DaemonError> {
                Ok(DaemonHandoffReport {
                    session_id: session_id_or_path.to_owned(),
                    thread: thread.clone(),
                    session_jsonl_path: PathBuf::from("/tmp/unused.jsonl"),
                })
            }
            fn list_worktrees(&self) -> Result<Vec<DaemonWorktreeInfo>, DaemonError> {
                Ok(Vec::new())
            }
            fn prune_worktrees(
                &self,
                _max_idle_ms: i64,
            ) -> Result<Vec<DaemonWorktreeInfo>, DaemonError> {
                Ok(Vec::new())
            }
            async fn shutdown(&self) -> Result<(), DaemonError> {
                Ok(())
            }
        }

        let sandbox = tempfile::tempdir().expect("create tempdir");
        let agent_dir = sandbox.path().join("agent");
        let daemon_dir = PrivateDaemonDir::open(&agent_dir).expect("open private daemon dir");
        let store = DaemonStore::open(&daemon_dir).expect("open daemon store");

        let bound = DaemonEngine::bind_with_dir(
            daemon_dir,
            store.clone(),
            Arc::new(ChannelPluginDriver::empty()),
            Arc::new(IdleNoopHost),
            None,
            DaemonEngineOptions::default(),
        )
        .expect("bind DaemonEngine");
        let spawned = bound.spawn();

        // Wait briefly for initial startup recovery pass to settle.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let baseline_tx = store.immediate_tx_count();

        // Remain completely idle for 5 seconds; previously this opened ~300 BEGIN IMMEDIATE txs.
        tokio::time::sleep(Duration::from_secs(5)).await;
        let idle_tx_delta = store.immediate_tx_count().saturating_sub(baseline_tx);
        assert_eq!(
            idle_tx_delta, 0,
            "idle daemon should open zero SQLite BEGIN IMMEDIATE write transactions over 5s, got {idle_tx_delta}"
        );

        spawned.stop_and_join().await.expect("stop engine cleanly");
    }
}
