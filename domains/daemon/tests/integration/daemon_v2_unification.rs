use std::fs;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use pi_channel_sdk::{
    ChannelDeliveryError, ChannelPlugin, ChannelPluginDriver, OutboundDelivery, OutboundLevel,
    OutboundReceipt, ThreadKey,
};
use pi_contract::AbortSignal;
use pi_daemon::remote::tls_auto::{
    ensure_self_signed_tls, extract_spki_sha256_fingerprint, parse_cert_metadata,
};
use pi_daemon::remote::workspace_api::prune_expired_blobs;
use pi_daemon::{
    DaemonError, DaemonRuntime, DaemonRuntimeConfig, DaemonSessionHost, DaemonStore, DurableOutbox,
    HostClaimOutcome, InboxClaim, OutboxEnqueueRequest, OutboxTarget, PairingService,
    PrivateDaemonDir, RemoteAuthService, RemoteGateway, RemoteGatewayConfig, SessionBroadcastHub,
    SessionPool, SubscribePlan,
};
use pi_rpc::schema::{RpcEventFrame, RpcStreamEvent};
use rustls::pki_types::pem::PemObject;
use serde_json::json;
use tokio::sync::{Mutex, Notify};

struct RecordingChannel {
    id: &'static str,
    delivered: Arc<Mutex<Vec<OutboundDelivery>>>,
    delivered_notify: Arc<Notify>,
}

#[async_trait]
impl ChannelPlugin for RecordingChannel {
    type Options = ();

    fn channel_id(&self) -> &str {
        self.id
    }

    async fn deliver(
        &self,
        delivery: OutboundDelivery,
        _abort: AbortSignal,
    ) -> Result<OutboundReceipt, ChannelDeliveryError> {
        self.delivered.lock().await.push(delivery);
        self.delivered_notify.notify_waiters();
        Ok(OutboundReceipt::with_message_id("msg-1"))
    }
}

struct NoopDaemonHost;

#[async_trait]
impl DaemonSessionHost for NoopDaemonHost {
    async fn execute_claim(&self, claim: InboxClaim) -> Result<HostClaimOutcome, DaemonError> {
        Ok(HostClaimOutcome {
            claim_id: claim.claim_id,
            thread: claim.thread,
            session_id: "sess-noop".to_owned(),
            session_jsonl_path: None,
            active_cwd: std::env::temp_dir(),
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
    ) -> Result<Vec<pi_daemon::DaemonSessionSummary>, DaemonError> {
        Ok(Vec::new())
    }

    async fn session_snapshot_v2(
        &self,
        _target: &str,
        _now_ms: i64,
    ) -> Result<pi_daemon::UnifiedSessionSnapshotV2, DaemonError> {
        Err(DaemonError::InvalidInput("noop host".to_owned()))
    }

    async fn steer_or_resolve_idle_session(
        &self,
        _target: &str,
        _text: &str,
    ) -> Result<(String, ThreadKey, bool), DaemonError> {
        Err(DaemonError::InvalidInput("noop host".to_owned()))
    }

    async fn interrupt_session(&self, _target: &str) -> Result<(String, bool), DaemonError> {
        Err(DaemonError::InvalidInput("noop host".to_owned()))
    }

    async fn release_session_lease(
        &self,
        _target: &str,
    ) -> Result<pi_daemon::SessionLeaseRelease, DaemonError> {
        Err(DaemonError::InvalidInput("noop host".to_owned()))
    }

    async fn handoff_session(
        &self,
        _thread: &ThreadKey,
        _session_id_or_path: &str,
    ) -> Result<pi_daemon::DaemonHandoffReport, DaemonError> {
        Err(DaemonError::InvalidInput("noop host".to_owned()))
    }

    fn list_worktrees(&self) -> Result<Vec<pi_daemon::DaemonWorktreeInfo>, DaemonError> {
        Ok(Vec::new())
    }

    fn prune_worktrees(
        &self,
        _max_idle_ms: i64,
    ) -> Result<Vec<pi_daemon::DaemonWorktreeInfo>, DaemonError> {
        Ok(Vec::new())
    }

    async fn shutdown(&self) -> Result<(), DaemonError> {
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn daemon_executes_zero_sqlite_polls_while_idle_and_wakes_immediately_on_outbox_enqueue() {
    let dir = tempfile::tempdir().unwrap();
    let agent_dir = dir.path().join("agent");
    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    assert_eq!(store.reader_pool_size(), 4);

    let delivered = Arc::new(Mutex::new(Vec::new()));
    let delivered_notify = Arc::new(Notify::new());
    let channel = Arc::new(RecordingChannel {
        id: "test-chan",
        delivered: Arc::clone(&delivered),
        delivered_notify: Arc::clone(&delivered_notify),
    });
    let driver = Arc::new(ChannelPluginDriver::new(vec![channel]).unwrap());
    let host: Arc<dyn DaemonSessionHost> = Arc::new(NoopDaemonHost);

    let pairing = PairingService::new(store.clone());
    let outbox = DurableOutbox::new(store.clone(), pairing);

    let bound = DaemonRuntime::bind_with_dir(
        daemon_dir,
        store.clone(),
        driver,
        host,
        None,
        DaemonRuntimeConfig::default(),
    )
    .unwrap();
    let spawned = bound.spawn();

    // Allow initial startup pass to complete and park on wake_notify.
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    tokio::time::advance(Duration::from_millis(20)).await;
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }

    // Zero SQLite polls during 60 seconds of pure idle time.
    store.reset_query_count();
    for _ in 0..60 {
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
    }
    assert_eq!(
        store.query_count(),
        0,
        "idle daemon executed {} SQLite queries over 60s (expected 0)",
        store.query_count()
    );

    // Enqueue outbox item -> reactive wake_notify dispatches immediately (< 5ms).
    let now_ms = pi_core::time::unix_timestamp_ms();
    outbox
        .enqueue(
            OutboxEnqueueRequest::new(
                OutboxTarget::thread(ThreadKey::new("test-chan", "conv-1")),
                OutboundLevel::DirectReply,
                "hello",
            )
            .with_title("ping"),
            now_ms,
        )
        .unwrap();

    tokio::time::timeout(Duration::from_millis(5), async {
        loop {
            if !delivered.lock().await.is_empty() {
                break;
            }
            delivered_notify.notified().await;
        }
    })
    .await
    .expect("outbox item must be dispatched immediately on reactive wake (< 5ms)");

    assert_eq!(delivered.lock().await.len(), 1);
    spawned.stop_and_join().await.unwrap();
}

#[test]
fn tls_auto_extracts_true_der_spki_sha256_and_refreshes_on_san_change() {
    let dir = tempfile::tempdir().unwrap();
    let cfg1 =
        ensure_self_signed_tls(dir.path(), &["https://192.168.1.42:7432".to_owned()]).unwrap();
    let cert_pem = fs::read_to_string(&cfg1.cert_pem_path).unwrap();
    let cert_der = rustls::pki_types::CertificateDer::from_pem_slice(cert_pem.as_bytes()).unwrap();

    let spki_fp = extract_spki_sha256_fingerprint(cert_der.as_ref()).unwrap();
    let full_cert_fp = {
        use sha2::{Digest, Sha256};
        let digest = Sha256::digest(cert_der.as_ref());
        let mut s = String::from("sha256:");
        for b in digest {
            s.push_str(&format!("{b:02x}"));
        }
        s
    };
    assert!(spki_fp.starts_with("sha256:"));
    assert_eq!(spki_fp.len(), 7 + 64);
    assert_ne!(
        spki_fp, full_cert_fp,
        "SPKI SHA-256 must hash SubjectPublicKeyInfo DER, not the full X.509 certificate"
    );

    let meta1 = parse_cert_metadata(cert_der.as_ref()).unwrap();
    assert!(meta1.ip_sans.contains(&"192.168.1.42".parse().unwrap()));

    // Same SANs -> reuses persisted cert with identical SPKI fingerprint.
    let cfg_same =
        ensure_self_signed_tls(dir.path(), &["https://192.168.1.42:7432".to_owned()]).unwrap();
    let cert_same =
        rustls::pki_types::CertificateDer::from_pem_file(&cfg_same.cert_pem_path).unwrap();
    assert_eq!(
        extract_spki_sha256_fingerprint(cert_same.as_ref()).unwrap(),
        spki_fp
    );

    // Adding a new SAN -> refreshes cert so new SAN is present.
    let cfg_new = ensure_self_signed_tls(
        dir.path(),
        &[
            "https://192.168.1.42:7432".to_owned(),
            "https://10.42.0.7:7432".to_owned(),
        ],
    )
    .unwrap();
    let cert_new =
        rustls::pki_types::CertificateDer::from_pem_file(&cfg_new.cert_pem_path).unwrap();
    let meta_new = parse_cert_metadata(cert_new.as_ref()).unwrap();
    assert!(meta_new.ip_sans.contains(&"10.42.0.7".parse().unwrap()));
    assert_ne!(
        extract_spki_sha256_fingerprint(cert_new.as_ref()).unwrap(),
        spki_fp
    );
}

#[test]
fn session_hub_broadcasts_arc_raw_value_rpc_v2_frames_and_linearizable_replay() {
    let hub = SessionBroadcastHub::with_limits("sess-v2", 9, 16, 64 * 1024);
    let seq1 = hub.publish_rpc_v2_event(RpcStreamEvent::TextDelta {
        stream_id: Arc::from("s1"),
        content_index: 0,
        delta: "hello ".to_owned(),
    });
    let seq2 = hub.publish_rpc_v2_event(RpcStreamEvent::TextDelta {
        stream_id: Arc::from("s1"),
        content_index: 0,
        delta: "world".to_owned(),
    });
    assert_eq!((seq1, seq2), (1, 2));

    match hub.subscribe_with_cursor(Some(9), Some(1)) {
        SubscribePlan::Replay {
            epoch,
            events,
            current_seq,
            ..
        } => {
            assert_eq!(epoch, 9);
            assert_eq!(current_seq, 2);
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].seq, 2);
            let parsed: RpcEventFrame = serde_json::from_str(events[0].raw.get()).unwrap();
            assert_eq!(parsed.seq, 2);
            assert_eq!(parsed.epoch, 9);
        }
        SubscribePlan::NeedSnapshot { .. } => panic!("expected replay"),
    }
}

#[tokio::test]
async fn pair_redeem_rate_limit_and_retention_gc_work() {
    let dir = tempfile::tempdir().unwrap();
    let agent_dir = dir.path().join("agent");
    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let auth = RemoteAuthService::new(store.clone());

    let cfg = crate::common::base_coding_config(
        dir.path(),
        &agent_dir,
        "daemon-fixture",
        "test-model",
        pi_coding::Features::none(),
    );
    let pool = Arc::new(SessionPool::new_standalone(cfg).unwrap());
    let gateway = RemoteGateway::spawn(
        RemoteGatewayConfig::loopback_ephemeral(&agent_dir),
        auth,
        pool,
        None,
    )
    .await
    .unwrap();

    let base_url = format!("http://{}", gateway.local_addr());
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let http = reqwest::Client::new();
    let mut saw_429 = false;
    for _ in 0..20 {
        let resp = http
            .post(format!("{base_url}/v1/auth/pair/redeem"))
            .json(&json!({
                "code": "000000",
                "deviceName": "Brute",
                "platform": "cli"
            }))
            .send()
            .await
            .unwrap();
        if resp.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
            saw_429 = true;
            break;
        }
    }
    assert!(
        saw_429,
        "burst of /v1/auth/pair/redeem requests must trigger 429 rate limiting"
    );

    // Retention GC on SQLite store + 24h remote-blobs GC.
    let blobs_dir = agent_dir.join("daemon").join("remote-blobs");
    fs::create_dir_all(&blobs_dir).unwrap();
    let old_blob = blobs_dir.join("old.bin");
    let fresh_blob = blobs_dir.join("fresh.bin");
    fs::write(&old_blob, b"stale").unwrap();
    fs::write(&fresh_blob, b"fresh").unwrap();

    let pruned_none = prune_expired_blobs(
        &blobs_dir,
        SystemTime::now(),
        Duration::from_secs(24 * 3600),
    )
    .unwrap();
    assert_eq!(pruned_none, 0);

    let pruned_all = prune_expired_blobs(
        &blobs_dir,
        SystemTime::now() + Duration::from_secs(25 * 3600),
        Duration::from_secs(24 * 3600),
    )
    .unwrap();
    assert_eq!(pruned_all, 2);
    assert!(!old_blob.exists());
    assert!(!fresh_blob.exists());

    let now_ms = pi_core::time::unix_timestamp_ms();
    let gc = store
        .prune_terminal_rows(now_ms, 7 * 24 * 3600 * 1000)
        .unwrap();
    assert_eq!(gc.total_deleted(), 0);

    gateway.shutdown().await;
}
