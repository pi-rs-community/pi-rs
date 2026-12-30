use std::fs;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use pi_channel_sdk::{
    ChannelDeliveryError, ChannelPlugin, ChannelPluginDriver, OutboundDelivery, OutboundLevel,
    OutboundReceipt, ThreadKey,
};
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
use pi_plugin::AbortSignal;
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

#[test]
fn pair_redeem_rate_limiter_never_resets_existing_attacker_under_ip_spray() {
    use std::net::{IpAddr, Ipv4Addr};

    use pi_daemon::remote::PairRedeemRateLimiter;

    let limiter = PairRedeemRateLimiter::default();
    let attacker = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 1));
    for _ in 0..10 {
        assert!(limiter.allow(attacker), "first 10 requests should pass");
    }
    assert!(
        !limiter.allow(attacker),
        "11th request from exhausted attacker IP must be rejected"
    );

    // Spray 5,000 distinct spoofed/botnet IPs to exceed PAIR_REDEEM_MAX_TRACKED_IPS (4,096).
    for i in 0..5_000_u32 {
        let ip = IpAddr::V4(Ipv4Addr::new(
            10,
            0,
            ((i >> 8) & 0xff) as u8,
            (i & 0xff) as u8,
        ));
        let _ = limiter.allow(ip);
    }

    assert!(
        !limiter.allow(attacker),
        "IP spray must NEVER wipe active attacker rate-limit buckets"
    );
}

#[test]
fn tls_auto_matches_independent_rfc5480_p256_spki_vector_and_refreshes_near_expiry() {
    use pi_daemon::remote::tls_auto::generate_self_signed_cert_with_validity;
    use sha2::{Digest, Sha256};

    let dir = tempfile::tempdir().unwrap();
    // 1. Verify SPKI SHA-256 against an independent RFC 5480 P-256 SPKI prefix + raw 65-byte EC point.
    let now_secs = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let not_before = now_secs.saturating_sub(3600);
    let expiring_soon = now_secs + 15 * 24 * 3600; // 15 days left (< 30 days refresh threshold!)
    let (cert_pem, key_pem, raw_pub_key) = generate_self_signed_cert_with_validity(
        &["https://192.168.1.42:7432".to_owned()],
        not_before,
        expiring_soon,
    )
    .unwrap();
    assert_eq!(raw_pub_key.len(), 65);
    assert_eq!(raw_pub_key[0], 0x04, "expected uncompressed P-256 point");

    // Independent RFC 5480 DER encoding of P-256 SubjectPublicKeyInfo:
    // SEQUENCE(89) { SEQUENCE(19) { OID id-ecPublicKey, OID prime256v1 }, BIT STRING(66) { 0x00, pubkey[65] } }
    const P256_SPKI_PREFIX: &[u8] = &[
        0x30, 0x59, 0x30, 0x13, 0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02, 0x01, 0x06, 0x08,
        0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07, 0x03, 0x42, 0x00,
    ];
    let mut expected_spki_der = Vec::with_capacity(P256_SPKI_PREFIX.len() + raw_pub_key.len());
    expected_spki_der.extend_from_slice(P256_SPKI_PREFIX);
    expected_spki_der.extend_from_slice(&raw_pub_key);
    let expected_digest = Sha256::digest(&expected_spki_der);
    let mut expected_fp = String::from("sha256:");
    for b in expected_digest {
        expected_fp.push_str(&format!("{b:02x}"));
    }

    let cert_der = rustls::pki_types::CertificateDer::from_pem_slice(cert_pem.as_bytes()).unwrap();
    let actual_fp = extract_spki_sha256_fingerprint(cert_der.as_ref()).unwrap();
    assert_eq!(
        actual_fp, expected_fp,
        "SPKI fingerprint must match independent RFC 5480 P-256 SPKI SHA-256 vector bit-for-bit"
    );

    // 2. Persist the expiring-soon cert (< 30d left) and verify ensure_self_signed_tls regenerates it.
    let tls_dir = dir.path().join("tls");
    fs::create_dir_all(&tls_dir).unwrap();
    fs::write(tls_dir.join("cert.pem"), &cert_pem).unwrap();
    fs::write(tls_dir.join("key.pem"), &key_pem).unwrap();

    let refreshed =
        ensure_self_signed_tls(dir.path(), &["https://192.168.1.42:7432".to_owned()]).unwrap();
    let new_cert =
        rustls::pki_types::CertificateDer::from_pem_file(&refreshed.cert_pem_path).unwrap();
    let new_fp = extract_spki_sha256_fingerprint(new_cert.as_ref()).unwrap();
    assert_ne!(
        new_fp, actual_fp,
        "cert with < 30 days remaining must be regenerated by ensure_self_signed_tls"
    );
    let new_meta = parse_cert_metadata(new_cert.as_ref()).unwrap();
    assert!(
        new_meta.not_after_ms > ((now_secs + 60 * 24 * 3600) as i64) * 1000,
        "regenerated cert must have fresh validity > 60 days"
    );
}

#[tokio::test]
async fn daemon_rearms_absent_schedule_dir_watcher_and_wakes_on_job_file_write() {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use pi_daemon_store::{DueTimerJob, DueTimerSource, DurableInbox, GlobalTimerTicker};

    struct WatchingTimerSource {
        schedule_dir: PathBuf,
        scans: Arc<AtomicUsize>,
        woke: Arc<Notify>,
    }

    impl DueTimerSource for WatchingTimerSource {
        fn claim_due(&self, _now_ms: i64) -> Result<Vec<DueTimerJob>, DaemonError> {
            self.scans.fetch_add(1, Ordering::AcqRel);
            if self.schedule_dir.join("job.json").is_file() {
                self.woke.notify_waiters();
            }
            Ok(Vec::new())
        }

        fn next_due_at_ms(&self, _now_ms: i64) -> Result<Option<i64>, DaemonError> {
            Ok(None)
        }

        fn watch_roots(&self) -> Vec<PathBuf> {
            vec![self.schedule_dir.clone()]
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let agent_dir = dir.path().join("agent");
    let schedule_dir = agent_dir.join("schedule");
    // Deliberately absent at daemon startup!
    assert!(!schedule_dir.exists());

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let inbox = DurableInbox::new(store.clone(), pairing);
    let scans = Arc::new(AtomicUsize::new(0));
    let woke = Arc::new(Notify::new());
    let source = Arc::new(WatchingTimerSource {
        schedule_dir: schedule_dir.clone(),
        scans: Arc::clone(&scans),
        woke: Arc::clone(&woke),
    });
    let ticker = GlobalTimerTicker::new(source, inbox);

    let driver = Arc::new(ChannelPluginDriver::new(Vec::new()).unwrap());
    let host: Arc<dyn DaemonSessionHost> = Arc::new(NoopDaemonHost);
    let bound = DaemonRuntime::bind_with_dir(
        daemon_dir,
        store.clone(),
        driver,
        host,
        Some(ticker),
        DaemonRuntimeConfig::default(),
    )
    .unwrap();
    let spawned = bound.spawn();

    // Let startup scan settle.
    tokio::time::sleep(Duration::from_millis(100)).await;
    store.reset_query_count();
    let scans_before_idle = scans.load(Ordering::Acquire);
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(
        store.query_count(),
        0,
        "idle daemon with timer ticker must execute 0 SQLite polls"
    );
    assert_eq!(
        scans.load(Ordering::Acquire),
        scans_before_idle,
        "idle daemon must not poll schedule directory"
    );

    // Step 1: create previously absent schedule/ directory (fires parent event; must re-arm onto schedule_dir!).
    fs::create_dir_all(&schedule_dir).unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Step 2: write a new job file INSIDE schedule_dir -> re-armed watcher MUST wake the scheduler!
    let wait_wake = woke.notified();
    tokio::pin!(wait_wake);
    wait_wake.as_mut().enable();
    fs::write(schedule_dir.join("job.json"), b"{}").unwrap();
    tokio::time::timeout(Duration::from_secs(3), wait_wake)
        .await
        .expect("re-armed schedule/ watcher must wake scheduler when job file is written inside newly created directory");

    spawned.stop_and_join().await.unwrap();
}

#[tokio::test]
async fn remote_gateway_ws_speaks_native_rpc_v2_and_skips_cache_invalidation_on_deltas() {
    use futures::{SinkExt, StreamExt};
    use pi_daemon_store::{RemoteDevicePlatform, RemoteDeviceRole};
    use serde_json::Value;
    use tokio_tungstenite::tungstenite::{Message as WsMsg, client::IntoClientRequest};

    let dir = tempfile::tempdir().unwrap();
    let agent_dir = dir.path().join("agent");
    let repo_dir = dir.path().join("repo");
    fs::create_dir_all(&repo_dir).unwrap();
    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let auth = RemoteAuthService::new(store.clone());

    let cfg = crate::common::base_coding_config(
        &repo_dir,
        &agent_dir,
        "daemon-fixture",
        "test-model",
        pi_coding::Features::none(),
    );
    let pool = Arc::new(SessionPool::new_standalone(cfg).unwrap());
    let (live_tx, _) = tokio::sync::broadcast::channel::<Arc<RpcEventFrame>>(64);
    let gateway = RemoteGateway::spawn(
        RemoteGatewayConfig::loopback_ephemeral(&agent_dir),
        auth.clone(),
        Arc::clone(&pool),
        Some(live_tx.clone()),
    )
    .await
    .unwrap();

    // 1. Verify high-frequency TextDelta does NOT invalidate projects_cache, while RunFinished DOES.
    let gen0 = pool.projects_cache_generation_for_test();
    let _ = live_tx.send(Arc::new(RpcEventFrame {
        session_id: Arc::from("bg-1"),
        epoch: 1,
        seq: 1,
        event: RpcStreamEvent::TextDelta {
            stream_id: Arc::from("s1"),
            content_index: 0,
            delta: "tok".to_owned(),
        },
    }));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        pool.projects_cache_generation_for_test(),
        gen0,
        "TextDelta must not invalidate projects_cache"
    );
    let _ = live_tx.send(Arc::new(RpcEventFrame {
        session_id: Arc::from("bg-1"),
        epoch: 1,
        seq: 2,
        event: RpcStreamEvent::RunFinished {
            claim_id: None,
            deferred_for_approval: false,
            error: None,
        },
    }));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        pool.projects_cache_generation_for_test() > gen0,
        "RunFinished lifecycle event must invalidate projects_cache"
    );

    // 2. Pair a device, obtain a one-time WS ticket, connect via subprotocol `pi-ticket.<t>`,
    //    and exchange unified JSON-RPC 2.0 (`initialize` + `session/list`).
    let now_ms = pi_core::time::unix_timestamp_ms();
    let code = auth
        .issue_pairing_code(RemoteDeviceRole::Owner, now_ms)
        .unwrap();
    let paired = auth
        .redeem_pairing_code(
            &code.code,
            "jsonrpc-client",
            RemoteDevicePlatform::Cli,
            now_ms,
        )
        .unwrap()
        .unwrap();
    let device = auth
        .authenticate_bearer(&paired.device_token, now_ms)
        .unwrap()
        .unwrap();
    let ticket = auth.mint_ws_ticket(&device, now_ms).unwrap().ticket;

    let ws_url = format!("ws://{}/v1/ws", gateway.local_addr());
    let mut req = ws_url.into_client_request().unwrap();
    req.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        format!("pi-ticket.{ticket}").parse().unwrap(),
    );
    let (mut ws, _) = tokio_tungstenite::connect_async(req).await.unwrap();

    ws.send(WsMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "ws-init",
            "method": "initialize",
            "params": { "protocolVersion": 1 }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let init_text = tokio::time::timeout(Duration::from_secs(3), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
    let init_val: Value = serde_json::from_str(&init_text).unwrap();
    assert_eq!(init_val["jsonrpc"], "2.0");
    assert_eq!(init_val["id"], "ws-init");
    assert_eq!(init_val["result"]["runtimeMode"], "gateway");

    ws.send(WsMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "ws-list",
            "method": "session/list",
            "params": {}
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();

    let reply_text = tokio::time::timeout(Duration::from_secs(3), ws.next())
        .await
        .expect("timed out waiting for JSON-RPC session/list response over /v1/ws")
        .unwrap()
        .unwrap()
        .into_text()
        .unwrap();
    let reply_val: Value = serde_json::from_str(&reply_text).unwrap();
    assert_eq!(reply_val["jsonrpc"], "2.0");
    assert_eq!(reply_val["id"], "ws-list");
    assert!(reply_val["result"]["sessions"].is_array());

    gateway.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn daemon_sock_bounds_line_reads_linearizes_subscribe_and_supports_followup_and_get_state() {
    use pi_daemon::interactive::CreateInteractiveSessionRequest;
    use pi_rpc::jsonrpc::{
        IncomingJsonRpc, JsonRpcId, decode_jsonrpc_notification_to_event_frame,
        parse_incoming_jsonrpc,
    };
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixStream;

    let dir = tempfile::tempdir().unwrap();
    let agent_dir = dir.path().join("agent");
    let repo_dir = dir.path().join("repo");
    fs::create_dir_all(&repo_dir).unwrap();
    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();

    let cfg = crate::common::base_coding_config(
        &repo_dir,
        &agent_dir,
        "daemon-fixture",
        "test-model",
        pi_coding::Features::none(),
    );
    let pool = Arc::new(SessionPool::new_standalone(cfg).unwrap());
    let entry = pool
        .create_session(CreateInteractiveSessionRequest {
            cwd: repo_dir.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let sid = entry.session_id().to_owned();

    // Publish 2 events onto entry.hub() BEFORE subscribing so hub.current_seq() >= 2.
    let seq1 = entry.hub().publish_rpc_v2_event(RpcStreamEvent::Notice {
        level: "info".to_owned(),
        message: "pre-1".to_owned(),
    });
    let seq2 = entry.hub().publish_rpc_v2_event(RpcStreamEvent::Notice {
        level: "info".to_owned(),
        message: "pre-2".to_owned(),
    });
    assert!(seq2 > seq1);

    let driver = Arc::new(ChannelPluginDriver::new(Vec::new()).unwrap());
    let host: Arc<dyn DaemonSessionHost> = Arc::new(NoopDaemonHost);
    let bound = DaemonRuntime::bind_with_dir(
        daemon_dir,
        store,
        driver,
        host,
        None,
        DaemonRuntimeConfig::default(),
    )
    .unwrap();
    bound.attach_interactive_sessions(Arc::clone(&pool));
    let sock_path = bound.socket_path().to_path_buf();
    let spawned = bound.spawn();

    // 1. Handshake over daemon.sock using unified JSON-RPC 2.0, then test `session/subscribe`
    //    linearizes on entry.hub() seq and replays `fromSeqExclusive = seq1`.
    let stream = UnixStream::connect(&sock_path).await.unwrap();
    let (r, mut w) = stream.into_split();
    let mut reader = BufReader::new(r).lines();

    let init_req = json!({
        "jsonrpc": "2.0",
        "id": "init-1",
        "method": "initialize",
        "params": { "protocolVersion": 1 }
    });
    w.write_all(format!("{}\n", init_req).as_bytes())
        .await
        .unwrap();
    w.flush().await.unwrap();
    let init_line = tokio::time::timeout(Duration::from_secs(2), reader.next_line())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        parse_incoming_jsonrpc(init_line.as_bytes()),
        IncomingJsonRpc::Response { result: Ok(_), .. }
    ));

    let sub_req = json!({
        "jsonrpc": "2.0",
        "id": "sub-1",
        "method": "session/subscribe",
        "params": {
            "sessionId": sid,
            "fromSeqExclusive": seq1
        }
    });
    w.write_all(format!("{}\n", sub_req).as_bytes())
        .await
        .unwrap();
    w.flush().await.unwrap();

    // Expect session/subscribe response with seq == entry.hub().current_seq() (>= seq2), plus replayed event seq2!
    let mut saw_subscribed = false;
    let mut saw_replayed_seq2 = false;
    for _ in 0..4 {
        let Ok(Ok(Some(line))) =
            tokio::time::timeout(Duration::from_secs(2), reader.next_line()).await
        else {
            break;
        };
        match parse_incoming_jsonrpc(line.as_bytes()) {
            IncomingJsonRpc::Response {
                id,
                result: Ok(val),
            } if id == JsonRpcId::from("sub-1") => {
                let epoch = val
                    .get("epoch")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap();
                let seq = val.get("seq").and_then(serde_json::Value::as_u64).unwrap();
                assert_eq!(epoch, entry.hub().epoch());
                assert!(
                    seq >= seq2,
                    "session/subscribe seq ({seq}) must match hub seq (>= {seq2}), not snap.revision"
                );
                saw_subscribed = true;
            }
            IncomingJsonRpc::Notification(notif) => {
                if let Ok(Some(frame)) = decode_jsonrpc_notification_to_event_frame(&notif)
                    && frame.seq == seq2
                {
                    saw_replayed_seq2 = true;
                }
            }
            _ => {}
        }
        if saw_subscribed && saw_replayed_seq2 {
            break;
        }
    }
    assert!(saw_subscribed, "expected session/subscribe response");
    assert!(
        saw_replayed_seq2,
        "expected fromSeqExclusive replay of seq={seq2} from SessionBroadcastHub ring buffer"
    );

    // 2. Standard session command (`session/getState`) must work over daemon.sock!
    let state_req = json!({
        "jsonrpc": "2.0",
        "id": "gs-1",
        "method": "session/getState",
        "params": { "sessionId": sid }
    });
    w.write_all(format!("{}\n", state_req).as_bytes())
        .await
        .unwrap();
    w.flush().await.unwrap();
    let mut saw_get_state = false;
    for _ in 0..4 {
        let line = tokio::time::timeout(Duration::from_secs(2), reader.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let IncomingJsonRpc::Response { id, result } = parse_incoming_jsonrpc(line.as_bytes())
            && id == JsonRpcId::from("gs-1")
        {
            assert!(
                result.is_ok(),
                "session/getState over daemon.sock must succeed, got {result:?}"
            );
            saw_get_state = true;
            break;
        }
    }
    assert!(
        saw_get_state,
        "missing session/getState response over daemon.sock"
    );

    spawned.stop_and_join().await.unwrap();
}
