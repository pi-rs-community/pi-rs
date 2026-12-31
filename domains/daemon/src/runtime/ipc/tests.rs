use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use pi_channel_sdk::{
    ChannelPluginDriver, ChannelPluginFactory, ChannelPrincipal, InboundEnvelope, InboundKind,
    ReplyPolicy, ThreadKey,
};
use pi_core::Message;
use pi_plugin::PrepareError;
use pi_rpc::schema::{RpcEventFrame, RpcStreamEvent};

use super::*;
use crate::{
    DaemonError, DaemonReloadController, DaemonRuntime, DaemonRuntimeConfig, DaemonSessionHost,
    DaemonStore, DurableInbox, HostClaimOutcome, InboxClaim, LiveEventSink,
    LocalWebhookChannelPlugin, LocalWebhookOptions, PairingService, PendingApproval,
    PrivateDaemonDir, StagedDaemonReload,
};

#[derive(Default)]
struct RecordingHost {
    recovered_flags: Mutex<Vec<(String, bool)>>,
    live_sink: Mutex<Option<LiveEventSink>>,
}

impl RecordingHost {
    fn emit(&self, session_id: &str, event: RpcStreamEvent) {
        if let Some(ref sink) = *self.live_sink.lock().unwrap() {
            sink(Arc::new(RpcEventFrame {
                session_id: Arc::from(session_id),
                epoch: 0,
                seq: 0,
                event,
            }));
        }
    }
}

#[async_trait]
impl DaemonSessionHost for RecordingHost {
    fn set_live_event_sink(&self, sink: Option<LiveEventSink>) {
        *self.live_sink.lock().unwrap() = sink;
    }

    async fn execute_claim(&self, claim: InboxClaim) -> Result<HostClaimOutcome, DaemonError> {
        self.recovered_flags
            .lock()
            .unwrap()
            .push((claim.event_id.clone(), claim.recovered_from_crash));
        Ok(HostClaimOutcome {
            claim_id: claim.claim_id,
            thread: claim.thread,
            session_id: "sess-recovered-1".to_owned(),
            session_jsonl_path: Some(PathBuf::from("/tmp/sess-recovered-1.jsonl")),
            active_cwd: PathBuf::from("/tmp"),
            active_workspace: Some("checkout".to_owned()),
            deferred_for_approval: false,
            diagnostics: Vec::new(),
        })
    }

    async fn evict_idle_sessions(&self) -> usize {
        0
    }

    fn active_in_memory_session_count(&self) -> usize {
        1
    }

    fn thread_for_session(&self, session_id: &str) -> Option<ThreadKey> {
        (session_id == "sess-recovered-1").then(|| ThreadKey::new("feishu", "dm-owner"))
    }

    async fn list_sessions(&self, now_ms: i64) -> Result<Vec<DaemonSessionSummary>, DaemonError> {
        Ok(vec![DaemonSessionSummary {
            session_id: "sess-recovered-1".to_owned(),
            thread: ThreadKey::new("feishu", "dm-owner"),
            workspace: Some("checkout".to_owned()),
            cwd: PathBuf::from("/tmp/wt"),
            worktree_path: Some(PathBuf::from("/tmp/wt")),
            branch: Some("pi/sess-rec".to_owned()),
            session_jsonl_path: PathBuf::from("/tmp/sess-recovered-1.jsonl"),
            is_running: false,
            in_memory: true,
            pending_approvals: 0,
            updated_at_ms: now_ms,
        }])
    }

    async fn session_snapshot_v2(
        &self,
        target: &str,
        _now_ms: i64,
    ) -> Result<UnifiedSessionSnapshotV2, DaemonError> {
        if target != "sess-recovered-1" && target != "latest" {
            return Err(DaemonError::InvalidInput(format!(
                "unknown session: {target}"
            )));
        }
        Ok(UnifiedSessionSnapshotV2 {
            session_id: "sess-recovered-1".to_owned(),
            epoch: 0,
            seq: 0,
            thread: ThreadKey::new("feishu", "dm-owner"),
            workspace: Some("checkout".to_owned()),
            cwd: PathBuf::from("/tmp/wt"),
            worktree_path: Some(PathBuf::from("/tmp/wt")),
            branch: Some("pi/sess-rec".to_owned()),
            session_jsonl_path: PathBuf::from("/tmp/sess-recovered-1.jsonl"),
            is_running: true,
            in_memory: true,
            messages: Vec::new(),
            pending_approvals: Vec::new(),
        })
    }

    async fn steer_or_resolve_idle_session(
        &self,
        target: &str,
        _text: &str,
    ) -> Result<(String, ThreadKey, bool), DaemonError> {
        if target != "sess-recovered-1" {
            return Err(DaemonError::InvalidInput(format!(
                "unknown session: {target}"
            )));
        }
        Ok((
            "sess-recovered-1".to_owned(),
            ThreadKey::new("feishu", "dm-owner"),
            true,
        ))
    }

    async fn interrupt_session(&self, target: &str) -> Result<(String, bool), DaemonError> {
        if target != "sess-recovered-1" {
            return Err(DaemonError::InvalidInput(format!(
                "unknown session: {target}"
            )));
        }
        Ok(("sess-recovered-1".to_owned(), true))
    }

    async fn release_session_lease(
        &self,
        target: &str,
    ) -> Result<SessionLeaseRelease, DaemonError> {
        if target != "sess-recovered-1" {
            return Err(DaemonError::InvalidInput(format!(
                "unknown session: {target}"
            )));
        }
        Ok(SessionLeaseRelease {
            session_id: "sess-recovered-1".to_owned(),
            thread: ThreadKey::new("feishu", "dm-owner"),
            session_jsonl_path: PathBuf::from("/tmp/sess-recovered-1.jsonl"),
            cwd: PathBuf::from("/tmp/wt"),
            worktree_path: Some(PathBuf::from("/tmp/wt")),
            branch: Some("pi/sess-rec".to_owned()),
        })
    }

    async fn handoff_session(
        &self,
        thread: &ThreadKey,
        session_id_or_path: &str,
    ) -> Result<DaemonHandoffReport, DaemonError> {
        Ok(DaemonHandoffReport {
            session_id: session_id_or_path.to_owned(),
            thread: thread.clone(),
            session_jsonl_path: PathBuf::from("/tmp/adopted.jsonl"),
        })
    }

    fn list_worktrees(&self) -> Result<Vec<DaemonWorktreeInfo>, DaemonError> {
        Ok(Vec::new())
    }

    fn prune_worktrees(&self, _max_idle_ms: i64) -> Result<Vec<DaemonWorktreeInfo>, DaemonError> {
        Ok(Vec::new())
    }

    async fn shutdown(&self) -> Result<(), DaemonError> {
        Ok(())
    }
}

#[tokio::test]
async fn daemon_reclaims_stale_socket_file_when_lock_is_unheld_and_refuses_second_live_daemon() {
    let sandbox = tempfile::tempdir().expect("create tempdir");
    let agent_dir = sandbox.path().join("agent");

    // 1. Seed a prior crashed daemon state: an orphaned `'claimed'` Inbox lease + a stale `daemon.sock`
    //    file left behind after `SIGKILL` (with `daemon.lock` now unheld!).
    let orphaned_event_id = {
        let dir = PrivateDaemonDir::open(&agent_dir).expect("open initial daemon dir");
        let store = DaemonStore::open(&dir).expect("open initial store");
        let pairing = PairingService::new(store.clone());
        let inbox = DurableInbox::new(store, pairing.clone());
        let thread = ThreadKey::new("feishu", "dm-owner");
        pairing
            .bind_owner("feishu", "owner-alice", &thread, true, 1_000)
            .expect("bind owner");
        inbox
            .admit(
                InboundEnvelope::new(
                    thread,
                    ChannelPrincipal::new("owner-alice"),
                    InboundKind::Prompt {
                        text: "Interrupted before crash".to_owned(),
                        attachments: Vec::new(),
                        workspace_hint: None,
                        reply_policy: ReplyPolicy::Conversational,
                    },
                )
                .with_dedupe_key("crash-msg-1"),
                1_500,
            )
            .expect("admit pre-crash prompt");
        let claimed = inbox
            .claim_next_ready(1_500, 4)
            .expect("claim pre-crash prompt")
            .expect("claim exists");
        assert!(!claimed.recovered_from_crash);

        // Leave behind a dummy `daemon.sock` file simulating an unclean SIGKILL exit.
        std::fs::write(dir.socket_path(), b"stale-socket-placeholder")
            .expect("write dummy stale daemon.sock");
        claimed.event_id
    };

    let sock_path = agent_dir.join("daemon").join("daemon.sock");
    assert!(sock_path.exists(), "stale daemon.sock must exist pre-bind");

    // 2. First `DaemonRuntime::bind` acquires `daemon.lock` FIRST, reclaims stale `daemon.sock`,
    //    binds `UnixListener` with `0600` permissions, and recovers the orphaned `Running` claim!
    let host = Arc::new(RecordingHost::default());
    let host_for_first: Arc<dyn DaemonSessionHost> = host.clone();
    let bound = DaemonRuntime::bind(&agent_dir, DaemonRuntimeConfig::default(), move |_store| {
        Ok((
            Arc::new(ChannelPluginDriver::empty()),
            Arc::clone(&host_for_first),
            None,
        ))
    })
    .expect("first DaemonRuntime::bind must reclaim stale socket and succeed");
    assert_eq!(bound.recovered_claims(), 1);

    #[cfg(unix)]
    {
        use std::os::unix::fs::{FileTypeExt, PermissionsExt};
        let meta = std::fs::symlink_metadata(bound.socket_path()).expect("stat live daemon.sock");
        assert!(
            meta.file_type().is_socket(),
            "reclaimed daemon.sock must be a bound Unix domain socket"
        );
        assert_eq!(
            meta.permissions().mode() & 0o777,
            0o600,
            "daemon.sock must enforce 0600 permissions"
        );
    }

    // 3. While the first daemon is live, a second `DaemonRuntime::bind` MUST fail with `AlreadyRunning`
    //    BEFORE unlinking or disturbing the first daemon's active `daemon.sock`!
    let second_attempt =
        DaemonRuntime::bind(&agent_dir, DaemonRuntimeConfig::default(), |_store| {
            Ok((
                Arc::new(ChannelPluginDriver::empty()),
                Arc::new(RecordingHost::default()),
                None,
            ))
        });
    assert!(
        matches!(second_attempt, Err(DaemonError::AlreadyRunning { .. })),
        "second live DaemonRuntime::bind must return AlreadyRunning, got: {second_attempt:?}"
    );

    // 4. Spawn the bound engine and verify `Status` works over `daemon.sock` (proving the second
    //    failed bind did NOT unlink the live socket!) and the recovered claim executes with `recovered_from_crash == true`.
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);
    let running = bound.spawn();
    let status = client
        .status()
        .await
        .expect("query Status over reclaimed daemon.sock");
    assert_eq!(status.pid, std::process::id());

    for _ in 0..50 {
        if !host.recovered_flags.lock().unwrap().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        host.recovered_flags.lock().unwrap().as_slice(),
        &[(orphaned_event_id, true)]
    );

    client.stop().await.expect("send Stop over IPC");
    running.stop_and_join().await.expect("clean daemon stop");
    assert!(
        !sock_path.exists(),
        "clean shutdown must unlink daemon.sock while holding daemon.lock"
    );
}

#[tokio::test]
async fn ipc_supports_atomic_reload_rollback_live_session_subscription_and_takeover_release() {
    let sandbox = tempfile::tempdir().expect("create tempdir");
    let agent_dir = sandbox.path().join("agent");
    let host = Arc::new(RecordingHost::default());
    let host_dyn: Arc<dyn DaemonSessionHost> = host.clone();

    let reload_should_fail = Arc::new(Mutex::new(true));
    let reload_flag = Arc::clone(&reload_should_fail);
    struct ReloadToggle(Arc<Mutex<bool>>);
    impl DaemonReloadController for ReloadToggle {
        fn stage_reload(
            &self,
            _ctx: &pi_plugin::PrepareContext,
        ) -> Result<StagedDaemonReload, String> {
            let factories = if *self.0.lock().unwrap() {
                vec![ChannelPluginFactory::new(|_ctx| {
                    Err(PrepareError::InvalidOptions(
                        "bad candidate config".to_owned(),
                    ))
                })]
            } else {
                let plugin = LocalWebhookChannelPlugin::new(LocalWebhookOptions::loopback(
                    "reloaded-secret",
                ))
                .map_err(|e| e.to_string())?;
                vec![ChannelPluginFactory::pinned(Arc::new(plugin))]
            };
            Ok(StagedDaemonReload {
                channel_factories: Some(factories),
                signal_config: None,
            })
        }
    }

    let options = DaemonRuntimeConfig {
        reload_controller: Some(Arc::new(ReloadToggle(reload_flag))),
        ..DaemonRuntimeConfig::default()
    };

    let initial_webhook = Arc::new(
        LocalWebhookChannelPlugin::new(LocalWebhookOptions::loopback("initial-secret")).unwrap(),
    );
    let initial_driver = Arc::new(ChannelPluginDriver::new(vec![initial_webhook]).unwrap());

    let bound = DaemonRuntime::bind(&agent_dir, options, move |_store| {
        Ok((Arc::clone(&initial_driver), Arc::clone(&host_dyn), None))
    })
    .expect("bind engine");
    let running = bound.spawn();
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);

    // 1. Failed reload preserves active generation 1 and channel `local-webhook`.
    let failed_reload = client.reload().await;
    assert!(failed_reload.is_err(), "invalid candidate reload must fail");
    let status_after_fail = client.status().await.unwrap();
    assert_eq!(status_after_fail.channel_generation, 1);
    assert_eq!(status_after_fail.active_channels, vec!["local-webhook"]);

    // 2. Valid reload swaps atomically to generation 2.
    *reload_should_fail.lock().unwrap() = false;
    let reloaded = client.reload().await.expect("valid reload succeeds");
    assert_eq!(reloaded.channel_generation, 2);
    assert_eq!(reloaded.active_channels, vec!["local-webhook"]);

    // 3. Pair, ListSessions, SubscribeSession (Snapshot + LiveEvent + clean detach), Steer, Interrupt, ReleaseSessionLease.
    let paired = client.pair(Some("feishu".to_owned()), false).await.unwrap();
    assert_eq!(paired.issued_code.as_deref().map(str::len), Some(6));

    let sessions = client.list_sessions().await.unwrap();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].session_id, "sess-recovered-1");

    let (snapshot, mut stream) = client.subscribe_session("sess-recovered-1").await.unwrap();
    assert_eq!(snapshot.session_id, "sess-recovered-1");
    assert_eq!(snapshot.branch.as_deref(), Some("pi/sess-rec"));

    host.emit(
        "other-session",
        RpcStreamEvent::TextDelta {
            stream_id: Arc::from("s"),
            content_index: 0,
            delta: "filtered-out".to_owned(),
        },
    );
    host.emit(
        "sess-recovered-1",
        RpcStreamEvent::TextDelta {
            stream_id: Arc::from("s"),
            content_index: 0,
            delta: "hello-attached-tui".to_owned(),
        },
    );

    let ev = tokio::time::timeout(Duration::from_secs(2), stream.next_event())
        .await
        .expect("live event timeout")
        .expect("next_event ok")
        .expect("event present");
    assert_eq!(ev.session_id.as_ref(), "sess-recovered-1");
    assert!(
        ev.epoch >= 1,
        "expected monotonic epoch >= 1, got {}",
        ev.epoch
    );
    assert!(ev.seq >= 1, "expected monotonic seq >= 1, got {}", ev.seq);
    assert_eq!(
        ev.event,
        RpcStreamEvent::TextDelta {
            stream_id: Arc::from("s"),
            content_index: 0,
            delta: "hello-attached-tui".to_owned(),
        }
    );
    drop(stream); // Clean detach leaves daemon alive!

    let steered = client
        .steer_session("sess-recovered-1", "focus on root cause")
        .await
        .unwrap();
    assert!(steered.steered_live_run);

    let (interrupted_id, was_running) = client.interrupt_session("sess-recovered-1").await.unwrap();
    assert_eq!(interrupted_id, "sess-recovered-1");
    assert!(was_running);

    let release = client
        .release_session_lease("sess-recovered-1")
        .await
        .unwrap();
    assert_eq!(release.session_id, "sess-recovered-1");
    assert_eq!(release.branch.as_deref(), Some("pi/sess-rec"));

    client.stop().await.unwrap();
    running.stop_and_join().await.unwrap();
}

#[derive(Clone)]
enum ScriptedClaimBehavior {
    TransientErr(&'static str),
    InvalidInputErr(&'static str),
    Panic(&'static str),
    Succeed,
}

struct FailingThenRecoveringHost {
    behaviors: Mutex<std::collections::VecDeque<ScriptedClaimBehavior>>,
    succeeded_dedupe_keys: Mutex<Vec<(ThreadKey, Option<String>)>>,
}

#[async_trait]
impl DaemonSessionHost for FailingThenRecoveringHost {
    async fn execute_claim(&self, claim: InboxClaim) -> Result<HostClaimOutcome, DaemonError> {
        let next = self
            .behaviors
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(ScriptedClaimBehavior::Succeed);
        match next {
            ScriptedClaimBehavior::TransientErr(msg) => {
                Err(DaemonError::TransientStorage(msg.to_owned()))
            }
            ScriptedClaimBehavior::InvalidInputErr(msg) => {
                Err(DaemonError::InvalidInput(msg.to_owned()))
            }
            ScriptedClaimBehavior::Panic(msg) => panic!("{msg}"),
            ScriptedClaimBehavior::Succeed => {
                let dedupe = claim
                    .envelopes
                    .first()
                    .and_then(|env| env.dedupe_key.clone());
                self.succeeded_dedupe_keys
                    .lock()
                    .unwrap()
                    .push((claim.thread.clone(), dedupe));
                Ok(HostClaimOutcome {
                    claim_id: claim.claim_id,
                    thread: claim.thread,
                    session_id: "sess-after-failures".to_owned(),
                    session_jsonl_path: None,
                    active_cwd: PathBuf::from("/tmp"),
                    active_workspace: None,
                    deferred_for_approval: false,
                    diagnostics: Vec::new(),
                })
            }
        }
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

    async fn list_sessions(&self, _now_ms: i64) -> Result<Vec<DaemonSessionSummary>, DaemonError> {
        Ok(Vec::new())
    }

    async fn session_snapshot_v2(
        &self,
        target: &str,
        _now_ms: i64,
    ) -> Result<UnifiedSessionSnapshotV2, DaemonError> {
        Err(DaemonError::InvalidInput(format!(
            "unknown session: {target}"
        )))
    }

    async fn steer_or_resolve_idle_session(
        &self,
        target: &str,
        _text: &str,
    ) -> Result<(String, ThreadKey, bool), DaemonError> {
        Err(DaemonError::InvalidInput(format!(
            "unknown session: {target}"
        )))
    }

    async fn interrupt_session(&self, target: &str) -> Result<(String, bool), DaemonError> {
        Err(DaemonError::InvalidInput(format!(
            "unknown session: {target}"
        )))
    }

    async fn release_session_lease(
        &self,
        target: &str,
    ) -> Result<SessionLeaseRelease, DaemonError> {
        Err(DaemonError::InvalidInput(format!(
            "unknown session: {target}"
        )))
    }

    async fn handoff_session(
        &self,
        thread: &ThreadKey,
        session_id_or_path: &str,
    ) -> Result<DaemonHandoffReport, DaemonError> {
        Ok(DaemonHandoffReport {
            session_id: session_id_or_path.to_owned(),
            thread: thread.clone(),
            session_jsonl_path: PathBuf::from("/tmp/handoff.jsonl"),
        })
    }

    fn list_worktrees(&self) -> Result<Vec<DaemonWorktreeInfo>, DaemonError> {
        Ok(Vec::new())
    }

    fn prune_worktrees(&self, _max_idle_ms: i64) -> Result<Vec<DaemonWorktreeInfo>, DaemonError> {
        Ok(Vec::new())
    }

    async fn shutdown(&self) -> Result<(), DaemonError> {
        Ok(())
    }
}

struct OneShotTimerSource {
    job: Mutex<Option<crate::DueTimerJob>>,
}

impl crate::DueTimerSource for OneShotTimerSource {
    fn claim_due(&self, _now_ms: i64) -> Result<Vec<crate::DueTimerJob>, DaemonError> {
        Ok(self.job.lock().unwrap().take().into_iter().collect())
    }
}

#[tokio::test]
async fn daemon_engine_settles_failed_and_panicking_claims_without_deadlocking_thread_or_pool() {
    let sandbox = tempfile::tempdir().expect("tempdir");
    let agent_dir = sandbox.path().join("agent");

    // Pre-seed 3 distinct-thread prompts + 1 due timer (4 concurrent failing claims) and then
    // enqueue 2 more consecutive failures on `same_thread` (`InvalidInput` and a task panic!)
    // once the prior run settles (since pre-seeded contiguous same-thread prompts now coalesce
    // into a single batch).
    let same_thread = ThreadKey::new("feishu", "dm-same-thread");
    {
        let dir = PrivateDaemonDir::open(&agent_dir).expect("open daemon dir");
        let store = DaemonStore::open(&dir).expect("open store");
        let pairing = PairingService::new(store.clone());
        let inbox = DurableInbox::new(store, pairing);

        for (idx, thread) in [
            same_thread.clone(),
            ThreadKey::new("feishu", "dm-other-1"),
            ThreadKey::new("feishu", "dm-other-2"),
        ]
        .into_iter()
        .enumerate()
        {
            let env = InboundEnvelope::new(
                thread,
                ChannelPrincipal::new("owner-1").with_verified_owner(true),
                InboundKind::Prompt {
                    text: format!("failing prompt {idx}"),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                },
            )
            .with_dedupe_key(format!("dedupe-fail-{idx}"));
            inbox.admit_trusted(env, 10 + idx as i64).unwrap();
        }
    }

    let settled_timer_outcome: Arc<Mutex<Option<crate::TimerRunOutcome>>> =
        Arc::new(Mutex::new(None));
    let settled_timer_clone = Arc::clone(&settled_timer_outcome);
    let timer_source: Arc<dyn crate::DueTimerSource> = Arc::new(OneShotTimerSource {
        job: Mutex::new(Some(
            crate::DueTimerJob::new("run-fail-1", "job-fail-1", "failing-job", "timer wake")
                .with_on_settle(move |outcome| {
                    *settled_timer_clone.lock().unwrap() = Some(outcome);
                    Ok(())
                }),
        )),
    });

    let host = Arc::new(FailingThenRecoveringHost {
        behaviors: Mutex::new(
            vec![
                ScriptedClaimBehavior::TransientErr("simulated transient LLM failure 1"),
                ScriptedClaimBehavior::TransientErr("simulated aborted run 2"),
                ScriptedClaimBehavior::TransientErr("simulated transient failure 3"),
                ScriptedClaimBehavior::TransientErr("simulated timer run failure 4"),
                ScriptedClaimBehavior::InvalidInputErr("simulated stale approval decision"),
                ScriptedClaimBehavior::Panic("simulated host task panic"),
            ]
            .into(),
        ),
        succeeded_dedupe_keys: Mutex::new(Vec::new()),
    });
    let host_dyn: Arc<dyn DaemonSessionHost> = host.clone();

    let options = DaemonRuntimeConfig {
        max_concurrent_runs: 4,
        idle_check_interval: Duration::from_millis(10),
        ..DaemonRuntimeConfig::default()
    };
    let driver = Arc::new(ChannelPluginDriver::new(Vec::new()).unwrap());

    let inbox_handle_slot: Arc<Mutex<Option<DurableInbox>>> = Arc::new(Mutex::new(None));
    let inbox_handle_slot_clone = Arc::clone(&inbox_handle_slot);
    let bound = DaemonRuntime::bind(&agent_dir, options, move |store| {
        let pairing = PairingService::new(store.clone());
        let inbox = DurableInbox::new(store.clone(), pairing);
        *inbox_handle_slot_clone.lock().unwrap() = Some(inbox.clone());
        let ticker = crate::GlobalTimerTicker::new(Arc::clone(&timer_source), inbox);
        Ok((Arc::clone(&driver), Arc::clone(&host_dyn), Some(ticker)))
    })
    .expect("bind engine");
    let inbox_handle = inbox_handle_slot
        .lock()
        .unwrap()
        .take()
        .expect("captured runtime inbox");
    let running = bound.spawn();
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);

    // Wait for the initial 4 failing claims (3 prompts + 1 timer) to run and settle cleanly.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let status = client.status().await.expect("status");
        if status.inbox.pending == 0 && status.inbox.claimed == 0 && status.inbox.completed == 4 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for initial failed claims to settle; status={status:?}"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // Sequentially trigger InvalidInputErr and Panic on `same_thread` (bringing total settled
    // failures to 6 across 3 consecutive failures on `same_thread` + 2 other threads + 1 timer).
    for (idx, expected_completed) in [(3_usize, 5_usize), (4_usize, 6_usize)] {
        let env = InboundEnvelope::new(
            same_thread.clone(),
            ChannelPrincipal::new("owner-1").with_verified_owner(true),
            InboundKind::Prompt {
                text: format!("failing prompt {idx}"),
                attachments: Vec::new(),
                workspace_hint: None,
                reply_policy: ReplyPolicy::Conversational,
            },
        )
        .with_dedupe_key(format!("dedupe-fail-{idx}"));
        inbox_handle
            .admit_trusted(env, 1_000 + idx as i64)
            .expect("admit sequential same_thread failing prompt");

        let step_deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let status = client.status().await.expect("status");
            if status.inbox.pending == 0
                && status.inbox.claimed == 0
                && status.inbox.completed == expected_completed
            {
                break;
            }
            assert!(
                std::time::Instant::now() < step_deadline,
                "timed out waiting for sequential failure {idx}; status={status:?}"
            );
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }

    // Verify the failed timer's lease was also settled by `DaemonEngine` (no leaked timer lease).
    let timer_outcome = settled_timer_outcome
        .lock()
        .unwrap()
        .clone()
        .expect("failed timer lease must be settled");
    assert!(
        timer_outcome.error.is_some(),
        "settled timer outcome must record failure: {timer_outcome:?}"
    );

    // Now enqueue a follow-up prompt on `same_thread` (which failed 3 times including a panic!)
    // and verify it claims, executes, and completes cleanly with `status.inbox.claimed == 0`.
    let recovery_env = InboundEnvelope::new(
        same_thread.clone(),
        ChannelPrincipal::new("owner-1").with_verified_owner(true),
        InboundKind::Prompt {
            text: "follow-up prompt after 6 failures".to_owned(),
            attachments: Vec::new(),
            workspace_hint: None,
            reply_policy: ReplyPolicy::Conversational,
        },
    )
    .with_dedupe_key("dedupe-after-failures-ok");
    inbox_handle
        .admit_trusted(recovery_env, 10_000)
        .expect("admit follow-up prompt");

    let ok_deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let status = client.status().await.expect("status after recovery prompt");
        if status.inbox.pending == 0 && status.inbox.claimed == 0 && status.inbox.completed == 7 {
            break;
        }
        assert!(
            std::time::Instant::now() < ok_deadline,
            "follow-up prompt on same ThreadKey deadlocked or did not complete; status={status:?}"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    assert_eq!(
        *host.succeeded_dedupe_keys.lock().unwrap(),
        vec![(same_thread, Some("dedupe-after-failures-ok".to_owned()))]
    );

    client.stop().await.unwrap();
    running.stop_and_join().await.unwrap();
}

struct ApprovalTicketCheckingHost {
    approvals: crate::ApprovalService,
    verified_grants: Mutex<Vec<String>>,
    race_errors: Mutex<Vec<String>>,
}

#[async_trait]
impl DaemonSessionHost for ApprovalTicketCheckingHost {
    async fn execute_claim(&self, claim: InboxClaim) -> Result<HostClaimOutcome, DaemonError> {
        for env in &claim.envelopes {
            if let InboundKind::ApprovalDecision {
                approval_id,
                decision,
                actor_id,
            } = &env.kind
            {
                match self.approvals.resolve_or_load_for_claim(
                    approval_id,
                    decision.clone(),
                    actor_id,
                    &claim.event_id,
                    claim.recovered_from_crash,
                    claim.claimed_at_ms,
                ) {
                    Ok(res) => {
                        if let Some(grant) = res.grant {
                            self.verified_grants.lock().unwrap().push(grant.approval_id);
                        }
                    }
                    Err(err) => {
                        self.race_errors.lock().unwrap().push(err.to_string());
                        return Err(err);
                    }
                }
            }
        }
        Ok(HostClaimOutcome {
            claim_id: claim.claim_id,
            thread: claim.thread,
            session_id: "sess-approval-race".to_owned(),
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

    async fn list_sessions(&self, _now_ms: i64) -> Result<Vec<DaemonSessionSummary>, DaemonError> {
        Ok(Vec::new())
    }

    async fn session_snapshot_v2(
        &self,
        target: &str,
        _now_ms: i64,
    ) -> Result<UnifiedSessionSnapshotV2, DaemonError> {
        Err(DaemonError::InvalidInput(format!(
            "unknown session: {target}"
        )))
    }

    async fn steer_or_resolve_idle_session(
        &self,
        target: &str,
        _text: &str,
    ) -> Result<(String, ThreadKey, bool), DaemonError> {
        Err(DaemonError::InvalidInput(format!(
            "unknown session: {target}"
        )))
    }

    async fn interrupt_session(&self, target: &str) -> Result<(String, bool), DaemonError> {
        Err(DaemonError::InvalidInput(format!(
            "unknown session: {target}"
        )))
    }

    async fn release_session_lease(
        &self,
        target: &str,
    ) -> Result<SessionLeaseRelease, DaemonError> {
        Err(DaemonError::InvalidInput(format!(
            "unknown session: {target}"
        )))
    }

    async fn handoff_session(
        &self,
        thread: &ThreadKey,
        session_id_or_path: &str,
    ) -> Result<DaemonHandoffReport, DaemonError> {
        Ok(DaemonHandoffReport {
            session_id: session_id_or_path.to_owned(),
            thread: thread.clone(),
            session_jsonl_path: PathBuf::from("/tmp/handoff.jsonl"),
        })
    }

    fn list_worktrees(&self) -> Result<Vec<DaemonWorktreeInfo>, DaemonError> {
        Ok(Vec::new())
    }

    fn prune_worktrees(&self, _max_idle_ms: i64) -> Result<Vec<DaemonWorktreeInfo>, DaemonError> {
        Ok(Vec::new())
    }

    async fn shutdown(&self) -> Result<(), DaemonError> {
        Ok(())
    }
}

#[tokio::test]
async fn resolve_and_wake_approval_commits_wake_ticket_atomically_with_inbox_row() {
    let sandbox = tempfile::tempdir().expect("tempdir");
    let agent_dir = sandbox.path().join("agent");

    // Seed 12 pending approvals across distinct threads and race `client.approve(...)`
    // against a 1ms scheduler poll interval so any split transaction between `inbox_events`
    // insertion and `approval_wake_ticket:<id>` creation would fail `resolve_or_load_for_claim`.
    let approval_ids = {
        let dir = PrivateDaemonDir::open(&agent_dir).expect("open dir");
        let store = DaemonStore::open(&dir).expect("open store");
        let pairing = PairingService::new(store.clone());
        let outbox = crate::DurableOutbox::new(store.clone(), pairing);
        let approvals = crate::ApprovalService::new(store, outbox);

        let now_ms = pi_core::time::unix_timestamp_ms();
        let mut ids = Vec::new();
        for idx in 0..12 {
            let thread = ThreadKey::new("feishu", format!("dm-race-{idx}"));
            let run_ctx =
                crate::RunOutboxContext::conversational(thread.clone()).with_now_ms(now_ms);
            let args_val = serde_json::json!({ "command": format!("sh deploy-{idx}.sh") });
            let canonical_json = crate::canonical_json_string(&args_val);
            let canonical_hash = crate::canonical_args_hash(&args_val);
            let (pending, _card) = approvals
                .defer_and_enqueue(crate::approval_gate::DeferApprovalParams {
                    session_id: &format!("sess-race-{idx}"),
                    run_id: &format!("run-race-{idx}"),
                    tool_call_id: &format!("tc-race-{idx}"),
                    tool_name: "bash",
                    canonical_args_json: canonical_json,
                    canonical_args_hash: canonical_hash,
                    summary: format!("execute sh deploy-{idx}.sh"),
                    run_ctx: Some(&run_ctx),
                    fallback_target: &crate::OutboxTarget::Thread { thread },
                    fallback_workspace: None,
                    signal_policy: None,
                    now_ms,
                })
                .expect("seed pending approval");
            ids.push(pending.approval_id);
        }
        ids
    };

    let options = DaemonRuntimeConfig {
        max_concurrent_runs: 4,
        idle_check_interval: Duration::from_millis(1),
        ..DaemonRuntimeConfig::default()
    };
    let driver = Arc::new(ChannelPluginDriver::new(Vec::new()).unwrap());
    let host_slot: Arc<Mutex<Option<Arc<ApprovalTicketCheckingHost>>>> = Arc::new(Mutex::new(None));
    let host_slot_init = Arc::clone(&host_slot);

    let bound = DaemonRuntime::bind(&agent_dir, options, move |store| {
        let pairing = PairingService::new(store.clone());
        let outbox = crate::DurableOutbox::new(store.clone(), pairing);
        let approvals = crate::ApprovalService::new(store.clone(), outbox);
        let host = Arc::new(ApprovalTicketCheckingHost {
            approvals,
            verified_grants: Mutex::new(Vec::new()),
            race_errors: Mutex::new(Vec::new()),
        });
        *host_slot_init.lock().unwrap() = Some(Arc::clone(&host));
        let host_dyn: Arc<dyn DaemonSessionHost> = host;
        Ok((Arc::clone(&driver), host_dyn, None))
    })
    .expect("bind engine");
    let running = bound.spawn();
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);

    for id in &approval_ids {
        let (res, receipt) = client
            .approve(id, Some("cli:owner".to_owned()))
            .await
            .expect("IPC approve must succeed");
        assert!(res.grant.is_some());
        assert!(receipt.is_some());

        // Duplicate IPC approve on already-approved ID fails cleanly without poisoning state.
        let dup = client.approve(id, Some("cli:owner".to_owned())).await;
        assert!(dup.is_err());
    }

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let status = client.status().await.unwrap();
        if status.inbox.pending == 0
            && status.inbox.claimed == 0
            && status.inbox.completed == approval_ids.len()
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for all approval wakes; status={status:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let host = host_slot.lock().unwrap().clone().unwrap();
    assert!(
        host.race_errors.lock().unwrap().is_empty(),
        "unexpected wake-ticket race errors: {:?}",
        *host.race_errors.lock().unwrap()
    );
    assert_eq!(
        host.verified_grants.lock().unwrap().len(),
        approval_ids.len()
    );

    client.stop().await.unwrap();
    running.stop_and_join().await.unwrap();
}

#[test]
fn snapshot_and_message_added_roundtrip_messages_with_tool_calls_over_ndjson() {
    use pi_core::{
        AssistantMessage, ContentBlock, ModelId, ProviderId, StopReason, TextContent, ToolCall,
        ToolCallId, Usage, UserMessage,
    };
    use serde_json::value::RawValue;

    let assistant = Message::assistant(AssistantMessage {
        duration_ms: Some(42),
        ttft_ms: None,
        thinking_level: None,
        provider_thinking_level: None,
        content: vec![
            ContentBlock::Text(TextContent::new("running git status")),
            ContentBlock::tool_call(ToolCall {
                id: ToolCallId::from("call-1"),
                name: "bash".to_owned(),
                arguments: Arc::from(
                    RawValue::from_string(r#"{"command":"git status"}"#.to_owned()).unwrap(),
                ),
                thought_signature: None,
                namespace: None,
            }),
        ],
        api: "openai-completions".to_owned(),
        provider: ProviderId::from("openai"),
        model: ModelId::from("gpt-4o"),
        response_model: None,
        response_id: None,
        diagnostics: None,
        usage: Usage::default(),
        stop_reason: StopReason::ToolUse,
        error_message: None,
        deferred: None,
        raw_stop_reason: None,
        end_turn: None,
        timestamp_ms: 100,
    });

    let snap_frame = UnifiedSessionSnapshotV2 {
        session_id: "sess-1".to_owned(),
        epoch: 0,
        seq: 0,
        thread: ThreadKey::new("feishu", "oc_1"),
        workspace: Some("ws".to_owned()),
        cwd: PathBuf::from("/tmp/wt"),
        worktree_path: Some(PathBuf::from("/tmp/wt")),
        branch: Some("pi/123".to_owned()),
        session_jsonl_path: PathBuf::from("/tmp/sess-1.jsonl"),
        is_running: true,
        in_memory: true,
        messages: vec![
            Message::user(UserMessage::text("check status", 90)),
            assistant.clone(),
        ],
        pending_approvals: Vec::new(),
    };
    let encoded_snap = serde_json::to_vec(&snap_frame).unwrap();
    let decoded_snap: UnifiedSessionSnapshotV2 = serde_json::from_slice(&encoded_snap).unwrap();
    assert_eq!(decoded_snap, snap_frame);

    let live_frame = RpcEventFrame {
        session_id: Arc::from("sess-1"),
        epoch: 1,
        seq: 2,
        event: RpcStreamEvent::MessageEnd {
            message: serde_json::to_value(&assistant).unwrap(),
        },
    };
    let encoded_live = pi_rpc::jsonrpc::encode_jsonrpc_event_ndjson(&live_frame).unwrap();
    let notif: pi_rpc::jsonrpc::JsonRpcNotification =
        serde_json::from_slice(&encoded_live).unwrap();
    let decoded_live = pi_rpc::jsonrpc::decode_jsonrpc_notification_to_event_frame(&notif)
        .unwrap()
        .unwrap();
    assert_eq!(decoded_live, live_frame);
}

#[tokio::test]
async fn silent_reject_closes_approval_and_notifies_attach_without_waking_inbox() {
    let temp = tempfile::tempdir().unwrap();
    let agent_dir = temp.path().join("agent");
    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();

    let pairing = PairingService::new(store.clone());
    let outbox = crate::DurableOutbox::new(store.clone(), pairing);
    let approvals = crate::ApprovalService::new(store.clone(), outbox);
    let now_ms = pi_core::time::unix_timestamp_ms();
    let thread = ThreadKey::new("local-webhook", "chat-1");
    let run_ctx = crate::RunOutboxContext::conversational(thread.clone()).with_now_ms(now_ms);
    let args_val = serde_json::json!({ "code": "1 + 1" });
    let (pending, _card) = approvals
        .defer_and_enqueue(crate::approval_gate::DeferApprovalParams {
            session_id: "sess-stale",
            run_id: "run-stale",
            tool_call_id: "tc-stale",
            tool_name: "codemode",
            canonical_args_json: crate::canonical_json_string(&args_val),
            canonical_args_hash: crate::canonical_args_hash(&args_val),
            summary: "stale codemode check".to_owned(),
            run_ctx: Some(&run_ctx),
            fallback_target: &crate::OutboxTarget::Thread { thread },
            fallback_workspace: None,
            signal_policy: None,
            now_ms,
        })
        .unwrap();

    let driver = Arc::new(ChannelPluginDriver::empty());
    let host = Arc::new(RecordingHost::default());
    let bound = DaemonRuntime::bind_with_dir(
        daemon_dir,
        store.clone(),
        driver,
        host,
        None,
        DaemonRuntimeConfig::default(),
    )
    .unwrap();
    let running = bound.spawn();

    let client = DaemonIpcClient::for_agent_dir(&agent_dir);
    let (resolution, wake_receipt) = client
        .reject_with_wake(
            &pending.approval_id,
            Some("stale approval dismissed".to_owned()),
            Some("cli:owner".to_owned()),
            false,
        )
        .await
        .unwrap();

    assert_eq!(resolution.approval.status, crate::ApprovalStatus::Rejected);
    assert_eq!(
        wake_receipt, None,
        "silent reject must not enqueue an inbox wake receipt"
    );

    let status = client.status().await.unwrap();
    assert_eq!(status.pending_approvals, 0);
    assert_eq!(status.inbox.pending, 0);
    assert_eq!(status.inbox.claimed, 0);
    assert_eq!(status.inbox.completed, 0);

    client.stop().await.unwrap();
    running.stop_and_join().await.unwrap();
}

struct NoProgressChannelPlugin {
    progress_calls: Arc<std::sync::atomic::AtomicUsize>,
}

#[pi_channel_sdk::channel_plugin]
impl pi_channel_sdk::ChannelPlugin for NoProgressChannelPlugin {
    type Options = ();

    fn channel_id(&self) -> &str {
        "no-progress"
    }

    fn capabilities(&self) -> pi_channel_sdk::ChannelCapabilities {
        pi_channel_sdk::ChannelCapabilities {
            live_progress: false,
            interactive_buttons: false,
            thread_context: false,
            attachments: false,
            control_panel: false,
        }
    }

    async fn deliver(
        &self,
        _item: pi_channel_sdk::OutboundDelivery,
        _signal: pi_plugin::AbortSignal,
    ) -> Result<pi_channel_sdk::OutboundReceipt, pi_channel_sdk::ChannelDeliveryError> {
        Ok(pi_channel_sdk::OutboundReceipt::default())
    }

    async fn update_live_progress(
        &self,
        _target: &pi_channel_sdk::LiveProgressTarget,
        _snapshot: &pi_channel_sdk::RunProgressView,
        _signal: pi_plugin::AbortSignal,
    ) -> Result<(), pi_channel_sdk::ChannelDeliveryError> {
        self.progress_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn engine_bridges_live_events_to_channel_progress_with_throttle_and_terminal_flush() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use pi_channel_sdk::RunProgressStage;

    // 0. Wire round-trip check for `RpcStreamEvent::RunStarted`.
    let v2_run_started: RpcEventFrame = serde_json::from_str(
        r#"{"sessionId":"s-old","epoch":0,"seq":1,"event":{"type":"run_started","claimId":"c-old"}}"#,
    )
    .expect("v2 RunStarted without thread/replyToMessageId must deserialize");
    assert_eq!(
        v2_run_started,
        RpcEventFrame {
            session_id: Arc::from("s-old"),
            epoch: 0,
            seq: 1,
            event: RpcStreamEvent::RunStarted {
                claim_id: Some("c-old".to_owned()),
                thread: None,
                reply_to_message_id: None,
            },
        }
    );

    let sandbox = tempfile::tempdir().expect("tempdir");
    let agent_dir = sandbox.path().join("agent");
    let host = Arc::new(RecordingHost::default());
    let host_dyn: Arc<dyn DaemonSessionHost> = host.clone();

    let webhook = Arc::new(
        LocalWebhookChannelPlugin::new(LocalWebhookOptions::loopback("progress-secret")).unwrap(),
    );
    let no_progress_calls = Arc::new(AtomicUsize::new(0));
    let no_progress = Arc::new(NoProgressChannelPlugin {
        progress_calls: Arc::clone(&no_progress_calls),
    });
    let driver = Arc::new(ChannelPluginDriver::new(vec![webhook.clone(), no_progress]).unwrap());

    let options = DaemonRuntimeConfig {
        progress_throttle_interval: Duration::from_millis(40),
        ..DaemonRuntimeConfig::default()
    };

    let bound = DaemonRuntime::bind(&agent_dir, options, move |_store| {
        Ok((Arc::clone(&driver), Arc::clone(&host_dyn), None))
    })
    .expect("bind engine");
    let running = bound.spawn();
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);
    let _ = client.status().await.expect("daemon ready");

    // 1. Run 1: rapid TextDelta / ToolStart / ToolEnd burst + RunFinished -> throttled + Completed.
    let thread_1 = ThreadKey::thread("local-webhook", "chat-1", "root-1");
    host.emit(
        "sess-prog-1",
        RpcStreamEvent::RunStarted {
            claim_id: Some("claim-1".to_owned()),
            thread: (Some(thread_1.clone())).map(|t| serde_json::to_value(t).unwrap()),
            reply_to_message_id: Some("msg-origin-1".to_owned()),
        },
    );
    for i in 0..15 {
        host.emit(
            "sess-prog-1",
            RpcStreamEvent::TextDelta {
                stream_id: Arc::from("s"),
                content_index: 0,
                delta: format!("chunk-{i} "),
            },
        );
    }
    host.emit(
        "sess-prog-1",
        RpcStreamEvent::ToolExecutionStart {
            tool_call_id: "tc-1".to_owned(),
            tool_name: "read".to_owned(),
            args: serde_json::from_str(r#"{"path":"src/lib.rs"}"#)
                .unwrap_or(serde_json::Value::Null),
        },
    );
    host.emit(
        "sess-prog-1",
        RpcStreamEvent::ToolExecutionEnd {
            tool_call_id: "tc-1".to_owned(),
            tool_name: "read".to_owned(),
            result: serde_json::json!({"outputPreview": "fn main() {}".to_owned()}),
            is_error: false,
            duration_ms: None,
        },
    );
    // Sleep > throttle interval so at least one throttled intermediate update flushes.
    tokio::time::sleep(Duration::from_millis(80)).await;
    host.emit(
        "sess-prog-1",
        RpcStreamEvent::TextDelta {
            stream_id: Arc::from("s"),
            content_index: 0,
            delta: "final answer.".to_owned(),
        },
    );
    host.emit(
        "sess-prog-1",
        RpcStreamEvent::RunFinished {
            claim_id: Some("claim-1".to_owned()),
            deferred_for_approval: false,
            error: None,
        },
    );

    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    let run1_updates = loop {
        let updates: Vec<_> = webhook
            .progress_updates()
            .into_iter()
            .filter(|(target, _)| target.run_id == "claim-1")
            .collect();
        if updates
            .last()
            .is_some_and(|(_, view)| view.stage == RunProgressStage::Completed)
        {
            break updates;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for Completed progress flush; got: {updates:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };

    assert!(
        run1_updates.len() >= 2 && run1_updates.len() < 10,
        "expected throttled updates (between 2 and 9 for 18+ raw events), got {}",
        run1_updates.len()
    );
    for (target, _) in &run1_updates {
        assert_eq!(target.thread, thread_1);
        assert_eq!(target.external_message_id.as_deref(), Some("msg-origin-1"));
    }
    let (_, final_view_1) = run1_updates.last().unwrap();
    assert_eq!(final_view_1.stage, RunProgressStage::Completed);
    assert!(
        final_view_1
            .assistant_preview
            .as_deref()
            .unwrap_or_default()
            .contains("final answer."),
        "final progress view should preserve accumulated preview: {final_view_1:?}"
    );
    assert!(
        !final_view_1.recent_tool_cards.is_empty(),
        "final progress view should include recent tool cards: {final_view_1:?}"
    );

    // 2. Run 2: RunFinished with error -> immediate Failed flush.
    let thread_2 = ThreadKey::new("local-webhook", "chat-2");
    host.emit(
        "sess-prog-2",
        RpcStreamEvent::RunStarted {
            claim_id: Some("claim-2".to_owned()),
            thread: (Some(thread_2.clone())).map(|t| serde_json::to_value(t).unwrap()),
            reply_to_message_id: Some("msg-origin-2".to_owned()),
        },
    );
    host.emit(
        "sess-prog-2",
        RpcStreamEvent::RunFinished {
            claim_id: Some("claim-2".to_owned()),
            deferred_for_approval: false,
            error: Some("provider returned 503".to_owned()),
        },
    );

    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    let run2_updates = loop {
        let updates: Vec<_> = webhook
            .progress_updates()
            .into_iter()
            .filter(|(target, _)| target.run_id == "claim-2")
            .collect();
        if updates
            .last()
            .is_some_and(|(_, view)| view.stage == RunProgressStage::Failed)
        {
            break updates;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for Failed progress flush; got: {updates:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(
        run2_updates
            .last()
            .unwrap()
            .0
            .external_message_id
            .as_deref(),
        Some("msg-origin-2")
    );

    // 3. Run 3: ApprovalRequested -> immediate AwaitingApproval flush (not overwritten by deferred RunFinished).
    let thread_3 = ThreadKey::new("local-webhook", "chat-3");
    host.emit(
        "sess-prog-3",
        RpcStreamEvent::RunStarted {
            claim_id: Some("claim-3".to_owned()),
            thread: (Some(thread_3.clone())).map(|t| serde_json::to_value(t).unwrap()),
            reply_to_message_id: Some("msg-origin-3".to_owned()),
        },
    );
    host.emit(
        "sess-prog-3",
        RpcStreamEvent::ApprovalRequested {
            approval: serde_json::to_value(&PendingApproval {
                approval_id: "appr-prog-3".to_owned(),
                session_id: "sess-prog-3".to_owned(),
                run_id: "claim-3".to_owned(),
                tool_call_id: "tc-appr-3".to_owned(),
                tool_name: "bash".to_owned(),
                canonical_args_json: r#"{"command":"git push"}"#.to_owned(),
                canonical_args_hash: "hash-3".to_owned(),
                summary: "Run git push".to_owned(),
                thread: Some(thread_3.clone()),
                workspace: None,
                status: crate::ApprovalStatus::Pending,
                created_at_ms: 1_000,
                expires_at_ms: 100_000,
                resolved_at_ms: None,
                resolved_by: None,
                resolution_note: None,
                signal_policy: None,
                output_target: None,
            })
            .unwrap(),
        },
    );
    host.emit(
        "sess-prog-3",
        RpcStreamEvent::RunFinished {
            claim_id: Some("claim-3".to_owned()),
            deferred_for_approval: true,
            error: None,
        },
    );

    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    loop {
        let updates: Vec<_> = webhook
            .progress_updates()
            .into_iter()
            .filter(|(target, _)| target.run_id == "claim-3")
            .collect();
        if updates
            .iter()
            .any(|(_, view)| view.stage == RunProgressStage::AwaitingApproval)
        {
            tokio::time::sleep(Duration::from_millis(60)).await;
            let final_updates: Vec<_> = webhook
                .progress_updates()
                .into_iter()
                .filter(|(target, _)| target.run_id == "claim-3")
                .collect();
            assert_eq!(
                final_updates.last().unwrap().1.stage,
                RunProgressStage::AwaitingApproval,
                "deferred RunFinished must not overwrite AwaitingApproval with Completed: {final_updates:?}"
            );
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for AwaitingApproval flush; got: {updates:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // 4. Channel advertising `live_progress: false` must never receive `update_live_progress`.
    host.emit(
        "sess-no-prog",
        RpcStreamEvent::RunStarted {
            claim_id: Some("claim-np".to_owned()),
            thread: serde_json::to_value(ThreadKey::new("no-progress", "chat-np")).ok(),
            reply_to_message_id: None,
        },
    );
    host.emit(
        "sess-no-prog",
        RpcStreamEvent::TextDelta {
            stream_id: Arc::from("s"),
            content_index: 0,
            delta: "ignored for non-progress channel".to_owned(),
        },
    );
    host.emit(
        "sess-no-prog",
        RpcStreamEvent::RunFinished {
            claim_id: Some("claim-np".to_owned()),
            deferred_for_approval: false,
            error: None,
        },
    );
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        no_progress_calls.load(Ordering::SeqCst),
        0,
        "channel with capabilities().live_progress == false must never be called"
    );

    client.stop().await.unwrap();
    running.stop_and_join().await.unwrap();
}

#[tokio::test]
async fn pairing_code_redemption_through_engine_enqueues_confirmation_outbox_delivery() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    let sandbox = tempfile::tempdir().expect("tempdir");
    let agent_dir = sandbox.path().join("agent");
    let host = Arc::new(RecordingHost::default());
    let host_dyn: Arc<dyn DaemonSessionHost> = host.clone();

    let webhook = Arc::new(
        LocalWebhookChannelPlugin::new(LocalWebhookOptions::loopback("pair-test-secret")).unwrap(),
    );
    let driver = Arc::new(ChannelPluginDriver::new(vec![webhook.clone()]).unwrap());
    let options = DaemonRuntimeConfig {
        ..DaemonRuntimeConfig::default()
    };

    let bound = DaemonRuntime::bind(&agent_dir, options, move |_store| {
        Ok((Arc::clone(&driver), Arc::clone(&host_dyn), None))
    })
    .expect("bind engine");
    let running = bound.spawn();
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);

    let addr = tokio::time::timeout(Duration::from_secs(2), webhook.wait_until_listening())
        .await
        .expect("webhook listening");

    let pair_report = client
        .pair(Some("local-webhook".to_owned()), false)
        .await
        .expect("issue 6-digit pairing code");
    let code = pair_report
        .issued_code
        .expect("6-digit pairing code must be issued");
    assert_eq!(code.len(), 6);

    // Redeem the 6-digit code through the channel's `InboxSink` via its HTTP endpoint.
    let body = serde_json::to_vec(&serde_json::json!({
        "senderId": "owner-bob",
        "text": code,
        "externalMessageId": "pair-msg-1",
        "dedupeKey": "pair-dedupe-1"
    }))
    .unwrap();
    let req = format!(
        "POST /v1/inbox/owner-dm HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer pair-test-secret\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(req.as_bytes()).await.unwrap();
    stream.write_all(&body).await.unwrap();
    stream.flush().await.unwrap();
    let mut raw_resp = Vec::new();
    stream.read_to_end(&mut raw_resp).await.unwrap();
    let resp_text = String::from_utf8_lossy(&raw_resp);
    assert!(
        resp_text.starts_with("HTTP/1.1 202") || resp_text.starts_with("HTTP/1.1 200"),
        "unexpected webhook response: {resp_text}"
    );

    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    let deliveries = loop {
        let list = webhook.deliveries();
        if !list.is_empty() {
            break list;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for pairing confirmation DirectReply delivery"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    };

    assert_eq!(deliveries.len(), 1);
    let receipt_msg = &deliveries[0];
    assert_eq!(
        receipt_msg.level,
        pi_channel_sdk::OutboundLevel::DirectReply
    );
    assert_eq!(
        receipt_msg.target,
        ThreadKey::new("local-webhook", "owner-dm")
    );
    assert_eq!(
        receipt_msg.reply_to_message_id.as_deref(),
        Some("pair-msg-1")
    );
    assert!(
        receipt_msg.body.contains("/stop") && receipt_msg.body.contains("/adopt"),
        "pairing confirmation must mention /stop and /adopt shortcuts, got: {}",
        receipt_msg.body
    );

    client.stop().await.unwrap();
    running.stop_and_join().await.unwrap();
}

struct SlowTerminalChannelPlugin {
    delay: Duration,
    in_progress_notify: Arc<tokio::sync::Notify>,
    updates: Arc<
        Mutex<
            Vec<(
                pi_channel_sdk::LiveProgressTarget,
                pi_channel_sdk::RunProgressView,
                bool,
            )>,
        >,
    >,
}

#[pi_channel_sdk::channel_plugin]
impl pi_channel_sdk::ChannelPlugin for SlowTerminalChannelPlugin {
    type Options = ();

    fn channel_id(&self) -> &str {
        "slow-progress"
    }

    fn capabilities(&self) -> pi_channel_sdk::ChannelCapabilities {
        pi_channel_sdk::ChannelCapabilities {
            live_progress: true,
            interactive_buttons: false,
            thread_context: false,
            attachments: false,
            control_panel: false,
        }
    }

    async fn deliver(
        &self,
        _item: pi_channel_sdk::OutboundDelivery,
        _signal: pi_plugin::AbortSignal,
    ) -> Result<pi_channel_sdk::OutboundReceipt, pi_channel_sdk::ChannelDeliveryError> {
        Ok(pi_channel_sdk::OutboundReceipt::default())
    }

    async fn update_live_progress(
        &self,
        target: &pi_channel_sdk::LiveProgressTarget,
        snapshot: &pi_channel_sdk::RunProgressView,
        signal: pi_plugin::AbortSignal,
    ) -> Result<(), pi_channel_sdk::ChannelDeliveryError> {
        self.in_progress_notify.notify_waiters();
        tokio::time::sleep(self.delay).await;
        let was_aborted = signal.is_aborted();
        self.updates
            .lock()
            .unwrap()
            .push((target.clone(), snapshot.clone(), was_aborted));
        if was_aborted {
            return Err(pi_channel_sdk::ChannelDeliveryError::Aborted);
        }
        Ok(())
    }
}

#[tokio::test]
async fn progress_bridge_survives_burst_over_512_events_and_preserves_terminal_flushes_across_shutdown()
 {
    use pi_channel_sdk::RunProgressStage;

    let sandbox = tempfile::tempdir().expect("tempdir");
    let agent_dir = sandbox.path().join("agent");
    let host = Arc::new(RecordingHost::default());
    let host_dyn: Arc<dyn DaemonSessionHost> = host.clone();

    let in_progress_notify = Arc::new(tokio::sync::Notify::new());
    let recorded_updates = Arc::new(Mutex::new(Vec::new()));
    let slow_channel = Arc::new(SlowTerminalChannelPlugin {
        delay: Duration::from_millis(60),
        in_progress_notify: Arc::clone(&in_progress_notify),
        updates: Arc::clone(&recorded_updates),
    });
    let driver = Arc::new(ChannelPluginDriver::new(vec![slow_channel]).unwrap());

    let options = DaemonRuntimeConfig {
        progress_throttle_interval: Duration::from_millis(20),
        channel_drain_timeout: Duration::from_secs(2),
        ..DaemonRuntimeConfig::default()
    };

    let bound = DaemonRuntime::bind(&agent_dir, options, move |_store| {
        Ok((Arc::clone(&driver), Arc::clone(&host_dyn), None))
    })
    .expect("bind engine");
    let running = bound.spawn();
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);
    let _ = client.status().await.expect("daemon ready");

    // 1. Burst >512 events (700 TextDeltas) while slow channel is updating -> RunFinished MUST NOT be dropped.
    let burst_thread = ThreadKey::new("slow-progress", "chat-burst");
    host.emit(
        "sess-burst",
        RpcStreamEvent::RunStarted {
            claim_id: Some("claim-burst".to_owned()),
            thread: (Some(burst_thread.clone())).map(|t| serde_json::to_value(t).unwrap()),
            reply_to_message_id: Some("msg-burst".to_owned()),
        },
    );
    for i in 0..700 {
        host.emit(
            "sess-burst",
            RpcStreamEvent::TextDelta {
                stream_id: Arc::from("s"),
                content_index: 0,
                delta: format!("d{i} "),
            },
        );
    }
    host.emit(
        "sess-burst",
        RpcStreamEvent::RunFinished {
            claim_id: Some("claim-burst".to_owned()),
            deferred_for_approval: false,
            error: None,
        },
    );

    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        let done = recorded_updates.lock().unwrap().iter().any(|(t, v, ab)| {
            t.run_id == "claim-burst" && v.stage == RunProgressStage::Completed && !ab
        });
        if done {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "burst >512 events dropped terminal Completed flush: {:?}",
            *recorded_updates.lock().unwrap()
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // 2. Displaced prior run on same session_id flushes Interrupted before replacement takes over.
    let displaced_thread = ThreadKey::new("slow-progress", "chat-displaced");
    host.emit(
        "sess-displaced",
        RpcStreamEvent::RunStarted {
            claim_id: Some("claim-old".to_owned()),
            thread: (Some(displaced_thread.clone())).map(|t| serde_json::to_value(t).unwrap()),
            reply_to_message_id: None,
        },
    );
    host.emit(
        "sess-displaced",
        RpcStreamEvent::RunStarted {
            claim_id: Some("claim-new".to_owned()),
            thread: (Some(displaced_thread.clone())).map(|t| serde_json::to_value(t).unwrap()),
            reply_to_message_id: None,
        },
    );
    host.emit(
        "sess-displaced",
        RpcStreamEvent::RunFinished {
            claim_id: Some("claim-new".to_owned()),
            deferred_for_approval: false,
            error: None,
        },
    );

    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        let (old_closed, new_closed) = {
            let guard = recorded_updates.lock().unwrap();
            let old_closed = guard.iter().any(|(t, v, ab)| {
                t.run_id == "claim-old" && v.stage == RunProgressStage::Interrupted && !ab
            });
            let new_closed = guard.iter().any(|(t, v, ab)| {
                t.run_id == "claim-new" && v.stage == RunProgressStage::Completed && !ab
            });
            (old_closed, new_closed)
        };
        if old_closed && new_closed {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "displaced run must flush Interrupted before new run finishes: {:?}",
            *recorded_updates.lock().unwrap()
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // 3. ApprovalRequested already flushed AwaitingApproval MUST NOT be overwritten with Interrupted on shutdown.
    let appr_thread = ThreadKey::new("slow-progress", "chat-appr-shutdown");
    host.emit(
        "sess-appr-shutdown",
        RpcStreamEvent::RunStarted {
            claim_id: Some("claim-appr-shutdown".to_owned()),
            thread: (Some(appr_thread.clone())).map(|t| serde_json::to_value(t).unwrap()),
            reply_to_message_id: None,
        },
    );
    host.emit(
        "sess-appr-shutdown",
        RpcStreamEvent::ApprovalRequested {
            approval: serde_json::to_value(&PendingApproval {
                approval_id: "appr-sd-1".to_owned(),
                session_id: "sess-appr-shutdown".to_owned(),
                run_id: "claim-appr-shutdown".to_owned(),
                tool_call_id: "tc-sd-1".to_owned(),
                tool_name: "bash".to_owned(),
                canonical_args_json: r#"{"command":"rm -rf build"}"#.to_owned(),
                canonical_args_hash: "hash-sd-1".to_owned(),
                summary: "Clean build dir".to_owned(),
                thread: Some(appr_thread.clone()),
                workspace: None,
                status: crate::ApprovalStatus::Pending,
                created_at_ms: 1_000,
                expires_at_ms: 100_000,
                resolved_at_ms: None,
                resolved_by: None,
                resolution_note: None,
                signal_policy: None,
                output_target: None,
            })
            .unwrap(),
        },
    );
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        let flushed = recorded_updates.lock().unwrap().iter().any(|(t, v, ab)| {
            t.run_id == "claim-appr-shutdown"
                && v.stage == RunProgressStage::AwaitingApproval
                && !ab
        });
        if flushed {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for AwaitingApproval flush"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // 4. In-flight terminal RunFinished flush MUST NOT be aborted when daemon shuts down concurrently!
    let inflight_thread = ThreadKey::new("slow-progress", "chat-inflight-shutdown");
    let entered = in_progress_notify.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();

    host.emit(
        "sess-inflight-shutdown",
        RpcStreamEvent::RunStarted {
            claim_id: Some("claim-inflight-shutdown".to_owned()),
            thread: (Some(inflight_thread)).map(|t| serde_json::to_value(t).unwrap()),
            reply_to_message_id: Some("msg-inflight".to_owned()),
        },
    );
    host.emit(
        "sess-inflight-shutdown",
        RpcStreamEvent::RunFinished {
            claim_id: Some("claim-inflight-shutdown".to_owned()),
            deferred_for_approval: false,
            error: None,
        },
    );
    // Wait until `update_live_progress` is actively sleeping mid-call, then immediately trigger shutdown.
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .expect("terminal flush entered update_live_progress");

    client.stop().await.unwrap();
    running.stop_and_join().await.unwrap();

    let all = recorded_updates.lock().unwrap();
    let inflight_terminal: Vec<_> = all
        .iter()
        .filter(|(t, _, _)| t.run_id == "claim-inflight-shutdown")
        .collect();
    assert!(
        inflight_terminal
            .iter()
            .any(|(_, v, aborted)| v.stage == RunProgressStage::Completed && !aborted),
        "in-flight terminal flush must finish without being cancelled on shutdown: {inflight_terminal:?}"
    );

    let appr_stages: Vec<_> = all
        .iter()
        .filter(|(t, _, _)| t.run_id == "claim-appr-shutdown")
        .map(|(_, v, _)| v.stage)
        .collect();
    assert_eq!(
        appr_stages.last().copied(),
        Some(RunProgressStage::AwaitingApproval),
        "shutdown must not overwrite already-flushed AwaitingApproval with Interrupted: {appr_stages:?}"
    );
}

#[tokio::test]
async fn recovered_assistant_error_and_abort_followed_by_clean_turn_complete_as_completed() {
    use pi_channel_sdk::RunProgressStage;
    use pi_core::{
        AssistantMessage, ContentBlock, Message, ModelId, ProviderId, StopReason, TextContent,
        Usage,
    };

    let sandbox = tempfile::tempdir().expect("tempdir");
    let agent_dir = sandbox.path().join("agent");
    let host = Arc::new(RecordingHost::default());
    let host_dyn: Arc<dyn DaemonSessionHost> = host.clone();

    let recorded_updates = Arc::new(Mutex::new(Vec::new()));
    let channel = Arc::new(SlowTerminalChannelPlugin {
        delay: Duration::from_millis(5),
        in_progress_notify: Arc::new(tokio::sync::Notify::new()),
        updates: Arc::clone(&recorded_updates),
    });
    let driver = Arc::new(ChannelPluginDriver::new(vec![channel]).unwrap());

    let options = DaemonRuntimeConfig {
        progress_throttle_interval: Duration::from_millis(10),
        ..DaemonRuntimeConfig::default()
    };
    let bound = DaemonRuntime::bind(&agent_dir, options, move |_store| {
        Ok((Arc::clone(&driver), Arc::clone(&host_dyn), None))
    })
    .expect("bind engine");
    let running = bound.spawn();
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);
    let _ = client.status().await.expect("daemon ready");

    let make_assistant = |stop_reason: StopReason, error_message: Option<&str>, text: &str| {
        Box::new(Message::Assistant(Arc::new(AssistantMessage {
            duration_ms: None,
            ttft_ms: None,
            thinking_level: None,
            provider_thinking_level: None,
            content: vec![ContentBlock::Text(TextContent::new(text))],
            api: "openai-completions".to_owned(),
            provider: ProviderId::new("test"),
            model: ModelId::new("test-model"),
            response_model: None,
            response_id: None,
            diagnostics: None,
            usage: Usage::default(),
            stop_reason,
            error_message: error_message.map(str::to_owned),
            deferred: None,
            raw_stop_reason: None,
            end_turn: None,
            timestamp_ms: 1_000,
        })))
    };

    // 1. Assistant StopReason::Error recovered by a subsequent clean StopReason::Stop -> Completed.
    host.emit(
        "sess-recover-err",
        RpcStreamEvent::RunStarted {
            claim_id: Some("claim-recover-err".to_owned()),
            thread: serde_json::to_value(ThreadKey::new("slow-progress", "chat-recover-err")).ok(),
            reply_to_message_id: None,
        },
    );
    host.emit(
        "sess-recover-err",
        RpcStreamEvent::MessageEnd {
            message: serde_json::to_value(make_assistant(
                StopReason::Error,
                Some("transient 503"),
                "",
            ))
            .unwrap(),
        },
    );
    host.emit(
        "sess-recover-err",
        RpcStreamEvent::MessageEnd {
            message: serde_json::to_value(make_assistant(
                StopReason::Stop,
                None,
                "Recovered cleanly",
            ))
            .unwrap(),
        },
    );
    host.emit(
        "sess-recover-err",
        RpcStreamEvent::RunFinished {
            claim_id: Some("claim-recover-err".to_owned()),
            deferred_for_approval: false,
            error: None,
        },
    );

    // 2. Assistant StopReason::Aborted followed by a subsequent clean StopReason::Stop -> Completed.
    host.emit(
        "sess-recover-abort",
        RpcStreamEvent::RunStarted {
            claim_id: Some("claim-recover-abort".to_owned()),
            thread: serde_json::to_value(ThreadKey::new("slow-progress", "chat-recover-abort"))
                .ok(),
            reply_to_message_id: None,
        },
    );
    host.emit(
        "sess-recover-abort",
        RpcStreamEvent::MessageEnd {
            message: serde_json::to_value(make_assistant(StopReason::Aborted, None, "")).unwrap(),
        },
    );
    host.emit(
        "sess-recover-abort",
        RpcStreamEvent::MessageEnd {
            message: serde_json::to_value(make_assistant(
                StopReason::Stop,
                None,
                "Completed on retry",
            ))
            .unwrap(),
        },
    );
    host.emit(
        "sess-recover-abort",
        RpcStreamEvent::RunFinished {
            claim_id: Some("claim-recover-abort".to_owned()),
            deferred_for_approval: false,
            error: None,
        },
    );

    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        let (err_stage, abort_stage) = {
            let guard = recorded_updates.lock().unwrap();
            let err_stage = guard
                .iter()
                .rev()
                .find(|(t, _, _)| t.run_id == "claim-recover-err")
                .map(|(_, v, _)| v.stage);
            let abort_stage = guard
                .iter()
                .rev()
                .find(|(t, _, _)| t.run_id == "claim-recover-abort")
                .map(|(_, v, _)| v.stage);
            (err_stage, abort_stage)
        };
        if err_stage == Some(RunProgressStage::Completed)
            && abort_stage == Some(RunProgressStage::Completed)
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "expected both recovered runs to finish as Completed, got err={err_stage:?}, abort={abort_stage:?}"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    client.stop().await.unwrap();
    running.stop_and_join().await.unwrap();
}

#[tokio::test]
async fn thinking_delta_updates_live_progress_stage_and_resets_per_thinking_block() {
    use pi_channel_sdk::{RunProgressStage, RunProgressView};

    // Wire roundtrip check for ThinkingDelta.
    let wire_event = RpcEventFrame {
        session_id: Arc::from("sess-think"),
        epoch: 0,
        seq: 1,
        event: RpcStreamEvent::ThinkingDelta {
            stream_id: Arc::from("s"),
            content_index: 0,
            delta: "队列排队中：第 370 位".to_owned(),
        },
    };
    let encoded = serde_json::to_string(&wire_event).unwrap();
    assert!(encoded.contains("\"type\":\"thinking_delta\""));
    let decoded: RpcEventFrame = serde_json::from_str(&encoded).unwrap();
    assert_eq!(decoded, wire_event);

    let sandbox = tempfile::tempdir().expect("tempdir");
    let agent_dir = sandbox.path().join("agent");
    let host = Arc::new(RecordingHost::default());
    let host_dyn: Arc<dyn DaemonSessionHost> = host.clone();

    let recorded_updates = Arc::new(Mutex::new(Vec::new()));
    let channel = Arc::new(SlowTerminalChannelPlugin {
        delay: Duration::from_millis(2),
        in_progress_notify: Arc::new(tokio::sync::Notify::new()),
        updates: Arc::clone(&recorded_updates),
    });
    let driver = Arc::new(ChannelPluginDriver::new(vec![channel]).unwrap());

    let options = DaemonRuntimeConfig {
        progress_throttle_interval: Duration::from_millis(15),
        ..DaemonRuntimeConfig::default()
    };
    let bound = DaemonRuntime::bind(&agent_dir, options, move |_store| {
        Ok((Arc::clone(&driver), Arc::clone(&host_dyn), None))
    })
    .expect("bind engine");
    let running = bound.spawn();
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);
    let _ = client.status().await.expect("daemon ready");

    host.emit(
        "sess-think",
        RpcStreamEvent::RunStarted {
            claim_id: Some("claim-think".to_owned()),
            thread: serde_json::to_value(ThreadKey::new("slow-progress", "chat-think")).ok(),
            reply_to_message_id: None,
        },
    );
    // First thinking block (simulating queue status update #1).
    host.emit(
        "sess-think",
        RpcStreamEvent::ThinkingDelta {
            stream_id: Arc::from("s"),
            content_index: 0,
            delta: String::new(),
        },
    );
    host.emit(
        "sess-think",
        RpcStreamEvent::ThinkingDelta {
            stream_id: Arc::from("s"),
            content_index: 0,
            delta: "队列排队中：第 370 位".to_owned(),
        },
    );
    tokio::time::sleep(Duration::from_millis(45)).await;

    // Second thinking block (empty delta resets preview so #2 replaces #1 cleanly).
    host.emit(
        "sess-think",
        RpcStreamEvent::ThinkingDelta {
            stream_id: Arc::from("s"),
            content_index: 0,
            delta: String::new(),
        },
    );
    host.emit(
        "sess-think",
        RpcStreamEvent::ThinkingDelta {
            stream_id: Arc::from("s"),
            content_index: 0,
            delta: "队列排队中：第 299 位".to_owned(),
        },
    );
    tokio::time::sleep(Duration::from_millis(45)).await;

    host.emit(
        "sess-think",
        RpcStreamEvent::TextDelta {
            stream_id: Arc::from("s"),
            content_index: 0,
            delta: "Hi! How can I help?".to_owned(),
        },
    );
    tokio::time::sleep(Duration::from_millis(45)).await;

    host.emit(
        "sess-think",
        RpcStreamEvent::RunFinished {
            claim_id: Some("claim-think".to_owned()),
            deferred_for_approval: false,
            error: None,
        },
    );

    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        let done =
            recorded_updates.lock().unwrap().iter().any(|(t, v, _)| {
                t.run_id == "claim-think" && v.stage == RunProgressStage::Completed
            });
        if done {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for Completed"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    let updates: Vec<RunProgressView> = recorded_updates
        .lock()
        .unwrap()
        .iter()
        .filter(|(t, _, _)| t.run_id == "claim-think")
        .map(|(_, v, _)| v.clone())
        .collect();
    let thinking_headlines: Vec<String> = updates
        .iter()
        .filter(|v| v.stage == RunProgressStage::Thinking)
        .filter_map(|v| v.headline.clone())
        .collect();
    assert!(
        thinking_headlines.iter().any(|h| h.contains("第 370 位")),
        "expected first thinking block headline, got: {thinking_headlines:?}"
    );
    assert!(
        thinking_headlines
            .iter()
            .any(|h| h.contains("第 299 位") && !h.contains("第 370 位")),
        "expected second thinking block to replace first cleanly, got: {thinking_headlines:?}"
    );
    assert!(
        updates
            .iter()
            .any(|v| v.stage == RunProgressStage::StreamingResponse),
        "expected transition to StreamingResponse on TextDelta"
    );

    client.stop().await.unwrap();
    running.stop_and_join().await.unwrap();
}

#[tokio::test]
async fn ipc_trigger_dream_and_status_dreaming_state_roundtrip() {
    // 1. Wire JSON roundtrip for DaemonDreamReport and DaemonStatusReport.dreaming.
    let seeded_state = crate::DreamingState {
        last_dream_at_ms: 1_750_000_000_000,
        cooldown_until_ms: 0,
        last_dream_session_id: Some("dream-sess-9".to_owned()),
        last_reviewed_mtime_ms: 1_749_999_900_000,
        last_status: "completed".to_owned(),
        last_summary: Some("Updated notes/payments.md".to_owned()),
    };
    let report = DaemonDreamReport {
        status: crate::DreamOutcomeStatus::Completed,
        session_id: Some("dream-sess-9".to_owned()),
        reviewed_sessions: 3,
        pruned_checkpoints: 1,
        summary: Some("Updated notes/payments.md".to_owned()),
        state: seeded_state.clone(),
        run_id: Some("dream-sess-9".to_owned()),
        published_revision: Some(1),
        diff_preview: None,
        added_pages: Vec::new(),
        modified_pages: Vec::new(),
        removed_pages: Vec::new(),
    };
    let resp_encoded = serde_json::to_vec(&report).unwrap();
    assert_eq!(
        serde_json::from_slice::<DaemonDreamReport>(&resp_encoded).unwrap(),
        report
    );

    // 2. Live daemon IPC roundtrip: `status.dreaming` reads `dreaming_state` from `state.db`,
    //    and `trigger_dream(force)` returns a structured `DaemonDreamReport`.
    let sandbox = tempfile::tempdir().expect("tempdir");
    let agent_dir = sandbox.path().join("agent");
    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let inbox = DurableInbox::new(store.clone(), pairing);
    let scheduler = crate::DreamingScheduler::new(
        store.clone(),
        inbox,
        daemon_dir.path().join("sessions"),
        crate::DreamingConfig::default(),
    );
    scheduler
        .record_completed(
            seeded_state.last_dream_at_ms,
            "dream-sess-9",
            seeded_state.last_reviewed_mtime_ms,
            seeded_state.last_summary.as_deref(),
        )
        .expect("seed dreaming_state row");

    let driver = Arc::new(ChannelPluginDriver::empty());
    let host = Arc::new(RecordingHost::default());
    let bound = DaemonRuntime::bind_with_dir(
        daemon_dir,
        store,
        driver,
        host,
        None,
        DaemonRuntimeConfig::default(),
    )
    .unwrap();
    let running = bound.spawn();
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);

    let status = client.status().await.expect("query status");
    assert_eq!(status.dreaming, Some(seeded_state.clone()));

    let dream_report = client.trigger_dream(false).await.expect("trigger_dream");
    assert_eq!(
        dream_report.status,
        crate::DreamOutcomeStatus::SkippedNoActivity
    );
    assert_eq!(dream_report.state, seeded_state);

    let dream_forced = client
        .trigger_dream(true)
        .await
        .expect("trigger_dream(true)");
    assert_eq!(dream_forced.state, seeded_state);

    client.stop().await.unwrap();
    running.stop_and_join().await.unwrap();
}

#[tokio::test]
async fn ipc_list_signals_set_paused_and_atomic_signal_reload_rollback() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let sandbox = tempfile::tempdir().expect("tempdir");
    let agent_dir = sandbox.path().join("agent");
    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let inbox = DurableInbox::new(store.clone(), pairing.clone());
    let outbox = crate::DurableOutbox::new(store.clone(), pairing);

    let initial_cfg = crate::SignalConfig::from_json_str(
        r#"{
            "schema": 1,
            "rules": [
                {
                    "id": "r-initial",
                    "enabled": true,
                    "source": { "channel": "local-webhook", "conversationId": "ci" },
                    "match": { "keywordsAny": ["FAIL"] },
                    "dispatch": "forward"
                }
            ]
        }"#,
    )
    .unwrap();
    let next_cfg = crate::SignalConfig::from_json_str(
        r#"{
            "schema": 1,
            "rules": [
                {
                    "id": "r-reloaded",
                    "enabled": true,
                    "source": { "channel": "local-webhook", "conversationId": "ci" },
                    "match": { "keywordsAny": ["WARN"] },
                    "dispatch": "forward"
                }
            ]
        }"#,
    )
    .unwrap();
    let router = Arc::new(crate::SignalRouter::new(initial_cfg, inbox, outbox));

    let channel_should_fail = Arc::new(AtomicBool::new(true));
    let commit_calls = Arc::new(AtomicUsize::new(0));
    let flag_for_channel = Arc::clone(&channel_should_fail);
    let commit_for_hook = Arc::clone(&commit_calls);
    let next_cfg_for_hook = next_cfg.clone();

    let driver = Arc::new(ChannelPluginDriver::empty());
    let host = Arc::new(RecordingHost::default());
    struct SignalReloadController {
        fail_channel: Arc<AtomicBool>,
        next_cfg: crate::SignalConfig,
        commit_calls: Arc<AtomicUsize>,
    }
    impl DaemonReloadController for SignalReloadController {
        fn stage_reload(
            &self,
            _ctx: &pi_plugin::PrepareContext,
        ) -> Result<StagedDaemonReload, String> {
            let factories = if self.fail_channel.load(Ordering::Acquire) {
                vec![ChannelPluginFactory::new(|_ctx| {
                    Err(PrepareError::InvalidOptions(
                        "simulated channel swap failure".to_owned(),
                    ))
                })]
            } else {
                Vec::new()
            };
            Ok(StagedDaemonReload {
                channel_factories: Some(factories),
                signal_config: Some(self.next_cfg.clone()),
            })
        }
        fn commit_reload(&self) {
            self.commit_calls.fetch_add(1, Ordering::AcqRel);
        }
    }

    let bound = DaemonRuntime::bind_with_dir(
        daemon_dir,
        store,
        driver,
        host,
        None,
        DaemonRuntimeConfig {
            reload_controller: Some(Arc::new(SignalReloadController {
                fail_channel: flag_for_channel,
                next_cfg: next_cfg_for_hook,
                commit_calls: commit_for_hook,
            })),
            signal_router: Some(Arc::clone(&router)),
            ..DaemonRuntimeConfig::default()
        },
    )
    .unwrap();
    let running = bound.spawn();
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);

    // 1. ListSignals returns initial rule.
    let listed = client.list_signals().await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].rule_id, "r-initial");
    assert!(!listed[0].paused);

    // 2. SetSignalPaused toggles pause state and rejects unknown rules.
    let paused = client.set_signal_paused("r-initial", true).await.unwrap();
    assert!(paused.paused);
    assert!(router.rule_store().is_paused("r-initial").unwrap());
    let unknown_err = client
        .set_signal_paused("does-not-exist", true)
        .await
        .expect_err("unknown rule must fail");
    assert!(unknown_err.to_string().contains("unknown signal rule"));
    let resumed = client.set_signal_paused("r-initial", false).await.unwrap();
    assert!(!resumed.paused);

    // 3. When channel swap fails AFTER signal_reload_fn stages `next_cfg`, `SignalRouter`
    //    and `reload_commit_fn` MUST NOT mutate (no split-brain).
    let failed_reload = client
        .reload()
        .await
        .expect_err("channel failure must fail reload");
    assert!(
        failed_reload
            .to_string()
            .contains("simulated channel swap failure")
    );
    assert_eq!(commit_calls.load(Ordering::Acquire), 0);
    assert_eq!(
        router
            .config_snapshot()
            .rules
            .iter()
            .map(|r| r.id.as_str())
            .collect::<Vec<_>>(),
        vec!["r-initial"]
    );

    // 4. Once channel reload succeeds, both `SignalRouter` and `reload_commit_fn` commit atomically.
    channel_should_fail.store(false, Ordering::Release);
    let report = client.reload().await.unwrap();
    assert_eq!(report.channel_generation, 2);
    assert_eq!(commit_calls.load(Ordering::Acquire), 1);
    let after = client.list_signals().await.unwrap();
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].rule_id, "r-reloaded");

    client.stop().await.unwrap();
    running.stop_and_join().await.unwrap();
}

#[tokio::test]
async fn test_ipc_dream_extended_requests_and_legacy_trigger_dream_backward_compat() {
    let status_resp = crate::DaemonDreamStatusReport {
        current_revision: Some(3),
        page_count: 5,
        pending_inbox_notes: 1,
        pending_review_run_id: Some("dream-run-4".to_owned()),
        pending_review_summary: Some("+ pages/ops.md".to_owned()),
        unanalyzed_sessions: 2,
        analyzed_pending_reduce_sessions: 1,
        publish_mode: "review".to_owned(),
        dreaming: crate::DreamingState::default(),
    };
    assert_eq!(
        serde_json::from_slice::<crate::DaemonDreamStatusReport>(
            &serde_json::to_vec(&status_resp).unwrap()
        )
        .unwrap(),
        status_resp
    );

    let action_resp = crate::DaemonDreamActionReport {
        action: "apply".to_owned(),
        run_id: Some("dream-run-4".to_owned()),
        revision: Some(4),
        message: "Applied run".to_owned(),
    };
    assert_eq!(
        serde_json::from_slice::<crate::DaemonDreamActionReport>(
            &serde_json::to_vec(&action_resp).unwrap()
        )
        .unwrap(),
        action_resp
    );

    let history_resp = vec![crate::DaemonWikiRevisionSummary {
        revision: 3,
        parent_revision: Some(2),
        run_id: "dream-run-3".to_owned(),
        page_count: 5,
        published_at_ms: 1_750_000_000_000,
        sha256: "abc123".to_owned(),
    }];
    assert_eq!(
        serde_json::from_slice::<Vec<crate::DaemonWikiRevisionSummary>>(
            &serde_json::to_vec(&history_resp).unwrap()
        )
        .unwrap(),
        history_resp
    );

    // 3. Live IPC client round-trip against DaemonEngine.
    let sandbox = tempfile::tempdir().expect("tempdir");
    let agent_dir = sandbox.path().join("agent");
    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let driver = Arc::new(ChannelPluginDriver::empty());
    let host = Arc::new(RecordingHost::default());
    let bound = DaemonRuntime::bind_with_dir(
        daemon_dir,
        store,
        driver,
        host,
        None,
        DaemonRuntimeConfig::default(),
    )
    .unwrap();
    let running = bound.spawn();
    let client = DaemonIpcClient::for_agent_dir(&agent_dir);

    let ds = client.dream_status().await.unwrap();
    assert_eq!(ds.current_revision, None);
    let hist = client.dream_history().await.unwrap();
    assert!(hist.is_empty());
    let dry = client
        .trigger_dream_with_options(false, Some("ci".to_owned()), true)
        .await
        .unwrap();
    assert_eq!(dry.status, crate::DreamOutcomeStatus::SkippedNoActivity);

    client.stop().await.unwrap();
    running.stop_and_join().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn daemon_sock_speaks_unified_jsonrpc_handshake_daemon_and_session_methods() {
    use pi_coding::Config;
    use pi_rpc::jsonrpc::{IncomingJsonRpc, parse_incoming_jsonrpc};
    use serde_json::{Value, json};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixStream;

    let sandbox = tempfile::tempdir().expect("tempdir");
    let agent_dir = sandbox.path().join("agent");
    let project_dir = sandbox.path().join("project");
    std::fs::create_dir_all(&agent_dir).unwrap();
    std::fs::create_dir_all(&project_dir).unwrap();

    let coding_cfg = Config::new(project_dir.clone(), agent_dir.clone());
    let interactive_mgr =
        Arc::new(crate::InteractiveSessionManager::new_standalone(coding_cfg).unwrap());
    let driver = Arc::new(ChannelPluginDriver::empty());
    let host: Arc<dyn DaemonSessionHost> = Arc::new(RecordingHost::default());

    let bound = DaemonRuntime::bind(
        &agent_dir,
        DaemonRuntimeConfig {
            interactive_sessions: Some(Arc::clone(&interactive_mgr)),
            ..DaemonRuntimeConfig::default()
        },
        move |_store| Ok((Arc::clone(&driver), Arc::clone(&host), None)),
    )
    .unwrap();
    let sock_path = bound.socket_path().to_path_buf();
    let running = bound.spawn();

    let stream = UnixStream::connect(&sock_path).await.unwrap();
    let (read_half, mut write_half) = stream.into_split();
    let mut lines = BufReader::new(read_half).lines();

    async fn send_raw(
        w: &mut tokio::net::unix::OwnedWriteHalf,
        lines: &mut tokio::io::Lines<BufReader<tokio::net::unix::OwnedReadHalf>>,
        payload: &Value,
    ) -> IncomingJsonRpc {
        let mut bytes = serde_json::to_vec(payload).unwrap();
        bytes.push(b'\n');
        w.write_all(&bytes).await.unwrap();
        w.flush().await.unwrap();
        let line = tokio::time::timeout(Duration::from_secs(3), lines.next_line())
            .await
            .expect("timed out reading daemon.sock JSON-RPC frame")
            .expect("io ok")
            .expect("non-eof line");
        parse_incoming_jsonrpc(line.as_bytes())
    }

    // 1. Pre-handshake call MUST fail with -32000 (not_initialized).
    let pre = send_raw(
        &mut write_half,
        &mut lines,
        &json!({ "jsonrpc": "2.0", "id": 1, "method": "daemon/status", "params": {} }),
    )
    .await;
    match pre {
        IncomingJsonRpc::Response {
            result: Err(err), ..
        } => {
            assert_eq!(
                err.code, -32000,
                "expected -32000 before initialize: {err:?}"
            );
        }
        other => panic!("expected -32000 error response before initialize, got {other:?}"),
    }

    // 2. Handshake: initialize returns runtimeMode == "daemon", duplicate initialize returns -32600.
    let init = send_raw(
        &mut write_half,
        &mut lines,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "initialize",
            "params": {
                "protocolVersion": 1,
                "clientInfo": { "name": "ipc-test", "version": "1.0.0" }
            }
        }),
    )
    .await;
    match init {
        IncomingJsonRpc::Response {
            result: Ok(val), ..
        } => {
            assert_eq!(
                val.get("runtimeMode").and_then(Value::as_str),
                Some("daemon")
            );
        }
        other => panic!("expected initialize success response, got {other:?}"),
    }
    write_half
        .write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"initialized\",\"params\":{}}\n")
        .await
        .unwrap();
    write_half.flush().await.unwrap();

    let dup_init = send_raw(
        &mut write_half,
        &mut lines,
        &json!({ "jsonrpc": "2.0", "id": 3, "method": "initialize", "params": {} }),
    )
    .await;
    match dup_init {
        IncomingJsonRpc::Response {
            result: Err(err), ..
        } => assert_eq!(err.code, -32600),
        other => panic!("expected -32600 on duplicate initialize, got {other:?}"),
    }

    // 3. Single multiplexed JSON-RPC 2.0 stream serves daemon/* AND session/* AND turn/* methods!
    for (id, method, params) in [
        (4_u64, "daemon/status", json!({})),
        (5, "daemon/dreamStatus", json!({})),
        (6, "daemon/listWorktrees", json!({})),
        (7, "session/list", json!({})),
    ] {
        let resp = send_raw(
            &mut write_half,
            &mut lines,
            &json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }),
        )
        .await;
        assert!(
            matches!(resp, IncomingJsonRpc::Response { result: Ok(_), .. }),
            "expected Ok response for {method}, got {resp:?}"
        );
    }

    // Create interactive session, subscribe, and steer background session over the exact same stream.
    let created = send_raw(
        &mut write_half,
        &mut lines,
        &json!({
            "jsonrpc": "2.0",
            "id": 8,
            "method": "session/create",
            "params": { "cwd": project_dir.to_string_lossy() }
        }),
    )
    .await;
    let created_id = match created {
        IncomingJsonRpc::Response {
            result: Ok(val), ..
        } => val
            .get("sessionId")
            .and_then(Value::as_str)
            .expect("sessionId in session/create")
            .to_owned(),
        other => panic!("expected session/create success, got {other:?}"),
    };

    let sub = send_raw(
        &mut write_half,
        &mut lines,
        &json!({
            "jsonrpc": "2.0",
            "id": 9,
            "method": "session/subscribe",
            "params": { "sessionId": created_id }
        }),
    )
    .await;
    assert!(
        matches!(sub, IncomingJsonRpc::Response { result: Ok(_), .. }),
        "expected session/subscribe success, got {sub:?}"
    );

    let prompt_bg = send_raw(
        &mut write_half,
        &mut lines,
        &json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "turn/prompt",
            "params": { "sessionId": "sess-recovered-1", "message": "hello jsonrpc" }
        }),
    )
    .await;
    assert!(
        matches!(prompt_bg, IncomingJsonRpc::Response { result: Ok(_), .. }),
        "expected turn/prompt success on background session, got {prompt_bg:?}"
    );

    let _ = send_raw(
        &mut write_half,
        &mut lines,
        &json!({ "jsonrpc": "2.0", "id": 11, "method": "daemon/stop", "params": {} }),
    )
    .await;
    running.stop_and_join().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn review_regressions_daemon_sock_pair_role_concurrent_approval_ui_notify_and_replay_mode() {
    use pi_coding::Config;
    use pi_rpc::jsonrpc::{IncomingJsonRpc, parse_incoming_jsonrpc};
    use serde_json::{Value, json};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixStream;

    let sandbox = tempfile::tempdir().expect("tempdir");
    let agent_dir = sandbox.path().join("agent");
    let project_dir = sandbox.path().join("project");
    std::fs::create_dir_all(&agent_dir).unwrap();
    std::fs::create_dir_all(&project_dir).unwrap();

    let mut coding_cfg = Config::new(project_dir.clone(), agent_dir.clone());
    coding_cfg.discover_extensions = false;
    coding_cfg.load_mcp_config = false;
    coding_cfg.features = pi_coding::Features::none();
    let interactive =
        Arc::new(crate::InteractiveSessionManager::new_standalone(coding_cfg).unwrap());
    let driver = Arc::new(ChannelPluginDriver::empty());
    let host: Arc<dyn DaemonSessionHost> = Arc::new(RecordingHost::default());

    let bound = DaemonRuntime::bind(
        &agent_dir,
        DaemonRuntimeConfig {
            interactive_sessions: Some(Arc::clone(&interactive)),
            ..DaemonRuntimeConfig::default()
        },
        move |_store| Ok((Arc::clone(&driver), Arc::clone(&host), None)),
    )
    .expect("bind");
    let sock_path = bound.socket_path().to_path_buf();
    let running = bound.spawn();

    let stream = UnixStream::connect(&sock_path).await.unwrap();
    let (read_half, mut write_half) = stream.into_split();
    let mut lines = BufReader::new(read_half).lines();

    async fn write_frame(w: &mut tokio::net::unix::OwnedWriteHalf, frame: Value) {
        let mut raw = serde_json::to_vec(&frame).unwrap();
        raw.push(b'\n');
        w.write_all(&raw).await.unwrap();
        w.flush().await.unwrap();
    }
    async fn next_frame(
        l: &mut tokio::io::Lines<BufReader<tokio::net::unix::OwnedReadHalf>>,
    ) -> IncomingJsonRpc {
        let line = tokio::time::timeout(Duration::from_secs(3), l.next_line())
            .await
            .expect("daemon.sock timed out")
            .unwrap()
            .expect("unexpected EOF");
        parse_incoming_jsonrpc(line.as_bytes())
    }

    write_frame(
        &mut write_half,
        json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": { "protocolVersion": 1 } }),
    )
    .await;
    assert!(matches!(
        next_frame(&mut lines).await,
        IncomingJsonRpc::Response { result: Ok(_), .. }
    ));

    // 1. Invalid `daemon/pair` `role` MUST fail closed with `-32602` (`invalid_params`), never escalate to `Owner`!
    write_frame(
        &mut write_half,
        json!({ "jsonrpc": "2.0", "id": 2, "method": "daemon/pair", "params": { "remote": true, "role": "readonly" } }),
    )
    .await;
    match next_frame(&mut lines).await {
        IncomingJsonRpc::Response {
            result: Err(err), ..
        } => assert_eq!(err.code, -32602, "invalid role must return -32602: {err:?}"),
        other => panic!("expected -32602 error for invalid role, got {other:?}"),
    }

    // 2. Create Default-mode interactive session and subscribe.
    write_frame(
        &mut write_half,
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "session/create",
            "params": { "cwd": project_dir.to_string_lossy(), "permissionMode": "default" }
        }),
    )
    .await;
    let sid = match next_frame(&mut lines).await {
        IncomingJsonRpc::Response {
            result: Ok(val), ..
        } => val["sessionId"].as_str().unwrap().to_owned(),
        other => panic!("create failed: {other:?}"),
    };

    write_frame(
        &mut write_half,
        json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "session/subscribe",
            "params": { "sessionId": sid }
        }),
    )
    .await;
    let sub1 = match next_frame(&mut lines).await {
        IncomingJsonRpc::Response {
            result: Ok(val), ..
        } => val,
        other => panic!("subscribe failed: {other:?}"),
    };
    assert_eq!(sub1["mode"], "snapshot");
    let seq0 = sub1["seq"].as_u64().unwrap();

    // 3. One-way extension `setStatus` on the session hub must emit `ui/notify` Notification (not `ui/request`)!
    let entry = interactive.get_live_session(&sid).await.unwrap();
    entry.hub().publish_rpc_event(json!({
        "type": "extension_ui_request",
        "id": "status-1",
        "method": "setStatus",
        "statusKey": "ext:key",
        "statusText": "ready"
    }));
    match next_frame(&mut lines).await {
        IncomingJsonRpc::Notification(notif) => {
            assert_eq!(
                notif.method, "ui/notify",
                "setStatus must be ui/notify: {notif:?}"
            );
        }
        other => panic!("setStatus must not be a ServerRequest: {other:?}"),
    }

    // 4. Re-subscribe with `fromSeqExclusive: seq0` (without explicit `epoch`) -> must report `mode: "replay"`!
    write_frame(
        &mut write_half,
        json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "session/subscribe",
            "params": { "sessionId": sid, "fromSeqExclusive": seq0 }
        }),
    )
    .await;
    let sub_replay = loop {
        match next_frame(&mut lines).await {
            IncomingJsonRpc::Response {
                id,
                result: Ok(val),
            } if id.as_key_str() == "5" => break val,
            IncomingJsonRpc::Notification(_) => continue,
            other => panic!("unexpected frame waiting for replay subscribe: {other:?}"),
        }
    };
    assert_eq!(
        sub_replay["mode"], "replay",
        "expected replay mode: {sub_replay}"
    );
    assert_eq!(sub_replay["replayedCount"], 1);
    // Drain the 1 replayed `ui/notify` notification.
    let _ = next_frame(&mut lines).await;

    // 5. Concurrent `turn/bash` triggering interactive `permission/request` on the SAME `daemon.sock`
    //    must NOT deadlock the server read loop!
    write_frame(
        &mut write_half,
        json!({
            "jsonrpc": "2.0",
            "id": "bash-live",
            "method": "turn/bash",
            "params": { "sessionId": sid, "command": "echo ipc-bidirectional-ok" }
        }),
    )
    .await;

    let perm_id = loop {
        match next_frame(&mut lines).await {
            IncomingJsonRpc::Request(req) if req.method == "permission/request" => break req.id,
            IncomingJsonRpc::Notification(_) => continue,
            other => {
                panic!("expected permission/request before turn/bash completes, got {other:?}")
            }
        }
    };

    write_frame(
        &mut write_half,
        json!({
            "jsonrpc": "2.0",
            "id": perm_id,
            "result": { "decision": "allow_once" }
        }),
    )
    .await;

    let bash_result = loop {
        match next_frame(&mut lines).await {
            IncomingJsonRpc::Response {
                id,
                result: Ok(val),
            } if id.as_key_str() == "bash-live" => break val,
            IncomingJsonRpc::Notification(_) => continue,
            other => panic!("unexpected frame waiting for turn/bash response: {other:?}"),
        }
    };
    assert!(
        bash_result["output"]
            .as_str()
            .unwrap_or_default()
            .contains("ipc-bidirectional-ok"),
        "unexpected bash result: {bash_result}"
    );

    write_frame(
        &mut write_half,
        json!({ "jsonrpc": "2.0", "id": 99, "method": "daemon/stop", "params": {} }),
    )
    .await;
    running.stop_and_join().await.unwrap();
}

#[tokio::test]
async fn daemon_sock_full_sqlite_lifecycle_search_cold_rename_multiclient_fork_and_js_host_capability()
 {
    use pi_rpc::jsonrpc::{IncomingJsonRpc, parse_incoming_jsonrpc};
    use serde_json::{Value, json};
    use std::path::Path;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixStream;

    let temp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let project_dir = root.join("project");
    std::fs::create_dir_all(&agent_dir).unwrap();
    std::fs::create_dir_all(&project_dir).unwrap();

    let mut coding_cfg = pi_coding::Config::new(project_dir.clone(), agent_dir.clone());
    coding_cfg.discover_extensions = false;
    coding_cfg.load_mcp_config = false;
    coding_cfg.features = pi_coding::Features::none();
    let interactive = Arc::new(
        crate::interactive::InteractiveSessionManager::new_standalone(coding_cfg).unwrap(),
    );

    let driver = Arc::new(ChannelPluginDriver::empty());
    let host: Arc<dyn DaemonSessionHost> = Arc::new(RecordingHost::default());
    let bound = DaemonRuntime::bind(
        &agent_dir,
        DaemonRuntimeConfig {
            interactive_sessions: Some(Arc::clone(&interactive)),
            ..DaemonRuntimeConfig::default()
        },
        move |_| Ok((Arc::clone(&driver), Arc::clone(&host), None)),
    )
    .unwrap();
    let sock_path = bound.socket_path().to_path_buf();
    let running = bound.spawn();

    async fn connect_sock(
        path: &Path,
    ) -> (
        tokio::io::Lines<BufReader<tokio::net::unix::OwnedReadHalf>>,
        tokio::net::unix::OwnedWriteHalf,
        Value,
    ) {
        let stream = UnixStream::connect(path).await.unwrap();
        let (r, mut w) = stream.into_split();
        let mut lines = BufReader::new(r).lines();
        let mut raw = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": "init",
            "method": "initialize",
            "params": { "protocolVersion": 1 }
        }))
        .unwrap();
        raw.push(b'\n');
        w.write_all(&raw).await.unwrap();
        w.flush().await.unwrap();
        let line = tokio::time::timeout(Duration::from_secs(3), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let init_res = match parse_incoming_jsonrpc(line.as_bytes()) {
            IncomingJsonRpc::Response {
                result: Ok(val), ..
            } => val,
            other => panic!("initialize failed: {other:?}"),
        };
        (lines, w, init_res)
    }

    async fn rpc_call(
        lines: &mut tokio::io::Lines<BufReader<tokio::net::unix::OwnedReadHalf>>,
        w: &mut tokio::net::unix::OwnedWriteHalf,
        id: &str,
        method: &str,
        params: Value,
    ) -> Result<Value, pi_rpc::jsonrpc::JsonRpcError> {
        let mut raw = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params
        }))
        .unwrap();
        raw.push(b'\n');
        w.write_all(&raw).await.unwrap();
        w.flush().await.unwrap();
        loop {
            let line = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
                .await
                .expect("daemon.sock rpc_call timed out")
                .unwrap()
                .expect("unexpected EOF");
            match parse_incoming_jsonrpc(line.as_bytes()) {
                IncomingJsonRpc::Response {
                    id: resp_id,
                    result,
                } if resp_id.as_key_str() == id => return result,
                IncomingJsonRpc::Notification(_) => continue,
                other => panic!("unexpected frame waiting for `{id}`: {other:?}"),
            }
        }
    }

    let (mut lines_a, mut write_a, init_a) = connect_sock(&sock_path).await;
    // 1. `initialize` MUST advertise `capabilities.jsPluginHost: bool`.
    assert!(
        init_a["capabilities"]["jsPluginHost"].is_boolean(),
        "initialize capabilities must expose jsPluginHost bool: {init_a}"
    );
    assert_eq!(init_a["capabilities"]["jsPluginHost"], false);

    // 2. Create normal SQLite session + ephemeral session.
    let created = rpc_call(
        &mut lines_a,
        &mut write_a,
        "c-main",
        "session/create",
        json!({ "cwd": project_dir.to_string_lossy() }),
    )
    .await
    .unwrap();
    let main_id = created["sessionId"].as_str().unwrap().to_owned();

    let created_eph = rpc_call(
        &mut lines_a,
        &mut write_a,
        "c-eph",
        "session/create",
        json!({ "cwd": project_dir.to_string_lossy(), "ephemeral": true }),
    )
    .await
    .unwrap();
    let eph_id = created_eph["sessionId"].as_str().unwrap().to_owned();

    // Materialize a persisted entry on `main_id` via `session/setName` so SQLite row exists.
    rpc_call(
        &mut lines_a,
        &mut write_a,
        "rename-live",
        "session/setName",
        json!({ "sessionId": main_id, "name": "Live Title Before Cold" }),
    )
    .await
    .unwrap();

    // `session/list` with `profile: "interactive"` + `includeStats: true` includes `main_id`, excludes `eph_id`.
    let listed = rpc_call(
        &mut lines_a,
        &mut write_a,
        "list-1",
        "session/list",
        json!({
            "cwd": project_dir.to_string_lossy(),
            "profile": "interactive",
            "includeStats": true
        }),
    )
    .await
    .unwrap();
    let sessions = listed["sessions"].as_array().unwrap();
    assert!(
        sessions
            .iter()
            .any(|s| s["sessionId"] == main_id && s["name"] == "Live Title Before Cold"),
        "expected main_id in interactive session/list: {listed}"
    );
    assert!(
        !sessions.iter().any(|s| s["sessionId"] == eph_id),
        "ephemeral session must not be in session/list: {listed}"
    );

    // 3. Second client subscribes to `main_id`, then Client A calls `tree/clone` -> gets distinct `sessionId`
    //    while Client B's original `main_id` remains untouched!
    let (mut lines_b, mut write_b, _) = connect_sock(&sock_path).await;
    let sub_b = rpc_call(
        &mut lines_b,
        &mut write_b,
        "sub-b",
        "session/subscribe",
        json!({ "sessionId": main_id }),
    )
    .await
    .unwrap();
    assert_eq!(sub_b["sessionId"], main_id);

    let cloned = rpc_call(
        &mut lines_a,
        &mut write_a,
        "clone-1",
        "tree/clone",
        json!({ "sessionId": main_id }),
    )
    .await
    .unwrap();
    let clone_id = cloned["sessionId"]
        .as_str()
        .expect("tree/clone must return new sessionId")
        .to_owned();
    assert_ne!(clone_id, main_id);
    assert!(interactive.get_live_session(&main_id).await.is_some());
    assert!(interactive.get_live_session(&clone_id).await.is_some());

    // 4. Release `clone_id` (materialized in SQLite by `tree/clone`) from memory so it becomes
    //    cold in `sessions.db`, then test cold `session/setName`, `session/getSummary`, cold
    //    `session/subscribe`, `session/search`, and `session/delete`.
    drop(lines_b);
    drop(write_b);
    assert!(interactive.release_session(&clone_id).await);
    assert!(interactive.get_live_session(&clone_id).await.is_none());

    rpc_call(
        &mut lines_a,
        &mut write_a,
        "rename-cold",
        "session/setName",
        json!({ "sessionId": clone_id, "name": "Cold Renamed Via Sock" }),
    )
    .await
    .unwrap();
    assert!(interactive.get_live_session(&clone_id).await.is_none());

    let summary = rpc_call(
        &mut lines_a,
        &mut write_a,
        "sum-1",
        "session/getSummary",
        json!({ "sessionId": clone_id }),
    )
    .await
    .unwrap();
    assert_eq!(summary["found"], true, "expected found summary: {summary}");
    assert_eq!(summary["name"], "Cold Renamed Via Sock");

    // Cold `session/subscribe` opens SQLite session on demand!
    let sub_cold = rpc_call(
        &mut lines_a,
        &mut write_a,
        "sub-cold",
        "session/subscribe",
        json!({ "sessionId": clone_id }),
    )
    .await
    .unwrap();
    assert_eq!(sub_cold["sessionId"], clone_id);
    assert_eq!(sub_cold["mode"], "snapshot");
    assert!(interactive.get_live_session(&clone_id).await.is_some());

    // `session/search` returns structured response (even with 0 message hits for name-only session).
    let search_res = rpc_call(
        &mut lines_a,
        &mut write_a,
        "search-1",
        "session/search",
        json!({
            "query": "nonexistent-needle",
            "regex": true,
            "workspaces": [project_dir.to_string_lossy()]
        }),
    )
    .await
    .unwrap();
    assert!(search_res["sessions"].is_array());
    assert_eq!(search_res["matches"], 0);

    // `session/delete` removes session from live map and SQLite.
    let del_res = rpc_call(
        &mut lines_a,
        &mut write_a,
        "del-1",
        "session/delete",
        json!({ "sessionId": clone_id }),
    )
    .await
    .unwrap();
    assert_eq!(del_res["deleted"], true);

    let after_del = rpc_call(
        &mut lines_a,
        &mut write_a,
        "sum-2",
        "session/getSummary",
        json!({ "sessionId": clone_id }),
    )
    .await
    .unwrap();
    assert_eq!(after_del["found"], false);

    let _ = rpc_call(&mut lines_a, &mut write_a, "stop", "daemon/stop", json!({})).await;
    running.stop_and_join().await.unwrap();
}

#[tokio::test]
async fn daemon_sock_session_list_interactive_limit_not_displaced_by_newer_background_session() {
    use pi_rpc::jsonrpc::{IncomingJsonRpc, parse_incoming_jsonrpc};
    use pi_workspace::SessionHeaderWorkspaceExt as _;
    use serde_json::json;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixStream;

    let temp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let project_dir = root.join("project");
    std::fs::create_dir_all(&agent_dir).unwrap();
    std::fs::create_dir_all(&project_dir).unwrap();

    let daemon_dir = pi_daemon_store::PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    drop(daemon_dir);

    let mut coding_cfg = pi_coding::Config::new(project_dir.clone(), agent_dir.clone());
    coding_cfg.discover_extensions = false;
    coding_cfg.load_mcp_config = false;
    coding_cfg.features = pi_coding::Features::none();

    let runner = Arc::new(crate::host::DaemonSessionRunner::new(coding_cfg, store).unwrap());
    let interactive = Arc::new(
        crate::interactive::InteractiveSessionManager::from_daemon_runner(
            Arc::clone(&runner),
            None,
        )
        .unwrap(),
    );

    // 1. Seed an older cold Interactive `.jsonl` session with an explicitly older mtime (`now - 60s`).
    let int_dir = interactive.sessions_dir().to_path_buf();
    std::fs::create_dir_all(&int_dir).unwrap();
    let int_jsonl = int_dir.join("older-interactive.jsonl");
    let interactive_id = "older-interactive-sess";
    let int_header = pi_session::SessionHeader::new(interactive_id)
        .with_cwd(&project_dir)
        .unwrap();
    let int_state = pi_session::SessionState::new();
    let (_, int_mut) = int_state
        .prepare_append_message(pi_core::Message::user(pi_core::UserMessage::text(
            "older interactive prompt",
            1_000,
        )))
        .unwrap();
    pi_session_store::create_jsonl_journal(&int_jsonl, int_header, int_mut.mutations())
        .await
        .unwrap();
    let older_mtime = std::time::SystemTime::now() - Duration::from_secs(60);
    std::fs::File::options()
        .write(true)
        .open(&int_jsonl)
        .unwrap()
        .set_modified(older_mtime)
        .unwrap();

    // 2. Adopt a newer durable Background session onto `runner` so its `updated_at_ms` ranks #1.
    let bg_seed_path = root.join("bg-seed.jsonl");
    let bg_header = pi_session::SessionHeader::new("bg-newer-sess")
        .with_cwd(&project_dir)
        .unwrap();
    let bg_state = pi_session::SessionState::new();
    let (_, bg_mut) = bg_state
        .prepare_append_message(pi_core::Message::user(pi_core::UserMessage::text(
            "newer background prompt",
            pi_core::time::unix_timestamp_ms(),
        )))
        .unwrap();
    pi_session_store::create_jsonl_journal(&bg_seed_path, bg_header, bg_mut.mutations())
        .await
        .unwrap();
    let handoff = DaemonSessionHost::handoff_session(
        runner.as_ref(),
        &ThreadKey::new("feishu", "chat-bg-newer"),
        bg_seed_path.to_str().unwrap(),
    )
    .await
    .unwrap();
    assert_ne!(handoff.session_id, interactive_id);

    // 3. Query `session/list` over `daemon.sock`:
    //    - Unfiltered `{ "limit": 1 }` ranks the newer Background session first.
    //    - Filtered `{ "profile": "interactive", "limit": 1 }` must return `interactive_id`!
    let driver = Arc::new(ChannelPluginDriver::empty());
    let host_dyn: Arc<dyn DaemonSessionHost> = runner;
    let bound = DaemonRuntime::bind(
        &agent_dir,
        DaemonRuntimeConfig {
            interactive_sessions: Some(Arc::clone(&interactive)),
            ..DaemonRuntimeConfig::default()
        },
        move |_| Ok((Arc::clone(&driver), Arc::clone(&host_dyn), None)),
    )
    .unwrap();
    let sock_path = bound.socket_path().to_path_buf();
    let running = bound.spawn();

    let stream = UnixStream::connect(&sock_path).await.unwrap();
    let (r, mut w) = stream.into_split();
    let mut lines = BufReader::new(r).lines();

    for frame in [
        json!({
            "jsonrpc": "2.0",
            "id": "init",
            "method": "initialize",
            "params": { "protocolVersion": 1 }
        }),
        json!({
            "jsonrpc": "2.0",
            "id": "list-all-limit-1",
            "method": "session/list",
            "params": { "limit": 1 }
        }),
        json!({
            "jsonrpc": "2.0",
            "id": "list-int-limit-1",
            "method": "session/list",
            "params": {
                "profile": "interactive",
                "limit": 1
            }
        }),
    ] {
        let mut raw = serde_json::to_vec(&frame).unwrap();
        raw.push(b'\n');
        w.write_all(&raw).await.unwrap();
    }
    w.flush().await.unwrap();

    let mut all_res = None;
    let mut list_res = None;
    while all_res.is_none() || list_res.is_none() {
        let line = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let IncomingJsonRpc::Response {
            id,
            result: Ok(val),
        } = parse_incoming_jsonrpc(line.as_bytes())
        {
            if id.as_key_str() == "list-all-limit-1" {
                all_res = Some(val);
            } else if id.as_key_str() == "list-int-limit-1" {
                list_res = Some(val);
            }
        }
    }

    let all_sessions = all_res.unwrap();
    assert_eq!(all_sessions["sessions"][0]["sessionId"], handoff.session_id);
    assert_eq!(all_sessions["sessions"][0]["profile"], "background");

    let list_res = list_res.unwrap();
    let sessions = list_res["sessions"].as_array().unwrap();
    assert_eq!(
        sessions.len(),
        1,
        "newer Background session must not displace Interactive session under limit=1: {list_res}"
    );
    assert_eq!(sessions[0]["sessionId"], interactive_id);
    assert_eq!(sessions[0]["profile"], "interactive");

    let mut stop_raw = serde_json::to_vec(&json!({
        "jsonrpc": "2.0",
        "id": "stop",
        "method": "daemon/stop",
        "params": {}
    }))
    .unwrap();
    stop_raw.push(b'\n');
    w.write_all(&stop_raw).await.unwrap();
    w.flush().await.unwrap();
    let _ = lines.next_line().await;
    running.stop_and_join().await.unwrap();
    interactive.shutdown_all().await;
}

#[tokio::test]
async fn daemon_approve_validates_pending_approval_and_guardrails_before_persisting_custom_rule() {
    use pi_daemon_store::{
        ApprovalStatus, OutboxTarget, OwnerPermissionMode, SignalExecutionPolicy, SignalIsolation,
        SignalOutputTarget, SignalReplyPolicy, SignalWorkspaceAccess, canonical_args_hash,
        permissions::DeferApprovalParams,
    };
    use pi_rpc::jsonrpc::{IncomingJsonRpc, parse_incoming_jsonrpc};
    use serde_json::{Value, json};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let host: Arc<dyn DaemonSessionHost> = Arc::new(RecordingHost::default());
    let driver = Arc::new(ChannelPluginDriver::empty());

    let persisted_rules: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let persister: pi_daemon_store::RulePersister = {
        let persisted_rules = Arc::clone(&persisted_rules);
        Arc::new(move |rule: &str| {
            if rule == "Write(disk_fail/**)" {
                return Err(DaemonError::InvalidInput(
                    "simulated disk write failure".to_owned(),
                ));
            }
            persisted_rules.lock().unwrap().push(rule.to_owned());
            Ok(())
        })
    };

    let bound = DaemonRuntime::bind_with_dir(
        daemon_dir,
        store,
        driver,
        host,
        None,
        DaemonRuntimeConfig {
            rule_persister: Some(persister),
            ..DaemonRuntimeConfig::default()
        },
    )
    .unwrap();
    let approvals = bound.state.approvals.clone();
    let sock_path = bound.socket_path().to_path_buf();
    let running = bound.spawn();

    let stream = tokio::net::UnixStream::connect(&sock_path).await.unwrap();
    let (r, mut w) = stream.into_split();
    let mut lines = tokio::io::BufReader::new(r).lines();

    async fn rpc_call(
        w: &mut tokio::net::unix::OwnedWriteHalf,
        lines: &mut tokio::io::Lines<tokio::io::BufReader<tokio::net::unix::OwnedReadHalf>>,
        id: &str,
        method: &str,
        params: Value,
    ) -> Result<Value, pi_rpc::jsonrpc::JsonRpcError> {
        let mut raw = serde_json::to_vec(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        }))
        .unwrap();
        raw.push(b'\n');
        w.write_all(&raw).await.unwrap();
        w.flush().await.unwrap();
        loop {
            let line = tokio::time::timeout(Duration::from_secs(3), lines.next_line())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            if let IncomingJsonRpc::Response {
                id: resp_id,
                result,
            } = parse_incoming_jsonrpc(line.as_bytes())
                && resp_id.as_key_str() == id
            {
                return result;
            }
        }
    }

    let _ = rpc_call(
        &mut w,
        &mut lines,
        "init",
        "initialize",
        json!({ "protocolVersion": 1 }),
    )
    .await
    .unwrap();

    // 1. Unknown approvalId MUST NOT persist `rule`.
    assert!(
        rpc_call(
            &mut w,
            &mut lines,
            "bad-id",
            "daemon/approve",
            json!({ "approvalId": "nonexistent-approval", "rule": "Bash(*)" }),
        )
        .await
        .is_err()
    );
    assert!(
        persisted_rules.lock().unwrap().is_empty(),
        "nonexistent approvalId must never persist rule"
    );

    let now_ms = pi_core::time::unix_timestamp_ms();
    // 2. Signal-triggered approval MUST NOT persist `rule`.
    let sig_policy = SignalExecutionPolicy {
        rule_id: "watch-alerts".to_owned(),
        source_label: None,
        source_thread: ThreadKey::new("feishu", "oc_group_1"),
        dispatch: pi_daemon_store::SignalDispatch::Wake,
        forward_level: pi_channel_sdk::OutboundLevel::Urgent,
        isolation: SignalIsolation::default(),
        permission_mode: OwnerPermissionMode::Default,
        workspace_access: SignalWorkspaceAccess::None,
        allowed_workspace: None,
        extra_deny: Vec::new(),
        extra_ask: Vec::new(),
        allow_read_only: Vec::new(),
        model: None,
        escalate_to_rule: None,
        reply_policy: SignalReplyPolicy::SilentUnlessActionable,
        output_target: SignalOutputTarget::OwnerDm,
        playbook: None,
        coalesce_key: Some("watch-alerts".to_owned()),
        coalesce_bucket_id: None,
    };
    let sig_args_val = json!({ "content": "x", "path": "notes/a.md" });
    let sig_args = serde_json::to_string(&sig_args_val).unwrap();
    let (sig_pending, _) = approvals
        .defer_and_enqueue(DeferApprovalParams {
            session_id: "sess-sig",
            run_id: "run-sig",
            tool_call_id: "call-sig",
            tool_name: "write",
            canonical_args_hash: canonical_args_hash(&sig_args_val),
            canonical_args_json: sig_args,
            summary: "write notes/a.md".to_owned(),
            run_ctx: None,
            fallback_target: &OutboxTarget::DefaultOwner,
            fallback_workspace: None,
            signal_policy: Some(&sig_policy),
            now_ms,
        })
        .unwrap();
    assert!(
        rpc_call(
            &mut w,
            &mut lines,
            "sig-rule",
            "daemon/approve",
            json!({ "approvalId": sig_pending.approval_id, "rule": "Write(notes/**)" }),
        )
        .await
        .is_err()
    );
    assert!(
        persisted_rules.lock().unwrap().is_empty(),
        "signal-triggered approval must never persist custom rule"
    );

    // 3. Built-in high-risk command (`rm -rf`) MUST NOT persist `rule`.
    let danger_args_val = json!({ "command": "rm -rf /tmp/danger-dir" });
    let danger_args = serde_json::to_string(&danger_args_val).unwrap();
    let (danger_pending, _) = approvals
        .defer_and_enqueue(DeferApprovalParams {
            session_id: "sess-danger",
            run_id: "run-danger",
            tool_call_id: "call-danger",
            tool_name: "bash",
            canonical_args_hash: canonical_args_hash(&danger_args_val),
            canonical_args_json: danger_args,
            summary: "rm -rf".to_owned(),
            run_ctx: None,
            fallback_target: &OutboxTarget::DefaultOwner,
            fallback_workspace: None,
            signal_policy: None,
            now_ms,
        })
        .unwrap();
    assert!(
        rpc_call(
            &mut w,
            &mut lines,
            "danger-rule",
            "daemon/approve",
            json!({ "approvalId": danger_pending.approval_id, "rule": "Bash(*)" }),
        )
        .await
        .is_err()
    );
    assert!(
        persisted_rules.lock().unwrap().is_empty(),
        "high-risk command approval must never persist custom rule"
    );

    // 4. Normal approval: non-matching rule, persister failure, and single persistence on success.
    let ok_args_val = json!({ "content": "hello", "path": "disk_fail/todo.md" });
    let ok_args = serde_json::to_string(&ok_args_val).unwrap();
    let (ok_pending, _) = approvals
        .defer_and_enqueue(DeferApprovalParams {
            session_id: "sess-ok",
            run_id: "run-ok",
            tool_call_id: "call-ok",
            tool_name: "write",
            canonical_args_hash: canonical_args_hash(&ok_args_val),
            canonical_args_json: ok_args,
            summary: "write disk_fail/todo.md".to_owned(),
            run_ctx: None,
            fallback_target: &OutboxTarget::DefaultOwner,
            fallback_workspace: None,
            signal_policy: None,
            now_ms,
        })
        .unwrap();

    // Non-matching rule `Read(*)` must fail without resolving `ok_pending`.
    assert!(
        rpc_call(
            &mut w,
            &mut lines,
            "mismatch-rule",
            "daemon/approve",
            json!({ "approvalId": ok_pending.approval_id, "rule": "Read(*)" }),
        )
        .await
        .is_err()
    );
    assert_eq!(
        approvals
            .get_approval(&ok_pending.approval_id)
            .unwrap()
            .unwrap()
            .status,
        ApprovalStatus::Pending
    );

    // Persister I/O error must propagate and roll back without resolving `ok_pending`.
    assert!(
        rpc_call(
            &mut w,
            &mut lines,
            "io-fail-rule",
            "daemon/approve",
            json!({ "approvalId": ok_pending.approval_id, "rule": "Write(disk_fail/**)" }),
        )
        .await
        .is_err()
    );
    assert_eq!(
        approvals
            .get_approval(&ok_pending.approval_id)
            .unwrap()
            .unwrap()
            .status,
        ApprovalStatus::Pending
    );

    // Valid matching rule `Write(disk_fail/todo.md)` with `sessionWide: true` persists ONLY the explicit rule once.
    let approved_val = rpc_call(
        &mut w,
        &mut lines,
        "valid-rule",
        "daemon/approve",
        json!({
            "approvalId": ok_pending.approval_id,
            "rule": "Write(disk_fail/todo.md)",
            "sessionWide": true,
        }),
    )
    .await
    .expect("valid matching custom rule succeeds");
    assert_eq!(approved_val["resolution"]["approval"]["status"], "approved");
    assert_eq!(
        *persisted_rules.lock().unwrap(),
        vec!["Write(disk_fail/todo.md)".to_owned()],
        "explicit matching rule must be persisted exactly once"
    );

    drop(w);
    running.stop_and_join().await.unwrap();
}

#[tokio::test]
async fn resubscribing_background_session_aborts_previous_forwarder_before_enqueueing_new_result() {
    use serde_json::json;

    struct SnapshotBgHost {
        summary: DaemonSessionSummary,
    }

    #[async_trait]
    impl DaemonSessionHost for SnapshotBgHost {
        async fn execute_claim(&self, claim: InboxClaim) -> Result<HostClaimOutcome, DaemonError> {
            Ok(HostClaimOutcome {
                claim_id: claim.claim_id,
                thread: claim.thread,
                session_id: self.summary.session_id.clone(),
                session_jsonl_path: None,
                active_cwd: self.summary.cwd.clone(),
                active_workspace: None,
                deferred_for_approval: false,
                diagnostics: Vec::new(),
            })
        }
        async fn evict_idle_sessions(&self) -> usize {
            0
        }
        fn active_in_memory_session_count(&self) -> usize {
            1
        }
        fn thread_for_session(&self, _session_id: &str) -> Option<ThreadKey> {
            Some(self.summary.thread.clone())
        }
        async fn list_sessions(
            &self,
            _now_ms: i64,
        ) -> Result<Vec<DaemonSessionSummary>, DaemonError> {
            Ok(vec![self.summary.clone()])
        }
        async fn session_snapshot_v2(
            &self,
            _target: &str,
            _now_ms: i64,
        ) -> Result<UnifiedSessionSnapshotV2, DaemonError> {
            Ok(UnifiedSessionSnapshotV2 {
                session_id: self.summary.session_id.clone(),
                epoch: 0,
                seq: 0,
                thread: self.summary.thread.clone(),
                workspace: None,
                cwd: self.summary.cwd.clone(),
                worktree_path: None,
                branch: None,
                session_jsonl_path: self.summary.session_jsonl_path.clone(),
                is_running: false,
                in_memory: true,
                messages: Vec::new(),
                pending_approvals: Vec::new(),
            })
        }
        async fn steer_or_resolve_idle_session(
            &self,
            target: &str,
            _text: &str,
        ) -> Result<(String, ThreadKey, bool), DaemonError> {
            Err(DaemonError::InvalidInput(target.to_owned()))
        }
        async fn interrupt_session(&self, target: &str) -> Result<(String, bool), DaemonError> {
            Err(DaemonError::InvalidInput(target.to_owned()))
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
                session_jsonl_path: PathBuf::from("/tmp/h.jsonl"),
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

    let sandbox = tempfile::tempdir().unwrap();
    let daemon_dir = PrivateDaemonDir::open(&sandbox.path().join("agent")).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let host: Arc<dyn DaemonSessionHost> = Arc::new(SnapshotBgHost {
        summary: DaemonSessionSummary {
            session_id: "bg-resub-1".to_owned(),
            thread: ThreadKey::new("timer", "job-1"),
            workspace: None,
            cwd: sandbox.path().to_path_buf(),
            worktree_path: None,
            branch: None,
            session_jsonl_path: sandbox.path().join("bg-resub-1.jsonl"),
            is_running: false,
            in_memory: true,
            pending_approvals: 0,
            updated_at_ms: 1_000,
        },
    });
    let bound = DaemonRuntime::bind_with_dir(
        daemon_dir,
        store,
        Arc::new(ChannelPluginDriver::empty()),
        host,
        None,
        DaemonRuntimeConfig::default(),
    )
    .unwrap();
    let shared_state = Arc::clone(&bound.state);
    let running = bound.spawn();

    // Capacity 1 byte so the first subscribe fills `out_queue` and the second subscribe pauses
    // right at `enqueue_jsonrpc_result` before returning.
    let out_queue = Arc::new(pi_rpc::queue::BoundedCoalescingQueue::new(1));
    let active_subs: Arc<
        tokio::sync::Mutex<std::collections::HashMap<String, tokio::task::JoinHandle<()>>>,
    > = Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new()));

    assert!(
        super::server::handle_ipc_subscribe_session(
            &pi_rpc::jsonrpc::JsonRpcId::from("sub-1"),
            &json!({ "sessionId": "bg-resub-1" }),
            &shared_state,
            &out_queue,
            &active_subs,
            "ipc-test",
        )
        .await
    );
    assert_eq!(active_subs.lock().await.len(), 1);

    let sub2_state = Arc::clone(&shared_state);
    let sub2_queue = Arc::clone(&out_queue);
    let sub2_subs = Arc::clone(&active_subs);
    let sub2_task = tokio::spawn(async move {
        super::server::handle_ipc_subscribe_session(
            &pi_rpc::jsonrpc::JsonRpcId::from("sub-2"),
            &json!({ "sessionId": "bg-resub-1" }),
            &sub2_state,
            &sub2_queue,
            &sub2_subs,
            "ipc-test",
        )
        .await
    });

    tokio::time::sleep(Duration::from_millis(30)).await;
    // Before `sub-2`'s response is popped/flushed, the old subscription forwarder MUST already be removed/aborted!
    let prev_still_active = active_subs
        .lock()
        .await
        .get("bg-resub-1")
        .is_some_and(|h| !h.is_finished());
    assert!(
        !prev_still_active,
        "previous background subscription forwarder must be aborted before enqueueing new subscribe response"
    );

    let _ = out_queue.recv_batch(1).await;
    assert!(sub2_task.await.unwrap());
    for (_, h) in active_subs.lock().await.drain() {
        h.abort();
    }
    running.stop_and_join().await.unwrap();
}
