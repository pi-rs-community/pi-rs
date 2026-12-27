#![cfg(unix)]

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use pi_channel_sdk::{ChannelPluginDriver, ChannelPluginFactory, ThreadKey};
use pi_coding::Config;
use pi_contract::PrepareContext;
use pi_core::{Message, UserMessage};
use pi_daemon::{
    CreateInteractiveSessionRequest, DaemonError, DaemonHandoffReport, DaemonRuntime,
    DaemonRuntimeConfig, DaemonSessionHost, DaemonSessionSummary, DaemonWorktreeInfo,
    HostClaimOutcome, InboxClaim, InteractiveSessionManager, LiveEventSink, SessionLeaseRelease,
    UnifiedSessionSnapshotV2,
};
use pi_rpc::schema::{RpcEventFrame, RpcStreamEvent};
use pi_tui_runtime::{
    ApprovalDecisionInput, RpcClientSessionPort, SessionPort, render_attached_test_frame_lines,
    render_local_test_frame_lines,
};
use serde_json::json;

struct DualSessionTestHost {
    bg_session_id: String,
    bg_cwd: PathBuf,
    bg_jsonl: PathBuf,
    bg_thread: ThreadKey,
    live_sink: Mutex<Option<LiveEventSink>>,
    steered_prompts: Mutex<Vec<String>>,
    released_leases: Mutex<Vec<String>>,
}

impl DualSessionTestHost {
    fn new(bg_session_id: &str, bg_cwd: PathBuf, bg_jsonl: PathBuf) -> Self {
        Self {
            bg_session_id: bg_session_id.to_owned(),
            bg_cwd,
            bg_jsonl,
            bg_thread: ThreadKey::new("feishu", "oc_live_room"),
            live_sink: Mutex::new(None),
            steered_prompts: Mutex::new(Vec::new()),
            released_leases: Mutex::new(Vec::new()),
        }
    }

    fn emit(&self, frame: RpcEventFrame) {
        if let Some(sink) = self
            .live_sink
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
        {
            sink(Arc::new(frame));
        }
    }
}

#[async_trait]
impl DaemonSessionHost for DualSessionTestHost {
    fn set_live_event_sink(&self, sink: Option<LiveEventSink>) {
        *self
            .live_sink
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = sink;
    }

    async fn execute_claim(&self, claim: InboxClaim) -> Result<HostClaimOutcome, DaemonError> {
        Ok(HostClaimOutcome {
            claim_id: claim.claim_id,
            thread: claim.thread,
            session_id: self.bg_session_id.clone(),
            session_jsonl_path: Some(self.bg_jsonl.clone()),
            active_cwd: self.bg_cwd.clone(),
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

    fn thread_for_session(&self, session_id: &str) -> Option<ThreadKey> {
        (session_id == self.bg_session_id).then(|| self.bg_thread.clone())
    }

    async fn list_sessions(&self, now_ms: i64) -> Result<Vec<DaemonSessionSummary>, DaemonError> {
        Ok(vec![DaemonSessionSummary {
            session_id: self.bg_session_id.clone(),
            thread: self.bg_thread.clone(),
            workspace: None,
            cwd: self.bg_cwd.clone(),
            worktree_path: None,
            branch: None,
            session_jsonl_path: self.bg_jsonl.clone(),
            is_running: true,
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
        if target != self.bg_session_id && target != "latest" {
            return Err(DaemonError::InvalidInput(format!(
                "unknown background session `{target}`"
            )));
        }
        Ok(UnifiedSessionSnapshotV2 {
            session_id: self.bg_session_id.clone(),
            epoch: 3,
            seq: 1,
            thread: self.bg_thread.clone(),
            workspace: None,
            cwd: self.bg_cwd.clone(),
            worktree_path: None,
            branch: None,
            session_jsonl_path: self.bg_jsonl.clone(),
            is_running: true,
            in_memory: true,
            messages: vec![Message::User(
                UserMessage::text("say hi from daemon", 1).into(),
            )],
            pending_approvals: Vec::new(),
        })
    }

    async fn steer_or_resolve_idle_session(
        &self,
        target: &str,
        text: &str,
    ) -> Result<(String, ThreadKey, bool), DaemonError> {
        if target != self.bg_session_id {
            return Err(DaemonError::InvalidInput(format!(
                "unknown background session `{target}`"
            )));
        }
        self.steered_prompts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(text.to_owned());
        let reply = format!("Daemon live reply to: {text}");
        let sid: Arc<str> = Arc::from(self.bg_session_id.as_str());
        self.emit(RpcEventFrame {
            session_id: Arc::clone(&sid),
            epoch: 3,
            seq: 2,
            event: RpcStreamEvent::TextDelta {
                stream_id: Arc::from("s1"),
                content_index: 0,
                delta: reply.clone(),
            },
        });
        self.emit(RpcEventFrame {
            session_id: Arc::clone(&sid),
            epoch: 3,
            seq: 3,
            event: RpcStreamEvent::MessageEnd {
                message: json!({
                    "role": "assistant",
                    "content": [{ "type": "text", "text": reply }],
                    "api": "test",
                    "provider": "anthropic",
                    "model": "claude-sonnet-4-6",
                    "usage": {
                        "input": 0,
                        "output": 0,
                        "cacheRead": 0,
                        "cacheWrite": 0,
                        "totalTokens": 0,
                        "cost": { "input": 0.0, "output": 0.0, "cacheRead": 0.0, "cacheWrite": 0.0, "total": 0.0 }
                    },
                    "stopReason": "stop",
                    "timestamp": 2
                }),
            },
        });
        self.emit(RpcEventFrame {
            session_id: Arc::clone(&sid),
            epoch: 3,
            seq: 4,
            event: RpcStreamEvent::TurnEnd {
                stop_reason: Some("stop".to_owned()),
                tool_result_count: 0,
                message: None,
            },
        });
        self.emit(RpcEventFrame {
            session_id: sid,
            epoch: 3,
            seq: 5,
            event: RpcStreamEvent::AgentEnd {
                will_retry: false,
                message_count: 2,
            },
        });
        Ok((self.bg_session_id.clone(), self.bg_thread.clone(), true))
    }

    async fn interrupt_session(&self, target: &str) -> Result<(String, bool), DaemonError> {
        Ok((target.to_owned(), true))
    }

    async fn release_session_lease(
        &self,
        target: &str,
    ) -> Result<SessionLeaseRelease, DaemonError> {
        if target != self.bg_session_id {
            return Err(DaemonError::InvalidInput(format!(
                "unknown background session `{target}`"
            )));
        }
        self.released_leases
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(self.bg_session_id.clone());
        Ok(SessionLeaseRelease {
            session_id: self.bg_session_id.clone(),
            thread: self.bg_thread.clone(),
            session_jsonl_path: self.bg_jsonl.clone(),
            cwd: self.bg_cwd.clone(),
            worktree_path: None,
            branch: Some("feat/daemon-wt".to_owned()),
        })
    }

    async fn handoff_session(
        &self,
        thread: &ThreadKey,
        _session_id_or_path: &str,
    ) -> Result<DaemonHandoffReport, DaemonError> {
        Ok(DaemonHandoffReport {
            session_id: self.bg_session_id.clone(),
            thread: thread.clone(),
            session_jsonl_path: self.bg_jsonl.clone(),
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
async fn live_daemon_runtime_exposes_background_and_interactive_sessions_over_rpc_v2_and_matches_local_tui_rendering()
 {
    let temp = tempfile::tempdir().unwrap();
    let agent_dir = temp.path().join("agent");
    let project_dir = temp.path().join("repo");
    std::fs::create_dir_all(&agent_dir).unwrap();
    std::fs::create_dir_all(&project_dir).unwrap();
    let bg_jsonl = agent_dir.join("bg-session.jsonl");
    std::fs::write(&bg_jsonl, "").unwrap();

    // 1. Boot a real InteractiveSessionManager with 1 live interactive session.
    let coding_cfg = Config::new(project_dir.clone(), agent_dir.clone());
    let interactive_mgr = Arc::new(InteractiveSessionManager::new_standalone(coding_cfg).unwrap());
    let interactive_entry = interactive_mgr
        .create_session(CreateInteractiveSessionRequest {
            cwd: project_dir.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let interactive_id = interactive_entry.session_id().to_owned();

    // 2. Boot a real DaemonRuntime bound to daemon.sock with 1 background session + interactive mgr.
    let bg_id = "bg-sess-42";
    let host = Arc::new(DualSessionTestHost::new(
        bg_id,
        project_dir.clone(),
        bg_jsonl.clone(),
    ));
    let channel_driver = Arc::new(
        ChannelPluginDriver::prepare(
            &PrepareContext::default(),
            Vec::<ChannelPluginFactory>::new(),
        )
        .unwrap(),
    );
    let mut cfg = DaemonRuntimeConfig::default();
    cfg.interactive_sessions = Some(Arc::clone(&interactive_mgr));

    let bound = DaemonRuntime::bind(&agent_dir, cfg, |_store| {
        Ok((
            Arc::clone(&channel_driver),
            Arc::clone(&host) as Arc<dyn DaemonSessionHost>,
            None,
        ))
    })
    .unwrap();
    let sock_path = bound.socket_path().to_path_buf();
    let spawned = bound.spawn();

    // 3. Connect RpcClientSessionPort directly over daemon.sock (pi-rpc v2 multiplexed).
    let port = RpcClientSessionPort::connect_unix(&sock_path)
        .await
        .expect("connect RpcClientSessionPort over daemon.sock");

    // Both the background channel session AND the interactive session must appear in /resume picker.
    let sessions = port.list_sessions().await.expect("list_sessions");
    let ids: Vec<&str> = sessions.iter().map(|s| s.session_id.as_str()).collect();
    assert!(
        ids.contains(&bg_id),
        "background session missing from list_sessions: {ids:?}"
    );
    assert!(
        ids.contains(&interactive_id.as_str()),
        "interactive session missing from list_sessions: {ids:?}"
    );

    // 4. Subscribe to the interactive session and confirm snapshot returns cleanly.
    let (interactive_snap, _interactive_rx) = port
        .subscribe(&interactive_id)
        .await
        .expect("subscribe interactive session over daemon.sock");
    assert_eq!(interactive_snap.session_id, interactive_id);

    // 5. Subscribe to the background session, stream a live turn, and assert 80x24 TestBackend
    //    frame parity against LocalSessionPort rendering.
    let (bg_snap, mut bg_rx) = port
        .subscribe(bg_id)
        .await
        .expect("subscribe background session over daemon.sock");
    assert_eq!(bg_snap.session_id, bg_id);
    assert_eq!(bg_snap.epoch, 3);
    assert_eq!(bg_snap.seq, 1);

    let mut received_frames = Vec::new();
    port.send_prompt(bg_id, "hello parity", false)
        .await
        .expect("send prompt over pi-rpc v2");

    let mut saw_agent_end = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        let frame = tokio::time::timeout(Duration::from_secs(2), bg_rx.recv())
            .await
            .expect("receive rpc v2 frame")
            .expect("stream open");
        let is_agent_end = matches!(frame.event, RpcStreamEvent::AgentEnd { .. });
        received_frames.push(frame);
        if is_agent_end {
            saw_agent_end = true;
            break;
        }
    }
    assert!(
        saw_agent_end,
        "expected AgentEnd frame from live daemon turn"
    );

    // Verify TestBackend frame matches LocalSessionPort rendering line-for-line
    // (normalize cwd to /tmp/repo so footer path matches render_local_test_frame_lines).
    let mut normalized_snap = bg_snap.clone();
    normalized_snap.cwd = PathBuf::from("/tmp/repo");
    let attached_lines =
        render_attached_test_frame_lines(&normalized_snap, &received_frames, 80, 24);
    let local_lines = render_local_test_frame_lines(
        "say hi from daemon",
        "Daemon live reply to: hello parity",
        "",
        "",
        "off",
        80,
        24,
    );
    assert_eq!(
        attached_lines, local_lines,
        "RpcClientSessionPort attached to live DaemonRuntime must match LocalSessionPort TestBackend frame"
    );

    // 6. Verify ApprovalRequested / PermissionResponse error path (unknown approval id returns typed error cleanly)
    //    and --takeover ReleaseSessionLease works on BOTH interactive and background sessions!
    let missing_approval = port
        .resolve_approval(
            bg_id,
            "nonexistent-approval",
            ApprovalDecisionInput::AllowOnce,
        )
        .await;
    assert!(
        missing_approval.is_err(),
        "resolving unknown approval id must return an error"
    );

    let interactive_release = port
        .release_lease(&interactive_id)
        .await
        .expect("release interactive session lease");
    assert_eq!(interactive_release.session_id, interactive_id);
    assert!(
        interactive_mgr
            .get_live_session(&interactive_id)
            .await
            .is_none(),
        "interactive session must be unloaded after lease release"
    );

    let bg_release = port
        .release_lease(bg_id)
        .await
        .expect("release background session lease");
    assert_eq!(bg_release.session_id, bg_id);
    assert_eq!(bg_release.branch.as_deref(), Some("feat/daemon-wt"));
    assert_eq!(
        bg_release.storage_key.as_deref(),
        Some(bg_jsonl.to_string_lossy().as_ref())
    );
    assert_eq!(
        host.released_leases.lock().unwrap().as_slice(),
        &[bg_id.to_owned()]
    );

    // Silence unused json import if needed while validating snapshot roundtrip.
    let _ = json!({"ok": true});

    spawned.stop_and_join().await.unwrap();
}
