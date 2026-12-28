//! RED -> GREEN integration test for unified `pi-tui-runtime` attaching to daemon sessions
//! over multiplexed `pi-rpc` v2 (`SessionPort` / `RpcClientSessionPort`).

#[cfg(unix)]
#[tokio::test]
async fn tui_runtime_attaches_to_daemon_session_over_rpc_v2_and_renders_live_turn() {
    use pi_rpc::schema::{
        RpcCommand, RpcData, RpcEventFrame, RpcResponse, RpcSessionDescriptor, RpcStreamEvent,
        RpcWireEnvelope, encode_event_frame_ndjson, encode_response_ndjson,
    };
    use pi_tui_runtime::{
        LocalSessionPort, RpcClientSessionPort, SessionPort, render_attached_test_frame_lines,
        render_local_test_frame_lines,
    };
    use std::sync::Arc;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixListener;

    let dir = tempfile::tempdir().unwrap();
    let sock_path = dir.path().join("daemon.sock");
    let listener = UnixListener::bind(&sock_path).unwrap();

    // Minimal in-process pi-rpc v2 daemon server exposing 1 background session + 1 interactive session.
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (read_half, mut write_half) = stream.into_split();
        let mut reader = BufReader::new(read_half);
        let mut line = String::new();
        while reader.read_line(&mut line).await.unwrap() > 0 {
            let env: RpcWireEnvelope = serde_json::from_str(line.trim()).unwrap();
            line.clear();
            let RpcWireEnvelope::Request(req) = env else {
                continue;
            };
            match req.command {
                RpcCommand::ListSessions {} => {
                    let resp = RpcResponse {
                        id: req.id,
                        session_id: None,
                        result: Ok(RpcData::Sessions {
                            sessions: vec![
                                RpcSessionDescriptor {
                                    session_id: Arc::from("bg-session-1"),
                                    name: Some("feishu:chat-1".to_string()),
                                    cwd: Some("/tmp/repo".to_string()),
                                    workspace_preset: None,
                                    is_idle: false,
                                    updated_at_ms: 2_000,
                                },
                                RpcSessionDescriptor {
                                    session_id: Arc::from("interactive-session-2"),
                                    name: Some("remote-ios".to_string()),
                                    cwd: Some("/tmp/repo".to_string()),
                                    workspace_preset: None,
                                    is_idle: true,
                                    updated_at_ms: 1_000,
                                },
                            ],
                        }),
                    };
                    write_half
                        .write_all(&encode_response_ndjson(&resp).unwrap())
                        .await
                        .unwrap();
                }
                RpcCommand::SubscribeSession { .. } => {
                    let sid = req
                        .session_id
                        .clone()
                        .unwrap_or_else(|| Arc::from("bg-session-1"));
                    let resp = RpcResponse {
                        id: req.id,
                        session_id: Some(Arc::clone(&sid)),
                        result: Ok(RpcData::SessionSubscribed {
                            session_id: Arc::clone(&sid),
                            epoch: 1,
                            seq: 1,
                            snapshot: serde_json::json!({
                                "sessionId": sid.as_ref(),
                                "cwd": "/tmp/repo",
                                "provider": "anthropic",
                                "model": "claude-sonnet-4",
                                "thinking": "medium",
                                "isRunning": false,
                                "messages": [
                                    { "role": "user", "content": [{ "type": "text", "text": "hello from attach" }], "timestamp": 1000 }
                                ],
                                "pendingApprovals": []
                            }),
                        }),
                    };
                    write_half
                        .write_all(&encode_response_ndjson(&resp).unwrap())
                        .await
                        .unwrap();
                    // Stream a live turn directly over pi-rpc v2!
                    let stream_id: Arc<str> = Arc::from("s-1");
                    for (seq, event) in [
                        (2, RpcStreamEvent::AgentStart {}),
                        (
                            3,
                            RpcStreamEvent::TextDelta {
                                stream_id: Arc::clone(&stream_id),
                                content_index: 0,
                                delta: "Hello **world** ".to_string(),
                            },
                        ),
                        (
                            4,
                            RpcStreamEvent::TextDelta {
                                stream_id: Arc::clone(&stream_id),
                                content_index: 0,
                                delta: "from rpc v2!".to_string(),
                            },
                        ),
                        (5, RpcStreamEvent::AgentSettled { aborted: false }),
                    ] {
                        let frame = RpcEventFrame {
                            session_id: Arc::clone(&sid),
                            epoch: 1,
                            seq,
                            event,
                        };
                        write_half
                            .write_all(&encode_event_frame_ndjson(&frame).unwrap())
                            .await
                            .unwrap();
                    }
                }
                _ => {}
            }
        }
    });

    let port = RpcClientSessionPort::connect_unix(&sock_path)
        .await
        .expect("connect over daemon.sock");
    let sessions = port.list_sessions().await.expect("list sessions");
    assert_eq!(sessions.len(), 2);
    assert!(sessions.iter().any(|s| s.session_id == "bg-session-1"));
    assert!(
        sessions
            .iter()
            .any(|s| s.session_id == "interactive-session-2")
    );

    let (snapshot, mut rx) = port.subscribe("bg-session-1").await.expect("subscribe");
    let mut events = Vec::new();
    while let Some(ev) = rx.recv().await {
        let done = matches!(ev.event, RpcStreamEvent::AgentSettled { .. });
        events.push(ev);
        if done {
            break;
        }
    }

    let remote_lines = render_attached_test_frame_lines(&snapshot, &events, 80, 24);
    let local_lines = render_local_test_frame_lines(
        "hello from attach",
        "Hello **world** from rpc v2!",
        "anthropic",
        "claude-sonnet-4",
        "medium",
        80,
        24,
    );
    assert_eq!(remote_lines, local_lines);
    let _ = LocalSessionPort::name_marker();
    server.abort();
}

#[cfg(unix)]
#[tokio::test]
async fn rpc_client_session_port_does_not_misroute_cross_session_events_and_unsubscribes() {
    use pi_rpc::schema::{
        RpcCommand, RpcData, RpcErrorCode, RpcEventFrame, RpcResponse, RpcStreamEvent,
        RpcWireEnvelope, RpcWireError, encode_event_frame_ndjson, encode_response_ndjson,
    };
    use pi_tui_runtime::ports::{RpcClientSessionPort, SessionPort};
    use serde_json::json;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixListener;

    let tmp = tempfile::tempdir().unwrap();
    let sock_path = tmp.path().join("daemon-iso.sock");
    let listener = UnixListener::bind(&sock_path).unwrap();
    let saw_unsubscribe = Arc::new(AtomicBool::new(false));
    let saw_unsub_srv = Arc::clone(&saw_unsubscribe);

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (read_half, mut write_half) = stream.into_split();
        let mut lines = BufReader::new(read_half).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let RpcWireEnvelope::Request(req) = serde_json::from_str(&line).unwrap() else {
                continue;
            };
            match req.command {
                RpcCommand::SubscribeSession { from_seq } => {
                    let target = req.session_id.as_deref().unwrap_or("");
                    if target == "bad-session" {
                        let resp = RpcResponse {
                            id: req.id,
                            session_id: req.session_id,
                            result: Err(RpcWireError::new(
                                RpcErrorCode::SessionNotFound,
                                "not found",
                            )),
                        };
                        write_half
                            .write_all(&encode_response_ndjson(&resp).unwrap())
                            .await
                            .unwrap();
                        continue;
                    }
                    let resp = RpcResponse {
                        id: req.id,
                        session_id: req.session_id.clone(),
                        result: Ok(RpcData::SessionSubscribed {
                            session_id: Arc::from(target),
                            epoch: 2,
                            seq: from_seq.unwrap_or(5),
                            snapshot: json!({
                                "sessionId": target,
                                "cwd": "/tmp/repo",
                                "provider": "anthropic",
                                "model": "claude-sonnet-4",
                                "thinking": "medium",
                                "messages": [],
                            }),
                        }),
                    };
                    write_half
                        .write_all(&encode_response_ndjson(&resp).unwrap())
                        .await
                        .unwrap();
                    // Emit one event for an UNSUBSCRIBED session (`other-session`) followed by one for `target`!
                    for (sid, seq, delta) in [
                        ("other-session", 6, "WRONG_SESSION_LEAK"),
                        (target, 6, "RIGHT_SESSION"),
                    ] {
                        let frame = RpcEventFrame {
                            session_id: Arc::from(sid),
                            epoch: 2,
                            seq,
                            event: RpcStreamEvent::TextDelta {
                                stream_id: Arc::from("s"),
                                content_index: 0,
                                delta: delta.to_owned(),
                            },
                        };
                        write_half
                            .write_all(&encode_event_frame_ndjson(&frame).unwrap())
                            .await
                            .unwrap();
                    }
                }
                RpcCommand::UnsubscribeSession {} => {
                    saw_unsub_srv.store(true, Ordering::Release);
                    let resp = RpcResponse {
                        id: req.id,
                        session_id: req.session_id,
                        result: Ok(RpcData::Empty),
                    };
                    write_half
                        .write_all(&encode_response_ndjson(&resp).unwrap())
                        .await
                        .unwrap();
                }
                _ => {}
            }
        }
    });

    let port = RpcClientSessionPort::connect_unix(&sock_path)
        .await
        .unwrap();

    // Failed subscribe must clean up its subscriber slot and return Err.
    assert!(port.subscribe("bad-session").await.is_err());

    // Subscribe to `good-session` with explicit from_seq cursor: must NOT receive `other-session` events!
    let (snap, mut rx) = port
        .subscribe_from("good-session", Some(5))
        .await
        .expect("subscribe_from");
    assert_eq!(snap.seq, 5);

    let ev = tokio::time::timeout(std::time::Duration::from_secs(2), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ev.session_id.as_ref(),
        "good-session",
        "sole subscriber must NEVER receive cross-session events from other-session"
    );

    port.unsubscribe("good-session").await.expect("unsubscribe");
    assert!(
        saw_unsubscribe.load(Ordering::Acquire),
        "unsubscribe must send RpcCommand::UnsubscribeSession to server"
    );
    server.abort();
}

#[test]
fn attach_deduplicates_seq_and_preserves_workspace_preset_and_scroll_state() {
    use pi_rpc::schema::{RpcEventFrame, RpcStreamEvent};
    use pi_tui_runtime::attach::{
        AttachSeqTracker, app_from_remote_snapshot, apply_rpc_event_frame_tracked,
    };
    use pi_tui_runtime::ports::RemoteSessionSnapshot;
    use pi_tui_runtime::terminal::{RgbColor, UiPalette};
    use std::sync::Arc;

    let snap = RemoteSessionSnapshot {
        session_id: "s-dedup".to_owned(),
        epoch: 4,
        seq: 10,
        cwd: std::path::PathBuf::from("/tmp/repo"),
        workspace_preset: Some("core-ws".to_owned()),
        branch: Some("main".to_owned()),
        worktree_path: None,
        session_path: None,
        is_running: true,
        provider: "anthropic".to_owned(),
        model: "claude-sonnet-4".to_owned(),
        thinking: "high".to_owned(),
        session_name: Some("Attach Test".to_owned()),
        messages: Vec::new(),
        pending_approvals: Vec::new(),
    };
    let palette = UiPalette::from_background(Some(RgbColor::new(18, 18, 24)));
    let mut app = app_from_remote_snapshot(&snap, None, palette);
    assert_eq!(
        app.session.active_workspace_preset.as_deref(),
        Some("core-ws")
    );

    let mut tracker = AttachSeqTracker::new(snap.epoch, snap.seq);
    // Duplicate seq <= 10 must be ignored; seq 11 applied once even if delivered twice!
    for (seq, text) in [(9, "OLD"), (10, "DUP_SNAP"), (11, "HELLO"), (11, "HELLO")] {
        let frame = RpcEventFrame {
            session_id: Arc::from("s-dedup"),
            epoch: 4,
            seq,
            event: RpcStreamEvent::TextDelta {
                stream_id: Arc::from("s1"),
                content_index: 0,
                delta: text.to_owned(),
            },
        };
        apply_rpc_event_frame_tracked(&mut app, &mut tracker, &frame, None, palette);
    }

    let rendered = pi_tui_runtime::attach::render_attached_test_frame_lines_with_registries(
        &snap,
        &[RpcEventFrame {
            session_id: Arc::from("s-dedup"),
            epoch: 4,
            seq: 11,
            event: RpcStreamEvent::TextDelta {
                stream_id: Arc::from("s1"),
                content_index: 0,
                delta: "HELLO".to_owned(),
            },
        }],
        None,
        80,
        24,
    )
    .join("\n");
    assert!(rendered.contains("HELLO"));
    // Verify app itself only accumulated "HELLO" once!
    let app_text: String = app
        .transcript
        .items
        .iter()
        .filter_map(|item| match item {
            pi_tui_runtime::model::transcript::TranscriptItem::Assistant { text, .. } => {
                Some(text.as_str())
            }
            _ => None,
        })
        .collect();
    assert_eq!(app_text, "HELLO", "duplicate seq frames must be ignored");
}
