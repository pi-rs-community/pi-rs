//! RED -> GREEN integration test for unified `pi-tui-runtime` attaching to daemon sessions
//! over multiplexed JSON-RPC 2.0 (`SessionPort` / `RpcClientSessionPort`).

#[cfg(unix)]
#[tokio::test]
async fn tui_runtime_attaches_to_daemon_session_over_rpc_v2_and_renders_live_turn() {
    use pi_rpc::jsonrpc::{
        CONTROL_PLANE_PROTOCOL_VERSION, IncomingJsonRpc, InitializeResult, JsonRpcError,
        JsonRpcErrorCode, JsonRpcId, PeerInfo, RuntimeMode, encode_cancel_request_ndjson,
        encode_error_ndjson, encode_jsonrpc_event_ndjson, encode_request_ndjson,
        encode_success_ndjson, parse_incoming_jsonrpc,
    };
    use pi_rpc::schema::{RpcEventFrame, RpcSessionDescriptor, RpcStreamEvent};
    use pi_tui_runtime::{
        ApprovalDecisionInput, LocalSessionPort, RpcClientSessionPort, SessionPort,
        render_attached_test_frame_lines, render_local_test_frame_lines,
    };
    use serde_json::{Value, json};
    use std::sync::Arc;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixListener;
    use tokio::sync::oneshot;

    let dir = tempfile::tempdir().unwrap();
    let sock_path = dir.path().join("daemon.sock");
    let listener = UnixListener::bind(&sock_path).unwrap();
    let (perm_resp_tx, perm_resp_rx) = oneshot::channel::<Value>();

    // Minimal in-process JSON-RPC 2.0 daemon server requiring `initialize` handshake.
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let (read_half, mut write_half) = stream.into_split();
        let mut reader = BufReader::new(read_half);
        let mut line = String::new();
        let mut initialized = false;
        let mut perm_resp_tx = Some(perm_resp_tx);

        while reader.read_line(&mut line).await.unwrap() > 0 {
            let parsed = parse_incoming_jsonrpc(line.as_bytes());
            line.clear();
            match parsed {
                IncomingJsonRpc::Request(req) => {
                    if req.method == "initialize" {
                        initialized = true;
                        let init_res = InitializeResult {
                            protocol_version: CONTROL_PLANE_PROTOCOL_VERSION,
                            server_info: PeerInfo {
                                name: "pi-daemon-test".to_owned(),
                                version: "2.0.0".to_owned(),
                            },
                            runtime_mode: RuntimeMode::Daemon,
                            default_session_id: None,
                            capabilities: json!({ "multiplexedSessions": true }),
                        };
                        write_half
                            .write_all(
                                &encode_success_ndjson(
                                    &req.id,
                                    &serde_json::to_value(init_res).unwrap(),
                                )
                                .unwrap(),
                            )
                            .await
                            .unwrap();
                        continue;
                    }
                    if !initialized {
                        let err = JsonRpcError::new(
                            JsonRpcErrorCode::NotInitialized,
                            "must call initialize first",
                        );
                        write_half
                            .write_all(&encode_error_ndjson(Some(&req.id), &err).unwrap())
                            .await
                            .unwrap();
                        continue;
                    }

                    match req.method.as_str() {
                        "session/list" => {
                            let sessions = vec![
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
                            ];
                            write_half
                                .write_all(
                                    &encode_success_ndjson(
                                        &req.id,
                                        &json!({ "sessions": sessions }),
                                    )
                                    .unwrap(),
                                )
                                .await
                                .unwrap();
                        }
                        "session/subscribe" => {
                            let sid: Arc<str> = Arc::from(
                                req.params
                                    .get("sessionId")
                                    .and_then(Value::as_str)
                                    .unwrap_or("bg-session-1"),
                            );
                            let res = json!({
                                "mode": "snapshot",
                                "sessionId": sid.as_ref(),
                                "epoch": 1,
                                "seq": 1,
                                "snapshot": {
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
                                }
                            });
                            write_half
                                .write_all(&encode_success_ndjson(&req.id, &res).unwrap())
                                .await
                                .unwrap();

                            // Stream a live turn directly as JSON-RPC 2.0 Notifications!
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
                                    .write_all(&encode_jsonrpc_event_ndjson(&frame).unwrap())
                                    .await
                                    .unwrap();
                            }

                            // Also emit two Server -> Client `permission/request` frames:
                            // - `perm-srv-1` answered by client JSON-RPC Response
                            // - `perm-srv-2` cancelled by server `$/cancelRequest`
                            for (perm_id, seq) in [("perm-srv-1", 6_u64), ("perm-srv-2", 7_u64)] {
                                let srv_req = encode_request_ndjson(
                                    &JsonRpcId::from(perm_id),
                                    "permission/request",
                                    &json!({
                                        "sessionId": sid.as_ref(),
                                        "epoch": 1,
                                        "seq": seq,
                                        "toolName": "bash",
                                        "summary": "cargo test",
                                        "payload": { "toolName": "bash" }
                                    }),
                                )
                                .unwrap();
                                write_half.write_all(&srv_req).await.unwrap();
                            }
                            let cancel_bytes = encode_cancel_request_ndjson(
                                &JsonRpcId::from("perm-srv-2"),
                                "resolved_elsewhere",
                                Some("other-device"),
                            )
                            .unwrap();
                            write_half.write_all(&cancel_bytes).await.unwrap();
                        }
                        _ => {}
                    }
                }
                IncomingJsonRpc::Notification(_) => {}
                IncomingJsonRpc::Response { id, result } => {
                    if id == JsonRpcId::from("perm-srv-1")
                        && let Ok(val) = result
                        && let Some(tx) = perm_resp_tx.take()
                    {
                        let _ = tx.send(val);
                    }
                }
                IncomingJsonRpc::Invalid { id, error } => {
                    let _ = write_half
                        .write_all(&encode_error_ndjson(id.as_ref(), &error).unwrap())
                        .await;
                }
                IncomingJsonRpc::UnmatchedErrorResponse(_) => {}
            }
        }
    });

    let port = RpcClientSessionPort::connect_unix(&sock_path)
        .await
        .expect("connect over daemon.sock with JSON-RPC initialize");
    let sessions = tokio::time::timeout(std::time::Duration::from_secs(3), port.list_sessions())
        .await
        .expect("list_sessions timed out (expected JSON-RPC 2.0 framing)")
        .expect("list sessions");
    assert_eq!(sessions.len(), 2);
    assert!(sessions.iter().any(|s| s.session_id == "bg-session-1"));
    assert!(
        sessions
            .iter()
            .any(|s| s.session_id == "interactive-session-2")
    );

    let (snapshot, mut rx) = port.subscribe("bg-session-1").await.expect("subscribe");
    let mut render_events = Vec::new();
    let mut saw_perm1_req = false;
    let mut saw_perm2_cancelled = false;
    while let Some(ev) = rx.recv().await {
        match &ev.event {
            RpcStreamEvent::ApprovalRequested { approval } => {
                if approval.get("id").and_then(Value::as_str) == Some("perm-srv-1") {
                    saw_perm1_req = true;
                }
            }
            RpcStreamEvent::ApprovalResolved { approval } => {
                if approval.get("id").and_then(Value::as_str) == Some("perm-srv-2") {
                    saw_perm2_cancelled = true;
                    break;
                }
            }
            _ => render_events.push(ev),
        }
    }
    assert!(
        saw_perm1_req,
        "Server Request permission/request must surface ApprovalRequested"
    );
    assert!(
        saw_perm2_cancelled,
        "$/cancelRequest must surface ApprovalResolved for cancelled Server Request"
    );

    port.resolve_approval(
        "bg-session-1",
        "perm-srv-1",
        ApprovalDecisionInput::AllowOnce,
    )
    .await
    .expect("resolve live Server Request permission/request with JSON-RPC Response");
    let client_resp = tokio::time::timeout(std::time::Duration::from_secs(2), perm_resp_rx)
        .await
        .expect("server must receive standard JSON-RPC Response for perm-srv-1")
        .unwrap();
    assert_eq!(
        client_resp.get("decision").and_then(Value::as_str),
        Some("allow_once")
    );

    let remote_lines = render_attached_test_frame_lines(&snapshot, &render_events, 80, 24);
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
    use pi_rpc::jsonrpc::{
        CONTROL_PLANE_PROTOCOL_VERSION, IncomingJsonRpc, InitializeResult, JsonRpcError,
        JsonRpcErrorCode, PeerInfo, RuntimeMode, encode_error_ndjson, encode_jsonrpc_event_ndjson,
        encode_success_ndjson, parse_incoming_jsonrpc,
    };
    use pi_rpc::schema::{RpcEventFrame, RpcStreamEvent};
    use pi_tui_runtime::ports::{RpcClientSessionPort, SessionPort};
    use serde_json::{Value, json};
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
            let req = match parse_incoming_jsonrpc(line.as_bytes()) {
                IncomingJsonRpc::Request(req) => req,
                IncomingJsonRpc::Invalid { id, error } => {
                    let _ = write_half
                        .write_all(&encode_error_ndjson(id.as_ref(), &error).unwrap())
                        .await;
                    continue;
                }
                _ => continue,
            };
            match req.method.as_str() {
                "initialize" => {
                    let init_res = InitializeResult {
                        protocol_version: CONTROL_PLANE_PROTOCOL_VERSION,
                        server_info: PeerInfo {
                            name: "pi-daemon-test".to_owned(),
                            version: "2.0.0".to_owned(),
                        },
                        runtime_mode: RuntimeMode::Daemon,
                        default_session_id: None,
                        capabilities: json!({}),
                    };
                    write_half
                        .write_all(
                            &encode_success_ndjson(
                                &req.id,
                                &serde_json::to_value(init_res).unwrap(),
                            )
                            .unwrap(),
                        )
                        .await
                        .unwrap();
                }
                "session/subscribe" => {
                    let target = req
                        .params
                        .get("sessionId")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let from_seq = req.params.get("fromSeqExclusive").and_then(Value::as_u64);
                    if target == "bad-session" {
                        let err = JsonRpcError::new(JsonRpcErrorCode::SessionNotFound, "not found");
                        write_half
                            .write_all(&encode_error_ndjson(Some(&req.id), &err).unwrap())
                            .await
                            .unwrap();
                        continue;
                    }
                    let res = json!({
                        "mode": "snapshot",
                        "sessionId": target,
                        "epoch": 2,
                        "seq": from_seq.unwrap_or(5),
                        "snapshot": {
                            "sessionId": target,
                            "cwd": "/tmp/repo",
                            "provider": "anthropic",
                            "model": "claude-sonnet-4",
                            "thinking": "medium",
                            "messages": [],
                        }
                    });
                    write_half
                        .write_all(&encode_success_ndjson(&req.id, &res).unwrap())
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
                            .write_all(&encode_jsonrpc_event_ndjson(&frame).unwrap())
                            .await
                            .unwrap();
                    }
                }
                "session/unsubscribe" => {
                    saw_unsub_srv.store(true, Ordering::Release);
                    write_half
                        .write_all(&encode_success_ndjson(&req.id, &json!({})).unwrap())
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
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            port.subscribe("bad-session")
        )
        .await
        .expect("subscribe bad-session timed out")
        .is_err()
    );

    // Subscribe to `good-session` with explicit from_seq cursor: must NOT receive `other-session` events!
    let (snap, mut rx) = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        port.subscribe_from("good-session", Some(5)),
    )
    .await
    .expect("subscribe_from timed out (expected JSON-RPC 2.0 framing)")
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
        "unsubscribe must send session/unsubscribe JSON-RPC request to server"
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
