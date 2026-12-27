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
