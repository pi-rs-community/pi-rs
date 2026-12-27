use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use pi_rpc::codegen::{generate_rpc_v2_json_schema, generate_rpc_v2_typescript};
use pi_rpc::queue::{BoundedCoalescingQueue, QueuedRpcItem};
use pi_rpc::schema::{
    RPC_PROTOCOL_VERSION, RpcCommand, RpcData, RpcErrorCode, RpcEventFrame, RpcRequest,
    RpcResponse, RpcStreamEvent, RpcWireEnvelope, RpcWireError, encode_event_frame_ndjson,
};

#[tokio::test]
async fn stalled_reader_coalesces_adjacent_text_deltas_within_byte_budget_without_dropping_turn_end()
 {
    let budget = 64 * 1024;
    let queue = Arc::new(BoundedCoalescingQueue::new(budget));

    // Pause reader: enqueue 5,000 adjacent TextDelta("ab") frames + 1 TurnEnd boundary frame.
    let sid: Arc<str> = Arc::from("sess-stream-1");
    let stream_id: Arc<str> = Arc::from("msg-1");
    for seq in 1..=5_000_u64 {
        queue
            .enqueue_event(RpcEventFrame {
                session_id: Arc::clone(&sid),
                epoch: 1,
                seq,
                event: RpcStreamEvent::TextDelta {
                    stream_id: Arc::clone(&stream_id),
                    content_index: 0,
                    delta: "ab".to_owned(),
                },
            })
            .await
            .unwrap();
    }
    queue
        .enqueue_event(RpcEventFrame {
            session_id: Arc::clone(&sid),
            epoch: 1,
            seq: 5_001,
            event: RpcStreamEvent::TurnEnd {
                stop_reason: Some("stop".to_owned()),
                tool_result_count: 0,
                message: None,
            },
        })
        .await
        .unwrap();
    queue.close();

    assert!(
        queue.peak_queued_bytes() <= budget,
        "peak_queued_bytes {} exceeded budget {budget}",
        queue.peak_queued_bytes()
    );
    assert!(
        queue.coalesced_count() > 4_000,
        "expected heavy coalescing of 5,000 small deltas, got {}",
        queue.coalesced_count()
    );

    // Resume reader: drain everything and assert lossless text concatenation + TurnEnd at tail.
    let mut concatenated = String::new();
    let mut saw_turn_end = false;
    let mut last_seq = 0_u64;
    while let Some(batch) = queue.recv_batch(64).await {
        for item in batch {
            if let QueuedRpcItem::EventFrame(frame) = item {
                assert!(
                    frame.seq > last_seq,
                    "expected monotonic seq, got {} after {}",
                    frame.seq,
                    last_seq
                );
                last_seq = frame.seq;
                match frame.event {
                    RpcStreamEvent::TextDelta { delta, .. } => {
                        assert!(!saw_turn_end, "TextDelta must precede TurnEnd");
                        concatenated.push_str(&delta);
                    }
                    RpcStreamEvent::TurnEnd { stop_reason, .. } => {
                        assert_eq!(stop_reason.as_deref(), Some("stop"));
                        saw_turn_end = true;
                    }
                    other => panic!("unexpected event frame: {other:?}"),
                }
            }
        }
    }

    assert!(saw_turn_end, "TurnEnd boundary frame must never be dropped");
    assert_eq!(concatenated, "ab".repeat(5_000));
    assert_eq!(last_seq, 5_001);
}

#[test]
fn rpc_v2_schema_roundtrip_and_direct_typed_delta_serialization() {
    assert_eq!(RPC_PROTOCOL_VERSION, 2);

    let req = RpcRequest {
        id: Arc::from("req-1"),
        session_id: Some(Arc::from("sess-42")),
        command: RpcCommand::SubscribeSession { from_seq: Some(10) },
    };
    let req_bytes = serde_json::to_vec(&RpcWireEnvelope::Request(req.clone())).unwrap();
    let decoded_req: RpcWireEnvelope = serde_json::from_slice(&req_bytes).unwrap();
    assert_eq!(decoded_req, RpcWireEnvelope::Request(req));

    let resp = RpcResponse {
        id: Arc::from("req-1"),
        session_id: Some(Arc::from("sess-42")),
        result: Err(RpcWireError {
            code: RpcErrorCode::SessionLeased,
            message: "session leased by daemon".to_owned(),
            details: None,
        }),
    };
    let resp_bytes = serde_json::to_vec(&RpcWireEnvelope::Response(resp.clone())).unwrap();
    let decoded_resp: RpcWireEnvelope = serde_json::from_slice(&resp_bytes).unwrap();
    assert_eq!(decoded_resp, RpcWireEnvelope::Response(resp));

    let ok_resp = RpcResponse {
        id: Arc::from("req-2"),
        session_id: Some(Arc::from("sess-42")),
        result: Ok(RpcData::Empty),
    };
    let ok_bytes = serde_json::to_vec(&ok_resp).unwrap();
    let decoded_ok: RpcResponse = serde_json::from_slice(&ok_bytes).unwrap();
    assert_eq!(decoded_ok, ok_resp);

    // Direct typed delta NDJSON serialization without intermediate serde_json::Value.
    let frame = RpcEventFrame {
        session_id: Arc::from("sess-42"),
        epoch: 3,
        seq: 99,
        event: RpcStreamEvent::TextDelta {
            stream_id: Arc::from("s-1"),
            content_index: 0,
            delta: "hello".to_owned(),
        },
    };
    let ndjson = encode_event_frame_ndjson(&frame).unwrap();
    assert!(ndjson.ends_with(b"\n"));
    let parsed: RpcWireEnvelope = serde_json::from_slice(&ndjson[..ndjson.len() - 1]).unwrap();
    assert_eq!(parsed, RpcWireEnvelope::Event(frame));
}

#[test]
fn rpc_v2_checked_in_schema_and_typescript_types_are_up_to_date() {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir.parent().unwrap().parent().unwrap();

    let schema_path = repo_root.join("specs/rpc-v2.schema.json");
    let ts_path = repo_root.join("packages/rpc-types/index.d.ts");

    let expected_schema = generate_rpc_v2_json_schema();
    let expected_ts = generate_rpc_v2_typescript();
    if std::env::var_os("PI_RPC_UPDATE_SCHEMA").is_some() {
        std::fs::write(&schema_path, &expected_schema).unwrap();
        std::fs::write(&ts_path, &expected_ts).unwrap();
    }

    let actual_schema = std::fs::read_to_string(&schema_path)
        .unwrap_or_else(|e| panic!("missing {}: {e}", schema_path.display()));
    assert_eq!(
        actual_schema, expected_schema,
        "specs/rpc-v2.schema.json is out of date with pi_rpc::schema"
    );

    let actual_ts = std::fs::read_to_string(&ts_path)
        .unwrap_or_else(|e| panic!("missing {}: {e}", ts_path.display()));
    assert_eq!(
        actual_ts, expected_ts,
        "packages/rpc-types/index.d.ts is out of date with pi_rpc::schema"
    );
}

#[tokio::test]
async fn rpc_v2_queue_backpressures_non_delta_frames_when_byte_budget_is_full() {
    let queue = Arc::new(BoundedCoalescingQueue::new(1_024));
    let sid: Arc<str> = Arc::from("sess-bp");

    // Fill queue close to the 1 KiB budget using non-coalescable Notice frames (4 * ~237 B = 948 B).
    for seq in 1..=4_u64 {
        queue
            .enqueue_event(RpcEventFrame {
                session_id: Arc::clone(&sid),
                epoch: 0,
                seq,
                event: RpcStreamEvent::Notice {
                    level: "info".to_owned(),
                    message: "x".repeat(90),
                },
            })
            .await
            .unwrap();
    }

    // Next enqueue MUST backpressure (not silently drop or OOM) until reader drains.
    let q2 = Arc::clone(&queue);
    let sid2 = Arc::clone(&sid);
    let blocked = tokio::spawn(async move {
        q2.enqueue_event(RpcEventFrame {
            session_id: sid2,
            epoch: 0,
            seq: 5,
            event: RpcStreamEvent::Notice {
                level: "info".to_owned(),
                message: "y".repeat(256),
            },
        })
        .await
    });

    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(
        !blocked.is_finished(),
        "non-delta frame over byte budget must exert backpressure while queue is full"
    );

    // Drain batch -> producer unblocks and delivers seq 11 cleanly.
    let drained = queue.recv_batch(16).await.unwrap();
    assert!(!drained.is_empty());
    tokio::time::timeout(Duration::from_millis(500), blocked)
        .await
        .expect("producer must unblock once reader drains")
        .unwrap()
        .unwrap();
}

#[test]
fn v1_compat_translates_extension_ui_response_permission_response_and_events() {
    use pi_rpc::schema::RpcPermissionDecision;
    use pi_rpc::v1_compat::{v1_frame_to_v2_request, v2_event_to_v1_json};

    let ui_req = v1_frame_to_v2_request(
        br#"{"type":"extension_ui_response","id":"dlg-7","confirmed":true}"#,
        None,
    )
    .expect("extension_ui_response must translate cleanly to RpcCommand::UiResponse");
    match ui_req.command {
        RpcCommand::UiResponse { request_id, value } => {
            assert_eq!(request_id.as_ref(), "dlg-7");
            assert_eq!(value["confirmed"], serde_json::json!(true));
        }
        other => panic!("expected UiResponse, got {other:?}"),
    }

    let perm_req = v1_frame_to_v2_request(
        br#"{"type":"permission_response","id":"perm-9","decision":"allow_always","rule":"Bash(git:*)"}"#,
        None,
    )
    .expect("permission_response must translate cleanly to RpcCommand::PermissionResponse");
    match perm_req.command {
        RpcCommand::PermissionResponse {
            request_id,
            decision,
        } => {
            assert_eq!(request_id.as_ref(), "perm-9");
            assert_eq!(
                decision,
                RpcPermissionDecision::AllowAlways {
                    rule: Some("Bash(git:*)".to_owned()),
                }
            );
        }
        other => panic!("expected PermissionResponse, got {other:?}"),
    }

    let settled = v2_event_to_v1_json(&RpcEventFrame {
        session_id: Arc::from("s1"),
        epoch: 1,
        seq: 5,
        event: RpcStreamEvent::AgentSettled { aborted: true },
    });
    assert_eq!(settled["type"], "agent_settled");
    assert_eq!(settled["aborted"], true);

    let tool_end = v2_event_to_v1_json(&RpcEventFrame {
        session_id: Arc::from("s1"),
        epoch: 1,
        seq: 6,
        event: RpcStreamEvent::ToolExecutionEnd {
            tool_call_id: "tc-1".to_owned(),
            tool_name: "bash".to_owned(),
            result: serde_json::json!({"content":[]}),
            is_error: false,
            duration_ms: Some(12),
        },
    });
    assert_eq!(tool_end["type"], "tool_execution_end");
    assert_eq!(tool_end["toolCallId"], "tc-1");
    assert_eq!(tool_end["toolName"], "bash");
    assert_eq!(tool_end["isError"], false);
}

#[tokio::test]
async fn live_rpc_v2_connection_executes_typed_requests_and_coalesces_deltas_through_bounded_queue()
{
    use pi_agent::{AgentOptions, PiRuntime};
    use pi_core::{ModelSpec, StopReason, StreamEvent};
    use pi_session::{
        CreateSessionOptions, PreparedSessionGeneration, SessionGenerationRequest, SessionManager,
        SessionOptions,
    };
    use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn};
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let mut events = Vec::with_capacity(804);
    events.push(StreamEvent::Start {
        metadata: Box::new(pi_core::ResponseMetadata::new(
            "scripted".into(),
            "scripted-model".into(),
            "scripted",
            0,
        )),
    });
    events.push(StreamEvent::TextStart { content_index: 0 });
    for _ in 0..800 {
        events.push(StreamEvent::TextDelta {
            content_index: 0,
            delta: "ab".to_owned(),
        });
    }
    events.push(StreamEvent::TextEnd {
        content_index: 0,
        text_signature: None,
    });
    events.push(StreamEvent::Done {
        reason: StopReason::Stop,
        usage: Box::default(),
    });

    let (client_in, server_in) = tokio::io::duplex(64 * 1024);
    let (server_out, client_out) = tokio::io::duplex(512);
    let connection = pi_rpc::ui::RpcConnection::from_io_v2_with_budget(
        BufReader::new(server_in),
        server_out,
        16 * 1024,
    );
    let bridge = connection.ui_bridge();
    let scripted_plugin = ScriptedProviderPlugin::scripted([ScriptedTurn::Events(events)]);
    let provider = scripted_plugin.provider();
    let mgr = SessionManager::new(move |_req: SessionGenerationRequest| {
        let provider = Arc::clone(&provider);
        let bridge = bridge.clone();
        async move {
            let model = ModelSpec::new("scripted", "scripted-model", "scripted-model", "scripted");
            let runtime = PiRuntime::builder()
                .provider(ScriptedProviderPlugin::from_provider(provider))
                .agent_options(AgentOptions {
                    provider_id: "scripted".into(),
                    model_id: model.id.clone(),
                    ..AgentOptions::default()
                })
                .build()?;
            Ok(
                PreparedSessionGeneration::new(runtime, SessionOptions::default())
                    .bind_generation(move |generation| bridge.bind_generation(&generation)),
            )
        }
    });
    let session = mgr
        .create_session(CreateSessionOptions::ephemeral())
        .await
        .unwrap();

    let server_task = tokio::spawn(pi_rpc::rpc::run_connection_v2(
        session,
        |_, _| Err("unsupported".to_owned()),
        connection,
        std::future::pending(),
        None,
    ));

    let mut writer = client_in;
    let state_req = RpcWireEnvelope::Request(RpcRequest {
        id: Arc::from("r-state"),
        session_id: None,
        command: RpcCommand::GetState {},
    });
    writer
        .write_all(format!("{}\n", serde_json::to_string(&state_req).unwrap()).as_bytes())
        .await
        .unwrap();
    let prompt_req = RpcWireEnvelope::Request(RpcRequest {
        id: Arc::from("r-prompt"),
        session_id: None,
        command: RpcCommand::Prompt {
            message: "go".to_owned(),
            images: Vec::new(),
            streaming_behavior: None,
        },
    });
    writer
        .write_all(format!("{}\n", serde_json::to_string(&prompt_req).unwrap()).as_bytes())
        .await
        .unwrap();
    writer.flush().await.unwrap();

    // Intentionally pause reading from client_out briefly so server_out pipe fills
    // and BoundedCoalescingQueue coalesces consecutive TextDelta frames under backpressure!
    tokio::time::sleep(Duration::from_millis(80)).await;

    let mut lines = BufReader::new(client_out).lines();
    let mut saw_state_resp = false;
    let mut saw_prompt_resp = false;
    let mut saw_settled = false;
    let mut text = String::new();
    let mut delta_frames = 0usize;

    while !saw_settled {
        let line = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
            .await
            .expect("timed out reading v2 RPC output")
            .unwrap()
            .expect("EOF before agent_settled");
        let env: RpcWireEnvelope = serde_json::from_str(&line)
            .unwrap_or_else(|e| panic!("expected native RpcWireEnvelope v2, got `{line}`: {e}"));
        match env {
            RpcWireEnvelope::Response(resp) => {
                assert!(resp.result.is_ok(), "unexpected RPC error: {resp:?}");
                if resp.id.as_ref() == "r-state" {
                    saw_state_resp = true;
                } else if resp.id.as_ref() == "r-prompt" {
                    saw_prompt_resp = true;
                }
            }
            RpcWireEnvelope::Event(frame) => match frame.event {
                RpcStreamEvent::TextDelta { delta, .. } => {
                    delta_frames += 1;
                    text.push_str(&delta);
                }
                RpcStreamEvent::AgentSettled { .. } => {
                    saw_settled = true;
                }
                _ => {}
            },
            RpcWireEnvelope::Request(_) => {}
        }
    }

    assert!(saw_state_resp, "missing GetState v2 response");
    assert!(saw_prompt_resp, "missing Prompt v2 response");
    assert_eq!(text, "ab".repeat(800), "lossless text concatenation failed");
    assert!(
        delta_frames < 800,
        "expected BoundedCoalescingQueue to coalesce deltas under stalled reader, got {delta_frames} frames"
    );

    drop(writer);
    server_task.await.unwrap().unwrap();
}
