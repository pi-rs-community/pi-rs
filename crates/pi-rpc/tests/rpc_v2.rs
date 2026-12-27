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
    let actual_schema = std::fs::read_to_string(&schema_path)
        .unwrap_or_else(|e| panic!("missing {}: {e}", schema_path.display()));
    assert_eq!(
        actual_schema, expected_schema,
        "specs/rpc-v2.schema.json is out of date with pi_rpc::schema"
    );

    let expected_ts = generate_rpc_v2_typescript();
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
