use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use pi_agent::permissions::{
    InteractiveApprovalDecision, InteractiveApprovalPrompt, InteractiveApprovalRequest,
    InteractiveApprovalRisk, OwnerPermissionMode,
};
use pi_agent::{AgentOptions, PiRuntime};
use pi_core::{AbortHandle, Message, ModelSpec, StopReason, StreamEvent, UserMessage};
use pi_plugin::{UiDialogRequest, UiDialogResponse, UiNotification};
use pi_rpc::codegen::{generate_jsonrpc_json_schema, generate_jsonrpc_typescript};
use pi_rpc::jsonrpc::{
    CONTROL_PLANE_PROTOCOL_VERSION, JSONRPC_VERSION, JsonRpcId,
    decode_jsonrpc_notification_to_event_frame, encode_jsonrpc_event_ndjson,
};
use pi_rpc::schema::{RpcEventFrame, RpcStreamEvent};
use pi_session::{
    CreateSessionOptions, InMemorySessionRepository, PluginUiBridge, PreparedSessionGeneration,
    RepositorySessionFactory, SessionGenerationRequest, SessionHeader, SessionManager,
    SessionMutation, SessionOptions, SessionRecord, SessionRepository,
};
use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

async fn spawn_test_jsonrpc_server(
    turns: Vec<ScriptedTurn>,
    repo: Option<InMemorySessionRepository>,
    permissions: Option<Arc<pi_agent::permissions::InteractivePermissionController>>,
    out_pipe_cap: usize,
    queue_budget: usize,
) -> (
    tokio::io::DuplexStream,
    tokio::io::Lines<BufReader<tokio::io::DuplexStream>>,
    Arc<pi_rpc::ui::RpcUiBridge>,
    pi_session::SessionManager,
    pi_session::Session,
    tokio::task::JoinHandle<Result<(), String>>,
) {
    let (client_in, server_in) = tokio::io::duplex(64 * 1024);
    let (server_out, client_out) = tokio::io::duplex(out_pipe_cap);
    let connection = pi_rpc::ui::RpcConnection::from_io_jsonrpc_with_budget(
        BufReader::new(server_in),
        server_out,
        queue_budget,
    );
    let bridge = connection.ui_bridge();
    let bridge_for_factory = bridge.clone();
    let scripted_plugin = ScriptedProviderPlugin::scripted(turns);
    let provider = scripted_plugin.provider();
    let base_factory = move |_req: SessionGenerationRequest| {
        let provider = Arc::clone(&provider);
        let bridge = bridge_for_factory.clone();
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
    };

    let (mgr, create_opts) = if let Some(repo) = repo {
        (
            SessionManager::new(RepositorySessionFactory::new(repo, base_factory)),
            CreateSessionOptions::repository(),
        )
    } else {
        (
            SessionManager::new(base_factory),
            CreateSessionOptions::ephemeral(),
        )
    };
    let session = mgr.create_session(create_opts).await.unwrap();
    let session_clone = session.clone();
    let server_task = tokio::spawn(pi_rpc::rpc::run_connection_jsonrpc(
        session_clone,
        |_, _| Err("unsupported".to_owned()),
        connection,
        std::future::pending(),
        permissions,
    ));

    (
        client_in,
        BufReader::new(client_out).lines(),
        bridge,
        mgr,
        session,
        server_task,
    )
}

async fn send_line(writer: &mut tokio::io::DuplexStream, line: &str) {
    writer
        .write_all(format!("{line}\n").as_bytes())
        .await
        .unwrap();
    writer.flush().await.unwrap();
}

async fn next_json(lines: &mut tokio::io::Lines<BufReader<tokio::io::DuplexStream>>) -> Value {
    let raw = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
        .await
        .expect("timed out waiting for JSON-RPC output line")
        .unwrap()
        .expect("unexpected EOF on JSON-RPC output");
    let val: Value = serde_json::from_str(&raw)
        .unwrap_or_else(|e| panic!("expected valid JSON-RPC 2.0 frame, got `{raw}`: {e}"));
    assert_eq!(
        val["jsonrpc"], JSONRPC_VERSION,
        "every outbound frame must carry jsonrpc 2.0: {val}"
    );
    val
}

#[tokio::test]
async fn handshake_rejects_pre_init_calls_and_duplicate_initialize() {
    let (mut writer, mut lines, _bridge, _mgr, session, server_task) =
        spawn_test_jsonrpc_server(Vec::new(), None, None, 16 * 1024, 64 * 1024).await;

    // 1. Pre-handshake call must fail with -32000 (not_initialized).
    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": "pre-1",
            "method": "session/getState",
            "params": {}
        })
        .to_string(),
    )
    .await;
    let pre_resp = next_json(&mut lines).await;
    assert_eq!(pre_resp["id"], "pre-1");
    assert_eq!(pre_resp["error"]["code"], -32000);
    assert_eq!(pre_resp["error"]["data"]["code"], "not_initialized");

    // 2. initialize succeeds and returns runtimeMode == "stdio" + defaultSessionId.
    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": CONTROL_PLANE_PROTOCOL_VERSION,
                "clientInfo": { "name": "test-client", "version": "0.1.0" }
            }
        })
        .to_string(),
    )
    .await;
    let init_resp = next_json(&mut lines).await;
    assert_eq!(init_resp["id"], 1);
    assert_eq!(
        init_resp["result"]["protocolVersion"],
        CONTROL_PLANE_PROTOCOL_VERSION
    );
    assert_eq!(init_resp["result"]["runtimeMode"], "stdio");
    assert_eq!(init_resp["result"]["defaultSessionId"], session.id());

    // 3. initialized notification produces no response; subsequent business call works.
    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "method": "initialized",
            "params": {}
        })
        .to_string(),
    )
    .await;
    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": "state-1",
            "method": "session/getState",
            "params": {}
        })
        .to_string(),
    )
    .await;
    let state_resp = next_json(&mut lines).await;
    assert_eq!(state_resp["id"], "state-1");
    assert_eq!(state_resp["result"]["sessionId"], session.id());

    // 4. Duplicate initialize returns -32600 without killing the connection.
    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "initialize",
            "params": { "protocolVersion": CONTROL_PLANE_PROTOCOL_VERSION }
        })
        .to_string(),
    )
    .await;
    let dup_resp = next_json(&mut lines).await;
    assert_eq!(dup_resp["id"], 2);
    assert_eq!(dup_resp["error"]["code"], -32600);

    drop(writer);
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn rejects_batch_array_and_null_request_id_with_invalid_request() {
    let (mut writer, mut lines, _bridge, _mgr, _session, server_task) =
        spawn_test_jsonrpc_server(Vec::new(), None, None, 16 * 1024, 64 * 1024).await;

    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": "init",
            "method": "initialize",
            "params": { "protocolVersion": CONTROL_PLANE_PROTOCOL_VERSION }
        })
        .to_string(),
    )
    .await;
    let _ = next_json(&mut lines).await;

    // 1. Batch array is rejected with -32600 and id: null.
    send_line(
        &mut writer,
        r#"[{"jsonrpc":"2.0","id":1,"method":"ping","params":{}}]"#,
    )
    .await;
    let batch_err = next_json(&mut lines).await;
    assert!(batch_err["id"].is_null());
    assert_eq!(batch_err["error"]["code"], -32600);
    assert_eq!(batch_err["error"]["data"]["code"], "invalid_request");

    // 2. Null request id is rejected with -32600.
    send_line(
        &mut writer,
        r#"{"jsonrpc":"2.0","id":null,"method":"ping","params":{}}"#,
    )
    .await;
    let null_id_err = next_json(&mut lines).await;
    assert!(null_id_err["id"].is_null());
    assert_eq!(null_id_err["error"]["code"], -32600);

    // 3. Connection stays healthy afterwards.
    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": 99,
            "method": "ping",
            "params": { "ts": 12345 }
        })
        .to_string(),
    )
    .await;
    let pong = next_json(&mut lines).await;
    assert_eq!(pong["id"], 99);
    assert_eq!(pong["result"]["ts"], 12345);

    drop(writer);
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn hot_stream_deltas_serialize_sequenced_params_and_coalesce_under_backpressure() {
    let frame = RpcEventFrame {
        session_id: Arc::from("sess-99"),
        epoch: 2,
        seq: 42,
        event: RpcStreamEvent::TextDelta {
            stream_id: Arc::from("s-1"),
            content_index: 0,
            delta: "hello world".to_owned(),
        },
    };
    let bytes = encode_jsonrpc_event_ndjson(&frame).unwrap();
    assert!(bytes.ends_with(b"\n"));
    let val: Value = serde_json::from_slice(&bytes[..bytes.len() - 1]).unwrap();
    assert_eq!(val["jsonrpc"], "2.0");
    assert_eq!(val["method"], "stream/textDelta");
    assert_eq!(val["params"]["sessionId"], "sess-99");
    assert_eq!(val["params"]["epoch"], 2);
    assert_eq!(val["params"]["seq"], 42);
    assert_eq!(val["params"]["delta"], "hello world");

    let notif = serde_json::from_slice(&bytes[..bytes.len() - 1]).unwrap();
    let roundtrip = decode_jsonrpc_notification_to_event_frame(&notif)
        .unwrap()
        .expect("should decode stream/textDelta");
    assert_eq!(roundtrip, frame);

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

    let (mut writer, mut lines, _bridge, _mgr, _session, server_task) = spawn_test_jsonrpc_server(
        vec![ScriptedTurn::Events(events)],
        None,
        None,
        512,
        16 * 1024,
    )
    .await;

    // Pipeline initialize + initialized + turn/prompt in one write!
    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": "init",
            "method": "initialize",
            "params": { "protocolVersion": CONTROL_PLANE_PROTOCOL_VERSION }
        })
        .to_string(),
    )
    .await;
    send_line(
        &mut writer,
        &json!({ "jsonrpc": "2.0", "method": "initialized", "params": {} }).to_string(),
    )
    .await;
    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": "p-1",
            "method": "turn/prompt",
            "params": { "message": "go" }
        })
        .to_string(),
    )
    .await;

    tokio::time::sleep(Duration::from_millis(80)).await;

    let mut saw_prompt_resp = false;
    let mut saw_settled = false;
    let mut text = String::new();
    let mut delta_frames = 0usize;
    while !saw_settled || !saw_prompt_resp {
        let msg = next_json(&mut lines).await;
        if msg.get("id") == Some(&json!("p-1")) {
            assert!(msg.get("result").is_some(), "prompt error: {msg}");
            saw_prompt_resp = true;
        } else if msg.get("method") == Some(&json!("stream/textDelta")) {
            delta_frames += 1;
            text.push_str(msg["params"]["delta"].as_str().unwrap());
        } else if msg.get("method") == Some(&json!("turn/agentSettled")) {
            saw_settled = true;
        }
    }
    assert_eq!(text, "ab".repeat(800));
    assert!(
        delta_frames < 800,
        "expected delta coalescing under stalled pipe, got {delta_frames}"
    );

    drop(writer);
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn bidirectional_permission_and_ui_server_requests_settle_on_client_response_and_eof() {
    let (mut writer, mut lines, bridge, _mgr, _session, server_task) =
        spawn_test_jsonrpc_server(Vec::new(), None, None, 16 * 1024, 64 * 1024).await;

    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": CONTROL_PLANE_PROTOCOL_VERSION }
        })
        .to_string(),
    )
    .await;
    let _ = next_json(&mut lines).await;

    // 1. UiNotification emits ui/notify notification (no id).
    bridge
        .notification(UiNotification::Status {
            key: "budget".to_owned(),
            text: Some("$10 left".to_owned()),
        })
        .unwrap();
    let status_notif = next_json(&mut lines).await;
    assert!(status_notif.get("id").is_none());
    assert_eq!(status_notif["method"], "ui/notify");
    assert_eq!(status_notif["params"]["key"], "budget");

    // 2. Server-initiated permission/request answered by Client JSON-RPC Response.
    let perm_bridge = Arc::clone(&bridge);
    let perm_fut = tokio::spawn(async move {
        let (_controller, signal) = AbortHandle::new();
        perm_bridge
            .prompt(
                InteractiveApprovalRequest {
                    request_id: "perm-req-1".to_owned(),
                    tool_call_id: "tc-1".to_owned(),
                    tool_name: "bash".to_owned(),
                    args: json!({ "command": "rm -rf /tmp/x" }),
                    summary: "Run bash".to_owned(),
                    risk: InteractiveApprovalRisk::High,
                    mode: OwnerPermissionMode::Default,
                    suggested_rule: Some("Bash(rm:*)".to_owned()),
                    is_subagent: false,
                    source_session_id: None,
                },
                signal,
            )
            .await
    });

    let srv_perm = next_json(&mut lines).await;
    assert_eq!(srv_perm["id"], "perm-req-1");
    assert_eq!(srv_perm["method"], "permission/request");
    assert_eq!(srv_perm["params"]["toolName"], "bash");

    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": "perm-req-1",
            "result": { "decision": "allow_once" }
        })
        .to_string(),
    )
    .await;
    let decision = perm_fut.await.unwrap();
    assert_eq!(decision, InteractiveApprovalDecision::AllowOnce);

    // 3. Server-initiated ui/request dialog answered by Client JSON-RPC Response.
    let dlg_bridge = Arc::clone(&bridge);
    let dlg_fut = tokio::spawn(async move {
        dlg_bridge
            .dialog(
                UiDialogRequest::Confirm {
                    title: "Deploy?".to_owned(),
                    message: "Proceed to prod".to_owned(),
                },
                None,
            )
            .await
    });

    let srv_dlg = next_json(&mut lines).await;
    let dlg_id = srv_dlg["id"].as_str().unwrap().to_owned();
    assert_eq!(srv_dlg["method"], "ui/request");
    assert_eq!(srv_dlg["params"]["payload"]["method"], "confirm");

    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": dlg_id,
            "result": { "confirmed": true }
        })
        .to_string(),
    )
    .await;
    let dlg_res = dlg_fut.await.unwrap().unwrap();
    assert_eq!(dlg_res, Some(UiDialogResponse::Confirmed(true)));

    // 4. Aborted permission request emits $/cancelRequest notification!
    let (abort_ctrl, abort_sig) = AbortHandle::new();
    let cancel_bridge = Arc::clone(&bridge);
    let cancel_fut = tokio::spawn(async move {
        cancel_bridge
            .prompt(
                InteractiveApprovalRequest {
                    request_id: "perm-cancel-2".to_owned(),
                    tool_call_id: "tc-2".to_owned(),
                    tool_name: "bash".to_owned(),
                    args: json!({}),
                    summary: "Cancelled op".to_owned(),
                    risk: InteractiveApprovalRisk::Medium,
                    mode: OwnerPermissionMode::Default,
                    suggested_rule: None,
                    is_subagent: false,
                    source_session_id: None,
                },
                abort_sig,
            )
            .await
    });
    let srv_perm2 = next_json(&mut lines).await;
    assert_eq!(srv_perm2["id"], "perm-cancel-2");
    abort_ctrl.abort();
    let cancelled_decision = cancel_fut.await.unwrap();
    assert!(matches!(
        cancelled_decision,
        InteractiveApprovalDecision::Reject { .. }
    ));
    let cancel_notif = next_json(&mut lines).await;
    assert_eq!(cancel_notif["method"], "$/cancelRequest");
    assert_eq!(cancel_notif["params"]["id"], "perm-cancel-2");

    // 5. Client EOF settles pending ui/request as Cancelled without hanging.
    let eof_bridge = Arc::clone(&bridge);
    let eof_dlg = tokio::spawn(async move {
        eof_bridge
            .dialog(
                UiDialogRequest::Input {
                    title: "Token".to_owned(),
                    placeholder: None,
                },
                None,
            )
            .await
    });
    let _ = next_json(&mut lines).await;
    drop(writer);
    let eof_res = tokio::time::timeout(Duration::from_secs(2), eof_dlg)
        .await
        .expect("EOF must settle pending dialog")
        .unwrap()
        .unwrap();
    assert_eq!(eof_res, Some(UiDialogResponse::Cancelled));
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn set_permission_mode_emits_jsonrpc_notification_without_bare_v1_line() {
    let controller = Arc::new(pi_agent::permissions::InteractivePermissionController::new(
        OwnerPermissionMode::Default,
        Default::default(),
    ));
    let (mut writer, mut lines, _bridge, _mgr, _session, server_task) =
        spawn_test_jsonrpc_server(Vec::new(), None, Some(controller), 16 * 1024, 64 * 1024).await;

    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": CONTROL_PLANE_PROTOCOL_VERSION }
        })
        .to_string(),
    )
    .await;
    let _ = next_json(&mut lines).await;

    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": "pm-1",
            "method": "permission/setMode",
            "params": { "mode": "acceptEdits" }
        })
        .to_string(),
    )
    .await;

    let first = next_json(&mut lines).await;
    let second = next_json(&mut lines).await;
    let (notif, resp) = if first.get("method").is_some() {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!(notif["method"], "session/permissionModeChanged");
    assert_eq!(notif["params"]["mode"], "accept-edits");
    assert_eq!(notif["params"]["previousMode"], "default");
    assert_eq!(resp["id"], "pm-1");
    assert_eq!(resp["result"]["mode"], "accept-edits");

    drop(writer);
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn session_lifecycle_methods_list_get_summary_search_and_delete() {
    let repo = InMemorySessionRepository::new();
    // Seed a stored session with a user message in the repository.
    let mut header = SessionHeader::new("seeded-1");
    header.extra.insert(
        "cwd".to_owned(),
        serde_json::value::to_raw_value("/tmp/proj").unwrap().into(),
    );
    let mut journal = repo.create(&header).await.unwrap();
    let msg = pi_session::AgentMessage::from_message(Message::User(Arc::new(UserMessage::text(
        "searchable architecture needle",
        1000,
    ))))
    .unwrap();
    let mutation = SessionMutation::Entry {
        lane: Some("main".to_owned()),
        record: Arc::new(SessionRecord {
            seq: 1,
            id: "e-1".to_owned(),
            parent_id: None,
            timestamp_ms: 1000,
            entry: Arc::new(pi_session::SessionEntry::message(msg)),
            raw: None,
        }),
    };
    journal.materialize(&header, &[mutation]).await.unwrap();
    drop(journal);

    let (mut writer, mut lines, _bridge, _mgr, _session, server_task) =
        spawn_test_jsonrpc_server(Vec::new(), Some(repo), None, 16 * 1024, 64 * 1024).await;

    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": CONTROL_PLANE_PROTOCOL_VERSION }
        })
        .to_string(),
    )
    .await;
    let _ = next_json(&mut lines).await;

    // 1. session/list
    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": "list-1",
            "method": "session/list",
            "params": {}
        })
        .to_string(),
    )
    .await;
    let list_resp = next_json(&mut lines).await;
    let sessions = list_resp["result"]["sessions"].as_array().unwrap();
    assert!(
        sessions.iter().any(|s| s["sessionId"] == "seeded-1"),
        "expected seeded-1 in session/list: {list_resp}"
    );

    // 2. session/getSummary
    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": "sum-1",
            "method": "session/getSummary",
            "params": { "sessionId": "seeded-1" }
        })
        .to_string(),
    )
    .await;
    let sum_resp = next_json(&mut lines).await;
    assert_eq!(sum_resp["result"]["sessionId"], "seeded-1");
    assert_eq!(
        sum_resp["result"]["title"],
        "searchable architecture needle"
    );

    // 3. session/search
    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": "search-1",
            "method": "session/search",
            "params": { "query": "architecture needle" }
        })
        .to_string(),
    )
    .await;
    let search_resp = next_json(&mut lines).await;
    let hits = search_resp["result"]["sessions"].as_array().unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0]["sessionId"], "seeded-1");

    // 4. session/delete
    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": "del-1",
            "method": "session/delete",
            "params": { "locator": "seeded-1" }
        })
        .to_string(),
    )
    .await;
    let del_resp = next_json(&mut lines).await;
    assert_eq!(del_resp["result"]["deleted"], true);

    drop(writer);
    server_task.await.unwrap().unwrap();
}

#[test]
fn codegen_matches_committed_json_schema_and_typescript_declarations() {
    let id_num: JsonRpcId = serde_json::from_str("42").unwrap();
    assert_eq!(id_num, JsonRpcId::Number(42));

    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir.parent().unwrap().parent().unwrap();
    let schema_path = repo_root.join("specs/jsonrpc-v1.schema.json");
    let ts_path = repo_root.join("packages/rpc-types/index.d.ts");

    let expected_schema = generate_jsonrpc_json_schema();
    let expected_ts = generate_jsonrpc_typescript();
    if std::env::var_os("PI_RPC_UPDATE_SCHEMA").is_some() {
        std::fs::write(&schema_path, &expected_schema).unwrap();
        std::fs::write(&ts_path, &expected_ts).unwrap();
    }

    let actual_schema = std::fs::read_to_string(&schema_path)
        .unwrap_or_else(|e| panic!("missing {}: {e}", schema_path.display()));
    assert_eq!(actual_schema, expected_schema);

    let actual_ts = std::fs::read_to_string(&ts_path)
        .unwrap_or_else(|e| panic!("missing {}: {e}", ts_path.display()));
    assert_eq!(actual_ts, expected_ts);
}

#[tokio::test]
async fn bounded_queue_coalesces_adjacent_deltas_and_backpressures_non_delta_frames() {
    use pi_rpc::queue::BoundedCoalescingQueue;
    use pi_rpc::schema::{RpcEventFrame, RpcStreamEvent};

    let queue = Arc::new(BoundedCoalescingQueue::new(512).with_coalesce_threshold(64));
    let sid: Arc<str> = Arc::from("sess-q");
    let stream_id: Arc<str> = Arc::from("st-1");

    for seq in 1..=10_u64 {
        queue
            .enqueue_event(RpcEventFrame {
                session_id: Arc::clone(&sid),
                epoch: 1,
                seq,
                event: RpcStreamEvent::TextDelta {
                    stream_id: Arc::clone(&stream_id),
                    content_index: 0,
                    delta: format!("tok-{seq} "),
                },
            })
            .await
            .unwrap();
    }
    assert!(
        queue.coalesced_count() > 0,
        "adjacent same-stream deltas above threshold must coalesce"
    );

    let batch = queue.recv_batch(32).await.unwrap();
    let mut joined = String::new();
    for item in batch {
        let (bytes, _) = item.into_wire_bytes().unwrap();
        let val: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(val["jsonrpc"], "2.0");
        assert_eq!(val["method"], "stream/textDelta");
        joined.push_str(val["params"]["delta"].as_str().unwrap());
    }
    assert_eq!(
        joined,
        "tok-1 tok-2 tok-3 tok-4 tok-5 tok-6 tok-7 tok-8 tok-9 tok-10 "
    );
}

#[tokio::test]
async fn review_regressions_cancel_by_id_null_error_echo_pre_init_abort_regex_search_and_schema_notifications()
 {
    let repo = InMemorySessionRepository::new();
    let mut header = SessionHeader::new("sess-rx-1");
    header.extra.insert(
        "cwd".to_owned(),
        serde_json::value::to_raw_value("/repo/rx").unwrap().into(),
    );
    let mut journal = repo.create(&header).await.unwrap();
    let msg = pi_session::AgentMessage::from_message(Message::User(Arc::new(UserMessage::text(
        "Error code E0425 in parser",
        1000,
    ))))
    .unwrap();
    let mutation = SessionMutation::Entry {
        lane: Some("main".to_owned()),
        record: Arc::new(SessionRecord {
            seq: 1,
            id: "e-rx-1".to_owned(),
            parent_id: None,
            timestamp_ms: 1000,
            entry: Arc::new(pi_session::SessionEntry::message(msg)),
            raw: None,
        }),
    };
    journal.materialize(&header, &[mutation]).await.unwrap();
    drop(journal);

    let controller = Arc::new(pi_agent::permissions::InteractivePermissionController::new(
        OwnerPermissionMode::Default,
        Default::default(),
    ));
    let (mut writer, mut lines, bridge, _mgr, _session, server_task) = spawn_test_jsonrpc_server(
        Vec::new(),
        Some(repo),
        Some(controller),
        16 * 1024,
        64 * 1024,
    )
    .await;

    // 1. Pre-handshake `turn/abort` must NOT cancel pending bridge requests before initialization!
    let (_abort_pre, sig_pre) = AbortHandle::new();
    let b_pre = Arc::clone(&bridge);
    let pre_perm = tokio::spawn(async move {
        b_pre
            .prompt(
                InteractiveApprovalRequest {
                    request_id: "perm-pre-init".to_owned(),
                    tool_call_id: "tc-pre".to_owned(),
                    tool_name: "bash".to_owned(),
                    args: json!({}),
                    summary: "Pre-init pending".to_owned(),
                    risk: InteractiveApprovalRisk::Low,
                    mode: OwnerPermissionMode::Default,
                    suggested_rule: None,
                    is_subagent: false,
                    source_session_id: None,
                },
                sig_pre,
            )
            .await
    });
    let srv_pre = next_json(&mut lines).await;
    assert_eq!(srv_pre["id"], "perm-pre-init");

    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": "uninit-abort",
            "method": "turn/abort",
            "params": {}
        })
        .to_string(),
    )
    .await;
    let uninit_resp = next_json(&mut lines).await;
    assert_eq!(uninit_resp["id"], "uninit-abort");
    assert_eq!(uninit_resp["error"]["code"], -32000);
    assert!(
        !pre_perm.is_finished(),
        "pre-handshake turn/abort must not cancel pending requests"
    );

    // Complete handshake, then answer `perm-pre-init`.
    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": "init-1",
            "method": "initialize",
            "params": { "protocolVersion": CONTROL_PLANE_PROTOCOL_VERSION }
        })
        .to_string(),
    )
    .await;
    assert_eq!(next_json(&mut lines).await["id"], "init-1");

    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": "perm-pre-init",
            "result": { "decision": "allow_once" }
        })
        .to_string(),
    )
    .await;
    assert_eq!(
        pre_perm.await.unwrap(),
        InteractiveApprovalDecision::AllowOnce
    );

    // 2. Inbound Error Response with `id: null` must NOT be echoed back on the wire!
    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": null,
            "error": { "code": -32700, "message": "peer parse error" }
        })
        .to_string(),
    )
    .await;
    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": "ping-after-null-err",
            "method": "ping",
            "params": { "ts": 123 }
        })
        .to_string(),
    )
    .await;
    let after_null_err = next_json(&mut lines).await;
    assert_eq!(
        after_null_err["id"], "ping-after-null-err",
        "id: null error response must be dropped, not echoed back: {after_null_err}"
    );

    // 3. `$/cancelRequest` cancels ONLY the matching `params.id`, leaving sibling prompts intact.
    let (_ab_a, sig_a) = AbortHandle::new();
    let (_ab_b, sig_b) = AbortHandle::new();
    let ba = Arc::clone(&bridge);
    let bb = Arc::clone(&bridge);
    let fut_a = tokio::spawn(async move {
        ba.prompt(
            InteractiveApprovalRequest {
                request_id: "perm-a".to_owned(),
                tool_call_id: "tc-a".to_owned(),
                tool_name: "bash".to_owned(),
                args: json!({}),
                summary: "Op A".to_owned(),
                risk: InteractiveApprovalRisk::Medium,
                mode: OwnerPermissionMode::Default,
                suggested_rule: None,
                is_subagent: false,
                source_session_id: None,
            },
            sig_a,
        )
        .await
    });
    let _ = next_json(&mut lines).await;
    let fut_b = tokio::spawn(async move {
        bb.prompt(
            InteractiveApprovalRequest {
                request_id: "perm-b".to_owned(),
                tool_call_id: "tc-b".to_owned(),
                tool_name: "bash".to_owned(),
                args: json!({}),
                summary: "Op B".to_owned(),
                risk: InteractiveApprovalRisk::Medium,
                mode: OwnerPermissionMode::Default,
                suggested_rule: None,
                is_subagent: false,
                source_session_id: None,
            },
            sig_b,
        )
        .await
    });
    let _ = next_json(&mut lines).await;

    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "method": "$/cancelRequest",
            "params": { "id": "perm-a", "reason": "client_cancelled" }
        })
        .to_string(),
    )
    .await;
    let res_a = tokio::time::timeout(Duration::from_secs(2), fut_a)
        .await
        .expect("perm-a must cancel promptly")
        .unwrap();
    assert!(matches!(res_a, InteractiveApprovalDecision::Reject { .. }));
    assert!(
        !fut_b.is_finished(),
        "$/cancelRequest for perm-a must not cancel unrelated perm-b"
    );
    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": "perm-b",
            "result": { "decision": "allow_once" }
        })
        .to_string(),
    )
    .await;
    assert_eq!(fut_b.await.unwrap(), InteractiveApprovalDecision::AllowOnce);

    // 4. `session/search` honors `regex: true` and rejects invalid regex with `-32602`.
    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": "rx-ok",
            "method": "session/search",
            "params": { "query": "code\\s+E\\d{4}", "regex": true }
        })
        .to_string(),
    )
    .await;
    let rx_ok = next_json(&mut lines).await;
    assert_eq!(rx_ok["id"], "rx-ok");
    assert_eq!(
        rx_ok["result"]["matches"], 1,
        "regex search must match: {rx_ok}"
    );

    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": "rx-bad",
            "method": "session/search",
            "params": { "query": "[unclosed", "regex": true }
        })
        .to_string(),
    )
    .await;
    let rx_bad = next_json(&mut lines).await;
    assert_eq!(rx_bad["id"], "rx-bad");
    assert_eq!(rx_bad["error"]["code"], -32602);

    // 5. Generated JSON Schema covers full Server → Client notification surface.
    let schema = pi_rpc::codegen::generate_jsonrpc_json_schema();
    for method in [
        "stream/start",
        "stream/textDelta",
        "turn/agentStart",
        "turn/agentSettled",
        "turn/messageStart",
        "turn/messageEnd",
        "tool/start",
        "tool/end",
        "session/permissionModeChanged",
        "session/snapshotResync",
        "session/closed",
    ] {
        assert!(
            schema.contains(method),
            "JSON-RPC schema missing notification `{method}`"
        );
    }

    drop(writer);
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn session_list_uses_projected_summaries_without_reading_documents() {
    use async_trait::async_trait;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingProjectedRepo {
        inner: InMemorySessionRepository,
        summaries: Vec<pi_session::SessionSummary>,
        read_document_calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl SessionRepository for CountingProjectedRepo {
        async fn list(&self) -> Result<Vec<pi_session::SessionSummary>, pi_session::HistoryError> {
            Ok(self.summaries.clone())
        }

        async fn create(
            &self,
            header: &SessionHeader,
        ) -> Result<Box<dyn pi_session::SessionJournal>, pi_session::HistoryError> {
            self.inner.create(header).await
        }

        async fn open(
            &self,
            locator: &str,
        ) -> Result<pi_session::OpenedJournal, pi_session::HistoryError> {
            self.inner.open(locator).await
        }

        async fn read_document(
            &self,
            locator: &str,
        ) -> Result<pi_session::SessionDocument, pi_session::HistoryError> {
            self.read_document_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.read_document(locator).await
        }

        async fn fork(
            &self,
            fork: pi_session::PreparedFork,
        ) -> Result<pi_session::StagedJournal, pi_session::HistoryError> {
            self.inner.fork(fork).await
        }

        async fn create_child(
            &self,
            parent: &pi_session::SessionLocation,
            header: &SessionHeader,
        ) -> Result<Box<dyn pi_session::SessionJournal>, pi_session::HistoryError> {
            self.inner.create_child(parent, header).await
        }

        async fn open_child(
            &self,
            parent: &pi_session::SessionLocation,
            locator: &str,
        ) -> Result<pi_session::OpenedJournal, pi_session::HistoryError> {
            self.inner.open_child(parent, locator).await
        }

        async fn validate_child_locator(
            &self,
            parent: &pi_session::SessionLocation,
            locator: &str,
        ) -> Result<String, pi_session::HistoryError> {
            self.inner.validate_child_locator(parent, locator).await
        }

        async fn delete(&self, locator: &str) -> Result<bool, pi_session::HistoryError> {
            self.inner.delete(locator).await
        }
    }

    let read_document_calls = Arc::new(AtomicUsize::new(0));
    let mut wf = BTreeMap::new();
    wf.insert(
        "cwd".to_owned(),
        Arc::from(serde_json::value::to_raw_value("/path/to/workspace").unwrap()),
    );
    let repo = CountingProjectedRepo {
        inner: InMemorySessionRepository::new(),
        read_document_calls: Arc::clone(&read_document_calls),
        summaries: vec![
            pi_session::SessionSummary {
                id: "proj-named".to_owned(),
                created_at: 1_000,
                modified_at: 2_000.0,
                source_format: 4,
                storage_key: Some("sqlite:///path/to/sessions.db/proj-named".to_owned()),
                session_file: None,
                parent_session_id: None,
                metadata: None,
                wire_fields: wf.clone(),
                title: Some("Projected Title".to_owned()),
                first_user_message: Some("initial prompt".to_owned()),
                message_count: 3,
                size_bytes: 512,
                summary_projected: true,
            },
            pi_session::SessionSummary {
                id: "proj-prompt-only".to_owned(),
                created_at: 1_100,
                modified_at: 1_900.0,
                source_format: 4,
                storage_key: Some("sqlite:///path/to/sessions.db/proj-prompt-only".to_owned()),
                session_file: None,
                parent_session_id: None,
                metadata: None,
                wire_fields: wf.clone(),
                title: None,
                first_user_message: Some("First prompt line\nSecond line".to_owned()),
                message_count: 1,
                size_bytes: 256,
                summary_projected: true,
            },
            pi_session::SessionSummary {
                id: "proj-empty".to_owned(),
                created_at: 1_200,
                modified_at: 1_800.0,
                source_format: 4,
                storage_key: Some("sqlite:///path/to/sessions.db/proj-empty".to_owned()),
                session_file: None,
                parent_session_id: None,
                metadata: None,
                wire_fields: wf,
                title: None,
                first_user_message: None,
                message_count: 0,
                size_bytes: 96,
                summary_projected: true,
            },
        ],
    };

    let (client_in, server_in) = tokio::io::duplex(64 * 1024);
    let (server_out, client_out) = tokio::io::duplex(16 * 1024);
    let connection = pi_rpc::ui::RpcConnection::from_io_jsonrpc_with_budget(
        BufReader::new(server_in),
        server_out,
        64 * 1024,
    );
    let bridge = connection.ui_bridge();
    let scripted_plugin = ScriptedProviderPlugin::scripted(Vec::new());
    let provider = scripted_plugin.provider();
    let base_factory = move |_req: SessionGenerationRequest| {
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
    };
    let mgr = SessionManager::new(RepositorySessionFactory::new(repo, base_factory));
    let session = mgr
        .create_session(CreateSessionOptions::repository())
        .await
        .unwrap();
    let server_task = tokio::spawn(pi_rpc::rpc::run_connection_jsonrpc(
        session,
        |_, _| Err("unsupported".to_owned()),
        connection,
        std::future::pending(),
        None,
    ));

    let mut writer = client_in;
    let mut lines = BufReader::new(client_out).lines();
    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": CONTROL_PLANE_PROTOCOL_VERSION }
        })
        .to_string(),
    )
    .await;
    let _ = next_json(&mut lines).await;

    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": "list-proj",
            "method": "session/list",
            "params": {}
        })
        .to_string(),
    )
    .await;
    let list_resp = next_json(&mut lines).await;
    let sessions = list_resp["result"]["sessions"].as_array().unwrap();
    assert_eq!(sessions.len(), 3);
    assert_eq!(sessions[0]["sessionId"], "proj-named");
    assert_eq!(sessions[0]["name"], "Projected Title");
    assert_eq!(sessions[1]["sessionId"], "proj-prompt-only");
    assert_eq!(sessions[1]["name"], "First prompt line");
    assert_eq!(sessions[2]["sessionId"], "proj-empty");
    assert!(sessions[2]["name"].is_null());
    assert_eq!(
        read_document_calls.load(Ordering::SeqCst),
        0,
        "session/list must not call read_document when SessionSummary.summary_projected is true"
    );

    drop(writer);
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn jsonrpc_accepts_negative_integer_request_id() {
    let (mut writer, mut lines, _bridge, _mgr, _session, server_task) =
        spawn_test_jsonrpc_server(Vec::new(), None, None, 16 * 1024, 64 * 1024).await;
    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": -1,
            "method": "initialize",
            "params": { "protocolVersion": CONTROL_PLANE_PROTOCOL_VERSION }
        })
        .to_string(),
    )
    .await;
    let init_resp = next_json(&mut lines).await;
    assert_eq!(init_resp["id"], json!(-1), "init response: {init_resp}");
    assert!(
        init_resp.get("result").is_some(),
        "init must succeed: {init_resp}"
    );

    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": -7,
            "method": "ping",
            "params": { "ts": 12345 }
        })
        .to_string(),
    )
    .await;
    let ping_resp = next_json(&mut lines).await;
    assert_eq!(
        ping_resp["id"],
        json!(-7),
        "negative id must round-trip: {ping_resp}"
    );
    assert_eq!(ping_resp["result"]["ts"], json!(12345));

    drop(writer);
    server_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn stdio_jsonrpc_ping_includes_pong_true() {
    let (mut writer, mut lines, _bridge, _mgr, _session, server_task) =
        spawn_test_jsonrpc_server(Vec::new(), None, None, 16 * 1024, 64 * 1024).await;
    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": CONTROL_PLANE_PROTOCOL_VERSION }
        })
        .to_string(),
    )
    .await;
    let _ = next_json(&mut lines).await;

    send_line(
        &mut writer,
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "ping",
            "params": { "ts": 999 }
        })
        .to_string(),
    )
    .await;
    let ping_resp = next_json(&mut lines).await;
    assert_eq!(ping_resp["id"], json!(2));
    assert_eq!(
        ping_resp["result"]["pong"],
        json!(true),
        "stdio ping must include pong: true matching daemon/ws mux: {ping_resp}"
    );
    assert_eq!(ping_resp["result"]["ts"], json!(999));
    assert!(ping_resp["result"]["serverTs"].is_i64());

    drop(writer);
    server_task.await.unwrap().unwrap();
}

#[test]
fn permission_response_revise_requires_non_empty_instruction() {
    let err = pi_rpc::jsonrpc::parse_permission_response_value(&json!({ "action": "revise" }))
        .expect_err("revise without instruction must return InvalidParams");
    assert_eq!(
        err.code,
        pi_rpc::jsonrpc::JsonRpcErrorCode::InvalidParams.code()
    );

    let err_blank = pi_rpc::jsonrpc::parse_permission_response_value(&json!({
        "decision": "revise",
        "instruction": "   "
    }))
    .expect_err("revise with whitespace-only instruction must return InvalidParams");
    assert_eq!(
        err_blank.code,
        pi_rpc::jsonrpc::JsonRpcErrorCode::InvalidParams.code()
    );

    let ok = pi_rpc::jsonrpc::parse_permission_response_value(&json!({
        "action": "revise",
        "instruction": "Use --dry-run first"
    }))
    .expect("revise with non-empty instruction must succeed");
    assert_eq!(
        ok,
        pi_rpc::schema::RpcPermissionDecision::Revise {
            instruction: "Use --dry-run first".to_owned(),
        }
    );
}
