use std::fs;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use futures::{SinkExt, StreamExt};
use pi_coding::Features;
use pi_daemon::{
    DaemonStore, InteractiveSessionManager, PrivateDaemonDir, RemoteAuthService,
    RemoteDevicePlatform, RemoteDeviceRole, RemoteGateway, RemoteGatewayConfig,
};
use serde_json::{Value, json};
use tokio::sync::{Notify, oneshot};
use tokio_tungstenite::tungstenite::Message as TungsteniteMsg;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;

use crate::common::{
    MockOpenAiServer, ScriptedTurn, base_coding_config, init_git_repo_with_files, write_models_json,
};

fn test_http_client() -> reqwest::Client {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    reqwest::Client::new()
}

async fn pair_device_http(
    http: &reqwest::Client,
    base_url: &str,
    auth: &RemoteAuthService,
    role: RemoteDeviceRole,
    name: &str,
    platform: RemoteDevicePlatform,
) -> (String, String) {
    let now_ms = pi_core::time::unix_timestamp_ms();
    let issued = auth.issue_pairing_code(role, now_ms).expect("issue code");
    let resp = http
        .post(format!("{base_url}/v1/auth/pair/redeem"))
        .json(&json!({
            "code": issued.code,
            "deviceName": name,
            "platform": platform,
        }))
        .send()
        .await
        .expect("redeem request");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await.expect("redeem json");
    let device_id = body["device"]["deviceId"].as_str().unwrap().to_owned();
    let token = body["deviceToken"].as_str().unwrap().to_owned();
    (device_id, token)
}

async fn mint_ticket(http: &reqwest::Client, base_url: &str, token: &str) -> String {
    let resp = http
        .post(format!("{base_url}/v1/auth/ws-ticket"))
        .bearer_auth(token)
        .send()
        .await
        .expect("ws-ticket request");
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await.expect("ws-ticket json");
    body["ticket"].as_str().unwrap().to_owned()
}

type WsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn connect_ws_first_frame_auth(ws_url: &str, ticket: &str) -> (WsStream, Value) {
    let (mut ws, _) = tokio_tungstenite::connect_async(ws_url)
        .await
        .expect("connect ws");
    ws.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "init-auth",
            "method": "initialize",
            "params": {
                "protocolVersion": 1,
                "auth": { "ticket": ticket }
            }
        })
        .to_string()
        .into(),
    ))
    .await
    .expect("send initialize auth frame");
    let init_ok = recv_ws_json(&mut ws).await;
    assert_eq!(
        init_ok["result"]["runtimeMode"], "gateway",
        "unexpected initialize frame: {init_ok}"
    );
    (ws, init_ok)
}

async fn recv_ws_json(ws: &mut WsStream) -> Value {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match ws.next().await {
                Some(Ok(TungsteniteMsg::Text(text))) => {
                    return serde_json::from_str::<Value>(&text).expect("valid ws json");
                }
                Some(Ok(TungsteniteMsg::Ping(_) | TungsteniteMsg::Pong(_))) => continue,
                other => panic!("unexpected ws message: {other:?}"),
            }
        }
    })
    .await
    .expect("timed out waiting for ws json frame")
}

#[tokio::test]
async fn remote_gateway_pair_ticket_ws_stream_disconnect_and_seq_replay() {
    let entered = Arc::new(Notify::new());
    let (release_tx, release_rx) = oneshot::channel::<()>();
    let mock = MockOpenAiServer::start(vec![ScriptedTurn::BarrierReply {
        entered: Arc::clone(&entered),
        release: Arc::new(Mutex::new(Some(release_rx))),
        content: "Finished after mobile reconnect!",
    }])
    .await;

    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let repo_dir = sandbox.path().join("repo");
    fs::create_dir_all(&repo_dir).unwrap();
    write_models_json(&agent_dir, &mock.base_url);

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let auth = RemoteAuthService::new(store);
    let cfg = base_coding_config(
        &repo_dir,
        &agent_dir,
        "daemon-fixture",
        "test-model",
        Features::none(),
    );
    let interactive = Arc::new(InteractiveSessionManager::new_standalone(cfg).unwrap());
    let gateway = RemoteGateway::spawn(
        RemoteGatewayConfig::loopback_ephemeral(&agent_dir),
        auth.clone(),
        Arc::clone(&interactive),
        None,
    )
    .await
    .unwrap();

    let base_url = format!("http://{}", gateway.local_addr());
    let ws_url = format!("ws://{}/v1/ws", gateway.local_addr());
    let http = test_http_client();

    // 1. Pair device and confirm bearer works.
    let (_device_id, token) = pair_device_http(
        &http,
        &base_url,
        &auth,
        RemoteDeviceRole::Owner,
        "iPhone 17 Pro",
        RemoteDevicePlatform::Ios,
    )
    .await;

    // 2. Mint one-time WS ticket and verify second use is rejected on WS upgrade (401).
    let ticket1 = mint_ticket(&http, &base_url, &token).await;
    let (mut ws1, _auth_ok) = connect_ws_first_frame_auth(&ws_url, &ticket1).await;
    let mut replay_req = ws_url.as_str().into_client_request().unwrap();
    replay_req.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        format!("pi-ticket.{ticket1}").parse().unwrap(),
    );
    let replay_err = tokio_tungstenite::connect_async(replay_req)
        .await
        .expect_err("reused ws ticket must be rejected");
    match replay_err {
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            assert_eq!(resp.status(), 401);
        }
        other => panic!("expected HTTP 401 on reused ws ticket, got {other:?}"),
    }

    // 3. Create interactive session via REST.
    let create_resp = http
        .post(format!("{base_url}/v1/sessions"))
        .bearer_auth(&token)
        .json(&json!({ "cwd": repo_dir }))
        .send()
        .await
        .unwrap();
    assert_eq!(create_resp.status(), reqwest::StatusCode::OK);
    let created: Value = create_resp.json().await.unwrap();
    let session_id = created["sessionId"].as_str().unwrap().to_owned();
    let initial_epoch = created["epoch"].as_u64().unwrap();

    // 4. Subscribe on WS #1 (snapshot sync).
    ws1.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "sub-1",
            "method": "session/subscribe",
            "params": { "sessionId": session_id }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let snap = recv_ws_json(&mut ws1).await;
    assert_eq!(snap["result"]["mode"], "snapshot");
    assert_eq!(snap["result"]["epoch"], initial_epoch);
    let mut last_seq = snap["result"]["seq"].as_u64().unwrap();

    // 5. Send prompt; wait until LLM call enters barrier, record at least one live event, then DROP WS #1!
    ws1.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "cmd-prompt",
            "method": "turn/prompt",
            "params": {
                "sessionId": session_id,
                "message": "say hello"
            }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();

    entered.notified().await;
    // Drain the initial response / agent_start events before simulating mobile background drop.
    let mut saw_prompt_response = false;
    while !saw_prompt_response || last_seq == 0 {
        let frame = recv_ws_json(&mut ws1).await;
        if frame["id"] == "cmd-prompt" && frame.get("result").is_some() {
            saw_prompt_response = true;
        } else if frame.get("method").is_some()
            && let Some(seq) = frame["params"]["seq"].as_u64()
        {
            last_seq = seq;
        }
    }
    let disconnect_seq = last_seq;
    // Simulate sudden iOS disconnect while the agent turn is still running.
    let _ = ws1.close(None).await;
    drop(ws1);

    // 6. Release the LLM barrier so the turn completes while ZERO clients are connected!
    release_tx.send(()).unwrap();
    // Wait briefly for the hosted session to settle.
    let entry = interactive.get_live_session(&session_id).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), entry.session().wait_for_idle())
        .await
        .expect("session should complete turn even with no clients attached");

    // 7. Reconnect on WS #2 with `(initial_epoch, fromSeqExclusive: disconnect_seq)` and assert replay!
    let ticket2 = mint_ticket(&http, &base_url, &token).await;
    let (mut ws2, _) = connect_ws_first_frame_auth(&ws_url, &ticket2).await;
    ws2.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "sub-2",
            "method": "session/subscribe",
            "params": {
                "sessionId": session_id,
                "epoch": initial_epoch,
                "fromSeqExclusive": disconnect_seq,
            }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();

    let replay_hdr = recv_ws_json(&mut ws2).await;
    assert_eq!(
        replay_hdr["result"]["mode"], "replay",
        "expected replay frame, got: {replay_hdr}"
    );
    let replayed_count = replay_hdr["result"]["replayedCount"].as_u64().unwrap() as usize;
    assert!(
        replayed_count > 0,
        "expected missed turn events to be replayed"
    );

    let mut seen_seqs = Vec::new();
    let mut saw_settled = false;
    for _ in 0..replayed_count {
        let ev = recv_ws_json(&mut ws2).await;
        assert_eq!(ev["jsonrpc"], "2.0");
        let seq = ev["params"]["seq"].as_u64().unwrap();
        seen_seqs.push(seq);
        if ev["method"] == "turn/agentSettled" {
            saw_settled = true;
        }
    }
    assert!(
        seen_seqs.windows(2).all(|w| w[1] == w[0] + 1),
        "replayed seqs must be strictly contiguous: {seen_seqs:?}"
    );
    assert_eq!(seen_seqs[0], disconnect_seq + 1);
    assert!(
        saw_settled,
        "replayed events must include turn/agentSettled"
    );

    // 8. Subscribing with a mismatched epoch must fall back to full snapshot containing the answer.
    ws2.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "sub-3",
            "method": "session/subscribe",
            "params": {
                "sessionId": session_id,
                "epoch": initial_epoch + 99,
                "fromSeqExclusive": 1,
            }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let fallback_snap = recv_ws_json(&mut ws2).await;
    assert_eq!(fallback_snap["result"]["mode"], "snapshot");
    let snap_text = fallback_snap["result"]["snapshot"]["messages"].to_string();
    assert!(
        snap_text.contains("Finished after mobile reconnect!"),
        "fallback snapshot missing final assistant reply: {snap_text}"
    );

    gateway.shutdown().await;
}

#[tokio::test]
async fn remote_gateway_enforces_scopes_broadcasts_to_multi_clients_and_kicks_revoked_device() {
    let mock = MockOpenAiServer::start(vec![ScriptedTurn::Reply("Broadcasted reply!")]).await;

    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let repo_dir = sandbox.path().join("repo");
    fs::create_dir_all(&repo_dir).unwrap();
    write_models_json(&agent_dir, &mock.base_url);

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let auth = RemoteAuthService::new(store);
    let cfg = base_coding_config(
        &repo_dir,
        &agent_dir,
        "daemon-fixture",
        "test-model",
        Features::none(),
    );
    let interactive = Arc::new(InteractiveSessionManager::new_standalone(cfg).unwrap());
    let gateway = RemoteGateway::spawn(
        RemoteGatewayConfig::loopback_ephemeral(&agent_dir),
        auth.clone(),
        Arc::clone(&interactive),
        None,
    )
    .await
    .unwrap();

    let base_url = format!("http://{}", gateway.local_addr());
    let ws_url = format!("ws://{}/v1/ws", gateway.local_addr());
    let http = test_http_client();

    let (_owner_id, owner_token) = pair_device_http(
        &http,
        &base_url,
        &auth,
        RemoteDeviceRole::Owner,
        "MacBook",
        RemoteDevicePlatform::Macos,
    )
    .await;
    let (observer_id, observer_token) = pair_device_http(
        &http,
        &base_url,
        &auth,
        RemoteDeviceRole::Observer,
        "iPad Viewer",
        RemoteDevicePlatform::Ipados,
    )
    .await;

    // Observer cannot create sessions (403 Forbidden).
    let forbidden_create = http
        .post(format!("{base_url}/v1/sessions"))
        .bearer_auth(&observer_token)
        .json(&json!({ "cwd": repo_dir }))
        .send()
        .await
        .unwrap();
    assert_eq!(forbidden_create.status(), reqwest::StatusCode::FORBIDDEN);

    // Owner creates session.
    let created: Value = http
        .post(format!("{base_url}/v1/sessions"))
        .bearer_auth(&owner_token)
        .json(&json!({ "cwd": repo_dir }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let session_id = created["sessionId"].as_str().unwrap().to_owned();

    // Connect both Owner and Observer over WS and subscribe to the same session.
    let owner_ticket = mint_ticket(&http, &base_url, &owner_token).await;
    let observer_ticket = mint_ticket(&http, &base_url, &observer_token).await;
    let (mut owner_ws, _) = connect_ws_first_frame_auth(&ws_url, &owner_ticket).await;
    let (mut observer_ws, _) = connect_ws_first_frame_auth(&ws_url, &observer_ticket).await;

    for ws in [&mut owner_ws, &mut observer_ws] {
        ws.send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": "s",
                "method": "session/subscribe",
                "params": { "sessionId": session_id }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
        let snap = recv_ws_json(ws).await;
        assert_eq!(snap["result"]["mode"], "snapshot");
    }

    // Observer sending mutating `turn/prompt` over WS must receive `-32003` (`permission_denied`).
    observer_ws
        .send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": "obs-prompt",
                "method": "turn/prompt",
                "params": { "sessionId": session_id, "message": "should fail" }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let obs_err = recv_ws_json(&mut observer_ws).await;
    assert_eq!(obs_err["id"], "obs-prompt");
    assert_eq!(obs_err["error"]["code"], -32003);

    // Owner sends `turn/prompt` -> Observer receives the live JSON-RPC notification stream including `turn/agentSettled`.
    owner_ws
        .send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": "own-prompt",
                "method": "turn/prompt",
                "params": { "sessionId": session_id, "message": "broadcast test" }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();

    loop {
        let ev = recv_ws_json(&mut observer_ws).await;
        if ev["method"] == "turn/agentSettled" {
            break;
        }
    }

    // Revoke Observer device -> active WebSocket immediately receives `session/closed` (`auth_revoked`) and HTTP returns 401.
    assert!(
        auth.revoke_device(&observer_id, pi_core::time::unix_timestamp_ms())
            .unwrap()
    );
    assert_eq!(gateway.revoke_device_connections(&observer_id), 1);
    let kicked = recv_ws_json(&mut observer_ws).await;
    assert_eq!(kicked["method"], "session/closed");
    assert_eq!(kicked["params"]["reason"], "auth_revoked");

    let after_revoke = http
        .get(format!("{base_url}/v1/host/info"))
        .bearer_auth(&observer_token)
        .send()
        .await
        .unwrap();
    assert_eq!(after_revoke.status(), reqwest::StatusCode::UNAUTHORIZED);

    gateway.shutdown().await;
}

#[tokio::test]
async fn remote_gateway_git_files_confinement_and_blobs_work_end_to_end() {
    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let repo_dir = sandbox.path().join("repo");
    let outside_secret = sandbox.path().join("outside-secret.txt");
    fs::write(&outside_secret, "TOP SECRET").unwrap();

    init_git_repo_with_files(
        &repo_dir,
        &[("src/lib.rs", "pub fn answer() -> i32 { 41 }\n")],
        "initial commit",
    );
    // Modify tracked file so git status + diff return real changes.
    fs::write(
        repo_dir.join("src/lib.rs"),
        "pub fn answer() -> i32 { 42 }\n",
    )
    .unwrap();

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let auth = RemoteAuthService::new(store);
    let cfg = base_coding_config(
        &repo_dir,
        &agent_dir,
        "daemon-fixture",
        "test-model",
        Features::none(),
    );
    let interactive = Arc::new(InteractiveSessionManager::new_standalone(cfg).unwrap());
    let mut gw_cfg = RemoteGatewayConfig::loopback_ephemeral(&agent_dir);
    gw_cfg.allowed_roots = vec![repo_dir.clone()];
    let gateway = RemoteGateway::spawn(gw_cfg, auth.clone(), interactive, None)
        .await
        .unwrap();

    let base_url = format!("http://{}", gateway.local_addr());
    let http = test_http_client();
    let (_dev_id, token) = pair_device_http(
        &http,
        &base_url,
        &auth,
        RemoteDeviceRole::Owner,
        "iPhone",
        RemoteDevicePlatform::Ios,
    )
    .await;

    // 1. Projects list discovers `repo_dir`.
    let projects: Value = http
        .get(format!("{base_url}/v1/projects"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ws_id = projects["projects"][0]["id"].as_str().unwrap().to_owned();

    // 2. Git status & diff return our modified `src/lib.rs`.
    let status: Value = http
        .get(format!("{base_url}/v1/workspaces/{ws_id}/git/status"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["isGitRepo"], true);
    assert_eq!(status["files"][0]["path"], "src/lib.rs");

    let diff: Value = http
        .get(format!("{base_url}/v1/workspaces/{ws_id}/git/diff"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        diff["diff"]
            .as_str()
            .unwrap()
            .contains("+pub fn answer() -> i32 { 42 }")
    );

    // 3. File tree, content, and search work inside root, while traversal outside root is rejected.
    let content: Value = http
        .get(format!(
            "{base_url}/v1/workspaces/{ws_id}/files/content?path=src/lib.rs"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(content["content"].as_str().unwrap().contains("42"));

    let traversal = http
        .get(format!(
            "{base_url}/v1/workspaces/{ws_id}/files/content?path=../outside-secret.txt"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(traversal.status(), reqwest::StatusCode::BAD_REQUEST);

    // 4. Blob upload + download round-trip.
    let raw_bytes = b"hello-mobile-attachment";
    let uploaded: Value = http
        .post(format!("{base_url}/v1/blobs"))
        .bearer_auth(&token)
        .json(&json!({
            "mimeType": "image/png",
            "dataBase64": base64::engine::general_purpose::STANDARD.encode(raw_bytes),
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let blob_id = uploaded["blobId"].as_str().unwrap();
    let downloaded = http
        .get(format!("{base_url}/v1/blobs/{blob_id}"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(&downloaded[..], raw_bytes);

    gateway.shutdown().await;
}

#[tokio::test]
async fn remote_gateway_pending_permission_survives_client_disconnect_and_resolves_after_reconnect()
{
    let mock = MockOpenAiServer::start(vec![
        ScriptedTurn::ToolCalls(vec![(
            "call_write_1",
            "write",
            json!({ "path": "hello.txt", "content": "approved from iphone\n" }),
        )]),
        ScriptedTurn::Reply("File written after approval!"),
    ])
    .await;

    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let repo_dir = sandbox.path().join("repo");
    fs::create_dir_all(&repo_dir).unwrap();
    write_models_json(&agent_dir, &mock.base_url);

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let auth = RemoteAuthService::new(store);
    let cfg = base_coding_config(
        &repo_dir,
        &agent_dir,
        "daemon-fixture",
        "test-model",
        Features::none(),
    );
    let interactive = Arc::new(InteractiveSessionManager::new_standalone(cfg).unwrap());
    let gateway = RemoteGateway::spawn(
        RemoteGatewayConfig::loopback_ephemeral(&agent_dir),
        auth.clone(),
        Arc::clone(&interactive),
        None,
    )
    .await
    .unwrap();

    let base_url = format!("http://{}", gateway.local_addr());
    let ws_url = format!("ws://{}/v1/ws", gateway.local_addr());
    let http = test_http_client();

    let (_dev_id, token) = pair_device_http(
        &http,
        &base_url,
        &auth,
        RemoteDeviceRole::Owner,
        "iPhone",
        RemoteDevicePlatform::Ios,
    )
    .await;

    // Create interactive session in `default` permission mode so `write` requires explicit approval.
    let created: Value = http
        .post(format!("{base_url}/v1/sessions"))
        .bearer_auth(&token)
        .json(&json!({ "cwd": repo_dir, "permissionMode": "default" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let session_id = created["sessionId"].as_str().unwrap().to_owned();

    // Client #1 subscribes and triggers the `write` tool call, sees `permission/request`, then DROPS!
    let t1 = mint_ticket(&http, &base_url, &token).await;
    let (mut ws1, _) = connect_ws_first_frame_auth(&ws_url, &t1).await;
    ws1.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "s1",
            "method": "session/subscribe",
            "params": { "sessionId": session_id }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let _ = recv_ws_json(&mut ws1).await;

    ws1.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "p1",
            "method": "turn/prompt",
            "params": { "sessionId": session_id, "message": "create hello.txt" }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();

    let perm_id = loop {
        let ev = recv_ws_json(&mut ws1).await;
        if ev["method"] == "permission/request" && ev.get("id").is_some() {
            break ev["id"].as_str().unwrap().to_owned();
        }
    };
    // Drop Client #1 WITHOUT answering the permission prompt!
    let _ = ws1.close(None).await;
    drop(ws1);

    // Verify `GET /v1/approvals` still reports the unanswered interactive permission request.
    let approvals: Value = http
        .get(format!("{base_url}/v1/approvals"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(approvals["approvals"].as_array().unwrap().len(), 1);
    assert_eq!(approvals["approvals"][0]["id"], perm_id);
    assert_eq!(approvals["approvals"][0]["kind"], "permission_request");

    // Client #2 reconnects (fresh snapshot), sees pendingPermissions, and approves it with a JSON-RPC Response!
    let t2 = mint_ticket(&http, &base_url, &token).await;
    let (mut ws2, _) = connect_ws_first_frame_auth(&ws_url, &t2).await;
    ws2.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "s2",
            "method": "session/subscribe",
            "params": { "sessionId": session_id }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let snap = recv_ws_json(&mut ws2).await;
    assert_eq!(snap["result"]["mode"], "snapshot");
    let pending_perms = snap["result"]["snapshot"]["pendingPermissions"]
        .as_array()
        .unwrap();
    assert_eq!(pending_perms.len(), 1);
    assert_eq!(pending_perms[0]["id"], perm_id);

    ws2.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": perm_id,
            "result": { "decision": "allow_once" }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();

    // Wait for turn settlement and verify the file was written!
    loop {
        let ev = recv_ws_json(&mut ws2).await;
        if ev["method"] == "turn/agentSettled" {
            break;
        }
    }
    assert_eq!(
        fs::read_to_string(repo_dir.join("hello.txt")).unwrap(),
        "approved from iphone\n"
    );

    gateway.shutdown().await;
}

#[tokio::test]
async fn ws_disconnect_cleans_up_writer_task_without_spinning() {
    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let repo_dir = sandbox.path().join("repo");
    fs::create_dir_all(&repo_dir).unwrap();

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let auth = RemoteAuthService::new(store);

    let cfg = base_coding_config(
        &repo_dir,
        &agent_dir,
        "daemon-fixture",
        "test-model",
        Features::none(),
    );
    let interactive = Arc::new(InteractiveSessionManager::new_standalone(cfg).unwrap());
    let gateway = RemoteGateway::spawn(
        RemoteGatewayConfig::loopback_ephemeral(&agent_dir),
        auth.clone(),
        Arc::clone(&interactive),
        None,
    )
    .await
    .unwrap();

    let base_url = format!("http://{}", gateway.local_addr());
    let ws_url = format!("ws://{}/v1/ws", gateway.local_addr());
    let http = test_http_client();

    let (_device_id, token) = pair_device_http(
        &http,
        &base_url,
        &auth,
        RemoteDeviceRole::Observer,
        "iPhone",
        RemoteDevicePlatform::Ios,
    )
    .await;

    let registry = gateway.active_ws_registry();

    // Open and close several WebSocket sessions back-to-back; each closed socket's
    // `writer_task` must exit cleanly rather than spinning on dropped `revoke_rx`.
    for i in 0..5 {
        let ticket = mint_ticket(&http, &base_url, &token).await;
        let (mut ws, _) = connect_ws_first_frame_auth(&ws_url, &ticket).await;
        assert_eq!(registry.active_count(), 1);
        ws.send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": i,
                "method": "ping",
                "params": { "ts": i }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
        let pong = recv_ws_json(&mut ws).await;
        assert_eq!(pong["result"]["pong"], true);
        let _ = ws.close(None).await;
        drop(ws);

        tokio::time::timeout(Duration::from_secs(2), async {
            while registry.active_count() != 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("closed WebSocket connection must unregister and exit writer_task promptly");
    }

    tokio::time::timeout(Duration::from_secs(2), gateway.shutdown())
        .await
        .expect("gateway shutdown must not hang on leaked WebSocket writer tasks");
}

#[tokio::test]
async fn list_sessions_returns_first_user_message_and_explicit_session_title() {
    let mock = MockOpenAiServer::start(vec![ScriptedTurn::Reply("All set!")]).await;

    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let repo_dir = sandbox.path().join("repo");
    fs::create_dir_all(&repo_dir).unwrap();
    write_models_json(&agent_dir, &mock.base_url);

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let auth = RemoteAuthService::new(store);
    let cfg = base_coding_config(
        &repo_dir,
        &agent_dir,
        "daemon-fixture",
        "test-model",
        Features::none(),
    );
    let interactive = Arc::new(InteractiveSessionManager::new_standalone(cfg).unwrap());
    let gateway = RemoteGateway::spawn(
        RemoteGatewayConfig::loopback_ephemeral(&agent_dir),
        auth.clone(),
        Arc::clone(&interactive),
        None,
    )
    .await
    .unwrap();

    let base_url = format!("http://{}", gateway.local_addr());
    let ws_url = format!("ws://{}/v1/ws", gateway.local_addr());
    let http = test_http_client();

    let (_device_id, token) = pair_device_http(
        &http,
        &base_url,
        &auth,
        RemoteDeviceRole::Owner,
        "iPhone",
        RemoteDevicePlatform::Ios,
    )
    .await;

    // Create an interactive session and send one prompt.
    let created: Value = http
        .post(format!("{base_url}/v1/sessions"))
        .bearer_auth(&token)
        .json(&json!({ "cwd": repo_dir }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let session_id = created["sessionId"].as_str().unwrap().to_owned();

    let ticket = mint_ticket(&http, &base_url, &token).await;
    let (mut ws, _) = connect_ws_first_frame_auth(&ws_url, &ticket).await;
    ws.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "sub-1",
            "method": "session/subscribe",
            "params": { "sessionId": session_id }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let snap = recv_ws_json(&mut ws).await;
    assert_eq!(snap["result"]["mode"], "snapshot");

    ws.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "cmd-prompt",
            "method": "turn/prompt",
            "params": {
                "sessionId": session_id,
                "message": "Refactor mobile session titles"
            }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();

    loop {
        let frame = recv_ws_json(&mut ws).await;
        if frame["method"] == "turn/agentSettled" {
            break;
        }
    }

    // Before explicit naming, `/v1/sessions` returns `firstUserMessage`.
    let listed1: Value = http
        .get(format!("{base_url}/v1/sessions"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let item1 = listed1["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["sessionId"] == session_id)
        .expect("session listed");
    assert_eq!(item1["firstUserMessage"], "Refactor mobile session titles");
    assert!(item1.get("title").is_none() || item1["title"].is_null());

    // After explicit `session/setName`, `/v1/sessions` returns `title` (both live and after eviction).
    ws.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "cmd-rename",
            "method": "session/setName",
            "params": {
                "sessionId": session_id,
                "name": "iOS Session Titles"
            }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();

    loop {
        let frame = recv_ws_json(&mut ws).await;
        if frame["id"] == "cmd-rename" {
            assert!(
                frame.get("result").is_some(),
                "expected rename result: {frame}"
            );
            break;
        }
    }

    let listed2: Value = http
        .get(format!("{base_url}/v1/sessions"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let item2 = listed2["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["sessionId"] == session_id)
        .expect("renamed session listed");
    assert_eq!(item2["title"], "iOS Session Titles");
    assert_eq!(item2["firstUserMessage"], "Refactor mobile session titles");

    // Release from memory so `/v1/sessions` reads persisted disk JSONL and verify title persists.
    let _ = ws.close(None).await;
    drop(ws);
    assert!(interactive.release_session(&session_id).await);

    let listed3: Value = http
        .get(format!("{base_url}/v1/sessions"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let item3 = listed3["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["sessionId"] == session_id)
        .expect("persisted session listed");
    assert_eq!(item3["inMemory"], false);
    assert_eq!(item3["title"], "iOS Session Titles");
    assert_eq!(item3["firstUserMessage"], "Refactor mobile session titles");

    gateway.shutdown().await;
}

#[tokio::test]
async fn remote_git_diff_handles_deleted_and_untracked_files_while_rejecting_traversal() {
    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let repo_dir = sandbox.path().join("repo");
    let outside_dir = sandbox.path().join("outside");
    fs::create_dir_all(&outside_dir).unwrap();
    fs::write(outside_dir.join("secret.txt"), "top secret\n").unwrap();

    init_git_repo_with_files(
        &repo_dir,
        &[
            ("keep.txt", "line1\n"),
            ("sub/deleted.txt", "goodbye line 1\ngoodbye line 2\n"),
        ],
        "initial commit",
    );
    fs::remove_file(repo_dir.join("sub/deleted.txt")).unwrap();
    fs::write(
        repo_dir.join("untracked.txt"),
        "brand new line 1\nbrand new line 2\n",
    )
    .unwrap();
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&outside_dir, repo_dir.join("escape_link")).unwrap();
    }

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let auth = RemoteAuthService::new(store);
    let cfg = base_coding_config(
        &repo_dir,
        &agent_dir,
        "daemon-fixture",
        "test-model",
        Features::none(),
    );
    let interactive = Arc::new(InteractiveSessionManager::new_standalone(cfg).unwrap());
    let gateway = RemoteGateway::spawn(
        RemoteGatewayConfig::loopback_ephemeral(&agent_dir),
        auth.clone(),
        Arc::clone(&interactive),
        None,
    )
    .await
    .unwrap();

    let base_url = format!("http://{}", gateway.local_addr());
    let http = test_http_client();
    let (_device_id, token) = pair_device_http(
        &http,
        &base_url,
        &auth,
        RemoteDeviceRole::Owner,
        "Mac Pie",
        RemoteDevicePlatform::Macos,
    )
    .await;

    let projects: Value = http
        .get(format!("{base_url}/v1/projects"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ws_id = projects["projects"][0]["id"].as_str().unwrap().to_owned();

    // 1. Deleted file diff must succeed (200) and include the deleted content.
    let del_resp = http
        .get(format!(
            "{base_url}/v1/workspaces/{ws_id}/git/diff?scope=uncommitted&file=sub/deleted.txt"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(del_resp.status(), reqwest::StatusCode::OK);
    let del_json: Value = del_resp.json().await.unwrap();
    let del_diff = del_json["diff"].as_str().unwrap();
    assert!(
        del_diff.contains("-goodbye line 1"),
        "expected deleted content in diff, got: {del_diff}"
    );

    // 2. Untracked file diff must succeed (200) with synthetic unified diff.
    let new_resp = http
        .get(format!(
            "{base_url}/v1/workspaces/{ws_id}/git/diff?scope=uncommitted&file=untracked.txt"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(new_resp.status(), reqwest::StatusCode::OK);
    let new_json: Value = new_resp.json().await.unwrap();
    let new_diff = new_json["diff"].as_str().unwrap();
    assert!(
        new_diff.contains("+++ b/untracked.txt") && new_diff.contains("+brand new line 1"),
        "expected synthetic untracked diff, got: {new_diff}"
    );

    // 3. Traversal and symlink-ancestor escape must still be rejected (400).
    let trav = http
        .get(format!(
            "{base_url}/v1/workspaces/{ws_id}/git/diff?scope=uncommitted&file=../outside/secret.txt"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(trav.status(), reqwest::StatusCode::BAD_REQUEST);

    #[cfg(unix)]
    {
        let sym = http
            .get(format!(
                "{base_url}/v1/workspaces/{ws_id}/git/diff?scope=uncommitted&file=escape_link/nonexistent.txt"
            ))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap();
        assert_eq!(sym.status(), reqwest::StatusCode::BAD_REQUEST);
    }

    gateway.shutdown().await;
}

#[tokio::test]
async fn remote_git_branches_and_branch_changes_return_default_base_and_stats() {
    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let repo_dir = sandbox.path().join("repo");

    init_git_repo_with_files(
        &repo_dir,
        &[("lib.rs", "fn a() {}\n"), ("old.rs", "fn legacy() {}\n")],
        "initial main commit",
    );

    let run_git = |args: &[&str]| {
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(&repo_dir)
            .args(args)
            .output()
            .expect("git");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    };
    run_git(&["checkout", "-b", "feat/review"]);
    fs::write(repo_dir.join("lib.rs"), "fn a() {}\nfn b() {}\nfn c() {}\n").unwrap();
    fs::write(repo_dir.join("added.rs"), "pub const X: i32 = 1;\n").unwrap();
    fs::remove_file(repo_dir.join("old.rs")).unwrap();
    run_git(&["add", "-A"]);
    run_git(&["commit", "-m", "branch changes"]);

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let auth = RemoteAuthService::new(store);
    let cfg = base_coding_config(
        &repo_dir,
        &agent_dir,
        "daemon-fixture",
        "test-model",
        Features::none(),
    );
    let interactive = Arc::new(InteractiveSessionManager::new_standalone(cfg).unwrap());
    let gateway = RemoteGateway::spawn(
        RemoteGatewayConfig::loopback_ephemeral(&agent_dir),
        auth.clone(),
        Arc::clone(&interactive),
        None,
    )
    .await
    .unwrap();

    let base_url = format!("http://{}", gateway.local_addr());
    let http = test_http_client();
    let (_device_id, token) = pair_device_http(
        &http,
        &base_url,
        &auth,
        RemoteDeviceRole::Owner,
        "Mac Pie",
        RemoteDevicePlatform::Macos,
    )
    .await;

    let projects: Value = http
        .get(format!("{base_url}/v1/projects"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ws_id = projects["projects"][0]["id"].as_str().unwrap().to_owned();

    // 1. Branches list + defaultBaseRef
    let br_resp = http
        .get(format!("{base_url}/v1/workspaces/{ws_id}/git/branches"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(br_resp.status(), reqwest::StatusCode::OK);
    let br_json: Value = br_resp.json().await.unwrap();
    assert_eq!(br_json["currentBranch"], "feat/review");
    assert_eq!(br_json["defaultBaseRef"], "main");
    let branches: Vec<&str> = br_json["branches"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    assert!(branches.contains(&"main"));
    assert!(branches.contains(&"feat/review"));

    // 2. Branch changes omitting `base` falls back to `defaultBaseRef` ("main").
    let changes_resp = http
        .get(format!(
            "{base_url}/v1/workspaces/{ws_id}/git/branch-changes"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(changes_resp.status(), reqwest::StatusCode::OK);
    let changes_json: Value = changes_resp.json().await.unwrap();
    assert_eq!(changes_json["baseRef"], "main");
    let files = changes_json["files"].as_array().unwrap();
    let lib = files
        .iter()
        .find(|f| f["path"] == "lib.rs")
        .expect("lib.rs");
    assert_eq!(lib["status"], "modified");
    assert_eq!(lib["additions"], 2);
    assert_eq!(lib["deletions"], 0);
    let added = files
        .iter()
        .find(|f| f["path"] == "added.rs")
        .expect("added.rs");
    assert_eq!(added["status"], "added");
    assert_eq!(added["additions"], 1);
    let deleted = files
        .iter()
        .find(|f| f["path"] == "old.rs")
        .expect("old.rs");
    assert_eq!(deleted["status"], "deleted");
    assert_eq!(deleted["deletions"], 1);

    // 3. Branch diff omitting `base` uses defaultBaseRef and returns non-empty diff.
    let diff_resp = http
        .get(format!(
            "{base_url}/v1/workspaces/{ws_id}/git/diff?scope=branch&file=old.rs"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(diff_resp.status(), reqwest::StatusCode::OK);
    let diff_json: Value = diff_resp.json().await.unwrap();
    assert!(diff_json["diff"].as_str().unwrap().contains("-fn legacy()"));

    // 4. Invalid flag-like base ref rejected (400).
    let bad = http
        .get(format!(
            "{base_url}/v1/workspaces/{ws_id}/git/branch-changes?base=--exec"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(bad.status(), reqwest::StatusCode::BAD_REQUEST);

    gateway.shutdown().await;
}

#[tokio::test]
async fn remote_isolated_sidecar_lifecycle_isolated_from_main_list_and_promotable() {
    let mock =
        MockOpenAiServer::start(vec![ScriptedTurn::Reply("Sidecar answered cleanly!")]).await;

    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let repo_dir = sandbox.path().join("repo");
    fs::create_dir_all(&repo_dir).unwrap();
    write_models_json(&agent_dir, &mock.base_url);

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let auth = RemoteAuthService::new(store);
    let cfg = base_coding_config(
        &repo_dir,
        &agent_dir,
        "daemon-fixture",
        "test-model",
        Features::none(),
    );
    let interactive = Arc::new(InteractiveSessionManager::new_standalone(cfg).unwrap());
    let gateway = RemoteGateway::spawn(
        RemoteGatewayConfig::loopback_ephemeral(&agent_dir),
        auth.clone(),
        Arc::clone(&interactive),
        None,
    )
    .await
    .unwrap();

    let base_url = format!("http://{}", gateway.local_addr());
    let ws_url = format!("ws://{}/v1/ws", gateway.local_addr());
    let http = test_http_client();
    let (_device_id, token) = pair_device_http(
        &http,
        &base_url,
        &auth,
        RemoteDeviceRole::Owner,
        "Mac Pie",
        RemoteDevicePlatform::Macos,
    )
    .await;

    // 1. Create an isolated sidecar session (`sessionKind: "sidecar"`).
    let created_resp = http
        .post(format!("{base_url}/v1/sessions"))
        .bearer_auth(&token)
        .json(&json!({
            "cwd": repo_dir,
            "sessionKind": "sidecar",
            "parentSessionId": "main_parent_1",
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(created_resp.status(), reqwest::StatusCode::OK);
    let created: Value = created_resp.json().await.unwrap();
    let sidecar_id = created["sessionId"].as_str().unwrap().to_owned();
    assert_eq!(created["snapshot"]["sessionKind"], "sidecar");
    assert_eq!(created["snapshot"]["parentSessionId"], "main_parent_1");
    // SQLite-backed sidecars store rows in sessions.db (`jsonlPath: null`); legacy JSONL sidecars live under `sidecar-sessions`.
    if let Some(sidecar_jsonl) = created["snapshot"]["jsonlPath"].as_str() {
        assert!(
            sidecar_jsonl.contains("sidecar-sessions"),
            "expected JSONL under sidecar-sessions, got: {sidecar_jsonl}"
        );
    }

    // 2. Sidecar must NOT pollute GET /v1/sessions (neither while live nor after writing).
    let ticket = mint_ticket(&http, &base_url, &token).await;
    let (mut ws, _) = connect_ws_first_frame_auth(&ws_url, &ticket).await;
    ws.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "sub-sc",
            "method": "session/subscribe",
            "params": { "sessionId": sidecar_id }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let snap = recv_ws_json(&mut ws).await;
    assert_eq!(snap["result"]["mode"], "snapshot");
    assert_eq!(snap["result"]["snapshot"]["sessionKind"], "sidecar");

    ws.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "cmd-sc-prompt",
            "method": "turn/prompt",
            "params": {
                "sessionId": sidecar_id,
                "message": "Explain this function"
            }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    loop {
        let frame = recv_ws_json(&mut ws).await;
        if frame["method"] == "turn/agentSettled" {
            break;
        }
    }

    let list_before: Value = http
        .get(format!("{base_url}/v1/sessions"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        !list_before["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["sessionId"] == sidecar_id),
        "sidecar session must not appear in GET /v1/sessions"
    );

    // 3. Evict from memory and verify it still reopens cleanly from sidecar-sessions/.
    let _ = ws.close(None).await;
    drop(ws);
    assert!(interactive.release_session(&sidecar_id).await);

    let list_evicted: Value = http
        .get(format!("{base_url}/v1/sessions"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        !list_evicted["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["sessionId"] == sidecar_id),
        "evicted sidecar session must not appear in GET /v1/sessions"
    );

    let ticket2 = mint_ticket(&http, &base_url, &token).await;
    let (mut ws2, _) = connect_ws_first_frame_auth(&ws_url, &ticket2).await;
    ws2.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "sub-sc2",
            "method": "session/subscribe",
            "params": { "sessionId": sidecar_id }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let reopened = recv_ws_json(&mut ws2).await;
    assert_eq!(reopened["result"]["mode"], "snapshot");
    assert_eq!(reopened["result"]["snapshot"]["sessionKind"], "sidecar");
    let _ = ws2.close(None).await;
    drop(ws2);

    // 4. Promote sidecar to main session -> moves JSONL to sessions_dir and appears in GET /v1/sessions.
    let promote_resp = http
        .post(format!("{base_url}/v1/sessions/{sidecar_id}/promote"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(promote_resp.status(), reqwest::StatusCode::OK);
    let promoted: Value = promote_resp.json().await.unwrap();
    assert_eq!(promoted["sessionId"], sidecar_id);
    assert_eq!(promoted["sessionKind"], "main");
    if let Some(promoted_jsonl) = promoted["jsonlPath"].as_str() {
        assert!(
            !promoted_jsonl.contains("sidecar-sessions"),
            "promoted JSONL should move out of sidecar-sessions"
        );
    }

    let list_after_promote: Value = http
        .get(format!("{base_url}/v1/sessions"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        list_after_promote["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["sessionId"] == sidecar_id),
        "promoted session must appear in GET /v1/sessions"
    );

    // 5. Create a second sidecar and verify DELETE removes it cleanly.
    let created2: Value = http
        .post(format!("{base_url}/v1/sessions"))
        .bearer_auth(&token)
        .json(&json!({
            "cwd": repo_dir,
            "sessionKind": "sidecar",
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let sidecar2_id = created2["sessionId"].as_str().unwrap().to_owned();
    let sidecar2_path = created2["snapshot"]["jsonlPath"]
        .as_str()
        .map(str::to_owned);
    let del_resp: Value = http
        .delete(format!("{base_url}/v1/sessions/{sidecar2_id}"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(del_resp["deleted"], true);
    if let Some(path) = sidecar2_path {
        assert!(!std::path::Path::new(&path).exists());
    }

    gateway.shutdown().await;
}

#[tokio::test]
async fn remote_sidecar_promote_without_journal_preserves_live_session() {
    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let repo_dir = sandbox.path().join("repo");
    fs::create_dir_all(&repo_dir).unwrap();

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let auth = RemoteAuthService::new(store);
    let cfg = base_coding_config(
        &repo_dir,
        &agent_dir,
        "daemon-fixture",
        "test-model",
        Features::none(),
    );
    let interactive = Arc::new(InteractiveSessionManager::new_standalone(cfg).unwrap());
    let gateway = RemoteGateway::spawn(
        RemoteGatewayConfig::loopback_ephemeral(&agent_dir),
        auth.clone(),
        Arc::clone(&interactive),
        None,
    )
    .await
    .unwrap();
    let base_url = format!("http://{}", gateway.local_addr());
    let http = test_http_client();
    let (_, token) = pair_device_http(
        &http,
        &base_url,
        &auth,
        RemoteDeviceRole::Owner,
        "Mac",
        RemoteDevicePlatform::Macos,
    )
    .await;

    let created: Value = http
        .post(format!("{base_url}/v1/sessions"))
        .bearer_auth(&token)
        .json(&json!({
            "cwd": repo_dir,
            "sessionKind": "sidecar",
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let sidecar_id = created["sessionId"].as_str().unwrap().to_owned();
    let sidecar_path = created["snapshot"]["jsonlPath"]
        .as_str()
        .unwrap()
        .to_owned();
    // Simulate a live sidecar whose journal file has not yet materialized on disk.
    let _ = fs::remove_file(&sidecar_path);
    assert!(interactive.get_live_session(&sidecar_id).await.is_some());

    let promote_resp = http
        .post(format!("{base_url}/v1/sessions/{sidecar_id}/promote"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap();
    assert_eq!(promote_resp.status(), reqwest::StatusCode::BAD_REQUEST);
    assert!(
        interactive.get_live_session(&sidecar_id).await.is_some(),
        "Failed promote must NOT destroy the live in-memory sidecar session"
    );

    gateway.shutdown().await;
}

#[tokio::test]
async fn remote_git_diff_caps_large_untracked_file_read_and_reports_real_total_bytes() {
    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let repo_dir = sandbox.path().join("repo");
    init_git_repo_with_files(&repo_dir, &[("keep.txt", "hello\n")], "initial commit");
    let big_payload = "0123456789abcdef\n".repeat(8192); // ~139 KiB
    let big_len = big_payload.len();
    fs::write(repo_dir.join("large_untracked.txt"), &big_payload).unwrap();

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let auth = RemoteAuthService::new(store);
    let cfg = base_coding_config(
        &repo_dir,
        &agent_dir,
        "daemon-fixture",
        "test-model",
        Features::none(),
    );
    let interactive = Arc::new(InteractiveSessionManager::new_standalone(cfg).unwrap());
    let gateway = RemoteGateway::spawn(
        RemoteGatewayConfig::loopback_ephemeral(&agent_dir),
        auth.clone(),
        Arc::clone(&interactive),
        None,
    )
    .await
    .unwrap();
    let base_url = format!("http://{}", gateway.local_addr());
    let http = test_http_client();
    let (_, token) = pair_device_http(
        &http,
        &base_url,
        &auth,
        RemoteDeviceRole::Owner,
        "Mac",
        RemoteDevicePlatform::Macos,
    )
    .await;

    let projects: Value = http
        .get(format!("{base_url}/v1/projects"))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ws_id = projects["projects"][0]["id"].as_str().unwrap();

    let diff_resp: Value = http
        .get(format!(
            "{base_url}/v1/workspaces/{ws_id}/git/diff?scope=uncommitted&file=large_untracked.txt&maxBytes=4096"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(diff_resp["truncated"], true);
    assert!(diff_resp["diff"].as_str().unwrap().len() <= 4096);
    assert!(
        diff_resp["totalBytes"].as_u64().unwrap() as usize >= big_len,
        "totalBytes should reflect the real untracked file size even when read is capped"
    );

    gateway.shutdown().await;
}
