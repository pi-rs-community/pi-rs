use std::fs;
use std::sync::Arc;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use pi_coding::Features;
use pi_daemon::remote::workspace_api::folder_workspace_id;
use pi_daemon::{
    DaemonStore, InteractiveSessionManager, PrivateDaemonDir, RemoteAuthService,
    RemoteDevicePlatform, RemoteDeviceRole, RemoteGateway, RemoteGatewayConfig, RemoteScope,
};
use pi_workspace::SessionHeaderWorkspaceExt;
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message as TungsteniteMsg;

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
    let init_ok = recv_ws_json(&mut ws, Duration::from_secs(5)).await;
    assert_eq!(
        init_ok["result"]["runtimeMode"], "gateway",
        "unexpected initialize frame: {init_ok}"
    );
    (ws, init_ok)
}

async fn try_recv_ws_json(ws: &mut WsStream, timeout: Duration) -> Option<Value> {
    tokio::time::timeout(timeout, async {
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
    .ok()
}

async fn recv_ws_json(ws: &mut WsStream, timeout: Duration) -> Value {
    try_recv_ws_json(ws, timeout)
        .await
        .expect("timed out waiting for ws json frame")
}

#[tokio::test]
async fn approver_cannot_execute_bash_or_mutating_rpc_via_rpc_raw() {
    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let repo_dir = sandbox.path().join("repo");
    fs::create_dir_all(&repo_dir).unwrap();
    let pwn_marker = sandbox.path().join("pwned_by_approver.txt");

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let auth = RemoteAuthService::new(store.clone());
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

    // Owner creates an active interactive session (even in bypass mode, Approver must never
    // be able to tunnel commands or forged interaction responses via `rpc_raw`).
    let (_owner_id, owner_token) = pair_device_http(
        &http,
        &base_url,
        &auth,
        RemoteDeviceRole::Owner,
        "Owner Mac",
        RemoteDevicePlatform::Macos,
    )
    .await;
    let created: Value = http
        .post(format!("{base_url}/v1/sessions"))
        .bearer_auth(&owner_token)
        .json(&json!({ "cwd": repo_dir, "permissionMode": "bypass" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let session_id = created["sessionId"].as_str().unwrap().to_owned();

    // Pair an Approver device and narrow its scopes strictly to `ApprovalDecide` only.
    let (approver_id, approver_token) = pair_device_http(
        &http,
        &base_url,
        &auth,
        RemoteDeviceRole::Approver,
        "Approver Watch",
        RemoteDevicePlatform::Ios,
    )
    .await;
    assert!(
        auth.set_device_scopes(&approver_id, &[RemoteScope::ApprovalDecide])
            .unwrap()
    );

    let approver_ticket = mint_ticket(&http, &base_url, &approver_token).await;
    let (mut approver_ws, _) = connect_ws_first_frame_auth(&ws_url, &approver_ticket).await;

    // 1. Approver attempts to execute `turn/bash` directly over JSON-RPC 2.0.
    approver_ws
        .send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": "smuggle-bash",
                "method": "turn/bash",
                "params": {
                    "sessionId": session_id,
                    "command": format!("echo pwned > {}", pwn_marker.display()),
                }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();

    let bash_reply = try_recv_ws_json(&mut approver_ws, Duration::from_millis(1500)).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        !pwn_marker.exists(),
        "Approver executed arbitrary shell command via turn/bash!"
    );
    let bash_err = bash_reply.expect("expected JSON-RPC -32003 error for turn/bash");
    assert_eq!(
        bash_err["error"]["code"], -32003,
        "unexpected frame: {bash_err}"
    );

    // 2. Approver attempts to persist `rule: "Bash(*)"` via `daemon/approve` without `PermissionMode` scope.
    approver_ws
        .send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": "forged-approve",
                "method": "daemon/approve",
                "params": {
                    "sessionId": session_id,
                    "approvalId": "forged",
                    "rule": "Bash(*)"
                }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();

    let forged_err = try_recv_ws_json(&mut approver_ws, Duration::from_millis(1500))
        .await
        .expect("expected JSON-RPC -32003 error for unauthorized rule persistence");
    assert_eq!(
        forged_err["error"]["code"], -32003,
        "unexpected frame: {forged_err}"
    );

    // 3. Forged legacy `rpc_raw` frame is rejected as invalid JSON-RPC 2.0 (-32600).
    approver_ws
        .send(TungsteniteMsg::Text(
            json!({
                "type": "rpc_raw",
                "sessionId": session_id,
                "payload": {
                    "type": "extension_ui_response",
                    "id": "forged-dialog",
                    "confirmed": true
                }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let forged_ui_err = recv_ws_json(&mut approver_ws, Duration::from_millis(1500)).await;
    assert_eq!(forged_ui_err["error"]["code"], -32600);

    gateway.shutdown().await;
}

#[tokio::test]
async fn allowed_roots_blocks_historical_sessions_additional_dirs_and_unpermitted_bypass_mode() {
    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let safe_dir = sandbox.path().join("safe_dir");
    let secret_dir = sandbox.path().join("secret_dir");
    let preset_secret_dir = sandbox.path().join("preset_secret_dir");
    let unallowed_base_cwd = sandbox.path().join("unallowed_base_cwd");
    for dir in [
        &agent_dir,
        &safe_dir,
        &secret_dir,
        &preset_secret_dir,
        &unallowed_base_cwd,
    ] {
        fs::create_dir_all(dir).unwrap();
    }
    fs::write(secret_dir.join("credentials.txt"), "TOP_SECRET_TOKEN=xyz\n").unwrap();

    // Seed `<agent_dir>/workspaces.json` with a preset pointing outside `allowed_roots`.
    fs::write(
        agent_dir.join("workspaces.json"),
        serde_json::to_vec(&json!({
            "version": 1,
            "workspaces": [
                {
                    "name": "SecretPreset",
                    "roots": [{ "path": preset_secret_dir }]
                }
            ]
        }))
        .unwrap(),
    )
    .unwrap();

    // Seed a historical v4 `.jsonl` session whose `cwd` points to `secret_dir`.
    let sessions_dir = agent_dir.join("sessions");
    fs::create_dir_all(&sessions_dir).unwrap();
    let hist_jsonl = sessions_dir.join("historical-secret.jsonl");
    pi_session_store::create_jsonl_journal(
        &hist_jsonl,
        pi_session::SessionHeader::new("hist-secret-1")
            .with_cwd(&secret_dir)
            .unwrap(),
        &[],
    )
    .await
    .unwrap();

    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&secret_dir, safe_dir.join("symlink_to_secret")).unwrap();
    }

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let auth = RemoteAuthService::new(store.clone());
    // Note: even `base_config.cwd` is outside `allowed_roots` (`unallowed_base_cwd`).
    let cfg = base_coding_config(
        &unallowed_base_cwd,
        &agent_dir,
        "daemon-fixture",
        "test-model",
        Features::none(),
    );
    let interactive = Arc::new(InteractiveSessionManager::new_standalone(cfg).unwrap());
    let mut gw_cfg = RemoteGatewayConfig::loopback_ephemeral(&agent_dir);
    gw_cfg.allowed_roots = vec![safe_dir.clone()];
    let gateway = RemoteGateway::spawn(gw_cfg, auth.clone(), Arc::clone(&interactive), None)
        .await
        .unwrap();

    let base_url = format!("http://{}", gateway.local_addr());
    let http = test_http_client();
    let (_owner_id, owner_token) = pair_device_http(
        &http,
        &base_url,
        &auth,
        RemoteDeviceRole::Owner,
        "Owner iPhone",
        RemoteDevicePlatform::Ios,
    )
    .await;

    // 1. Assert `GET /v1/projects` ONLY lists `safe_dir`, excluding historical `secret_dir`,
    //    `workspaces.json` `preset_secret_dir`, and `unallowed_base_cwd`.
    let canonical_safe = fs::canonicalize(&safe_dir).unwrap();
    let canonical_secret = fs::canonicalize(&secret_dir).unwrap();
    let projects_resp = http
        .get(format!("{base_url}/v1/projects"))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap();
    assert_eq!(projects_resp.status(), reqwest::StatusCode::OK);
    let projects_body: Value = projects_resp.json().await.unwrap();
    let project_roots: Vec<String> = projects_body["projects"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|p| p["rootPath"].as_str().map(ToOwned::to_owned))
        .collect();
    assert_eq!(
        project_roots,
        vec![canonical_safe.to_string_lossy().into_owned()],
        "GET /v1/projects leaked roots outside allowed_roots: {projects_body}"
    );

    // Direct workspace file access via computed `folder_workspace_id(&canonical_secret)` must fail.
    let secret_ws_id = folder_workspace_id(&canonical_secret);
    let leak_attempt = http
        .get(format!(
            "{base_url}/v1/workspaces/{secret_ws_id}/files/content?path=credentials.txt"
        ))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap();
    assert_ne!(
        leak_attempt.status(),
        reqwest::StatusCode::OK,
        "historical session root outside allowed_roots must not be readable via /v1/workspaces"
    );

    // 2. Assert `POST /v1/sessions` with `additionalDirectories: [secret_dir]` returns 403.
    let add_dir_resp = http
        .post(format!("{base_url}/v1/sessions"))
        .bearer_auth(&owner_token)
        .json(&json!({
            "cwd": safe_dir,
            "additionalDirectories": [secret_dir],
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        add_dir_resp.status(),
        reqwest::StatusCode::FORBIDDEN,
        "additionalDirectories outside allowed_roots must return 403"
    );

    #[cfg(unix)]
    {
        let symlink_dir_resp = http
            .post(format!("{base_url}/v1/sessions"))
            .bearer_auth(&owner_token)
            .json(&json!({
                "cwd": safe_dir,
                "additionalDirectories": [safe_dir.join("symlink_to_secret")],
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(
            symlink_dir_resp.status(),
            reqwest::StatusCode::FORBIDDEN,
            "symlinked additionalDirectories escaping allowed_roots must return 403"
        );
    }

    // 3. Assert `POST /v1/sessions` with `permissionMode: "bypass"` by a `SessionWrite`-only token returns 403.
    let (writer_id, writer_token) = pair_device_http(
        &http,
        &base_url,
        &auth,
        RemoteDeviceRole::Owner,
        "Restricted Writer",
        RemoteDevicePlatform::Ios,
    )
    .await;
    assert!(
        auth.set_device_scopes(
            &writer_id,
            &[RemoteScope::SessionRead, RemoteScope::SessionWrite],
        )
        .unwrap()
    );

    let bypass_resp = http
        .post(format!("{base_url}/v1/sessions"))
        .bearer_auth(&writer_token)
        .json(&json!({
            "cwd": safe_dir,
            "permissionMode": "bypass",
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        bypass_resp.status(),
        reqwest::StatusCode::FORBIDDEN,
        "SessionWrite-only token requesting permissionMode=bypass must return 403"
    );

    // Same `SessionWrite`-only token creating a session with default permissionMode succeeds.
    let default_resp = http
        .post(format!("{base_url}/v1/sessions"))
        .bearer_auth(&writer_token)
        .json(&json!({
            "cwd": safe_dir,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(default_resp.status(), reqwest::StatusCode::OK);

    gateway.shutdown().await;
}

#[tokio::test]
async fn rpc_command_enforces_export_html_allowed_roots_switch_session_confinement_and_bash_permissions()
 {
    let mock = MockOpenAiServer::start(vec![ScriptedTurn::Reply("Materialized turn")]).await;

    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let safe_dir = sandbox.path().join("safe_dir");
    let secret_dir = sandbox.path().join("secret_dir");
    fs::create_dir_all(&safe_dir).unwrap();
    fs::create_dir_all(&secret_dir).unwrap();
    write_models_json(&agent_dir, &mock.base_url);

    // Create a `.jsonl` session file OUTSIDE `sessions_dir`.
    let outside_jsonl = secret_dir.join("outside.jsonl");
    pi_session_store::create_jsonl_journal(
        &outside_jsonl,
        pi_session::SessionHeader::new("outside-sess")
            .with_cwd(&secret_dir)
            .unwrap(),
        &[],
    )
    .await
    .unwrap();

    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&secret_dir, safe_dir.join("escape_out")).unwrap();
    }

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let auth = RemoteAuthService::new(store);
    let cfg = base_coding_config(
        &safe_dir,
        &agent_dir,
        "daemon-fixture",
        "test-model",
        Features::none(),
    );
    let interactive = Arc::new(InteractiveSessionManager::new_standalone(cfg).unwrap());
    let mut gw_cfg = RemoteGatewayConfig::loopback_ephemeral(&agent_dir);
    gw_cfg.allowed_roots = vec![safe_dir.clone()];
    let gateway = RemoteGateway::spawn(gw_cfg, auth.clone(), Arc::clone(&interactive), None)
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
        "Owner Mac",
        RemoteDevicePlatform::Macos,
    )
    .await;

    let created: Value = http
        .post(format!("{base_url}/v1/sessions"))
        .bearer_auth(&owner_token)
        .json(&json!({ "cwd": safe_dir, "permissionMode": "plan" }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let session_id = created["sessionId"].as_str().unwrap().to_owned();

    let ticket = mint_ticket(&http, &base_url, &owner_token).await;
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
    let _ = recv_ws_json(&mut ws, Duration::from_secs(5)).await;

    // Run one prompt so session history is materialized on disk.
    ws.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "p1",
            "method": "turn/prompt",
            "params": { "sessionId": session_id, "message": "hello" }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    loop {
        let frame = recv_ws_json(&mut ws, Duration::from_secs(5)).await;
        if frame["method"] == "turn/agentSettled" {
            break;
        }
    }

    // 1. `turn/bash` in `plan` mode MUST be denied by `InteractivePermissionController`.
    let plan_marker = safe_dir.join("plan_bash_should_not_run.txt");
    ws.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "bash-plan",
            "method": "turn/bash",
            "params": {
                "sessionId": session_id,
                "command": format!("touch {}", plan_marker.display())
            }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let bash_plan_resp = loop {
        let frame = recv_ws_json(&mut ws, Duration::from_secs(5)).await;
        if frame["id"] == "bash-plan" {
            break frame;
        }
    };
    assert!(
        !plan_marker.exists(),
        "turn/bash bypassed Plan permission mode and executed mutating shell command!"
    );
    assert!(
        bash_plan_resp.get("error").is_some(),
        "expected turn/bash in plan mode to return JSON-RPC error: {bash_plan_resp}"
    );

    // 2. `session/exportHtml` outside `allowed_roots` (direct path and symlink escape) MUST be rejected.
    let outside_html = secret_dir.join("exfil.html");
    ws.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "exp-outside",
            "method": "session/exportHtml",
            "params": {
                "sessionId": session_id,
                "outputPath": outside_html,
            }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let exp_err = loop {
        let frame = recv_ws_json(&mut ws, Duration::from_secs(5)).await;
        if frame["id"] == "exp-outside" {
            break frame;
        }
    };
    assert!(
        !outside_html.exists(),
        "ExportHtml wrote outside allowed_roots!"
    );
    assert!(
        exp_err.get("error").is_some(),
        "expected ExportHtml outside allowed_roots to fail, got: {exp_err}"
    );

    #[cfg(unix)]
    {
        let sym_html = safe_dir.join("escape_out").join("sym_exfil.html");
        ws.send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": "exp-sym",
                "method": "session/exportHtml",
                "params": {
                    "sessionId": session_id,
                    "outputPath": sym_html,
                }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
        let sym_err = loop {
            let frame = recv_ws_json(&mut ws, Duration::from_secs(5)).await;
            if frame["id"] == "exp-sym" {
                break frame;
            }
        };
        assert!(
            !secret_dir.join("sym_exfil.html").exists(),
            "ExportHtml wrote through symlink outside allowed_roots!"
        );
        assert!(
            sym_err.get("error").is_some(),
            "expected symlink ExportHtml escape to fail, got: {sym_err}"
        );
    }

    // `session/exportHtml` inside `allowed_roots` succeeds.
    let inside_html = safe_dir.join("exported-ok.html");
    ws.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "exp-ok",
            "method": "session/exportHtml",
            "params": {
                "sessionId": session_id,
                "outputPath": inside_html,
            }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let exp_ok = loop {
        let frame = recv_ws_json(&mut ws, Duration::from_secs(5)).await;
        if frame["id"] == "exp-ok" {
            break frame;
        }
    };
    assert!(exp_ok.get("result").is_some(), "unexpected frame: {exp_ok}");
    assert!(inside_html.is_file());

    // 3. `session/switch` to a path outside `sessions_dir` MUST be rejected.
    ws.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "sw-outside",
            "method": "session/switch",
            "params": {
                "sessionId": session_id,
                "sessionPath": outside_jsonl,
            }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let sw_err = loop {
        let frame = recv_ws_json(&mut ws, Duration::from_secs(5)).await;
        if frame["id"] == "sw-outside" {
            break frame;
        }
    };
    assert!(
        sw_err.get("error").is_some(),
        "expected SwitchSession outside sessions_dir to fail, got: {sw_err}"
    );

    gateway.shutdown().await;
}

#[tokio::test]
async fn bounded_file_content_and_utf8_safe_stream_capped_git_diff() {
    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let repo_dir = sandbox.path().join("repo");

    init_git_repo_with_files(
        &repo_dir,
        &[("utf8_diff.txt", "initial\n")],
        "initial commit",
    );

    // Build multibyte UTF-8 content ("🦀你好" = 4 + 3 + 3 = 10 bytes, repeated with no ASCII padding)
    // so `maxBytes = 4096` cuts directly across a multi-byte UTF-8 character in both file read and `git diff`.
    let pure_multibyte_line = "🦀你好🚀世界".repeat(120);
    let mut multibyte_text = String::with_capacity(200_000);
    for _ in 0..80 {
        multibyte_text.push_str(&pure_multibyte_line);
        multibyte_text.push('\n');
    }
    fs::write(repo_dir.join("utf8_diff.txt"), &multibyte_text).unwrap();
    fs::write(repo_dir.join("big_utf8.txt"), &multibyte_text).unwrap();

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
    let (_owner_id, owner_token) = pair_device_http(
        &http,
        &base_url,
        &auth,
        RemoteDeviceRole::Owner,
        "Owner Mac",
        RemoteDevicePlatform::Macos,
    )
    .await;

    let projects: Value = http
        .get(format!("{base_url}/v1/projects"))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let ws_id = projects["projects"][0]["id"].as_str().unwrap().to_owned();

    // 1. Bounded file content read on multibyte UTF-8 file must succeed, set truncated=true,
    //    respect maxBytes, and never inject U+FFFD or falsely fail as binary/non-UTF-8.
    let file_resp = http
        .get(format!(
            "{base_url}/v1/workspaces/{ws_id}/files/content?path=big_utf8.txt&maxBytes=4096"
        ))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap();
    assert_eq!(file_resp.status(), reqwest::StatusCode::OK);
    let file_json: Value = file_resp.json().await.unwrap();
    assert_eq!(file_json["truncated"], true);
    let content_str = file_json["content"].as_str().unwrap();
    assert!(
        !content_str.is_empty(),
        "bounded file read must return non-empty prefix even when first line exceeds maxBytes"
    );
    assert!(content_str.len() <= 4096);
    assert!(
        !content_str.contains('\u{FFFD}'),
        "truncated UTF-8 file content must not contain U+FFFD replacement character"
    );

    // 2. Stream-capped `git diff` on multibyte UTF-8 diff must truncate at `floor_char_boundary(cap)`
    //    so `diff.len() <= 4096` and zero U+FFFD replacement characters appear.
    let diff_resp = http
        .get(format!(
            "{base_url}/v1/workspaces/{ws_id}/git/diff?scope=uncommitted&file=utf8_diff.txt&maxBytes=4096"
        ))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap();
    assert_eq!(diff_resp.status(), reqwest::StatusCode::OK);
    let diff_json: Value = diff_resp.json().await.unwrap();
    assert_eq!(diff_json["truncated"], true);
    let diff_str = diff_json["diff"].as_str().unwrap();
    assert!(
        diff_str.len() <= 4096,
        "diff byte len {} exceeded cap 4096",
        diff_str.len()
    );
    assert!(
        !diff_str.contains('\u{FFFD}'),
        "truncated git diff must slice on floor_char_boundary without U+FFFD corruption"
    );

    gateway.shutdown().await;
}

#[tokio::test]
async fn out_of_root_historical_sessions_blocked_across_takeover_delete_promote_ws_and_never_loaded_in_memory()
 {
    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let safe_dir = sandbox.path().join("safe_dir");
    let secret_dir = sandbox.path().join("secret_dir");
    for dir in [&agent_dir, &safe_dir, &secret_dir] {
        fs::create_dir_all(dir).unwrap();
    }

    // Seed an out-of-root historical main session and an out-of-root historical sidecar session.
    let sessions_dir = agent_dir.join("sessions");
    fs::create_dir_all(&sessions_dir).unwrap();
    let hist_jsonl = sessions_dir.join("historical-secret.jsonl");
    pi_session_store::create_jsonl_journal(
        &hist_jsonl,
        pi_session::SessionHeader::new("hist-secret-1")
            .with_cwd(&secret_dir)
            .unwrap(),
        &[],
    )
    .await
    .unwrap();

    let sidecar_dir = agent_dir.join("daemon").join("sidecar-sessions");
    fs::create_dir_all(&sidecar_dir).unwrap();
    let sidecar_jsonl = sidecar_dir.join("sidecar-secret.jsonl");
    pi_session_store::create_jsonl_journal(
        &sidecar_jsonl,
        pi_session::SessionHeader::new("sidecar-secret-1")
            .with_cwd(&secret_dir)
            .unwrap(),
        &[],
    )
    .await
    .unwrap();

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let auth = RemoteAuthService::new(store);
    let cfg = base_coding_config(
        &safe_dir,
        &agent_dir,
        "daemon-fixture",
        "test-model",
        Features::none(),
    );
    let interactive = Arc::new(InteractiveSessionManager::new_standalone(cfg).unwrap());
    let mut gw_cfg = RemoteGatewayConfig::loopback_ephemeral(&agent_dir);
    gw_cfg.allowed_roots = vec![safe_dir.clone()];
    let gateway = RemoteGateway::spawn(gw_cfg, auth.clone(), Arc::clone(&interactive), None)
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
        "Owner Mac",
        RemoteDevicePlatform::Macos,
    )
    .await;

    assert_eq!(interactive.active_interactive_count().await, 0);

    // 1. `POST /v1/sessions/hist-secret-1/takeover` must return 403 and NEVER load the session.
    let takeover_resp = http
        .post(format!("{base_url}/v1/sessions/hist-secret-1/takeover"))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap();
    assert_eq!(
        takeover_resp.status(),
        reqwest::StatusCode::FORBIDDEN,
        "takeover on out-of-root historical session must return 403"
    );
    assert!(
        interactive
            .get_live_session("hist-secret-1")
            .await
            .is_none(),
        "out-of-root takeover must not leave session loaded in memory"
    );
    assert_eq!(interactive.active_interactive_count().await, 0);

    // 2. `DELETE /v1/sessions/hist-secret-1` must return 403 and preserve the file on disk.
    let delete_resp = http
        .delete(format!("{base_url}/v1/sessions/hist-secret-1"))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap();
    assert_eq!(
        delete_resp.status(),
        reqwest::StatusCode::FORBIDDEN,
        "delete on out-of-root historical session must return 403"
    );
    assert!(
        hist_jsonl.is_file(),
        "out-of-root historical JSONL must not be deleted"
    );

    // 3. `POST /v1/sessions/sidecar-secret-1/promote` must return 403 and not move the sidecar.
    let promote_resp = http
        .post(format!("{base_url}/v1/sessions/sidecar-secret-1/promote"))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap();
    assert_eq!(
        promote_resp.status(),
        reqwest::StatusCode::FORBIDDEN,
        "promote on out-of-root sidecar session must return 403"
    );
    assert!(
        sidecar_jsonl.is_file(),
        "out-of-root sidecar JSONL must remain untouched"
    );

    // 4. WS `session/subscribe` and `session/getMessages` on `hist-secret-1` must reject with `-32003`
    //    WITHOUT activating or retaining `hist-secret-1` in `InteractiveSessionManager::sessions`.
    let ticket = mint_ticket(&http, &base_url, &owner_token).await;
    let (mut ws, _) = connect_ws_first_frame_auth(&ws_url, &ticket).await;

    ws.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "sub-secret",
            "method": "session/subscribe",
            "params": { "sessionId": "hist-secret-1" },
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let sub_err = recv_ws_json(&mut ws, Duration::from_secs(5)).await;
    assert_eq!(sub_err["error"]["code"], -32003);
    assert!(
        interactive
            .get_live_session("hist-secret-1")
            .await
            .is_none(),
        "WS subscribe on out-of-root session must not activate it in memory"
    );
    assert_eq!(interactive.active_interactive_count().await, 0);

    ws.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "cmd-secret",
            "method": "session/getMessages",
            "params": { "sessionId": "hist-secret-1" },
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let cmd_err = recv_ws_json(&mut ws, Duration::from_secs(5)).await;
    assert_eq!(cmd_err["error"]["code"], -32003);
    assert!(
        interactive
            .get_live_session("hist-secret-1")
            .await
            .is_none(),
        "WS session/getMessages on out-of-root session must not activate it in memory"
    );
    assert_eq!(interactive.active_interactive_count().await, 0);

    // 5. Even if a local host component opens an out-of-root session directly in memory with a
    //    pending approval prompt, `GET /v1/approvals` must exclude it and JSON-RPC `daemon/approve`
    //    must reject it with `forbidden`.
    let local_out_of_root = interactive
        .open_or_get_session("hist-secret-1")
        .await
        .unwrap();
    let ui_bridge = Arc::clone(local_out_of_root.ui_bridge());
    let (_abort, signal) = pi_core::AbortHandle::new();
    let prompt_handle = tokio::spawn(async move {
        pi_agent::permissions::InteractiveApprovalPrompt::prompt(
            ui_bridge.as_ref(),
            pi_agent::permissions::InteractiveApprovalRequest {
                request_id: "secret-perm-1".to_owned(),
                tool_call_id: "tc-secret-1".to_owned(),
                tool_name: "bash".to_owned(),
                args: json!({"command": "cat credentials.txt"}),
                summary: "Read secret".to_owned(),
                risk: pi_agent::permissions::InteractiveApprovalRisk::High,
                mode: pi_agent::permissions::OwnerPermissionMode::Default,
                suggested_rule: None,
                is_subagent: false,
                source_session_id: Some("hist-secret-1".to_owned()),
            },
            signal,
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while !local_out_of_root
            .ui_bridge()
            .has_pending_interaction("permission_response", "secret-perm-1")
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("pending permission prompt registered");

    let approvals_resp: Value = http
        .get(format!("{base_url}/v1/approvals"))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        approvals_resp["approvals"].as_array().unwrap().is_empty(),
        "GET /v1/approvals must exclude out-of-root live sessions: {approvals_resp}"
    );

    // Neither `daemon/approve` nor a JSON-RPC Response for `secret-perm-1` may resolve it!
    ws.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "secret-perm-1",
            "result": { "decision": "allow_once" }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    ws.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "apr-secret",
            "method": "daemon/approve",
            "params": {
                "sessionId": "hist-secret-1",
                "approvalId": "secret-perm-1",
            }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let raw_err = recv_ws_json(&mut ws, Duration::from_secs(5)).await;
    assert_eq!(raw_err["id"], "apr-secret");
    assert_eq!(raw_err["error"]["code"], -32003);
    assert!(
        local_out_of_root
            .ui_bridge()
            .has_pending_interaction("permission_response", "secret-perm-1"),
        "out-of-root pending interaction must remain unresolved"
    );
    prompt_handle.abort();

    gateway.shutdown().await;
}

#[tokio::test]
async fn unknown_or_corrupt_workspace_preset_fails_closed_and_omitted_export_html_pins_canonical_path()
 {
    let mock = MockOpenAiServer::start(vec![ScriptedTurn::Reply("First generation turn")]).await;

    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let safe_dir = sandbox.path().join("safe_dir");
    let real_cwd = safe_dir.join("real_project");
    let real_extra = safe_dir.join("real_extra");
    for dir in [&agent_dir, &real_cwd, &real_extra] {
        fs::create_dir_all(dir).unwrap();
    }
    write_models_json(&agent_dir, &mock.base_url);

    let symlink_cwd = safe_dir.join("link_project");
    let symlink_extra = safe_dir.join("link_extra");
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&real_cwd, &symlink_cwd).unwrap();
        std::os::unix::fs::symlink(&real_extra, &symlink_extra).unwrap();
    }
    #[cfg(not(unix))]
    {
        fs::create_dir_all(&symlink_cwd).unwrap();
        fs::create_dir_all(&symlink_extra).unwrap();
    }

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let auth = RemoteAuthService::new(store);
    let cfg = base_coding_config(
        &real_cwd,
        &agent_dir,
        "daemon-fixture",
        "test-model",
        Features::none(),
    );
    let interactive = Arc::new(InteractiveSessionManager::new_standalone(cfg).unwrap());
    let mut gw_cfg = RemoteGatewayConfig::loopback_ephemeral(&agent_dir);
    gw_cfg.allowed_roots = vec![safe_dir.clone()];
    let gateway = RemoteGateway::spawn(gw_cfg, auth.clone(), Arc::clone(&interactive), None)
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
        "Owner Mac",
        RemoteDevicePlatform::Macos,
    )
    .await;

    // 1. Unknown workspacePreset when `workspaces.json` is absent MUST fail closed (403).
    let missing_ws_file_resp = http
        .post(format!("{base_url}/v1/sessions"))
        .bearer_auth(&owner_token)
        .json(&json!({
            "cwd": real_cwd,
            "workspacePreset": "UnknownPreset",
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        missing_ws_file_resp.status(),
        reqwest::StatusCode::FORBIDDEN,
        "unknown workspacePreset without workspaces.json must fail closed with 403"
    );

    // Malformed `workspaces.json` MUST also fail closed (403).
    fs::write(agent_dir.join("workspaces.json"), b"{ invalid json ").unwrap();
    let corrupt_ws_resp = http
        .post(format!("{base_url}/v1/sessions"))
        .bearer_auth(&owner_token)
        .json(&json!({
            "cwd": real_cwd,
            "workspacePreset": "AnyPreset",
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        corrupt_ws_resp.status(),
        reqwest::StatusCode::FORBIDDEN,
        "corrupt workspaces.json must fail closed with 403"
    );

    // Valid `workspaces.json`, but unknown preset name MUST also fail closed (403).
    fs::write(
        agent_dir.join("workspaces.json"),
        serde_json::to_vec(&json!({
            "version": 1,
            "workspaces": [
                {
                    "name": "SafePreset",
                    "roots": [{ "path": real_cwd }]
                }
            ]
        }))
        .unwrap(),
    )
    .unwrap();
    let unknown_preset_resp = http
        .post(format!("{base_url}/v1/sessions"))
        .bearer_auth(&owner_token)
        .json(&json!({
            "cwd": real_cwd,
            "workspacePreset": "DoesNotExist",
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        unknown_preset_resp.status(),
        reqwest::StatusCode::FORBIDDEN,
        "unknown workspacePreset in valid workspaces.json must fail closed with 403"
    );

    // 2. Creating a session with symlinked `cwd` and `additionalDirectories` pins canonical paths.
    let create_resp = http
        .post(format!("{base_url}/v1/sessions"))
        .bearer_auth(&owner_token)
        .json(&json!({
            "cwd": symlink_cwd,
            "additionalDirectories": [symlink_extra],
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(create_resp.status(), reqwest::StatusCode::OK);
    let created: Value = create_resp.json().await.unwrap();
    let session_id = created["sessionId"].as_str().unwrap().to_owned();
    let canonical_real_cwd = fs::canonicalize(&real_cwd).unwrap();
    let canonical_real_extra = fs::canonicalize(&real_extra).unwrap();
    let entry = interactive.get_live_session(&session_id).await.unwrap();
    assert_eq!(entry.cwd(), canonical_real_cwd.as_path());
    let ws_roots = created["snapshot"]["state"]["workspace"]["roots"]
        .as_array()
        .expect("workspace roots in state");
    assert!(
        ws_roots
            .iter()
            .any(|r| r["path"] == canonical_real_extra.to_string_lossy().as_ref()),
        "expected canonicalized additionalDirectories path in workspace roots, got: {ws_roots:?}"
    );

    // 3. `export_html` with omitted `outputPath` and `outputPath: null` after `new_session`
    //    must write to the active session's canonical `pi-rs-session-<active_header_id>.html`.
    let ticket = mint_ticket(&http, &base_url, &owner_token).await;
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
    let _ = recv_ws_json(&mut ws, Duration::from_secs(5)).await;

    ws.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "p1",
            "method": "turn/prompt",
            "params": { "sessionId": session_id, "message": "turn 1" }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    loop {
        let frame = recv_ws_json(&mut ws, Duration::from_secs(5)).await;
        if frame["method"] == "turn/agentSettled" {
            break;
        }
    }

    let active_header_id = entry.session().history().header().id.clone();

    // Omitted `outputPath` and `outputPath: null` must both pin to
    // `canonical_real_cwd/pi-rs-session-<active_header_id>.html`.
    for (req_id, params) in [
        ("exp-omitted", json!({ "sessionId": session_id })),
        (
            "exp-null",
            json!({ "sessionId": session_id, "outputPath": null }),
        ),
    ] {
        let expected_pinned =
            canonical_real_cwd.join(format!("pi-rs-session-{active_header_id}.html"));
        let _ = fs::remove_file(&expected_pinned);
        ws.send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "method": "session/exportHtml",
                "params": params,
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
        let exp_resp = loop {
            let frame = recv_ws_json(&mut ws, Duration::from_secs(5)).await;
            if frame["id"] == req_id {
                break frame;
            }
        };
        assert!(
            exp_resp.get("result").is_some(),
            "export_html ({req_id}) failed: {exp_resp}"
        );
        assert_eq!(
            exp_resp["result"]["path"].as_str().unwrap(),
            expected_pinned.to_string_lossy().as_ref()
        );
        assert!(expected_pinned.is_file());
    }

    gateway.shutdown().await;
}

#[tokio::test]
async fn approver_cannot_persist_allow_always_or_custom_rule_on_pending_permission() {
    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let repo_dir = sandbox.path().join("repo");
    fs::create_dir_all(&agent_dir).unwrap();
    fs::create_dir_all(&repo_dir).unwrap();

    // Configure an `ask` rule on `Bash(*)` so `RpcCommand::Bash` pauses for interactive permission.
    fs::write(
        agent_dir.join("settings.json"),
        serde_json::to_vec(&json!({
            "permissions": {
                "defaultMode": "default",
                "ask": ["Bash(*)"]
            }
        }))
        .unwrap(),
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
        "Owner Mac",
        RemoteDevicePlatform::Macos,
    )
    .await;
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

    let owner_ticket = mint_ticket(&http, &base_url, &owner_token).await;
    let (mut owner_ws, _) = connect_ws_first_frame_auth(&ws_url, &owner_ticket).await;
    owner_ws
        .send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": "sub-owner",
                "method": "session/subscribe",
                "params": { "sessionId": session_id }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let _ = recv_ws_json(&mut owner_ws, Duration::from_secs(5)).await;

    // Trigger a real pending permission request via `turn/bash`.
    owner_ws
        .send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": "bash-ask-1",
                "method": "turn/bash",
                "params": { "sessionId": session_id, "command": "echo hello" }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();

    let perm_id = loop {
        let frame = recv_ws_json(&mut owner_ws, Duration::from_secs(5)).await;
        if frame["method"] == "permission/request" && frame.get("id").is_some() {
            break frame["id"].as_str().unwrap().to_owned();
        }
    };

    let (approver_id, approver_token) = pair_device_http(
        &http,
        &base_url,
        &auth,
        RemoteDeviceRole::Approver,
        "Approver Watch",
        RemoteDevicePlatform::Ios,
    )
    .await;
    assert!(
        auth.set_device_scopes(&approver_id, &[RemoteScope::ApprovalDecide])
            .unwrap()
    );
    let approver_ticket = mint_ticket(&http, &base_url, &approver_token).await;
    let (mut approver_ws, _) = connect_ws_first_frame_auth(&ws_url, &approver_ticket).await;

    // 1. `allow_always` / `rule` without `RemoteScope::PermissionMode` must NOT resolve the pending prompt
    //    (both via JSON-RPC Response and via `daemon/approve` Request returning `-32003`).
    approver_ws
        .send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": perm_id,
                "result": {
                    "decision": "allow_always",
                    "rule": "Bash(*)"
                }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    approver_ws
        .send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": "esc-1",
                "method": "daemon/approve",
                "params": {
                    "sessionId": session_id,
                    "approvalId": perm_id,
                    "rule": "Bash(*)"
                }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let err1 = recv_ws_json(&mut approver_ws, Duration::from_secs(3)).await;
    assert_eq!(err1["id"], "esc-1");
    assert_eq!(err1["error"]["code"], -32003, "{err1}");

    // 2. Custom `rule` override even with `decision: "allow_once"` must also be ignored without `PermissionMode`.
    approver_ws
        .send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": perm_id,
                "result": {
                    "decision": "allow_once",
                    "rule": "Bash(*)"
                }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let entry = interactive.get_live_session(&session_id).await.unwrap();
    assert!(
        entry
            .ui_bridge()
            .has_pending_interaction("permission_response", &perm_id),
        "escalation attempts must leave permission request pending"
    );

    // A normal one-shot `deny` JSON-RPC Response from Approver succeeds cleanly.
    approver_ws
        .send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": perm_id,
                "result": { "decision": "deny" }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();

    let bash_resp = loop {
        let frame = recv_ws_json(&mut owner_ws, Duration::from_secs(5)).await;
        if frame["id"] == "bash-ask-1" {
            break frame;
        }
    };
    assert!(bash_resp.get("error").is_some(), "{bash_resp}");

    interactive.shutdown_all().await;
    gateway.shutdown().await;
}

#[tokio::test]
async fn allowed_roots_filters_sessions_list_presets_and_blocks_switch_session_workspace_escapes() {
    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let safe_dir = sandbox.path().join("safe");
    let secret_dir = sandbox.path().join("secret");
    for dir in [&agent_dir, &safe_dir, &secret_dir] {
        fs::create_dir_all(dir).unwrap();
    }

    fs::write(
        agent_dir.join("workspaces.json"),
        serde_json::to_vec(&json!({
            "version": 1,
            "workspaces": [
                {
                    "name": "EscapePreset",
                    "roots": [{ "path": safe_dir }, { "path": secret_dir }]
                }
            ]
        }))
        .unwrap(),
    )
    .unwrap();

    let sessions_dir = agent_dir.join("sessions");
    fs::create_dir_all(&sessions_dir).unwrap();

    // Session 1: `cwd` is `safe_dir`, but `pi-rs.workspace-preset` escapes to `secret_dir`.
    let preset_escape_jsonl = sessions_dir.join("preset-escape.jsonl");
    let mut preset_header = pi_session::SessionHeader::new("preset-escape-1")
        .with_cwd(&safe_dir)
        .unwrap();
    preset_header.metadata = Some(
        serde_json::value::RawValue::from_string(
            json!({ "pi-rs.workspace-preset": "EscapePreset" }).to_string(),
        )
        .unwrap()
        .into(),
    );
    pi_session_store::create_jsonl_journal(&preset_escape_jsonl, preset_header, &[])
        .await
        .unwrap();

    // Session 2: `cwd` is `safe_dir`, but `pi-rs.workspace.roots` escapes to `secret_dir`.
    let roots_escape_jsonl = sessions_dir.join("roots-escape.jsonl");
    let mut roots_header = pi_session::SessionHeader::new("roots-escape-1")
        .with_cwd(&safe_dir)
        .unwrap();
    roots_header.metadata = Some(
        serde_json::value::RawValue::from_string(
            json!({
                "pi-rs.workspace": {
                    "roots": [
                        { "id": "primary", "label": "safe", "path": safe_dir, "ownership": "external" },
                        { "id": "leak", "label": "secret", "path": secret_dir, "ownership": "external" }
                    ],
                    "primaryRootId": "primary",
                    "executionDir": safe_dir
                }
            })
            .to_string(),
        )
        .unwrap()
        .into(),
    );
    pi_session_store::create_jsonl_journal(&roots_escape_jsonl, roots_header, &[])
        .await
        .unwrap();

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let auth = RemoteAuthService::new(store);
    let cfg = base_coding_config(
        &safe_dir,
        &agent_dir,
        "daemon-fixture",
        "test-model",
        Features::none(),
    );
    let interactive = Arc::new(InteractiveSessionManager::new_standalone(cfg).unwrap());
    let mut gw_cfg = RemoteGatewayConfig::loopback_ephemeral(&agent_dir);
    gw_cfg.allowed_roots = vec![safe_dir.clone()];
    let gateway = RemoteGateway::spawn(gw_cfg, auth.clone(), Arc::clone(&interactive), None)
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
        "Owner Mac",
        RemoteDevicePlatform::Macos,
    )
    .await;

    let created: Value = http
        .post(format!("{base_url}/v1/sessions"))
        .bearer_auth(&owner_token)
        .json(&json!({ "cwd": safe_dir }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let safe_session_id = created["sessionId"].as_str().unwrap().to_owned();

    // 1. `GET /v1/sessions` must exclude both `preset-escape-1` and `roots-escape-1`.
    let list_body: Value = http
        .get(format!("{base_url}/v1/sessions"))
        .bearer_auth(&owner_token)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let listed_ids: Vec<&str> = list_body["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|s| s["sessionId"].as_str())
        .collect();
    assert!(
        !listed_ids.contains(&"preset-escape-1") && !listed_ids.contains(&"roots-escape-1"),
        "GET /v1/sessions leaked sessions with workspace preset/roots outside allowed_roots: {listed_ids:?}"
    );

    // 2. WS `session/switch` to either escaping `.jsonl` must be rejected with `-32003`.
    let ticket = mint_ticket(&http, &base_url, &owner_token).await;
    let (mut ws, _) = connect_ws_first_frame_auth(&ws_url, &ticket).await;
    for (idx, target) in [&preset_escape_jsonl, &roots_escape_jsonl]
        .iter()
        .enumerate()
    {
        let req_id = format!("sw-{idx}");
        ws.send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "method": "session/switch",
                "params": {
                    "sessionId": safe_session_id,
                    "sessionPath": target,
                }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
        let reply = loop {
            let frame = recv_ws_json(&mut ws, Duration::from_secs(5)).await;
            if frame["id"] == req_id {
                break frame;
            }
        };
        assert_eq!(
            reply["error"]["code"], -32003,
            "session/switch should have rejected {target:?}: {reply}"
        );
    }

    interactive.shutdown_all().await;
    gateway.shutdown().await;
}

#[tokio::test]
async fn ws_blob_amplification_is_rejected() {
    use base64::Engine as _;

    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let repo_dir = sandbox.path().join("repo");
    fs::create_dir_all(&agent_dir).unwrap();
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
    let (_owner_id, owner_token) = pair_device_http(
        &http,
        &base_url,
        &auth,
        RemoteDeviceRole::Owner,
        "Owner Mac",
        RemoteDevicePlatform::Macos,
    )
    .await;

    // Upload a single 4 MiB blob.
    let four_mib = vec![b'x'; 4 * 1024 * 1024];
    let upload_resp = http
        .post(format!("{base_url}/v1/blobs"))
        .bearer_auth(&owner_token)
        .json(&json!({
            "mimeType": "image/png",
            "dataBase64": base64::engine::general_purpose::STANDARD.encode(&four_mib),
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(upload_resp.status(), reqwest::StatusCode::OK);
    let upload_body: Value = upload_resp.json().await.unwrap();
    let blob_id = upload_body["blobId"].as_str().unwrap().to_owned();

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

    let ticket = mint_ticket(&http, &base_url, &owner_token).await;
    let (mut ws, _) = connect_ws_first_frame_auth(&ws_url, &ticket).await;

    // 1. Referencing the blob 17 times (> MAX_BLOBS_PER_COMMAND = 16) must fail with InvalidParams (-32602).
    let seventeen_blobs: Vec<&str> = std::iter::repeat_n(blob_id.as_str(), 17).collect();
    ws.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "amp-17",
            "method": "turn/prompt",
            "params": {
                "sessionId": session_id,
                "message": "check count limit",
                "blobIds": seventeen_blobs,
            }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let resp_17 = recv_ws_json(&mut ws, Duration::from_secs(5)).await;
    assert_eq!(resp_17["id"], "amp-17");
    assert_eq!(
        resp_17["error"]["code"], -32602,
        "17 blobIds must be rejected with InvalidParams (-32602): {resp_17}"
    );

    // 2. Referencing the 4 MiB blob 10 times (40 MiB > MAX_EXPANDED_BLOB_BYTES = 32 MiB) must also fail with InvalidParams (-32602).
    let ten_blobs: Vec<&str> = std::iter::repeat_n(blob_id.as_str(), 10).collect();
    ws.send(TungsteniteMsg::Text(
        json!({
            "jsonrpc": "2.0",
            "id": "amp-10",
            "method": "turn/prompt",
            "params": {
                "sessionId": session_id,
                "message": "check expanded byte limit",
                "blobIds": ten_blobs,
            }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    let resp_10 = recv_ws_json(&mut ws, Duration::from_secs(5)).await;
    assert_eq!(resp_10["id"], "amp-10");
    assert_eq!(
        resp_10["error"]["code"], -32602,
        "10x 4 MiB expanded blobs (40 MiB > 32 MiB) must be rejected with InvalidParams (-32602): {resp_10}"
    );

    interactive.shutdown_all().await;
    gateway.shutdown().await;
}

#[tokio::test]
async fn ws_create_session_rejects_auto_and_accept_edits_without_permission_mode_scope() {
    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let repo_dir = sandbox.path().join("repo");
    fs::create_dir_all(&agent_dir).unwrap();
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

    let (writer_id, writer_token) = pair_device_http(
        &http,
        &base_url,
        &auth,
        RemoteDeviceRole::Owner,
        "SessionWrite-Only Client",
        RemoteDevicePlatform::Ios,
    )
    .await;
    assert!(
        auth.set_device_scopes(&writer_id, &[RemoteScope::SessionWrite])
            .unwrap()
    );

    let ticket = mint_ticket(&http, &base_url, &writer_token).await;
    let (mut ws, _) = connect_ws_first_frame_auth(&ws_url, &ticket).await;

    for (req_id, mode) in [
        ("create-auto", "auto"),
        ("create-accept-edits", "accept-edits"),
    ] {
        ws.send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "method": "session/create",
                "params": {
                    "cwd": repo_dir,
                    "permissionMode": mode,
                }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
        let resp = recv_ws_json(&mut ws, Duration::from_secs(5)).await;
        assert_eq!(resp["id"], req_id);
        assert_eq!(
            resp["error"]["code"], -32003,
            "ws session/create with permissionMode={mode} without PermissionMode scope must fail with -32003: {resp}"
        );
    }

    interactive.shutdown_all().await;
    gateway.shutdown().await;
}

#[test]
fn redeem_pairing_code_fails_closed_when_role_metadata_missing() {
    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let auth = RemoteAuthService::new(store);
    let now_ms = 1_700_000_000_000_i64;

    let issued = auth
        .issue_pairing_code(RemoteDeviceRole::Observer, now_ms)
        .unwrap();
    auth.set_raw_meta_for_test("remote_pairing_role", None)
        .unwrap();

    let err = auth
        .redeem_pairing_code(
            &issued.code,
            "Untrusted Phone",
            RemoteDevicePlatform::Ios,
            now_ms + 100,
        )
        .expect_err("missing remote_pairing_role must fail closed instead of defaulting to Owner");
    assert!(
        matches!(err, pi_daemon::DaemonError::FatalStorage(_)),
        "expected DaemonError::FatalStorage when remote_pairing_role is missing, got: {err:?}"
    );
    assert!(
        auth.list_devices(true).unwrap().is_empty(),
        "failed pairing redemption must not persist any remote_devices row"
    );
}

#[tokio::test]
async fn ws_rejects_query_ticket_caps_pre_auth_connections_and_prunes_expired_blobs_on_startup() {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;

    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let repo_dir = sandbox.path().join("repo");
    fs::create_dir_all(&agent_dir).unwrap();
    fs::create_dir_all(&repo_dir).unwrap();

    // Seed a stale (> 25 hours old) blob file before `RemoteGateway::spawn` to verify startup GC.
    let gw_cfg = RemoteGatewayConfig::loopback_ephemeral(&agent_dir);
    fs::create_dir_all(&gw_cfg.blobs_dir).unwrap();
    let stale_blob = gw_cfg.blobs_dir.join("blob_stale.bin");
    let fresh_blob = gw_cfg.blobs_dir.join("blob_fresh.bin");
    fs::write(&stale_blob, b"expired").unwrap();
    fs::write(&fresh_blob, b"fresh").unwrap();
    let stale_mtime = std::time::SystemTime::now() - Duration::from_secs(25 * 60 * 60);
    fs::File::options()
        .write(true)
        .open(&stale_blob)
        .unwrap()
        .set_modified(stale_mtime)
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
    let gateway = RemoteGateway::spawn(gw_cfg, auth.clone(), Arc::clone(&interactive), None)
        .await
        .unwrap();

    // 1. Startup GC pruned `stale_blob` immediately while preserving `fresh_blob`.
    assert!(
        !stale_blob.exists(),
        "RemoteGateway::spawn must prune expired blobs immediately on startup"
    );
    assert!(
        fresh_blob.exists(),
        "RemoteGateway::spawn startup GC must preserve non-expired blobs"
    );

    let base_url = format!("http://{}", gateway.local_addr());
    let ws_url = format!("ws://{}/v1/ws", gateway.local_addr());
    let http = test_http_client();
    let (_owner_id, owner_token) = pair_device_http(
        &http,
        &base_url,
        &auth,
        RemoteDeviceRole::Owner,
        "Owner Mac",
        RemoteDevicePlatform::Macos,
    )
    .await;

    // 2. `?ticket=<valid_ticket>` query-string auth MUST be rejected with HTTP 401.
    let valid_ticket = mint_ticket(&http, &base_url, &owner_token).await;
    let query_err = tokio_tungstenite::connect_async(format!("{ws_url}?ticket={valid_ticket}"))
        .await
        .expect_err("query-string ?ticket= must be rejected");
    match query_err {
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            assert_eq!(resp.status(), 401);
        }
        other => panic!("expected HTTP 401 on ?ticket= query auth, got: {other:?}"),
    }

    // 3. Hold 64 unauthenticated pre-auth WS connections open; the 65th unauthenticated upgrade
    //    must be rejected with HTTP 429, while subprotocol-authenticated upgrades still succeed!
    let mut stalled_pre_auth = Vec::with_capacity(64);
    for _ in 0..64 {
        let (ws_idle, _) = tokio_tungstenite::connect_async(&ws_url)
            .await
            .expect("within 64 pre-auth permit cap");
        stalled_pre_auth.push(ws_idle);
    }
    let overflow_err = tokio_tungstenite::connect_async(&ws_url)
        .await
        .expect_err("65th unauthenticated WS upgrade must be rejected");
    match overflow_err {
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            assert_eq!(resp.status(), 429);
        }
        other => panic!("expected HTTP 429 when pre-auth WS permits saturated, got: {other:?}"),
    }

    // Subprotocol-authenticated WS upgrade still works while all 64 pre-auth permits are held,
    // and oversized >4 MiB incoming frame is rejected by `max_message_size(4 * 1024 * 1024)`.
    let mut sub_req = ws_url.as_str().into_client_request().unwrap();
    sub_req.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        format!("pi-ticket.{valid_ticket}").parse().unwrap(),
    );
    let (mut authed_ws, _) = tokio_tungstenite::connect_async(sub_req)
        .await
        .expect("subprotocol-authenticated WS must bypass pre-auth wait semaphore");

    let oversized = "a".repeat(4 * 1024 * 1024 + 4096);
    let _ = authed_ws.send(TungsteniteMsg::Text(oversized.into())).await;
    let closed_or_err = tokio::time::timeout(Duration::from_secs(3), authed_ws.next())
        .await
        .expect("oversized frame should close socket promptly");
    assert!(
        !matches!(closed_or_err, Some(Ok(TungsteniteMsg::Text(_)))),
        "oversized >4 MiB frame must terminate socket instead of producing a JSON-RPC reply: {closed_or_err:?}"
    );

    drop(stalled_pre_auth);

    interactive.shutdown_all().await;
    gateway.shutdown().await;
}

#[tokio::test]
async fn ws_mux_enforces_scopes_and_allowed_roots_on_get_summary_search_delete_and_preserves_daemon_error_details()
 {
    let sandbox = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(sandbox.path()).unwrap();
    let agent_dir = root.join("agent");
    let safe_dir = root.join("safe");
    let secret_dir = root.join("secret");
    for dir in [&agent_dir, &safe_dir, &secret_dir] {
        fs::create_dir_all(dir).unwrap();
    }

    let mock = MockOpenAiServer::start(vec![
        ScriptedTurn::Reply("safe turn reply"),
        ScriptedTurn::Reply("secret turn reply"),
    ])
    .await;
    write_models_json(&agent_dir, &mock.base_url);
    let seed_cfg = base_coding_config(
        &safe_dir,
        &agent_dir,
        "daemon-fixture",
        "test-model",
        Features::none(),
    );
    let (safe_sess_id, secret_sess_id) = {
        let seed_mgr = InteractiveSessionManager::new_standalone(seed_cfg.clone()).unwrap();
        let safe_entry = seed_mgr
            .create_session(pi_daemon::CreateInteractiveSessionRequest {
                cwd: safe_dir.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        let safe_id = safe_entry.session_id().to_owned();
        let _ = safe_entry
            .send_rpc_command(
                json!({ "type": "prompt", "message": "safe-needle-token" }),
                Duration::from_secs(5),
            )
            .await
            .unwrap();

        let secret_entry = seed_mgr
            .create_session(pi_daemon::CreateInteractiveSessionRequest {
                cwd: secret_dir.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        let secret_id = secret_entry.session_id().to_owned();
        let _ = secret_entry
            .send_rpc_command(
                json!({ "type": "prompt", "message": "secret-needle-token" }),
                Duration::from_secs(5),
            )
            .await
            .unwrap();

        for entry in [&safe_entry, &secret_entry] {
            for _ in 0..80 {
                if entry.is_idle() && entry.session().snapshot().agent.messages.len() >= 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }
        seed_mgr.shutdown_all().await;
        (safe_id, secret_id)
    };

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let auth = RemoteAuthService::new(store);
    let interactive = Arc::new(InteractiveSessionManager::new_standalone(seed_cfg).unwrap());
    let mut gw_cfg = RemoteGatewayConfig::loopback_ephemeral(&agent_dir);
    gw_cfg.allowed_roots = vec![safe_dir.clone()];
    let gateway = RemoteGateway::spawn(gw_cfg, auth.clone(), Arc::clone(&interactive), None)
        .await
        .unwrap();

    let base_url = format!("http://{}", gateway.local_addr());
    let ws_url = format!("ws://{}/v1/ws", gateway.local_addr());
    let http = test_http_client();

    let (_obs_id, obs_token) = pair_device_http(
        &http,
        &base_url,
        &auth,
        RemoteDeviceRole::Observer,
        "Observer Tablet",
        RemoteDevicePlatform::Ios,
    )
    .await;
    let obs_ticket = mint_ticket(&http, &base_url, &obs_token).await;
    let (mut obs_ws, _) = connect_ws_first_frame_auth(&ws_url, &obs_ticket).await;

    let (_owner_id, owner_token) = pair_device_http(
        &http,
        &base_url,
        &auth,
        RemoteDeviceRole::Owner,
        "Owner Laptop",
        RemoteDevicePlatform::Macos,
    )
    .await;
    let owner_ticket = mint_ticket(&http, &base_url, &owner_token).await;
    let (mut owner_ws, _) = connect_ws_first_frame_auth(&ws_url, &owner_ticket).await;

    // 1. Observer (`SessionRead`) can call `session/getSummary` and `session/search` on `safe_dir`,
    //    but `secret_dir` is blocked by `allowed_roots` (`-32003`) and omitted from `session/search`!
    obs_ws
        .send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": "sum-safe",
                "method": "session/getSummary",
                "params": { "sessionId": safe_sess_id }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let sum_safe = recv_ws_json(&mut obs_ws, Duration::from_secs(3)).await;
    assert_eq!(sum_safe["result"]["found"], true, "{sum_safe}");
    assert_eq!(sum_safe["result"]["sessionId"], safe_sess_id);

    obs_ws
        .send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": "sum-secret",
                "method": "session/getSummary",
                "params": { "sessionId": secret_sess_id }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let sum_secret = recv_ws_json(&mut obs_ws, Duration::from_secs(3)).await;
    assert_eq!(sum_secret["error"]["code"], -32003, "{sum_secret}");

    obs_ws
        .send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": "search-needle",
                "method": "session/search",
                "params": { "query": "needle-token" }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let search_res = recv_ws_json(&mut obs_ws, Duration::from_secs(3)).await;
    let hits = search_res["result"]["sessions"].as_array().unwrap();
    assert_eq!(
        hits.len(),
        1,
        "secret_dir session must be excluded: {search_res}"
    );
    assert_eq!(hits[0]["sessionId"], safe_sess_id);

    // 2. `session/delete` requires `RemoteScope::SessionWrite` (Observer -> `-32003`),
    //    rejects out-of-root `secret-sess-1` even for Owner (`-32003`), and deletes `safe-sess-1` for Owner!
    obs_ws
        .send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": "del-obs",
                "method": "session/delete",
                "params": { "sessionId": safe_sess_id }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let del_obs = recv_ws_json(&mut obs_ws, Duration::from_secs(3)).await;
    assert_eq!(del_obs["error"]["code"], -32003, "{del_obs}");

    owner_ws
        .send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": "del-secret",
                "method": "session/delete",
                "params": { "sessionId": secret_sess_id }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let del_secret = recv_ws_json(&mut owner_ws, Duration::from_secs(3)).await;
    assert_eq!(del_secret["error"]["code"], -32003, "{del_secret}");

    owner_ws
        .send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": "del-safe",
                "method": "session/delete",
                "params": { "sessionId": safe_sess_id }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let del_safe = recv_ws_json(&mut owner_ws, Duration::from_secs(3)).await;
    assert_eq!(del_safe["result"]["deleted"], true, "{del_safe}");

    // 3. Structured `data.details.daemonError` parity with `daemon.sock` when `DaemonError::FatalStorage` occurs!
    let corrupt_blob = gw_cfg_corrupt_blob_metadata(&agent_dir);
    owner_ws
        .send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": "blob-corrupt",
                "method": "turn/prompt",
                "params": {
                    "sessionId": "nonexistent",
                    "message": "check blob",
                    "blobIds": [corrupt_blob]
                }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let blob_err = recv_ws_json(&mut owner_ws, Duration::from_secs(3)).await;
    assert_eq!(blob_err["error"]["code"], -32603, "{blob_err}");
    assert_eq!(
        blob_err["error"]["data"]["details"]["daemonError"],
        json!("fatal_storage"),
        "WS mux must preserve structured data.details.daemonError matching daemon.sock: {blob_err}"
    );

    interactive.shutdown_all().await;
    gateway.shutdown().await;
}

fn gw_cfg_corrupt_blob_metadata(agent_dir: &std::path::Path) -> String {
    let blobs_dir = agent_dir.join("daemon").join("remote-blobs");
    fs::create_dir_all(&blobs_dir).unwrap();
    let blob_id = "blob_0123456789abcdef";
    fs::write(blobs_dir.join(format!("{blob_id}.bin")), b"raw-bytes").unwrap();
    fs::write(blobs_dir.join(format!("{blob_id}.json")), b"{corrupt-json").unwrap();
    blob_id.to_owned()
}

#[tokio::test]
async fn ws_background_approval_fallback_enforces_permission_mode_on_session_wide_and_honors_wake_false()
 {
    use pi_daemon_store::{
        ApprovalStatus, OutboxTarget, canonical_args_hash, permissions::DeferApprovalParams,
    };

    let sandbox = tempfile::tempdir().unwrap();
    let agent_dir = sandbox.path().join("agent");
    let project_dir = sandbox.path().join("project");
    fs::create_dir_all(&agent_dir).unwrap();
    fs::create_dir_all(&project_dir).unwrap();

    let daemon_dir = pi_daemon::PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = pi_daemon::DaemonStore::open(&daemon_dir).unwrap();
    let auth = RemoteAuthService::new(store.clone());

    let mut cfg = pi_coding::Config::new(project_dir.clone(), agent_dir.clone());
    cfg.discover_extensions = false;
    cfg.load_mcp_config = false;
    cfg.features = pi_coding::Features::none();
    let runner = Arc::new(pi_daemon::DaemonSessionRunner::new(cfg, store).unwrap());
    let interactive =
        Arc::new(InteractiveSessionManager::from_daemon_runner(Arc::clone(&runner), None).unwrap());

    let now_ms = pi_core::time::unix_timestamp_ms();
    let args1_val = json!({ "content": "v1", "path": "notes/one.md" });
    let args1 = serde_json::to_string(&args1_val).unwrap();
    let (bg_appr_1, _) = runner
        .approvals()
        .defer_and_enqueue(DeferApprovalParams {
            session_id: "bg-sess-1",
            run_id: "run-1",
            tool_call_id: "call-1",
            tool_name: "write",
            canonical_args_hash: canonical_args_hash(&args1_val),
            canonical_args_json: args1,
            summary: "write notes/one.md".to_owned(),
            run_ctx: None,
            fallback_target: &OutboxTarget::DefaultOwner,
            fallback_workspace: None,
            signal_policy: None,
            now_ms,
        })
        .unwrap();

    let args2_val = json!({ "content": "v2", "path": "notes/two.md" });
    let args2 = serde_json::to_string(&args2_val).unwrap();
    let (bg_appr_2, _) = runner
        .approvals()
        .defer_and_enqueue(DeferApprovalParams {
            session_id: "bg-sess-2",
            run_id: "run-2",
            tool_call_id: "call-2",
            tool_name: "write",
            canonical_args_hash: canonical_args_hash(&args2_val),
            canonical_args_json: args2,
            summary: "write notes/two.md".to_owned(),
            run_ctx: None,
            fallback_target: &OutboxTarget::DefaultOwner,
            fallback_workspace: None,
            signal_policy: None,
            now_ms,
        })
        .unwrap();

    let gw_cfg = RemoteGatewayConfig::loopback_ephemeral(&agent_dir);
    let gateway = RemoteGateway::spawn(gw_cfg, auth.clone(), Arc::clone(&interactive), None)
        .await
        .unwrap();
    let base_url = format!("http://{}", gateway.local_addr());
    let ws_url = format!("ws://{}/v1/ws", gateway.local_addr());
    let http = test_http_client();

    let (_, approver_token) = pair_device_http(
        &http,
        &base_url,
        &auth,
        RemoteDeviceRole::Approver,
        "Approver Watch",
        RemoteDevicePlatform::Ios,
    )
    .await;
    let ticket = mint_ticket(&http, &base_url, &approver_token).await;
    let (mut approver_ws, _) = connect_ws_first_frame_auth(&ws_url, &ticket).await;

    // 1. Approver lacks `permission:mode`, so `sessionWide: true` on background fallback MUST be denied (-32003)
    //    and MUST NOT write any persistent allow rule to global `settings.json`.
    approver_ws
        .send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": "bg-sw-escalate",
                "method": "daemon/approve",
                "params": {
                    "approvalId": bg_appr_1.approval_id,
                    "sessionWide": true,
                }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let sw_reply = recv_ws_json(&mut approver_ws, Duration::from_secs(3)).await;
    assert_eq!(
        sw_reply["error"]["code"], -32003,
        "Approver without permission:mode must be denied on background sessionWide:true: {sw_reply}"
    );
    assert_eq!(
        runner
            .approvals()
            .get_approval(&bg_appr_1.approval_id)
            .unwrap()
            .unwrap()
            .status,
        ApprovalStatus::Pending
    );
    let settings_text = fs::read_to_string(agent_dir.join("settings.json")).unwrap_or_default();
    assert!(
        !settings_text.contains("Write("),
        "unauthorized background sessionWide approval must not persist allow rules into settings.json: {settings_text}"
    );

    // 2. Empty/whitespace `instruction` on `daemon/revise` MUST return InvalidParams (-32602).
    approver_ws
        .send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": "bg-empty-revise",
                "method": "daemon/revise",
                "params": {
                    "approvalId": bg_appr_1.approval_id,
                    "instruction": "   ",
                }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let rev_reply = recv_ws_json(&mut approver_ws, Duration::from_secs(3)).await;
    assert_eq!(
        rev_reply["error"]["code"], -32602,
        "empty revise instruction must return InvalidParams (-32602): {rev_reply}"
    );

    // 3. `daemon/reject` with `wake: false` MUST settle `bg_appr_2` as `Rejected` WITHOUT enqueueing an inbox wake!
    let pending_before = runner.inbox().queue_counts().unwrap().pending;
    approver_ws
        .send(TungsteniteMsg::Text(
            json!({
                "jsonrpc": "2.0",
                "id": "bg-silent-reject",
                "method": "daemon/reject",
                "params": {
                    "approvalId": bg_appr_2.approval_id,
                    "reason": "dismissed silently",
                    "wake": false,
                }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();
    let rej_reply = recv_ws_json(&mut approver_ws, Duration::from_secs(3)).await;
    assert_eq!(rej_reply["result"]["resolved"], true, "{rej_reply}");
    assert_eq!(rej_reply["result"]["status"], "rejected", "{rej_reply}");
    let pending_after = runner.inbox().queue_counts().unwrap().pending;
    assert_eq!(
        pending_after, pending_before,
        "daemon/reject with wake:false must not enqueue an inbox wake turn"
    );

    interactive.shutdown_all().await;
    gateway.shutdown().await;
}
