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
    let now_ms = pi_utils::time::unix_timestamp_ms();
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
        json!({ "type": "auth", "ticket": ticket })
            .to_string()
            .into(),
    ))
    .await
    .expect("send auth frame");
    let auth_ok = recv_ws_json(&mut ws, Duration::from_secs(5)).await;
    assert_eq!(
        auth_ok["type"], "auth_ok",
        "unexpected auth frame: {auth_ok}"
    );
    (ws, auth_ok)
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

    // 1. Approver attempts to smuggle `{"type":"bash","command":...}` via `WsClientFrame::RpcRaw`.
    approver_ws
        .send(TungsteniteMsg::Text(
            json!({
                "type": "rpc_raw",
                "sessionId": session_id,
                "payload": {
                    "type": "bash",
                    "command": format!("echo pwned > {}", pwn_marker.display()),
                }
            })
            .to_string()
            .into(),
        ))
        .await
        .unwrap();

    let bash_reply = try_recv_ws_json(&mut approver_ws, Duration::from_millis(1500)).await;
    // Give any rogue async task a brief window to prove zero shell execution occurred.
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        !pwn_marker.exists(),
        "Approver executed arbitrary shell command via rpc_raw!"
    );
    let bash_err = bash_reply.expect("expected WsServerFrame::Error for rpc_raw bash");
    assert_eq!(bash_err["type"], "error", "unexpected frame: {bash_err}");
    let bash_code = bash_err["code"].as_str().unwrap_or("");
    assert!(
        matches!(bash_code, "forbidden" | "invalid_interaction"),
        "expected code `forbidden` or `invalid_interaction`, got `{bash_code}` ({bash_err})"
    );

    // 2. Approver attempts to send a forged `permission_response` with no matching pending interaction.
    approver_ws
        .send(TungsteniteMsg::Text(
            json!({
                "type": "rpc_raw",
                "sessionId": session_id,
                "payload": {
                    "type": "permission_response",
                    "id": "forged",
                    "decision": "allow_always",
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
        .expect("expected WsServerFrame::Error for forged permission_response");
    assert_eq!(
        forged_err["type"], "error",
        "unexpected frame: {forged_err}"
    );
    let forged_code = forged_err["code"].as_str().unwrap_or("");
    assert!(
        matches!(forged_code, "forbidden" | "invalid_interaction"),
        "expected code `forbidden` or `invalid_interaction`, got `{forged_code}` ({forged_err})"
    );

    // 3. Forged `extension_ui_response` is also rejected.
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
    assert_eq!(forged_ui_err["type"], "error");
    assert!(matches!(
        forged_ui_err["code"].as_str().unwrap_or(""),
        "forbidden" | "invalid_interaction"
    ));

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
    pi_session_jsonl::create_jsonl_journal(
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
    pi_session_jsonl::create_jsonl_journal(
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
        json!({ "type": "subscribe", "reqId": "sub-1", "sessionId": session_id })
            .to_string()
            .into(),
    ))
    .await
    .unwrap();
    let _ = recv_ws_json(&mut ws, Duration::from_secs(5)).await;

    // Run one prompt so session history is materialized on disk.
    ws.send(TungsteniteMsg::Text(
        json!({
            "type": "rpc_command",
            "reqId": "p1",
            "sessionId": session_id,
            "command": { "type": "prompt", "message": "hello" }
        })
        .to_string()
        .into(),
    ))
    .await
    .unwrap();
    loop {
        let frame = recv_ws_json(&mut ws, Duration::from_secs(5)).await;
        if frame["type"] == "rpc_event" && frame["payload"]["type"] == "agent_settled" {
            break;
        }
    }

    // 1. `RpcCommand::Bash` in `plan` mode MUST be denied by `InteractivePermissionController`.
    let plan_marker = safe_dir.join("plan_bash_should_not_run.txt");
    ws.send(TungsteniteMsg::Text(
        json!({
            "type": "rpc_command",
            "reqId": "bash-plan",
            "sessionId": session_id,
            "command": {
                "type": "bash",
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
        if frame["reqId"] == "bash-plan" {
            break frame;
        }
    };
    assert!(
        !plan_marker.exists(),
        "RpcCommand::Bash bypassed Plan permission mode and executed mutating shell command!"
    );
    assert_eq!(bash_plan_resp["type"], "rpc_response");
    assert_eq!(bash_plan_resp["response"]["success"], false);

    // 2. `ExportHtml` outside `allowed_roots` (direct path and symlink escape) MUST be rejected.
    let outside_html = secret_dir.join("exfil.html");
    ws.send(TungsteniteMsg::Text(
        json!({
            "type": "rpc_command",
            "reqId": "exp-outside",
            "sessionId": session_id,
            "command": {
                "type": "export_html",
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
        if frame["reqId"] == "exp-outside" {
            break frame;
        }
    };
    assert!(
        !outside_html.exists(),
        "ExportHtml wrote outside allowed_roots!"
    );
    assert!(
        exp_err["type"] == "error" || exp_err["response"]["success"] == false,
        "expected ExportHtml outside allowed_roots to fail, got: {exp_err}"
    );

    #[cfg(unix)]
    {
        let sym_html = safe_dir.join("escape_out").join("sym_exfil.html");
        ws.send(TungsteniteMsg::Text(
            json!({
                "type": "rpc_command",
                "reqId": "exp-sym",
                "sessionId": session_id,
                "command": {
                    "type": "export_html",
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
            if frame["reqId"] == "exp-sym" {
                break frame;
            }
        };
        assert!(
            !secret_dir.join("sym_exfil.html").exists(),
            "ExportHtml wrote through symlink outside allowed_roots!"
        );
        assert!(
            sym_err["type"] == "error" || sym_err["response"]["success"] == false,
            "expected symlink ExportHtml escape to fail, got: {sym_err}"
        );
    }

    // `ExportHtml` inside `allowed_roots` succeeds.
    let inside_html = safe_dir.join("exported-ok.html");
    ws.send(TungsteniteMsg::Text(
        json!({
            "type": "rpc_command",
            "reqId": "exp-ok",
            "sessionId": session_id,
            "command": {
                "type": "export_html",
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
        if frame["reqId"] == "exp-ok" {
            break frame;
        }
    };
    assert_eq!(exp_ok["type"], "rpc_response", "unexpected frame: {exp_ok}");
    assert_eq!(exp_ok["response"]["success"], true);
    assert!(inside_html.is_file());

    // 3. `SwitchSession` to a path outside `sessions_dir` MUST be rejected.
    ws.send(TungsteniteMsg::Text(
        json!({
            "type": "rpc_command",
            "reqId": "sw-outside",
            "sessionId": session_id,
            "command": {
                "type": "switch_session",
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
        if frame["reqId"] == "sw-outside" {
            break frame;
        }
    };
    assert!(
        sw_err["type"] == "error" || sw_err["response"]["success"] == false,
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
