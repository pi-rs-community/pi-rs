use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::extract::State;
use axum::extract::ws::{Message as AxumWsMessage, WebSocket, WebSocketUpgrade};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use pi_channel_sdk::{
    ChannelCapabilities, ChannelPlugin, ChannelRuntimeContext, InboundEnvelope, InboundKind,
    InboxAdmitError, InboxReceipt, InboxSink,
};
use pi_contract::{AbortHandle, PrepareContext};
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Notify};
use uuid::Uuid;

use super::*;
use crate::ws::proto::{
    FRAME_METHOD_DATA, HEADER_MESSAGE_ID, HEADER_SEQ, HEADER_SUM, HEADER_TYPE, MESSAGE_TYPE_EVENT,
    Pbbp2Frame, Pbbp2Header,
};

struct TempTestDir(PathBuf);

impl TempTestDir {
    fn new(label: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("pi-feishu-plugin-{label}-{}", Uuid::now_v7()));
        fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempTestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Default)]
struct TestInbox {
    envelopes: Mutex<Vec<InboundEnvelope>>,
    notify: Notify,
}

impl InboxSink for TestInbox {
    fn admit<'life0, 'async_trait>(
        &'life0 self,
        envelope: InboundEnvelope,
    ) -> Pin<Box<dyn Future<Output = Result<InboxReceipt, InboxAdmitError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            self.envelopes.lock().await.push(envelope);
            self.notify.notify_waiters();
            Ok(InboxReceipt::accepted("rcpt-plugin-test"))
        })
    }
}

#[derive(Clone, Default)]
struct MockPluginServerState {
    bot_info_hits: Arc<AtomicUsize>,
    ws_url: Arc<Mutex<String>>,
}

async fn spawn_mock_plugin_server(state: MockPluginServerState) -> String {
    let app = Router::new()
        .route(
            "/open-apis/auth/v3/tenant_access_token/internal",
            post(|| async {
                (
                    StatusCode::OK,
                    Json(json!({
                        "code": 0,
                        "msg": "ok",
                        "tenant_access_token": "t-plugin-tok",
                        "expire": 7200
                    })),
                )
            }),
        )
        .route(
            "/open-apis/bot/v3/info",
            get(|State(state): State<MockPluginServerState>| async move {
                state.bot_info_hits.fetch_add(1, Ordering::SeqCst);
                (
                    StatusCode::OK,
                    Json(json!({
                        "code": 0,
                        "msg": "ok",
                        "bot": { "open_id": "ou_plugin_bot_1" }
                    })),
                )
            }),
        )
        .route(
            "/callback/ws/endpoint",
            post(|State(state): State<MockPluginServerState>| async move {
                let ws_url = state.ws_url.lock().await.clone();
                (
                    StatusCode::OK,
                    Json(json!({
                        "code": 0,
                        "msg": "ok",
                        "data": {
                            "URL": ws_url,
                            "ClientConfig": {
                                "ReconnectCount": 1,
                                "ReconnectInterval": 1,
                                "ReconnectNonce": 0,
                                "PingInterval": 60
                            }
                        }
                    })),
                )
            }),
        )
        .route(
            "/ws",
            get(|ws: WebSocketUpgrade| async move {
                ws.on_upgrade(|mut socket: WebSocket| async move {
                    let event_payload = serde_json::to_vec(&json!({
                        "schema": "2.0",
                        "header": {
                            "event_id": "ev_plugin_boot_1",
                            "event_type": "im.message.receive_v1",
                            "create_time": "1730000010000"
                        },
                        "event": {
                            "sender": {
                                "sender_type": "user",
                                "sender_id": { "open_id": "ou_owner_boot" }
                            },
                            "message": {
                                "message_id": "om_boot_1",
                                "chat_id": "oc_p2p_boot",
                                "chat_type": "p2p",
                                "message_type": "text",
                                "content": "{\"text\":\"hello from ws\"}"
                            }
                        }
                    }))
                    .unwrap();

                    let frame = Pbbp2Frame {
                        seq_id: 1,
                        log_id: 1,
                        service: 1,
                        method: FRAME_METHOD_DATA,
                        headers: vec![
                            Pbbp2Header {
                                key: HEADER_TYPE.to_owned(),
                                value: MESSAGE_TYPE_EVENT.to_owned(),
                            },
                            Pbbp2Header {
                                key: HEADER_MESSAGE_ID.to_owned(),
                                value: "m_boot_1".to_owned(),
                            },
                            Pbbp2Header {
                                key: HEADER_SUM.to_owned(),
                                value: "1".to_owned(),
                            },
                            Pbbp2Header {
                                key: HEADER_SEQ.to_owned(),
                                value: "0".to_owned(),
                            },
                        ],
                        payload: event_payload,
                        ..Pbbp2Frame::default()
                    };
                    let _ = socket
                        .send(AxumWsMessage::Binary(frame.encode().into()))
                        .await;
                    while let Some(Ok(msg)) = socket.recv().await {
                        if matches!(msg, AxumWsMessage::Close(_)) {
                            break;
                        }
                    }
                })
                .into_response()
            }),
        )
        .with_state(state.clone());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    *state.ws_url.lock().await = format!("ws://{addr}/ws?service_id=1");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn feishu_channel_plugin_prepare_capabilities_startup_gc_and_ws_loop() {
    let ctx = PrepareContext::default();

    // 1. Disabled options -> Ok(None).
    let disabled = FeishuOptions {
        enabled: false,
        ..FeishuOptions::default()
    };
    assert!(
        FeishuChannelPlugin::prepare(&ctx, disabled)
            .expect("disabled prepare succeeds")
            .is_none()
    );

    // 2. Invalid enabled options -> Err(InvalidOptions).
    assert!(FeishuChannelPlugin::prepare(&ctx, FeishuOptions::default()).is_err());

    // 3. Valid options -> Ok(Some(plugin)) with full capabilities, startup GC, bot_open_id pre-warm, and WS dispatch.
    let server_state = MockPluginServerState::default();
    let base_url = spawn_mock_plugin_server(server_state.clone()).await;
    let tmp = TempTestDir::new("lifecycle");
    let att_dir = tmp.path().join("attachments");
    fs::create_dir_all(&att_dir).unwrap();

    // Plant an expired staged directory (retention_days=0) to prove start() actually runs GC.
    let expired_dir = att_dir.join("om_expired");
    fs::create_dir_all(&expired_dir).unwrap();
    fs::write(expired_dir.join("img.png"), b"png").unwrap();
    tokio::time::sleep(Duration::from_millis(15)).await;

    let options = FeishuOptions {
        channel_id: "  feishu  ".to_owned(),
        domain: base_url,
        app_id: "  cli_plugin_test  ".to_owned(),
        app_secret: Some("sec_plugin_test".to_owned()),
        attachment_dir: Some(att_dir.clone()),
        attachment_retention_days: 0,
        ..FeishuOptions::default()
    };

    let plugin = FeishuChannelPlugin::prepare(&ctx, options)
        .expect("valid prepare")
        .expect("enabled plugin");
    assert_eq!(plugin.id().as_str(), FEISHU_PLUGIN_ID);
    assert_eq!(plugin.channel_id(), FEISHU_CHANNEL_ID);
    assert_eq!(plugin.auth.app_id(), "cli_plugin_test");
    assert_eq!(
        plugin.capabilities(),
        ChannelCapabilities {
            live_progress: true,
            interactive_buttons: true,
            thread_context: true,
            attachments: true,
            control_panel: true,
        }
    );

    assert!(expired_dir.exists());

    let inbox = Arc::new(TestInbox::default());
    let log_entries = Arc::new(std::sync::Mutex::new(Vec::new()));
    struct PluginLogSink(
        Arc<std::sync::Mutex<Vec<(pi_channel_sdk::ChannelLogLevel, String, String)>>>,
    );
    impl pi_channel_sdk::ChannelLogSink for PluginLogSink {
        fn log(&self, level: pi_channel_sdk::ChannelLogLevel, component: &str, message: &str) {
            self.0
                .lock()
                .unwrap()
                .push((level, component.to_owned(), message.to_owned()));
        }
    }
    let runtime = ChannelRuntimeContext::new(inbox.clone())
        .with_log_sink(Arc::new(PluginLogSink(Arc::clone(&log_entries))));
    let (abort, cancel) = AbortHandle::new();

    let plugin = Arc::new(plugin);
    let run_plugin = Arc::clone(&plugin);
    let handle = tokio::spawn(async move { run_plugin.start(runtime, cancel.clone()).await });

    // Wait until WS inbound event arrives in Inbox.
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if !inbox.envelopes.lock().await.is_empty() {
                break;
            }
            inbox.notify.notified().await;
        }
    })
    .await
    .expect("WS inbound event should reach InboxSink");

    assert!(
        !expired_dir.exists(),
        "start() must run attachment retention GC on boot"
    );
    assert_eq!(
        server_state.bot_info_hits.load(Ordering::SeqCst),
        1,
        "start() must pre-warm bot_open_id"
    );
    let admitted = inbox.envelopes.lock().await.clone();
    assert_eq!(admitted.len(), 1);
    assert!(matches!(
        &admitted[0].kind,
        InboundKind::Prompt { text, .. } if text == "hello from ws"
    ));

    // Trigger a permanent outbound error (404 on unmocked /open-apis/im/v1/messages)
    // to verify `start()` wired `runtime.log_sink()` into `self.outbound`.
    let (_, deliver_sig) = AbortHandle::new();
    let _ = plugin
        .deliver(
            OutboundDelivery::new(
                "del-wire-log",
                ThreadKey::new("feishu", "oc_p2p_boot"),
                pi_channel_sdk::OutboundLevel::Urgent,
                "log sink check",
            ),
            deliver_sig,
        )
        .await
        .expect_err("unmocked im/v1/messages returns 404");

    abort.abort();
    tokio::time::timeout(Duration::from_secs(3), handle)
        .await
        .expect("start() should exit promptly on cancel")
        .expect("start task join")
        .expect("start() clean exit");

    let captured = log_entries.lock().unwrap().clone();
    assert!(
        captured
            .iter()
            .any(|(_, comp, msg)| comp == "feishu.ws" && msg.contains("connected")),
        "start() must wire runtime.log_sink() into ws_client: {captured:?}"
    );
    assert!(
        captured
            .iter()
            .any(|(_, comp, _)| comp == "feishu.outbound"),
        "start() must wire runtime.log_sink() into outbound: {captured:?}"
    );
}

#[tokio::test]
async fn probe_connectivity_reports_token_bot_info_and_ws_endpoint_without_leaking_secrets() {
    const PROBE_SECRET: &str = "sec_probe_super_secret_42";
    const PROBE_TOKEN: &str = "t-mock-token";

    let app = Router::new()
        .route(
            "/open-apis/auth/v3/tenant_access_token/internal",
            post(|Json(body): Json<serde_json::Value>| async move {
                assert_eq!(body["app_id"], "cli_probe_ok");
                assert_eq!(body["app_secret"], PROBE_SECRET);
                (
                    StatusCode::OK,
                    Json(json!({
                        "code": 0,
                        "msg": "ok",
                        "tenant_access_token": PROBE_TOKEN,
                        "expire": 7200
                    })),
                )
            }),
        )
        .route(
            "/open-apis/bot/v3/info",
            get(|| async {
                (
                    StatusCode::OK,
                    Json(json!({
                        "code": 0,
                        "msg": "ok",
                        "bot": {
                            "open_id": "ou_bot_probe",
                            "app_name": "Probe Bot"
                        }
                    })),
                )
            }),
        )
        .route(
            "/callback/ws/endpoint",
            post(|Json(body): Json<serde_json::Value>| async move {
                assert_eq!(body["AppID"], "cli_probe_ok");
                assert_eq!(body["AppSecret"], PROBE_SECRET);
                (
                    StatusCode::OK,
                    Json(json!({
                        "code": 0,
                        "msg": "ok",
                        "data": {
                            "URL": "wss://mock.feishu.local/ws/v2?service_id=101",
                            "ClientConfig": {
                                "ReconnectCount": -1,
                                "ReconnectInterval": 120,
                                "ReconnectNonce": 30,
                                "PingInterval": 120
                            }
                        }
                    })),
                )
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let options = FeishuOptions {
        domain: base_url.clone(),
        app_id: "cli_probe_ok".to_owned(),
        app_secret: Some(PROBE_SECRET.to_owned()),
        ..FeishuOptions::default()
    };
    let (_abort, cancel) = AbortHandle::new();
    let report: FeishuProbeReport = probe_connectivity(&options, cancel).await;

    assert!(report.ok, "expected probe ok=true, got {report:?}");
    assert_eq!(report.base_url, base_url);
    assert_eq!(report.bot_open_id.as_deref(), Some("ou_bot_probe"));
    assert_eq!(report.steps.len(), 3);
    let step_names: Vec<&str> = report.steps.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(
        step_names,
        vec!["tenant_access_token", "bot_info", "ws_endpoint"]
    );
    assert!(report.steps.iter().all(|s| s.ok));
    // Latency field exists and is bounded on localhost.
    assert!(report.steps.iter().all(|s| s.latency_ms < 5_000));

    let serialized = serde_json::to_string(&report).unwrap();
    assert!(
        !serialized.contains(PROBE_SECRET),
        "FeishuProbeReport leaked app_secret: {serialized}"
    );
    assert!(
        !serialized.contains(PROBE_TOKEN),
        "FeishuProbeReport leaked tenant_access_token: {serialized}"
    );
}

#[tokio::test]
async fn probe_connectivity_reports_missing_scope_or_auth_failure_cleanly() {
    const PROBE_SECRET: &str = "sec_probe_fail_secret_99";
    const PROBE_TOKEN: &str = "t-mock-token";

    let app = Router::new()
        .route(
            "/open-apis/auth/v3/tenant_access_token/internal",
            post(|| async {
                (
                    StatusCode::OK,
                    Json(json!({
                        "code": 0,
                        "msg": "ok",
                        "tenant_access_token": PROBE_TOKEN,
                        "expire": 7200
                    })),
                )
            }),
        )
        .route(
            "/open-apis/bot/v3/info",
            get(|| async {
                (
                    StatusCode::FORBIDDEN,
                    Json(json!({
                        "code": 99991672,
                        "msg": format!(
                            "Access denied. One of the following scopes is required: [bot:info] secret={PROBE_SECRET} token={PROBE_TOKEN}"
                        )
                    })),
                )
            }),
        )
        .route(
            "/callback/ws/endpoint",
            post(|| async {
                (
                    StatusCode::OK,
                    Json(json!({
                        "code": 0,
                        "msg": "ok",
                        "data": {
                            "URL": "wss://mock.feishu.local/ws/v2?service_id=88"
                        }
                    })),
                )
            }),
        );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let options = FeishuOptions {
        domain: base_url,
        app_id: "cli_probe_scope_fail".to_owned(),
        app_secret: Some(PROBE_SECRET.to_owned()),
        ..FeishuOptions::default()
    };
    let (_abort, cancel) = AbortHandle::new();
    let report: FeishuProbeReport = probe_connectivity(&options, cancel).await;

    assert!(!report.ok);
    assert!(report.bot_open_id.is_none());
    let bot_step = report
        .steps
        .iter()
        .find(|s| s.name == "bot_info")
        .expect("bot_info step present");
    assert!(!bot_step.ok);
    assert!(
        bot_step.detail.contains("99991672") && bot_step.detail.contains("scope"),
        "bot_info error detail should be actionable: {}",
        bot_step.detail
    );
    let serialized = serde_json::to_string(&report).unwrap();
    assert!(
        !serialized.contains(PROBE_SECRET),
        "failed probe leaked app_secret: {serialized}"
    );
    assert!(
        !serialized.contains(PROBE_TOKEN),
        "failed probe leaked tenant_access_token: {serialized}"
    );

    // Also test invalid auth credentials on /tenant_access_token/internal.
    let auth_fail_app = Router::new().route(
        "/open-apis/auth/v3/tenant_access_token/internal",
        post(|| async {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "code": 10003,
                    "msg": format!("invalid app_secret={PROBE_SECRET}")
                })),
            )
        }),
    );
    let auth_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let auth_addr = auth_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(auth_listener, auth_fail_app).await;
    });
    let auth_fail_opts = FeishuOptions {
        domain: format!("http://{auth_addr}"),
        app_id: "cli_bad_auth".to_owned(),
        app_secret: Some(PROBE_SECRET.to_owned()),
        ..FeishuOptions::default()
    };
    let (_a2, cancel2) = AbortHandle::new();
    let auth_fail_report = probe_connectivity(&auth_fail_opts, cancel2).await;
    assert!(!auth_fail_report.ok);
    assert_eq!(auth_fail_report.steps.len(), 1);
    assert_eq!(auth_fail_report.steps[0].name, "tenant_access_token");
    assert!(!auth_fail_report.steps[0].ok);
    assert!(auth_fail_report.steps[0].detail.contains("appSecret"));
    let auth_fail_json = serde_json::to_string(&auth_fail_report).unwrap();
    assert!(!auth_fail_json.contains(PROBE_SECRET));

    // Also test invalid FeishuOptions (empty app_id with inline secret) redacts secret.
    let invalid_opts = FeishuOptions {
        domain: "feishu".to_owned(),
        app_id: String::new(),
        app_secret: Some(PROBE_SECRET.to_owned()),
        ..FeishuOptions::default()
    };
    let (_a3, cancel3) = AbortHandle::new();
    let invalid_report = probe_connectivity(&invalid_opts, cancel3).await;
    assert!(!invalid_report.ok);
    let invalid_json = serde_json::to_string(&invalid_report).unwrap();
    assert!(!invalid_json.contains(PROBE_SECRET));
}

#[tokio::test]
async fn probe_connectivity_redacts_embedded_domain_userinfo_on_invalid_base_url() {
    for raw_domain in [
        "https://alice:topsecret@open.feishu.cn",
        "https://alice:topsecret@invalid host/feishu",
    ] {
        let opts = FeishuOptions {
            domain: raw_domain.to_owned(),
            app_id: "cli_probe_userinfo".to_owned(),
            app_secret: Some("sec_userinfo_test".to_owned()),
            ..FeishuOptions::default()
        };
        let (_abort, cancel) = AbortHandle::new();
        let report = probe_connectivity(&opts, cancel).await;
        assert!(!report.ok);
        let serialized = serde_json::to_string(&report).unwrap();
        assert!(
            !serialized.contains("alice") && !serialized.contains("topsecret"),
            "probe report leaked embedded URL credentials for `{raw_domain}`: {serialized}"
        );
        assert!(!serialized.contains("sec_userinfo_test"));
    }
}

#[test]
fn feishu_options_watch_groups_serde_omits_empty_and_roundtrips_camel_case() {
    let defaults = FeishuOptions::default();
    let default_json = serde_json::to_value(&defaults).unwrap();
    assert!(
        default_json.get("watchGroups").is_none(),
        "empty watch_groups must be omitted when serialized: {default_json}"
    );

    let parsed: FeishuOptions = serde_json::from_value(json!({
        "appId": "cli_test",
        "watchGroups": ["oc_watch_1", "oc_watch_2"]
    }))
    .unwrap();
    assert_eq!(
        parsed.watch_groups,
        vec!["oc_watch_1".to_owned(), "oc_watch_2".to_owned()]
    );
    let roundtrip = serde_json::to_value(&parsed).unwrap();
    assert_eq!(
        roundtrip.get("watchGroups"),
        Some(&json!(["oc_watch_1", "oc_watch_2"]))
    );
}
