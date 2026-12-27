use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};
use tokio::net::TcpListener;

use super::*;
use crate::{FEISHU_OPEN_BASE_URL, FeishuCardMode, LARK_OPEN_BASE_URL};

const TEST_APP_ID: &str = "cli_test_app_001";
const TEST_APP_SECRET: &str = "sec_super_sensitive_do_not_leak_987654";

#[derive(Clone, Default)]
struct MockAuthState {
    token_hits: Arc<AtomicUsize>,
    bot_info_hits: Arc<AtomicUsize>,
    api_hits: Arc<AtomicUsize>,
    permanent_fail_hits: Arc<AtomicUsize>,
}

async fn spawn_mock_server(state: MockAuthState) -> String {
    let app = Router::new()
        .route(
            "/open-apis/auth/v3/tenant_access_token/internal",
            post(
                |State(state): State<MockAuthState>, Json(body): Json<Value>| async move {
                    assert_eq!(body["app_id"], TEST_APP_ID);
                    assert_eq!(body["app_secret"], TEST_APP_SECRET);
                    let hit = state.token_hits.fetch_add(1, Ordering::SeqCst) + 1;
                    let (token, expire) = match hit {
                        // Inside the 5-minute refresh lead window (240s <= 300s) -> must refresh on next call.
                        1 => ("t-tok-expiring-soon", 240_u64),
                        // Full 2h lifetime -> must be served from cache until invalidated.
                        2 => ("t-tok-v1", 7200_u64),
                        // Refreshed after 99991663 invalidation.
                        3 => ("t-tok-v2", 7200_u64),
                        // Refreshed after concurrent 99991668 / 401 invalidation.
                        4 => ("t-tok-v3", 7200_u64),
                        // Refreshed during permanent failure check.
                        _ => ("t-tok-v4", 7200_u64),
                    };
                    (
                        StatusCode::OK,
                        Json(json!({
                            "code": 0,
                            "msg": "ok",
                            "tenant_access_token": token,
                            "expire": expire,
                        })),
                    )
                },
            ),
        )
        .route(
            "/open-apis/im/v1/test-retry",
            post(
                |State(state): State<MockAuthState>, headers: HeaderMap| async move {
                    state.api_hits.fetch_add(1, Ordering::SeqCst);
                    let auth = headers
                        .get(axum::http::header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default()
                        .to_owned();
                    if auth == "Bearer t-tok-v1" {
                        (
                            StatusCode::OK,
                            Json(json!({
                                "code": FEISHU_CODE_TOKEN_INVALID_1,
                                "msg": format!("Invalid access token t-tok-v1 for {TEST_APP_SECRET}"),
                            })),
                        )
                    } else if auth == "Bearer t-tok-v2" {
                        (
                            StatusCode::OK,
                            Json(json!({
                                "code": 0,
                                "msg": "ok",
                                "data": { "accepted": true },
                            })),
                        )
                    } else {
                        (
                            StatusCode::UNAUTHORIZED,
                            Json(json!({
                                "code": FEISHU_CODE_TOKEN_INVALID_2,
                                "msg": format!("unexpected token {auth}"),
                            })),
                        )
                    }
                },
            ),
        )
        .route(
            "/open-apis/im/v1/test-concurrent-401",
            post(|headers: HeaderMap| async move {
                let auth = headers
                    .get(axum::http::header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or_default()
                    .to_owned();
                if auth == "Bearer t-tok-v2" {
                    // Brief delay so concurrent callers both observe invalidation before refresh completes.
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    (
                        StatusCode::UNAUTHORIZED,
                        Json(json!({
                            "code": FEISHU_CODE_TOKEN_INVALID_2,
                            "msg": "token expired",
                        })),
                    )
                } else if auth == "Bearer t-tok-v3" {
                    (
                        StatusCode::OK,
                        Json(json!({
                            "code": 0,
                            "msg": "ok",
                            "data": { "ok": true },
                        })),
                    )
                } else {
                    (
                        StatusCode::BAD_REQUEST,
                        Json(json!({ "code": 400, "msg": "bad" })),
                    )
                }
            }),
        )
        .route(
            "/open-apis/im/v1/test-always-invalid",
            post(
                |State(state): State<MockAuthState>, headers: HeaderMap| async move {
                    state.permanent_fail_hits.fetch_add(1, Ordering::SeqCst);
                    let auth = headers
                        .get(axum::http::header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default();
                    (
                        StatusCode::UNAUTHORIZED,
                        Json(json!({
                            "code": FEISHU_CODE_TOKEN_INVALID_1,
                            "msg": format!("rejected {auth} secret={TEST_APP_SECRET}"),
                        })),
                    )
                },
            ),
        )
        .route(
            "/open-apis/bot/v3/info",
            get(
                |State(state): State<MockAuthState>, headers: HeaderMap| async move {
                    let auth = headers
                        .get(axum::http::header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default();
                    assert!(auth.starts_with("Bearer t-tok-"));
                    state.bot_info_hits.fetch_add(1, Ordering::SeqCst);
                    (
                        StatusCode::OK,
                        Json(json!({
                            "code": 0,
                            "msg": "ok",
                            "bot": {
                                "open_id": "ou_feishu_bot_open_id_42",
                                "app_name": "Pi Agent Bot",
                            },
                        })),
                    )
                },
            ),
        )
        .with_state(state);

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock Feishu HTTP server");
    let addr = listener.local_addr().expect("mock server local addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn token_cache_refreshes_before_expiry_and_retries_once_on_99991663_without_leaking_secret() {
    let state = MockAuthState::default();
    let base_url = spawn_mock_server(state.clone()).await;

    let options = FeishuOptions {
        domain: base_url,
        app_id: TEST_APP_ID.to_owned(),
        app_secret: Some(TEST_APP_SECRET.to_owned()),
        ..FeishuOptions::default()
    };
    let options_debug = format!("{options:?}");
    assert!(
        !options_debug.contains(TEST_APP_SECRET),
        "FeishuOptions Debug must redact app_secret: {options_debug}"
    );

    let client = FeishuAuthClient::from_options(&options).expect("construct FeishuAuthClient");

    // 1. First fetch returns expire = 240s (< 5m lead time), so the next call refreshes before expiry.
    let tok0 = client
        .tenant_access_token()
        .await
        .expect("fetch expiring-soon token");
    assert_eq!(tok0, "t-tok-expiring-soon");
    assert_eq!(state.token_hits.load(Ordering::SeqCst), 1);

    let tok1 = client
        .tenant_access_token()
        .await
        .expect("refresh before 5-minute expiry window");
    assert_eq!(tok1, "t-tok-v1");
    assert_eq!(state.token_hits.load(Ordering::SeqCst), 2);

    // 2. Full 7200s token is cached on subsequent calls without hitting the auth endpoint.
    let tok1_cached = client
        .tenant_access_token()
        .await
        .expect("read cached tenant token");
    assert_eq!(tok1_cached, "t-tok-v1");
    assert_eq!(state.token_hits.load(Ordering::SeqCst), 2);

    // Verify FeishuAuthClient Debug redacts both app_secret and cached tenant_access_token.
    let client_debug = format!("{client:?}");
    assert!(
        !client_debug.contains(TEST_APP_SECRET),
        "FeishuAuthClient Debug must never contain app_secret: {client_debug}"
    );
    assert!(
        !client_debug.contains("t-tok-v1"),
        "FeishuAuthClient Debug must never contain tenant_access_token: {client_debug}"
    );

    // 3. Review Focus #1: REST call returns Feishu 99991663 on t-tok-v1 -> invalidates, refreshes once to t-tok-v2, retries transparently.
    let payload = client
        .with_bearer_retry(|token| {
            let client = client.clone();
            async move {
                let resp = client
                    .http()
                    .post(client.api_url("/open-apis/im/v1/test-retry"))
                    .bearer_auth(&token)
                    .send()
                    .await
                    .map_err(|err| client.map_reqwest_error(err, Some(&token)))?;
                let status = resp.status();
                let bytes = resp
                    .bytes()
                    .await
                    .map_err(|err| client.map_reqwest_error(err, Some(&token)))?;
                client.parse_feishu_json_response(status, None, &bytes, Some(&token))
            }
        })
        .await
        .expect("99991663 must invalidate, refresh once, and succeed on retry");
    assert_eq!(payload["data"]["accepted"], json!(true));
    assert_eq!(state.api_hits.load(Ordering::SeqCst), 2);
    assert_eq!(state.token_hits.load(Ordering::SeqCst), 3);

    // 4. Concurrent 401 / 99991668 failures share a single-flight token refresh (hit count advances by 1 only).
    let call_concurrent = || {
        let client = client.clone();
        async move {
            client
                .with_bearer_retry(|token| {
                    let client = client.clone();
                    async move {
                        let resp = client
                            .http()
                            .post(client.api_url("/open-apis/im/v1/test-concurrent-401"))
                            .bearer_auth(&token)
                            .send()
                            .await
                            .map_err(|err| client.map_reqwest_error(err, Some(&token)))?;
                        let status = resp.status();
                        let bytes = resp
                            .bytes()
                            .await
                            .map_err(|err| client.map_reqwest_error(err, Some(&token)))?;
                        client.parse_feishu_json_response(status, None, &bytes, Some(&token))
                    }
                })
                .await
        }
    };
    let (r1, r2) = tokio::join!(call_concurrent(), call_concurrent());
    assert_eq!(r1.expect("concurrent call 1")["data"]["ok"], json!(true));
    assert_eq!(r2.expect("concurrent call 2")["data"]["ok"], json!(true));
    assert_eq!(
        state.token_hits.load(Ordering::SeqCst),
        4,
        "single-flight refresh must issue exactly one token request for concurrent invalidations"
    );

    // 5. Persistent 99991663 retries exactly once (2 total attempts) and never leaks secret or token in error strings.
    let err = client
        .with_bearer_retry(|token| {
            let client = client.clone();
            async move {
                let resp = client
                    .http()
                    .post(client.api_url("/open-apis/im/v1/test-always-invalid"))
                    .bearer_auth(&token)
                    .send()
                    .await
                    .map_err(|err| client.map_reqwest_error(err, Some(&token)))?;
                let status = resp.status();
                let bytes = resp
                    .bytes()
                    .await
                    .map_err(|err| client.map_reqwest_error(err, Some(&token)))?;
                client.parse_feishu_json_response(status, None, &bytes, Some(&token))
            }
        })
        .await
        .expect_err("persistent invalid token must fail after single retry");
    assert_eq!(state.permanent_fail_hits.load(Ordering::SeqCst), 2);
    let err_display = err.to_string();
    let err_debug = format!("{err:?}");
    for forbidden in [TEST_APP_SECRET, "t-tok-v3", "t-tok-v4"] {
        assert!(
            !err_display.contains(forbidden),
            "error Display leaked {forbidden}: {err_display}"
        );
        assert!(
            !err_debug.contains(forbidden),
            "error Debug leaked {forbidden}: {err_debug}"
        );
    }
}

#[tokio::test]
async fn bot_identity_caches_bot_open_id_and_resolves_feishu_lark_and_custom_domains() {
    // Domain resolution
    let feishu = FeishuOptions {
        domain: "feishu".to_owned(),
        ..FeishuOptions::default()
    };
    assert_eq!(feishu.resolve_base_url().unwrap(), FEISHU_OPEN_BASE_URL);

    let lark = FeishuOptions {
        domain: "Lark".to_owned(),
        ..FeishuOptions::default()
    };
    assert_eq!(lark.resolve_base_url().unwrap(), LARK_OPEN_BASE_URL);

    let custom = FeishuOptions {
        domain: "http://127.0.0.1:9090///".to_owned(),
        ..FeishuOptions::default()
    };
    assert_eq!(custom.resolve_base_url().unwrap(), "http://127.0.0.1:9090");

    let custom_https = FeishuOptions {
        domain: "https://proxy.example.com/feishu/".to_owned(),
        ..FeishuOptions::default()
    };
    assert_eq!(
        custom_https.resolve_base_url().unwrap(),
        "https://proxy.example.com/feishu"
    );

    let invalid = FeishuOptions {
        domain: "ftp://invalid.example.com".to_owned(),
        ..FeishuOptions::default()
    };
    assert!(invalid.resolve_base_url().is_err());

    // Attachment dir override & FeishuCardMode serde compatibility
    let with_dir = FeishuOptions {
        attachment_dir: Some(PathBuf::from("/tmp/custom-feishu-attachments")),
        ..FeishuOptions::default()
    };
    assert_eq!(
        with_dir.resolve_attachment_dir(),
        PathBuf::from("/tmp/custom-feishu-attachments")
    );
    assert_eq!(
        serde_json::from_str::<FeishuCardMode>("\"auto\"").unwrap(),
        FeishuCardMode::Auto
    );
    assert_eq!(
        serde_json::from_str::<FeishuCardMode>("\"cardkit\"").unwrap(),
        FeishuCardMode::CardKit
    );
    assert_eq!(
        serde_json::from_str::<FeishuCardMode>("\"cardKit\"").unwrap(),
        FeishuCardMode::CardKit
    );
    assert_eq!(
        serde_json::from_str::<FeishuCardMode>("\"patch\"").unwrap(),
        FeishuCardMode::Patch
    );

    // Spec §6.1 JSON schema compatibility & deny_unknown_fields check
    let spec_options: FeishuOptions = serde_json::from_value(json!({
        "enabled": true,
        "domain": "feishu",
        "appId": "cli_xxxxxxxxxxxx",
        "appSecretEnv": "FEISHU_APP_SECRET",
        "cardMode": "auto",
        "followUpWithoutMention": false,
        "throttleMs": 300,
        "maxInboundImageBytes": 10_485_760_u64,
        "maxInboundFileBytes": 20_971_520_u64
    }))
    .expect("deserialize Spec §6.1 FeishuOptions");
    assert_eq!(spec_options.channel_id, crate::FEISHU_CHANNEL_ID);
    assert_eq!(spec_options.attachment_retention_days, 7);
    assert!(
        serde_json::from_value::<FeishuOptions>(json!({ "unknownField": 1 })).is_err(),
        "unknown FeishuOptions fields must be rejected"
    );

    // Bot identity probe & caching
    let state = MockAuthState::default();
    let base_url = spawn_mock_server(state.clone()).await;
    let options = FeishuOptions {
        domain: base_url,
        app_id: TEST_APP_ID.to_owned(),
        app_secret: Some(TEST_APP_SECRET.to_owned()),
        ..FeishuOptions::default()
    };
    assert_eq!(options.resolve_app_secret().unwrap(), TEST_APP_SECRET);

    let client = FeishuAuthClient::from_options(&options).expect("construct FeishuAuthClient");
    let first = client.bot_open_id().await.expect("probe bot_open_id");
    assert_eq!(first.as_deref(), Some("ou_feishu_bot_open_id_42"));
    assert_eq!(state.bot_info_hits.load(Ordering::SeqCst), 1);

    let second = client.bot_open_id().await.expect("read cached bot_open_id");
    assert_eq!(second.as_deref(), Some("ou_feishu_bot_open_id_42"));
    assert_eq!(
        state.bot_info_hits.load(Ordering::SeqCst),
        1,
        "bot_open_id must be served from cache on subsequent calls"
    );
}
