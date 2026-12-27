use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use axum::body::Bytes;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::{patch, post, put};
use axum::{Json, Router};
use pi_channel_sdk::{
    ChannelDeliveryError, ControlPanel, ControlPanelButton, ControlPanelRow, ControlSelectOption,
    LiveProgressTarget, OutboundAttachment, OutboundAttachmentKind, OutboundButtonStyle,
    OutboundDelivery, OutboundLevel, RunProgressStage, RunProgressView, ThreadKey,
};
use pi_contract::AbortHandle;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use uuid::Uuid;

use super::*;
use crate::FeishuCardMode;
use crate::cards::MAX_CARD_MARKDOWN_BYTES;

const TEST_SECRET: &str = "sec_outbound_do_not_leak_998877";
const TEST_TOKEN: &str = "t-outbound-secret-token-112233";

struct TempTestDir(PathBuf);

impl TempTestDir {
    fn new(label: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("pi-feishu-outbound-{label}-{}", Uuid::now_v7()));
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

#[derive(Debug, Clone)]
struct RecordedCall {
    method: String,
    path: String,
    #[allow(dead_code)]
    query: Option<String>,
    body: Value,
}

struct MockSendError {
    status: StatusCode,
    retry_after: Option<String>,
    payload: Value,
}

#[derive(Clone, Default)]
struct MockOutboundState {
    calls: Arc<Mutex<Vec<RecordedCall>>>,
    next_card_seq: Arc<AtomicUsize>,
    next_msg_seq: Arc<AtomicUsize>,
    cardkit_permission_denied: Arc<AtomicBool>,
    next_cardkit_create_error: Arc<Mutex<Option<(StatusCode, Value)>>>,
    fail_put_card: Arc<AtomicBool>,
    next_put_card_error: Arc<Mutex<Option<(StatusCode, Value)>>>,
    fail_next_settings_patch: Arc<AtomicBool>,
    next_patch_message_error: Arc<Mutex<Option<(StatusCode, Value)>>>,
    next_send_error: Arc<Mutex<Option<MockSendError>>>,
}

impl MockOutboundState {
    async fn record(&self, method: &str, path: String, query: Option<String>, body: Value) {
        self.calls.lock().await.push(RecordedCall {
            method: method.to_owned(),
            path,
            query,
            body,
        });
    }

    async fn calls(&self) -> Vec<RecordedCall> {
        self.calls.lock().await.clone()
    }
}

async fn spawn_mock_outbound_server(state: MockOutboundState) -> String {
    let app = Router::new()
        .route(
            "/open-apis/auth/v3/tenant_access_token/internal",
            post(|| async {
                (
                    StatusCode::OK,
                    Json(json!({
                        "code": 0,
                        "msg": "ok",
                        "tenant_access_token": TEST_TOKEN,
                        "expire": 7200
                    })),
                )
            }),
        )
        .route(
            "/open-apis/cardkit/v1/cards",
            post(
                |State(state): State<MockOutboundState>, Json(body): Json<Value>| async move {
                    state
                        .record("POST", "/open-apis/cardkit/v1/cards".to_owned(), None, body)
                        .await;
                    if let Some((status, payload)) =
                        state.next_cardkit_create_error.lock().await.take()
                    {
                        return (status, Json(payload));
                    }
                    if state.cardkit_permission_denied.load(Ordering::SeqCst) {
                        return (
                            StatusCode::FORBIDDEN,
                            Json(json!({
                                "code": 99991672,
                                "msg": format!("Access denied: missing cardkit:card:write ({TEST_SECRET})")
                            })),
                        );
                    }
                    let id = state.next_card_seq.fetch_add(1, Ordering::SeqCst) + 1;
                    (
                        StatusCode::OK,
                        Json(json!({
                            "code": 0,
                            "msg": "ok",
                            "data": { "card_id": format!("card_{id}") }
                        })),
                    )
                },
            ),
        )
        .route(
            "/open-apis/cardkit/v1/cards/{card_id}/elements/{element_id}/content",
            put(
                |State(state): State<MockOutboundState>,
                 AxumPath((card_id, element_id)): AxumPath<(String, String)>,
                 Json(body): Json<Value>| async move {
                    state
                        .record(
                            "PUT",
                            format!(
                                "/open-apis/cardkit/v1/cards/{card_id}/elements/{element_id}/content"
                            ),
                            None,
                            body,
                        )
                        .await;
                    (StatusCode::OK, Json(json!({ "code": 0, "msg": "ok" })))
                },
            ),
        )
        .route(
            "/open-apis/cardkit/v1/cards/{card_id}",
            put(
                |State(state): State<MockOutboundState>,
                 AxumPath(card_id): AxumPath<String>,
                 Json(body): Json<Value>| async move {
                    state
                        .record(
                            "PUT",
                            format!("/open-apis/cardkit/v1/cards/{card_id}"),
                            None,
                            body,
                        )
                        .await;
                    if let Some((status, payload)) =
                        state.next_put_card_error.lock().await.take()
                    {
                        return (status, Json(payload));
                    }
                    if state.fail_put_card.load(Ordering::SeqCst) {
                        return (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            Json(json!({ "code": 500, "msg": "simulated card replace failure" })),
                        );
                    }
                    (StatusCode::OK, Json(json!({ "code": 0, "msg": "ok" })))
                },
            ),
        )
        .route(
            "/open-apis/cardkit/v1/cards/{card_id}/settings",
            patch(
                |State(state): State<MockOutboundState>,
                 AxumPath(card_id): AxumPath<String>,
                 Json(body): Json<Value>| async move {
                    state
                        .record(
                            "PATCH",
                            format!("/open-apis/cardkit/v1/cards/{card_id}/settings"),
                            None,
                            body,
                        )
                        .await;
                    if state.fail_next_settings_patch.swap(false, Ordering::SeqCst) {
                        return (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            Json(json!({ "code": 500, "msg": "simulated settings close failure" })),
                        );
                    }
                    (StatusCode::OK, Json(json!({ "code": 0, "msg": "ok" })))
                },
            ),
        )
        .route(
            "/open-apis/im/v1/messages",
            post(
                |State(state): State<MockOutboundState>,
                 Query(params): Query<std::collections::HashMap<String, String>>,
                 Json(body): Json<Value>| async move {
                    let query = params
                        .get("receive_id_type")
                        .map(|v| format!("receive_id_type={v}"));
                    state
                        .record("POST", "/open-apis/im/v1/messages".to_owned(), query, body)
                        .await;
                    if let Some(err) = state.next_send_error.lock().await.take() {
                        let mut headers = HeaderMap::new();
                        if let Some(ra) = err.retry_after {
                            headers.insert(
                                header::RETRY_AFTER,
                                HeaderValue::from_str(&ra).unwrap(),
                            );
                        }
                        return (err.status, headers, Json(err.payload)).into_response();
                    }
                    let id = state.next_msg_seq.fetch_add(1, Ordering::SeqCst) + 1;
                    (
                        StatusCode::OK,
                        Json(json!({
                            "code": 0,
                            "msg": "ok",
                            "data": { "message_id": format!("om_sent_{id}") }
                        })),
                    )
                        .into_response()
                },
            ),
        )
        .route(
            "/open-apis/im/v1/messages/{message_id}/reply",
            post(
                |State(state): State<MockOutboundState>,
                 AxumPath(message_id): AxumPath<String>,
                 Json(body): Json<Value>| async move {
                    state
                        .record(
                            "POST",
                            format!("/open-apis/im/v1/messages/{message_id}/reply"),
                            None,
                            body,
                        )
                        .await;
                    if let Some(err) = state.next_send_error.lock().await.take() {
                        let mut headers = HeaderMap::new();
                        if let Some(ra) = err.retry_after {
                            headers.insert(
                                header::RETRY_AFTER,
                                HeaderValue::from_str(&ra).unwrap(),
                            );
                        }
                        return (err.status, headers, Json(err.payload)).into_response();
                    }
                    let id = state.next_msg_seq.fetch_add(1, Ordering::SeqCst) + 1;
                    (
                        StatusCode::OK,
                        Json(json!({
                            "code": 0,
                            "msg": "ok",
                            "data": { "message_id": format!("om_reply_{id}") }
                        })),
                    )
                        .into_response()
                },
            ),
        )
        .route(
            "/open-apis/im/v1/messages/{message_id}",
            patch(
                |State(state): State<MockOutboundState>,
                 AxumPath(message_id): AxumPath<String>,
                 Json(body): Json<Value>| async move {
                    state
                        .record(
                            "PATCH",
                            format!("/open-apis/im/v1/messages/{message_id}"),
                            None,
                            body,
                        )
                        .await;
                    if let Some((status, payload)) =
                        state.next_patch_message_error.lock().await.take()
                    {
                        return (status, Json(payload));
                    }
                    (StatusCode::OK, Json(json!({ "code": 0, "msg": "ok" })))
                },
            ),
        )
        .route(
            "/open-apis/im/v1/images",
            post(
                |State(state): State<MockOutboundState>, body: Bytes| async move {
                    let raw = String::from_utf8_lossy(&body).into_owned();
                    state
                        .record(
                            "POST",
                            "/open-apis/im/v1/images".to_owned(),
                            None,
                            json!({ "raw": raw }),
                        )
                        .await;
                    (
                        StatusCode::OK,
                        Json(json!({
                            "code": 0,
                            "msg": "ok",
                            "data": { "image_key": "img_v3_uploaded_1" }
                        })),
                    )
                },
            ),
        )
        .route(
            "/open-apis/im/v1/files",
            post(
                |State(state): State<MockOutboundState>, body: Bytes| async move {
                    let raw = String::from_utf8_lossy(&body).into_owned();
                    state
                        .record(
                            "POST",
                            "/open-apis/im/v1/files".to_owned(),
                            None,
                            json!({ "raw": raw }),
                        )
                        .await;
                    (
                        StatusCode::OK,
                        Json(json!({
                            "code": 0,
                            "msg": "ok",
                            "data": { "file_key": "file_v3_uploaded_1" }
                        })),
                    )
                },
            ),
        )
        .with_state(state);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

fn build_outbound(
    base_url: String,
    tmp: &Path,
    card_mode: FeishuCardMode,
    throttle_ms: u64,
) -> FeishuOutbound {
    let options = FeishuOptions {
        domain: base_url,
        app_id: "cli_outbound_test".to_owned(),
        app_secret: Some(TEST_SECRET.to_owned()),
        card_mode,
        throttle_ms,
        attachment_dir: Some(tmp.join("attachments")),
        ..FeishuOptions::default()
    };
    let auth = FeishuAuthClient::from_options(&options).unwrap();
    let store = FeishuAttachmentStore::from_options(&options);
    let inbound = FeishuInboundRouter::new(options.clone(), auth.clone(), store.clone());
    FeishuOutbound::new(options, auth, store, inbound)
}

#[tokio::test]
async fn cardkit_streaming_updates_monotonic_sequence_replaces_final_card_with_embedded_images_and_closes_streaming_mode()
 {
    let state = MockOutboundState::default();
    let base_url = spawn_mock_outbound_server(state.clone()).await;
    let tmp = TempTestDir::new("cardkit-full");
    let outbound = build_outbound(base_url, tmp.path(), FeishuCardMode::Auto, 0);

    let img_path = tmp.path().join("plot.png");
    fs::write(&img_path, b"\x89PNG\r\n\x1a\nfake-png").unwrap();
    let file_path = tmp.path().join("report.txt");
    fs::write(&file_path, b"diagnostic log content").unwrap();

    let thread = ThreadKey::thread("feishu", "oc_grp_1", "om_root_1");
    let target = LiveProgressTarget {
        thread: thread.clone(),
        external_message_id: Some("om_user_1".to_owned()),
        run_id: "run-cardkit-1".to_owned(),
    };
    let (_abort, signal) = AbortHandle::new();

    // 1. Create streaming card on first progress update.
    outbound
        .update_live_progress(
            &target,
            &RunProgressView {
                stage: RunProgressStage::Thinking,
                headline: Some("Inspecting repo".to_owned()),
                ..RunProgressView::default()
            },
            signal.clone(),
        )
        .await
        .expect("create CardKit progress card");

    // 2. Two streaming updates -> PUT /elements/:id/content with strictly increasing sequences.
    outbound
        .update_live_progress(
            &target,
            &RunProgressView {
                stage: RunProgressStage::StreamingResponse,
                headline: Some("Writing answer".to_owned()),
                assistant_preview: Some("Part 1".to_owned()),
                ..RunProgressView::default()
            },
            signal.clone(),
        )
        .await
        .expect("first streaming element update");

    outbound
        .update_live_progress(
            &target,
            &RunProgressView {
                stage: RunProgressStage::StreamingResponse,
                headline: Some("Writing answer".to_owned()),
                assistant_preview: Some("Part 1 + Part 2".to_owned()),
                ..RunProgressView::default()
            },
            signal.clone(),
        )
        .await
        .expect("second streaming element update");

    // 3. Deliver DirectReply with >28KB body, 1 outbound image, and 1 outbound file.
    let mut long_body = String::new();
    for i in 0..450 {
        long_body.push_str(&format!(
            "Paragraph {i}: detailed diagnosis with Chinese 中文 verification line.\n\n"
        ));
    }
    assert!(long_body.len() > MAX_CARD_MARKDOWN_BYTES);

    let delivery = OutboundDelivery::new(
        "del-final-1",
        thread.clone(),
        OutboundLevel::DirectReply,
        long_body,
    )
    .with_attachments(vec![
        OutboundAttachment {
            name: "plot.png".to_owned(),
            path: img_path.to_string_lossy().into_owned(),
            mime_type: Some("image/png".to_owned()),
            kind: OutboundAttachmentKind::Image,
        },
        OutboundAttachment {
            name: "report.txt".to_owned(),
            path: file_path.to_string_lossy().into_owned(),
            mime_type: Some("text/plain".to_owned()),
            kind: OutboundAttachmentKind::File,
        },
    ]);

    let receipt = outbound
        .deliver(delivery, signal.clone())
        .await
        .expect("deliver final reply replacing CardKit card");
    assert_eq!(receipt.external_message_id.as_deref(), Some("om_reply_1"));

    // Late Completed update after DirectReply consumed the active card must be a no-op.
    outbound
        .update_live_progress(
            &target,
            &RunProgressView {
                stage: RunProgressStage::Completed,
                ..RunProgressView::default()
            },
            signal,
        )
        .await
        .expect("late completed progress update");

    let calls = state.calls().await;

    // Verify POST /cardkit/v1/cards was called exactly once with streaming_mode: true.
    let create_calls: Vec<&RecordedCall> = calls
        .iter()
        .filter(|c| c.method == "POST" && c.path == "/open-apis/cardkit/v1/cards")
        .collect();
    assert_eq!(create_calls.len(), 1);
    let initial_card: Value =
        serde_json::from_str(create_calls[0].body["data"].as_str().unwrap()).unwrap();
    assert_eq!(initial_card["schema"], "2.0");
    assert_eq!(initial_card["config"]["streaming_mode"], true);
    assert_eq!(initial_card["config"]["update_multi"], true);

    // Verify all sequenced CardKit mutations on card_1 have strictly increasing sequence numbers.
    let cardkit_mutations: Vec<&RecordedCall> = calls
        .iter()
        .filter(|c| c.path.starts_with("/open-apis/cardkit/v1/cards/card_1"))
        .collect();
    assert!(
        cardkit_mutations.len() >= 4,
        "expected element updates + full replace + settings close, got {cardkit_mutations:?}"
    );
    let mut prev_seq = 0_i64;
    for call in &cardkit_mutations {
        let seq = call.body["sequence"]
            .as_i64()
            .expect("CardKit mutation must include integer sequence");
        assert!(
            seq > prev_seq,
            "CardKit sequence must be strictly monotonic: got {seq} after {prev_seq} in {call:?}"
        );
        assert!(
            call.body["uuid"].as_str().is_some_and(|u| !u.is_empty()),
            "CardKit mutation must include non-empty uuid"
        );
        prev_seq = seq;
    }

    // Verify element updates hit PUT /elements/:id/content.
    assert!(
        cardkit_mutations
            .iter()
            .any(|c| { c.method == "PUT" && c.path.ends_with("/elements/assistant_body/content") })
    );

    // Verify final card replace PUT /cards/card_1 embeds uploaded image key and removes streaming.
    let replace_call = cardkit_mutations
        .iter()
        .find(|c| c.method == "PUT" && c.path == "/open-apis/cardkit/v1/cards/card_1")
        .expect("must replace card via PUT /cardkit/v1/cards/card_1");
    assert_eq!(replace_call.body["card"]["type"], "card_json");
    let replaced_card: Value =
        serde_json::from_str(replace_call.body["card"]["data"].as_str().unwrap()).unwrap();
    assert_eq!(replaced_card["schema"], "2.0");
    let replaced_str = replaced_card.to_string();
    assert!(
        replaced_str.contains("img_v3_uploaded_1"),
        "final card must embed uploaded image key: {replaced_str}"
    );

    // Verify PATCH /cardkit/v1/cards/card_1/settings explicitly closes streaming_mode: false!
    let settings_call = cardkit_mutations
        .iter()
        .find(|c| c.method == "PATCH" && c.path == "/open-apis/cardkit/v1/cards/card_1/settings")
        .expect("must close streaming_mode via PATCH /cards/card_1/settings");
    let settings_json: Value =
        serde_json::from_str(settings_call.body["settings"].as_str().unwrap()).unwrap();
    assert_eq!(settings_json["config"]["streaming_mode"], false);

    // Verify overflow chunk(s) and outbound file were sent with reply_in_thread: true to om_root_1.
    let reply_calls: Vec<&RecordedCall> = calls
        .iter()
        .filter(|c| c.method == "POST" && c.path == "/open-apis/im/v1/messages/om_root_1/reply")
        .collect();
    // 1 initial card send + >=1 overflow card chunk + 1 file message
    assert!(
        reply_calls.len() >= 3,
        "expected initial card + overflow chunk(s) + file message, got {}",
        reply_calls.len()
    );
    for reply in &reply_calls {
        assert_eq!(reply.body["reply_in_thread"], true);
    }
    assert!(
        reply_calls.iter().any(|c| {
            c.body["msg_type"] == "file"
                && c.body["content"]
                    .as_str()
                    .is_some_and(|s| s.contains("file_v3_uploaded_1"))
        }),
        "must follow up with msg_type=file referencing uploaded file_key"
    );
}

#[tokio::test]
async fn cardkit_closes_streaming_mode_on_failed_interrupted_and_awaiting_approval_stages() {
    let state = MockOutboundState::default();
    let base_url = spawn_mock_outbound_server(state.clone()).await;
    let tmp = TempTestDir::new("cardkit-terminals");
    let outbound = build_outbound(base_url, tmp.path(), FeishuCardMode::CardKit, 0);
    let (_abort, signal) = AbortHandle::new();

    // Test Failed, Interrupted, AwaitingApproval, and Completed (Order B: Completed -> DirectReply).
    for (idx, stage) in [
        RunProgressStage::Failed,
        RunProgressStage::Interrupted,
        RunProgressStage::AwaitingApproval,
        RunProgressStage::Completed,
    ]
    .into_iter()
    .enumerate()
    {
        let target = LiveProgressTarget {
            thread: ThreadKey::new("feishu", format!("oc_p2p_{idx}")),
            external_message_id: None,
            run_id: format!("run-term-{idx}"),
        };

        // Start streaming card.
        outbound
            .update_live_progress(
                &target,
                &RunProgressView {
                    stage: RunProgressStage::Thinking,
                    headline: Some("Working".to_owned()),
                    ..RunProgressView::default()
                },
                signal.clone(),
            )
            .await
            .unwrap();

        // Simulate PUT /cards/:id failure on the `Failed` stage to prove PATCH /settings STILL runs!
        if stage == RunProgressStage::Failed {
            state.fail_put_card.store(true, Ordering::SeqCst);
        } else {
            state.fail_put_card.store(false, Ordering::SeqCst);
        }

        let res = outbound
            .update_live_progress(
                &target,
                &RunProgressView {
                    stage,
                    headline: Some(format!("Stage {stage:?}")),
                    ..RunProgressView::default()
                },
                signal.clone(),
            )
            .await;

        if stage == RunProgressStage::Failed {
            assert!(res.is_err(), "PUT 500 error should still surface as error");
        } else {
            res.expect("terminal progress transition should succeed");
        }

        let card_id = format!("card_{}", idx + 1);
        let calls = state.calls().await;
        let settings_call = calls
            .iter()
            .find(|c| {
                c.method == "PATCH"
                    && c.path == format!("/open-apis/cardkit/v1/cards/{card_id}/settings")
            })
            .unwrap_or_else(|| {
                panic!(
                    "stage {stage:?} MUST close streaming_mode via PATCH /cards/{card_id}/settings; calls: {calls:?}"
                )
            });
        let settings_json: Value =
            serde_json::from_str(settings_call.body["settings"].as_str().unwrap()).unwrap();
        assert_eq!(settings_json["config"]["streaming_mode"], false);
    }

    // Order B: DirectReply after Completed replaces card_4 in-place without creating a second message.
    state.fail_put_card.store(false, Ordering::SeqCst);
    let order_b_receipt = outbound
        .deliver(
            OutboundDelivery::new(
                "del-order-b",
                ThreadKey::new("feishu", "oc_p2p_3"),
                OutboundLevel::DirectReply,
                "Final answer after Completed",
            ),
            signal.clone(),
        )
        .await
        .expect("Order B DirectReply replaces completed card in-place");
    assert_eq!(
        order_b_receipt.external_message_id.as_deref(),
        Some("om_sent_4")
    );

    // Verify ApprovalRequest delivered after AwaitingApproval sends a standalone interactive card.
    let appr_delivery = OutboundDelivery::new(
        "del-appr-standalone",
        ThreadKey::new("feishu", "oc_p2p_2"),
        OutboundLevel::ApprovalRequest,
        "Please approve tool execution.",
    )
    .with_approval_id("appr-99");
    outbound
        .deliver(appr_delivery, signal)
        .await
        .expect("deliver standalone approval card");

    let calls = state.calls().await;
    let sent_cards: Vec<&RecordedCall> = calls
        .iter()
        .filter(|c| c.method == "POST" && c.path == "/open-apis/im/v1/messages")
        .collect();
    assert!(
        sent_cards.iter().any(|c| {
            c.body["content"]
                .as_str()
                .is_some_and(|s| s.contains("revise_instruction") && s.contains("appr-99"))
        }),
        "ApprovalRequest must be delivered as a standalone interactive card"
    );
}

#[tokio::test]
async fn cardkit_permission_error_auto_falls_back_to_patch_messages_and_maps_rate_limit_vs_permanent_errors()
 {
    let state = MockOutboundState::default();
    state
        .cardkit_permission_denied
        .store(true, Ordering::SeqCst);
    let base_url = spawn_mock_outbound_server(state.clone()).await;
    let tmp = TempTestDir::new("patch-fallback");
    let outbound = build_outbound(base_url.clone(), tmp.path(), FeishuCardMode::Auto, 0);
    let (_abort, signal) = AbortHandle::new();

    let thread = ThreadKey::new("feishu", "oc_p2p_patch");
    let target = LiveProgressTarget {
        thread: thread.clone(),
        external_message_id: None,
        run_id: "run-patch-1".to_owned(),
    };

    // 1. First progress hits POST /cardkit/v1/cards -> 403 / 99991672 -> auto-fallback to PATCH mode!
    outbound
        .update_live_progress(
            &target,
            &RunProgressView {
                stage: RunProgressStage::Thinking,
                headline: Some("Thinking...".to_owned()),
                ..RunProgressView::default()
            },
            signal.clone(),
        )
        .await
        .expect("Auto mode must transparently fall back to PATCH on missing cardkit:card:write");

    // 2. Subsequent update uses PATCH /im/v1/messages/:id.
    outbound
        .update_live_progress(
            &target,
            &RunProgressView {
                stage: RunProgressStage::StreamingResponse,
                assistant_preview: Some("Streaming via PATCH".to_owned()),
                ..RunProgressView::default()
            },
            signal.clone(),
        )
        .await
        .expect("PATCH progress update");

    // 3. DirectReply replaces in-place via PATCH /im/v1/messages/:id.
    let receipt = outbound
        .deliver(
            OutboundDelivery::new(
                "del-patch-1",
                thread.clone(),
                OutboundLevel::DirectReply,
                "Final PATCH reply",
            ),
            signal.clone(),
        )
        .await
        .expect("PATCH DirectReply replacement");
    assert_eq!(receipt.external_message_id.as_deref(), Some("om_sent_1"));

    let calls = state.calls().await;
    let cardkit_attempts = calls
        .iter()
        .filter(|c| c.path == "/open-apis/cardkit/v1/cards")
        .count();
    assert_eq!(
        cardkit_attempts, 1,
        "Auto fallback must latch PATCH mode after first permission error"
    );
    let patch_calls: Vec<&RecordedCall> = calls
        .iter()
        .filter(|c| c.method == "PATCH" && c.path == "/open-apis/im/v1/messages/om_sent_1")
        .collect();
    assert_eq!(
        patch_calls.len(),
        2,
        "expected 1 progress PATCH + 1 final DirectReply PATCH"
    );
    assert!(
        patch_calls[1].body["content"]
            .as_str()
            .unwrap()
            .contains("Final PATCH reply")
    );

    // 3b. Verify PATCH mode throttles rapid non-terminal updates to >= 1s while terminal bypasses throttle.
    let throttled_outbound = build_outbound(base_url, tmp.path(), FeishuCardMode::Patch, 300);
    let throttled_target = LiveProgressTarget {
        thread: ThreadKey::new("feishu", "oc_p2p_throttled"),
        external_message_id: None,
        run_id: "run-patch-throttle".to_owned(),
    };
    throttled_outbound
        .update_live_progress(
            &throttled_target,
            &RunProgressView {
                stage: RunProgressStage::Thinking,
                headline: Some("Step 1".to_owned()),
                ..RunProgressView::default()
            },
            signal.clone(),
        )
        .await
        .unwrap();
    // Immediate non-terminal update inside 1s PATCH throttle window is coalesced (0 PATCH calls).
    throttled_outbound
        .update_live_progress(
            &throttled_target,
            &RunProgressView {
                stage: RunProgressStage::StreamingResponse,
                assistant_preview: Some("Throttled interim".to_owned()),
                ..RunProgressView::default()
            },
            signal.clone(),
        )
        .await
        .unwrap();
    let patches_before_terminal = state
        .calls()
        .await
        .iter()
        .filter(|c| c.method == "PATCH" && c.path == "/open-apis/im/v1/messages/om_sent_2")
        .count();
    assert_eq!(
        patches_before_terminal, 0,
        "rapid non-terminal PATCH update within 1s window must be throttled"
    );
    // Terminal update MUST bypass throttle immediately.
    throttled_outbound
        .update_live_progress(
            &throttled_target,
            &RunProgressView {
                stage: RunProgressStage::Completed,
                headline: Some("Done".to_owned()),
                ..RunProgressView::default()
            },
            signal.clone(),
        )
        .await
        .unwrap();
    let patches_after_terminal = state
        .calls()
        .await
        .iter()
        .filter(|c| c.method == "PATCH" && c.path == "/open-apis/im/v1/messages/om_sent_2")
        .count();
    assert_eq!(
        patches_after_terminal, 1,
        "terminal PATCH update must bypass 1s throttle"
    );

    // 4. Error mapping: 429 / 99991400 / 230020 -> Retryable; 230002 / 230011 -> Permanent.
    let retryable_cases = [
        (
            StatusCode::TOO_MANY_REQUESTS,
            Some("3".to_owned()),
            json!({ "code": 99991400, "msg": format!("rate limited {TEST_SECRET} {TEST_TOKEN}") }),
            Some(3_000_u64),
        ),
        (
            StatusCode::OK,
            None,
            json!({ "code": 99991400, "msg": "frequency limit" }),
            None,
        ),
        (
            StatusCode::OK,
            None,
            json!({ "code": 230020, "msg": "bot send frequency limit" }),
            None,
        ),
    ];

    for (status, retry_after, payload, expected_ra) in retryable_cases {
        *state.next_send_error.lock().await = Some(MockSendError {
            status,
            retry_after,
            payload,
        });
        let err = outbound
            .deliver(
                OutboundDelivery::new(
                    "del-err-retry",
                    thread.clone(),
                    OutboundLevel::Urgent,
                    "alert",
                ),
                signal.clone(),
            )
            .await
            .expect_err("expected retryable delivery error");
        assert!(
            matches!(
                err,
                ChannelDeliveryError::Retryable { retry_after_ms, .. } if retry_after_ms == expected_ra
            ),
            "expected Retryable(retry_after_ms={expected_ra:?}), got {err:?}"
        );
        let msg = err.to_string();
        assert!(!msg.contains(TEST_SECRET), "error leaked app_secret: {msg}");
        assert!(!msg.contains(TEST_TOKEN), "error leaked token: {msg}");
    }

    for code in [230002_i64, 230011_i64] {
        *state.next_send_error.lock().await = Some(MockSendError {
            status: StatusCode::BAD_REQUEST,
            retry_after: None,
            payload: json!({ "code": code, "msg": format!("permanent error {code} {TEST_SECRET}") }),
        });
        let err = outbound
            .deliver(
                OutboundDelivery::new(
                    "del-err-perm",
                    thread.clone(),
                    OutboundLevel::Urgent,
                    "alert",
                ),
                signal.clone(),
            )
            .await
            .expect_err("expected permanent delivery error");
        assert!(
            matches!(err, ChannelDeliveryError::Permanent { .. }),
            "Feishu code {code} must map to Permanent, got {err:?}"
        );
        assert!(!err.to_string().contains(TEST_SECRET));
    }
}

#[tokio::test]
async fn failed_settings_close_does_not_latch_closed_and_retries_on_followup() {
    let state = MockOutboundState::default();
    let base_url = spawn_mock_outbound_server(state.clone()).await;
    let tmp = TempTestDir::new("settings-retry");
    let outbound = build_outbound(base_url, tmp.path(), FeishuCardMode::CardKit, 0);
    let (_abort, signal) = AbortHandle::new();

    // Case A: ApprovalRequest races ahead and its best-effort PATCH /settings fails ->
    // subsequent AwaitingApproval MUST retry PATCH /settings and succeed!
    let thread_a = ThreadKey::new("feishu", "oc_retry_appr");
    let target_a = LiveProgressTarget {
        thread: thread_a.clone(),
        external_message_id: None,
        run_id: "run-appr-retry".to_owned(),
    };
    outbound
        .update_live_progress(
            &target_a,
            &RunProgressView {
                stage: RunProgressStage::Thinking,
                headline: Some("Working".to_owned()),
                ..RunProgressView::default()
            },
            signal.clone(),
        )
        .await
        .unwrap();

    state.fail_next_settings_patch.store(true, Ordering::SeqCst);
    outbound
        .deliver(
            OutboundDelivery::new(
                "del-appr-race",
                thread_a,
                OutboundLevel::ApprovalRequest,
                "Need approval",
            )
            .with_approval_id("appr-race-1"),
            signal.clone(),
        )
        .await
        .unwrap();

    outbound
        .update_live_progress(
            &target_a,
            &RunProgressView {
                stage: RunProgressStage::AwaitingApproval,
                headline: Some("Paused".to_owned()),
                ..RunProgressView::default()
            },
            signal.clone(),
        )
        .await
        .expect("AwaitingApproval must retry PATCH /settings after ApprovalRequest close failed");

    let calls_a: Vec<RecordedCall> = state
        .calls()
        .await
        .into_iter()
        .filter(|c| c.method == "PATCH" && c.path == "/open-apis/cardkit/v1/cards/card_1/settings")
        .collect();
    assert_eq!(
        calls_a.len(),
        2,
        "AwaitingApproval must retry PATCH /settings when ApprovalRequest's close failed"
    );

    // Case B: Completed PUT succeeds while PATCH /settings fails ->
    // slot MUST be retained with streaming_closed=false so arriving DirectReply replaces in-place & retries PATCH /settings!
    let thread_b = ThreadKey::new("feishu", "oc_retry_done");
    let target_b = LiveProgressTarget {
        thread: thread_b.clone(),
        external_message_id: None,
        run_id: "run-done-retry".to_owned(),
    };
    outbound
        .update_live_progress(
            &target_b,
            &RunProgressView {
                stage: RunProgressStage::Thinking,
                headline: Some("Working".to_owned()),
                ..RunProgressView::default()
            },
            signal.clone(),
        )
        .await
        .unwrap();

    state.fail_next_settings_patch.store(true, Ordering::SeqCst);
    let done_res = outbound
        .update_live_progress(
            &target_b,
            &RunProgressView {
                stage: RunProgressStage::Completed,
                headline: Some("Done".to_owned()),
                ..RunProgressView::default()
            },
            signal.clone(),
        )
        .await;
    assert!(
        done_res.is_err(),
        "failed PATCH /settings should surface error"
    );

    let receipt = outbound
        .deliver(
            OutboundDelivery::new(
                "del-after-failed-close",
                thread_b,
                OutboundLevel::DirectReply,
                "Final reply retrying close",
            ),
            signal,
        )
        .await
        .expect("DirectReply should replace retained card and succeed closing streaming_mode");
    assert_eq!(
        receipt.external_message_id.as_deref(),
        Some("om_sent_3"),
        "DirectReply must replace retained card_2 in-place instead of sending a duplicate"
    );

    let calls_b: Vec<RecordedCall> = state
        .calls()
        .await
        .into_iter()
        .filter(|c| c.method == "PATCH" && c.path == "/open-apis/cardkit/v1/cards/card_2/settings")
        .collect();
    assert_eq!(
        calls_b.len(),
        2,
        "DirectReply must retry PATCH /settings when Completed's close failed"
    );
}

#[tokio::test]
async fn pre_aborted_signal_on_terminal_progress_still_closes_streaming_mode() {
    let state = MockOutboundState::default();
    let base_url = spawn_mock_outbound_server(state.clone()).await;
    let tmp = TempTestDir::new("pre-aborted-terminal");
    let outbound = build_outbound(base_url, tmp.path(), FeishuCardMode::CardKit, 0);
    let (_live_abort, live_signal) = AbortHandle::new();

    let target = LiveProgressTarget {
        thread: ThreadKey::new("feishu", "oc_abort_term"),
        external_message_id: None,
        run_id: "run-abort-term".to_owned(),
    };
    outbound
        .update_live_progress(
            &target,
            &RunProgressView {
                stage: RunProgressStage::Thinking,
                headline: Some("Working".to_owned()),
                ..RunProgressView::default()
            },
            live_signal,
        )
        .await
        .unwrap();

    let (term_abort, term_signal) = AbortHandle::new();
    term_abort.abort();

    let err = outbound
        .update_live_progress(
            &target,
            &RunProgressView {
                stage: RunProgressStage::Interrupted,
                headline: Some("Cancelled".to_owned()),
                ..RunProgressView::default()
            },
            term_signal,
        )
        .await
        .expect_err("pre-aborted terminal update should still return Aborted");
    assert_eq!(err, ChannelDeliveryError::Aborted);

    let settings_calls: Vec<RecordedCall> = state
        .calls()
        .await
        .into_iter()
        .filter(|c| c.method == "PATCH" && c.path == "/open-apis/cardkit/v1/cards/card_1/settings")
        .collect();
    assert_eq!(
        settings_calls.len(),
        1,
        "pre-aborted terminal progress MUST still close streaming_mode: false"
    );
    let settings_json: Value =
        serde_json::from_str(settings_calls[0].body["settings"].as_str().unwrap()).unwrap();
    assert_eq!(settings_json["config"]["streaming_mode"], false);
}

#[tokio::test]
async fn expired_completed_slot_is_not_overwritten_by_later_direct_reply() {
    let state = MockOutboundState::default();
    let base_url = spawn_mock_outbound_server(state.clone()).await;
    let tmp = TempTestDir::new("completed-ttl");
    let outbound = build_outbound(base_url, tmp.path(), FeishuCardMode::CardKit, 0);
    let (_abort, signal) = AbortHandle::new();

    let thread = ThreadKey::new("feishu", "oc_silent_ttl");
    let target = LiveProgressTarget {
        thread: thread.clone(),
        external_message_id: None,
        run_id: "run-silent-1".to_owned(),
    };

    outbound
        .update_live_progress(
            &target,
            &RunProgressView {
                stage: RunProgressStage::Thinking,
                ..RunProgressView::default()
            },
            signal.clone(),
        )
        .await
        .unwrap();
    outbound
        .update_live_progress(
            &target,
            &RunProgressView {
                stage: RunProgressStage::Completed,
                ..RunProgressView::default()
            },
            signal.clone(),
        )
        .await
        .unwrap();

    // Configure a short Completed reuse TTL and wait for it to expire without subtracting from
    // `Instant::now()` (which can underflow on freshly booted VMs/containers).
    outbound.set_completed_slot_ttl_for_test(Duration::from_millis(10));
    tokio::time::sleep(Duration::from_millis(25)).await;

    let receipt = outbound
        .deliver(
            OutboundDelivery::new(
                "del-later",
                thread,
                OutboundLevel::DirectReply,
                "Brand new reply much later",
            ),
            signal,
        )
        .await
        .expect("deliver fresh message after completed slot TTL expired");

    assert_eq!(
        receipt.external_message_id.as_deref(),
        Some("om_sent_2"),
        "expired completed card (om_sent_1) must NOT be overwritten; expected fresh om_sent_2"
    );
}

#[tokio::test]
async fn non_permission_cardkit_errors_and_strict_cardkit_mode_do_not_latch_patch_fallback() {
    let state = MockOutboundState::default();
    let base_url = spawn_mock_outbound_server(state.clone()).await;
    let tmp = TempTestDir::new("cardkit-no-false-fallback");
    let outbound_auto = build_outbound(base_url.clone(), tmp.path(), FeishuCardMode::Auto, 0);
    let (_abort, signal) = AbortHandle::new();

    let non_permission_errors = [
        (
            StatusCode::BAD_REQUEST,
            json!({ "code": 300301, "msg": "invalid card schema" }),
        ),
        (
            StatusCode::UNAUTHORIZED,
            json!({ "code": 99991663, "msg": "invalid token" }),
        ),
        (
            StatusCode::TOO_MANY_REQUESTS,
            json!({ "code": 99991400, "msg": "rate limit" }),
        ),
    ];

    for (idx, (status, payload)) in non_permission_errors.into_iter().enumerate() {
        *state.next_cardkit_create_error.lock().await = Some((status, payload));
        let target = LiveProgressTarget {
            thread: ThreadKey::new("feishu", format!("oc_no_fb_{idx}")),
            external_message_id: None,
            run_id: format!("run-no-fb-{idx}"),
        };
        let res = outbound_auto
            .update_live_progress(
                &target,
                &RunProgressView {
                    stage: RunProgressStage::Thinking,
                    ..RunProgressView::default()
                },
                signal.clone(),
            )
            .await;
        if status == StatusCode::UNAUTHORIZED {
            // Single-shot bearer retry succeeds on 2nd attempt because mock only failed once;
            // still must NOT latch PATCH fallback.
            assert!(res.is_ok(), "single 401 should refresh token and succeed");
        } else {
            assert!(
                res.is_err(),
                "non-permission error {status} must not fall back to PATCH"
            );
        }
        assert!(
            !outbound_auto.should_use_patch_mode(),
            "error {status} must NOT latch PATCH fallback"
        );
    }

    // Strict CardKit mode must return error on HTTP 403 / 99991672 without falling back to PATCH.
    let outbound_strict = build_outbound(base_url, tmp.path(), FeishuCardMode::CardKit, 0);
    state
        .cardkit_permission_denied
        .store(true, Ordering::SeqCst);
    let strict_target = LiveProgressTarget {
        thread: ThreadKey::new("feishu", "oc_strict_ck"),
        external_message_id: None,
        run_id: "run-strict-ck".to_owned(),
    };
    let err = outbound_strict
        .update_live_progress(
            &strict_target,
            &RunProgressView {
                stage: RunProgressStage::Thinking,
                ..RunProgressView::default()
            },
            signal,
        )
        .await
        .expect_err("CardKit mode must return error on 403 instead of falling back to PATCH");
    assert!(matches!(err, ChannelDeliveryError::Permanent { .. }));
    assert!(!outbound_strict.should_use_patch_mode());
}

#[tokio::test]
async fn direct_reply_preserves_slot_when_settings_close_fails_so_retry_replaces_in_place_and_closes()
 {
    let state = MockOutboundState::default();
    let base_url = spawn_mock_outbound_server(state.clone()).await;
    let tmp = TempTestDir::new("direct-reply-close-retry");
    let outbound = build_outbound(base_url, tmp.path(), FeishuCardMode::CardKit, 0);
    let (_abort, signal) = AbortHandle::new();

    let thread = ThreadKey::new("feishu", "oc_direct_close_retry");
    let target = LiveProgressTarget {
        thread: thread.clone(),
        external_message_id: None,
        run_id: "run-dr-close-retry".to_owned(),
    };

    // 1. Start active CardKit streaming card (creates card_1 + sends om_sent_1).
    outbound
        .update_live_progress(
            &target,
            &RunProgressView {
                stage: RunProgressStage::Thinking,
                headline: Some("Working".to_owned()),
                ..RunProgressView::default()
            },
            signal.clone(),
        )
        .await
        .unwrap();

    // 2. First DirectReply attempt: PUT /cards/card_1 succeeds, PATCH /cards/card_1/settings fails with 500.
    state.fail_next_settings_patch.store(true, Ordering::SeqCst);
    let first_err = outbound
        .deliver(
            OutboundDelivery::new(
                "del-dr-retry-1",
                thread.clone(),
                OutboundLevel::DirectReply,
                "Final reply content",
            ),
            signal.clone(),
        )
        .await
        .expect_err("first DirectReply must surface PATCH /settings 500 error");
    assert!(matches!(first_err, ChannelDeliveryError::Retryable { .. }));

    // 3. Outbox retries DirectReply: MUST replace card_1 in-place (NO duplicate POST /im/v1/messages)
    //    and retry PATCH /cards/card_1/settings to success with strictly increasing sequence!
    let receipt = outbound
        .deliver(
            OutboundDelivery::new(
                "del-dr-retry-1",
                thread,
                OutboundLevel::DirectReply,
                "Final reply content",
            ),
            signal,
        )
        .await
        .expect("retried DirectReply must replace in-place and close streaming_mode");
    assert_eq!(
        receipt.external_message_id.as_deref(),
        Some("om_sent_1"),
        "retried DirectReply must reuse om_sent_1 instead of posting a duplicate message"
    );

    let calls = state.calls().await;
    let sent_messages: Vec<&RecordedCall> = calls
        .iter()
        .filter(|c| c.method == "POST" && c.path == "/open-apis/im/v1/messages")
        .collect();
    assert_eq!(
        sent_messages.len(),
        1,
        "retried DirectReply must NOT post a duplicate message via POST /im/v1/messages"
    );

    let settings_calls: Vec<&RecordedCall> = calls
        .iter()
        .filter(|c| c.method == "PATCH" && c.path == "/open-apis/cardkit/v1/cards/card_1/settings")
        .collect();
    assert_eq!(
        settings_calls.len(),
        2,
        "retried DirectReply must retry PATCH /cards/card_1/settings"
    );
    let seq1 = settings_calls[0].body["sequence"].as_i64().unwrap();
    let seq2 = settings_calls[1].body["sequence"].as_i64().unwrap();
    assert!(
        seq2 > seq1,
        "retried close sequence must increase: {seq1} -> {seq2}"
    );
    let settings_json: Value =
        serde_json::from_str(settings_calls[1].body["settings"].as_str().unwrap()).unwrap();
    assert_eq!(settings_json["config"]["streaming_mode"], false);
}

#[tokio::test]
async fn reply_in_thread_retries_once_with_reply_in_thread_false_on_230071_and_230072() {
    for (idx, api_code) in [230_071i64, 230_072i64].into_iter().enumerate() {
        let state = MockOutboundState::default();
        let base_url = spawn_mock_outbound_server(state.clone()).await;
        let tmp = TempTestDir::new(&format!("reply-fallback-{api_code}"));
        let outbound = build_outbound(base_url, tmp.path(), FeishuCardMode::CardKit, 0);
        let (_abort, signal) = AbortHandle::new();

        *state.next_send_error.lock().await = Some(MockSendError {
            status: StatusCode::BAD_REQUEST,
            retry_after: None,
            payload: json!({
                "code": api_code,
                "msg": "reply_in_thread is not supported in this chat"
            }),
        });

        let root_msg = format!("om_root_{idx}");
        let thread = ThreadKey::thread("feishu", "oc_plain_group", root_msg.clone());
        let receipt = outbound
            .deliver(
                OutboundDelivery::new(
                    format!("del-fallback-{api_code}"),
                    thread,
                    OutboundLevel::DirectReply,
                    "Fallback quote reply succeeds",
                ),
                signal,
            )
            .await
            .expect("230071/230072 should retry once with reply_in_thread: false");
        assert_eq!(receipt.external_message_id.as_deref(), Some("om_reply_1"));

        let expected_path = format!("/open-apis/im/v1/messages/{root_msg}/reply");
        let reply_calls: Vec<RecordedCall> = state
            .calls()
            .await
            .into_iter()
            .filter(|c| c.method == "POST" && c.path == expected_path)
            .collect();
        assert_eq!(
            reply_calls.len(),
            2,
            "expected primary reply_in_thread=true followed by single fallback retry for code {api_code}"
        );
        assert_eq!(reply_calls[0].body["reply_in_thread"], true);
        assert_eq!(reply_calls[1].body["reply_in_thread"], false);
        let uuid_1 = reply_calls[0].body["uuid"].as_str().unwrap();
        let uuid_2 = reply_calls[1].body["uuid"].as_str().unwrap();
        assert_ne!(
            uuid_1, uuid_2,
            "fallback retry MUST generate a fresh uuid distinct from the failed attempt"
        );
    }
}

#[tokio::test]
async fn close_all_active_streaming_cards_closes_open_cardkit_and_is_noop_when_idle() {
    let state = MockOutboundState::default();
    let base_url = spawn_mock_outbound_server(state.clone()).await;
    let tmp = TempTestDir::new("close-all-streaming");
    let outbound = build_outbound(base_url, tmp.path(), FeishuCardMode::CardKit, 0);
    let (_abort, signal) = AbortHandle::new();

    // 1. Idle outbound -> zero HTTP calls.
    outbound.close_all_active_streaming_cards().await;
    assert!(
        state.calls().await.is_empty(),
        "close_all_active_streaming_cards must perform zero HTTP calls when idle"
    );

    // 2. Open CardKit progress card -> closed with `streaming_mode: false`, slot stays intact!
    let thread = ThreadKey::new("feishu", "oc_reload_close");
    let target = LiveProgressTarget {
        thread: thread.clone(),
        external_message_id: None,
        run_id: "run-reload-1".to_owned(),
    };
    outbound
        .update_live_progress(
            &target,
            &RunProgressView {
                stage: RunProgressStage::Thinking,
                headline: Some("Still working".to_owned()),
                ..RunProgressView::default()
            },
            signal.clone(),
        )
        .await
        .unwrap();

    outbound.close_all_active_streaming_cards().await;

    let settings_calls: Vec<RecordedCall> = state
        .calls()
        .await
        .into_iter()
        .filter(|c| c.method == "PATCH" && c.path == "/open-apis/cardkit/v1/cards/card_1/settings")
        .collect();
    assert_eq!(settings_calls.len(), 1);
    let settings_json: Value =
        serde_json::from_str(settings_calls[0].body["settings"].as_str().unwrap()).unwrap();
    assert_eq!(settings_json["config"]["streaming_mode"], false);

    // Calling again when already closed performs zero additional HTTP calls.
    let count_after_close = state.calls().await.len();
    outbound.close_all_active_streaming_cards().await;
    assert_eq!(state.calls().await.len(), count_after_close);

    // 3. Subsequent `DirectReply` during shutdown drain still replaces `om_sent_1` in-place
    //    without sending a duplicate message or redundant `PATCH /settings`!
    let receipt = outbound
        .deliver(
            OutboundDelivery::new(
                "del-after-reload-close",
                thread,
                OutboundLevel::DirectReply,
                "Drained final reply",
            ),
            signal,
        )
        .await
        .unwrap();
    assert_eq!(receipt.external_message_id.as_deref(), Some("om_sent_1"));

    let calls = state.calls().await;
    assert_eq!(
        calls
            .iter()
            .filter(|c| c.method == "POST" && c.path == "/open-apis/im/v1/messages")
            .count(),
        1,
        "DirectReply after close_all_active_streaming_cards must replace in-place"
    );
    assert_eq!(
        calls
            .iter()
            .filter(|c| {
                c.method == "PATCH" && c.path == "/open-apis/cardkit/v1/cards/card_1/settings"
            })
            .count(),
        1,
        "streaming_closed already latched -> must not repeat PATCH /settings"
    );
}

#[tokio::test]
async fn direct_reply_restores_slot_on_retryable_replace_errors_in_cardkit_and_patch_modes() {
    // --- Part A: CardKit Order B (Completed already closed streaming_mode: false), then PUT /cards/:id gets 503 ---
    {
        let state = MockOutboundState::default();
        let base_url = spawn_mock_outbound_server(state.clone()).await;
        let tmp = TempTestDir::new("dr-retry-cardkit-503");
        let outbound = build_outbound(base_url, tmp.path(), FeishuCardMode::CardKit, 0);
        let (_abort, signal) = AbortHandle::new();

        let thread = ThreadKey::new("feishu", "oc_dr_503_ck");
        let target = LiveProgressTarget {
            thread: thread.clone(),
            external_message_id: None,
            run_id: "run-dr-503-ck".to_owned(),
        };

        outbound
            .update_live_progress(
                &target,
                &RunProgressView {
                    stage: RunProgressStage::Thinking,
                    headline: Some("Thinking".to_owned()),
                    ..RunProgressView::default()
                },
                signal.clone(),
            )
            .await
            .unwrap();
        outbound
            .update_live_progress(
                &target,
                &RunProgressView {
                    stage: RunProgressStage::Completed,
                    headline: Some("Completed".to_owned()),
                    ..RunProgressView::default()
                },
                signal.clone(),
            )
            .await
            .unwrap();

        // Inject transient 503 on PUT /cardkit/v1/cards/card_1.
        *state.next_put_card_error.lock().await = Some((
            StatusCode::SERVICE_UNAVAILABLE,
            json!({ "code": 503, "msg": "upstream unavailable" }),
        ));
        let err = outbound
            .deliver(
                OutboundDelivery::new(
                    "del-ck-503",
                    thread.clone(),
                    OutboundLevel::DirectReply,
                    "Final CardKit answer",
                ),
                signal.clone(),
            )
            .await
            .expect_err("503 PUT /cards/:id must return Retryable");
        assert!(matches!(err, ChannelDeliveryError::Retryable { .. }));

        // Late non-terminal update must be ignored while `active.completed == true`.
        let calls_before_late = state.calls().await.len();
        outbound
            .update_live_progress(
                &target,
                &RunProgressView {
                    stage: RunProgressStage::StreamingResponse,
                    assistant_preview: Some("late stale delta".to_owned()),
                    ..RunProgressView::default()
                },
                signal.clone(),
            )
            .await
            .unwrap();
        assert_eq!(
            state.calls().await.len(),
            calls_before_late,
            "non-terminal progress must be ignored once active.completed is set"
        );

        // Retry DirectReply -> must replace om_sent_1 in-place with ZERO duplicate POST /im/v1/messages!
        let receipt = outbound
            .deliver(
                OutboundDelivery::new(
                    "del-ck-503",
                    thread,
                    OutboundLevel::DirectReply,
                    "Final CardKit answer",
                ),
                signal,
            )
            .await
            .expect("retried CardKit DirectReply succeeds");
        assert_eq!(receipt.external_message_id.as_deref(), Some("om_sent_1"));

        let calls = state.calls().await;
        assert_eq!(
            calls
                .iter()
                .filter(|c| c.method == "POST" && c.path == "/open-apis/im/v1/messages")
                .count(),
            1,
            "CardKit retryable PUT error must NOT cause a duplicate POST /im/v1/messages"
        );
    }

    // --- Part B: PATCH mode, PATCH /im/v1/messages/:id gets 429 -> retry replaces om_sent_1 in-place ---
    {
        let state = MockOutboundState::default();
        let base_url = spawn_mock_outbound_server(state.clone()).await;
        let tmp = TempTestDir::new("dr-retry-patch-429");
        let outbound = build_outbound(base_url, tmp.path(), FeishuCardMode::Patch, 0);
        let (_abort, signal) = AbortHandle::new();

        let thread = ThreadKey::new("feishu", "oc_dr_429_patch");
        let target = LiveProgressTarget {
            thread: thread.clone(),
            external_message_id: None,
            run_id: "run-dr-429-patch".to_owned(),
        };

        outbound
            .update_live_progress(
                &target,
                &RunProgressView {
                    stage: RunProgressStage::Thinking,
                    headline: Some("Thinking".to_owned()),
                    ..RunProgressView::default()
                },
                signal.clone(),
            )
            .await
            .unwrap();

        // Inject transient 429 on PATCH /im/v1/messages/om_sent_1.
        *state.next_patch_message_error.lock().await = Some((
            StatusCode::TOO_MANY_REQUESTS,
            json!({ "code": 99991400, "msg": "rate limited" }),
        ));
        let err = outbound
            .deliver(
                OutboundDelivery::new(
                    "del-patch-429",
                    thread.clone(),
                    OutboundLevel::DirectReply,
                    "Final PATCH answer",
                ),
                signal.clone(),
            )
            .await
            .expect_err("429 PATCH /im/v1/messages/:id must return Retryable");
        assert!(matches!(err, ChannelDeliveryError::Retryable { .. }));

        // Late non-terminal progress must be skipped because `active.completed` was set on restore.
        let calls_before_late = state.calls().await.len();
        outbound
            .update_live_progress(
                &target,
                &RunProgressView {
                    stage: RunProgressStage::StreamingResponse,
                    assistant_preview: Some("stale patch delta".to_owned()),
                    ..RunProgressView::default()
                },
                signal.clone(),
            )
            .await
            .unwrap();
        assert_eq!(
            state.calls().await.len(),
            calls_before_late,
            "PATCH mode non-terminal progress must be ignored once active.completed is set"
        );

        // Retry DirectReply -> replaces om_sent_1 in-place with ZERO duplicate POST /im/v1/messages!
        let receipt = outbound
            .deliver(
                OutboundDelivery::new(
                    "del-patch-429",
                    thread,
                    OutboundLevel::DirectReply,
                    "Final PATCH answer",
                ),
                signal,
            )
            .await
            .expect("retried PATCH DirectReply succeeds");
        assert_eq!(receipt.external_message_id.as_deref(), Some("om_sent_1"));

        let calls = state.calls().await;
        assert_eq!(
            calls
                .iter()
                .filter(|c| c.method == "POST" && c.path == "/open-apis/im/v1/messages")
                .count(),
            1,
            "PATCH retryable error must NOT cause a duplicate POST /im/v1/messages"
        );
        assert_eq!(
            calls
                .iter()
                .filter(|c| c.method == "PATCH" && c.path == "/open-apis/im/v1/messages/om_sent_1")
                .count(),
            2,
            "expected failed PATCH followed by successful retry PATCH"
        );
    }
}

#[tokio::test]
async fn late_non_terminal_progress_after_direct_reply_does_not_create_duplicate_card() {
    let state = MockOutboundState::default();
    let base_url = spawn_mock_outbound_server(state.clone()).await;
    let dir = TempTestDir::new("feishu-dup-card-guard");
    let outbound = build_outbound(base_url, dir.path(), FeishuCardMode::Auto, 0);
    let (_handle, signal) = AbortHandle::new();

    let thread = ThreadKey::new("feishu", "oc_dup_guard");
    let run1 = LiveProgressTarget {
        thread: thread.clone(),
        external_message_id: None,
        run_id: "run-dup-1".to_owned(),
    };

    // 1. Run 1 opens its CardKit streaming card (`om_sent_1`).
    outbound
        .update_live_progress(
            &run1,
            &RunProgressView {
                stage: RunProgressStage::Starting,
                headline: Some("Starting...".to_owned()),
                ..RunProgressView::default()
            },
            signal.clone(),
        )
        .await
        .unwrap();

    // 2. DirectReply wins the race (Order A): replaces `om_sent_1` in-place and closes streaming.
    let receipt = outbound
        .deliver(
            OutboundDelivery::new(
                "del-dup-1",
                thread.clone(),
                OutboundLevel::DirectReply,
                "北京明天多云，-1℃ ~ -8℃",
            ),
            signal.clone(),
        )
        .await
        .unwrap();
    assert_eq!(receipt.external_message_id.as_deref(), Some("om_sent_1"));

    let calls_after_direct_reply = state.calls().await.len();

    // 3. A late in-flight non-terminal StreamingResponse tick followed by Completed arrives for
    // the SAME `run-dup-1` after `deliver_direct_reply` released the slot lock.
    outbound
        .update_live_progress(
            &run1,
            &RunProgressView {
                stage: RunProgressStage::StreamingResponse,
                assistant_preview: Some("北京明天多云，-1℃ ~ -8℃".to_owned()),
                elapsed_ms: 84_000,
                ..RunProgressView::default()
            },
            signal.clone(),
        )
        .await
        .unwrap();
    outbound
        .update_live_progress(
            &run1,
            &RunProgressView {
                stage: RunProgressStage::Completed,
                headline: Some("Completed".to_owned()),
                assistant_preview: Some("北京明天多云，-1℃ ~ -8℃".to_owned()),
                elapsed_ms: 84_200,
                ..RunProgressView::default()
            },
            signal.clone(),
        )
        .await
        .unwrap();

    let calls = state.calls().await;
    assert_eq!(
        calls.len(),
        calls_after_direct_reply,
        "late progress updates for a run already replaced by DirectReply must make ZERO HTTP calls"
    );
    assert_eq!(
        calls
            .iter()
            .filter(|c| c.method == "POST" && c.path == "/open-apis/im/v1/messages")
            .count(),
        1,
        "must NOT spawn a duplicate second card in the chat"
    );

    // 4. A brand-new run on the same thread MUST still create a fresh card normally.
    let run2 = LiveProgressTarget {
        thread,
        external_message_id: None,
        run_id: "run-dup-2".to_owned(),
    };
    outbound
        .update_live_progress(
            &run2,
            &RunProgressView {
                stage: RunProgressStage::Starting,
                headline: Some("Starting...".to_owned()),
                ..RunProgressView::default()
            },
            signal,
        )
        .await
        .unwrap();

    let calls = state.calls().await;
    assert_eq!(
        calls
            .iter()
            .filter(|c| c.method == "POST" && c.path == "/open-apis/im/v1/messages")
            .count(),
        2,
        "a fresh subsequent run must still create its own progress card"
    );
}

#[tokio::test]
async fn outbound_logs_fallbacks_rate_limits_and_permanent_errors_with_redaction() {
    use pi_channel_sdk::{ChannelLogLevel, ChannelLogSink};

    #[derive(Clone, Default)]
    struct CaptureOutboundLogs {
        entries: Arc<StdMutex<Vec<(ChannelLogLevel, String, String)>>>,
    }

    impl ChannelLogSink for CaptureOutboundLogs {
        fn log(&self, level: ChannelLogLevel, component: &str, message: &str) {
            self.entries
                .lock()
                .unwrap()
                .push((level, component.to_owned(), message.to_owned()));
        }
    }

    let state = MockOutboundState::default();
    state
        .cardkit_permission_denied
        .store(true, Ordering::SeqCst);
    let base_url = spawn_mock_outbound_server(state.clone()).await;
    let tmp = TempTestDir::new("outbound-logs");
    let outbound = build_outbound(base_url, tmp.path(), FeishuCardMode::Auto, 0);
    let sink = Arc::new(CaptureOutboundLogs::default());
    outbound.set_log_sink(Some(Arc::clone(&sink) as Arc<dyn ChannelLogSink>));
    let (_abort, signal) = AbortHandle::new();

    // 1. CardKit 99991672 -> PATCH fallback (with TEST_SECRET in error msg).
    let thread = ThreadKey::new("feishu", "oc_log_test");
    outbound
        .update_live_progress(
            &LiveProgressTarget {
                thread: thread.clone(),
                external_message_id: None,
                run_id: "run-log-1".to_owned(),
            },
            &RunProgressView {
                stage: RunProgressStage::Thinking,
                headline: Some("Thinking...".to_owned()),
                ..RunProgressView::default()
            },
            signal.clone(),
        )
        .await
        .expect("CardKit fallback to PATCH");

    // 2. 230071 reply_in_thread fallback.
    *state.next_send_error.lock().await = Some(MockSendError {
        status: StatusCode::BAD_REQUEST,
        retry_after: None,
        payload: json!({
            "code": 230_071,
            "msg": format!("reply_in_thread unsupported {TEST_SECRET} {TEST_TOKEN}")
        }),
    });
    outbound
        .deliver(
            OutboundDelivery::new(
                "del-log-230071",
                ThreadKey::thread("feishu", "oc_log_test", "om_root_log"),
                OutboundLevel::DirectReply,
                "fallback reply",
            ),
            signal.clone(),
        )
        .await
        .expect("230071 retry succeeds");

    // 3. Rate limit 429 / 99991400.
    *state.next_send_error.lock().await = Some(MockSendError {
        status: StatusCode::TOO_MANY_REQUESTS,
        retry_after: Some("2".to_owned()),
        payload: json!({
            "code": 99_991_400,
            "msg": format!("rate limited {TEST_SECRET} {TEST_TOKEN}")
        }),
    });
    let _ = outbound
        .deliver(
            OutboundDelivery::new(
                "del-log-429",
                thread.clone(),
                OutboundLevel::Urgent,
                "alert",
            ),
            signal.clone(),
        )
        .await
        .expect_err("rate limit maps to Retryable");

    // 4. Permanent error 230002.
    *state.next_send_error.lock().await = Some(MockSendError {
        status: StatusCode::BAD_REQUEST,
        retry_after: None,
        payload: json!({
            "code": 230_002,
            "msg": format!("invalid chat {TEST_SECRET} {TEST_TOKEN}")
        }),
    });
    let _ = outbound
        .deliver(
            OutboundDelivery::new("del-log-perm", thread, OutboundLevel::Urgent, "alert"),
            signal,
        )
        .await
        .expect_err("230002 maps to Permanent");

    let entries = sink.entries.lock().unwrap().clone();
    assert!(
        entries.iter().any(|(lvl, comp, msg)| {
            *lvl == ChannelLogLevel::Warn && comp == "feishu.outbound" && msg.contains("PATCH")
        }),
        "expected CardKit->PATCH fallback Warn log, got: {entries:?}"
    );
    assert!(
        entries.iter().any(|(lvl, comp, msg)| {
            *lvl == ChannelLogLevel::Warn && comp == "feishu.outbound" && msg.contains("230071")
        }),
        "expected 230071 fallback Warn log, got: {entries:?}"
    );
    assert!(
        entries.iter().any(|(lvl, comp, msg)| {
            *lvl == ChannelLogLevel::Warn && comp == "feishu.outbound" && msg.contains("99991400")
        }),
        "expected rate-limit Warn log, got: {entries:?}"
    );
    assert!(
        entries.iter().any(|(lvl, comp, msg)| {
            *lvl == ChannelLogLevel::Error && comp == "feishu.outbound" && msg.contains("230002")
        }),
        "expected permanent Error log, got: {entries:?}"
    );
    for (_, comp, msg) in &entries {
        assert_eq!(comp, "feishu.outbound");
        assert!(!msg.contains(TEST_SECRET), "log leaked app_secret: {msg}");
        assert!(!msg.contains(TEST_TOKEN), "log leaked token: {msg}");
    }
}

#[tokio::test]
async fn deliver_control_panel_sends_single_schema_2_card_without_streaming() {
    let state = MockOutboundState::default();
    let base_url = spawn_mock_outbound_server(state.clone()).await;
    let tmp = TempTestDir::new("deliver-control-panel");
    let outbound = build_outbound(base_url, tmp.path(), FeishuCardMode::Auto, 0);

    let thread = ThreadKey::thread("feishu", "oc_panel_1", "om_root_panel_1");
    let (_abort, signal) = AbortHandle::new();

    // Pre-populate a completed CardKit progress card in the slot to verify `/panel`
    // sends a standalone interactive card and does NOT overwrite the recent progress card!
    let target = LiveProgressTarget {
        thread: thread.clone(),
        external_message_id: Some("om_user_prev".to_owned()),
        run_id: "run-prev-1".to_owned(),
    };
    outbound
        .update_live_progress(
            &target,
            &RunProgressView {
                stage: RunProgressStage::Thinking,
                headline: Some("Working".to_owned()),
                ..RunProgressView::default()
            },
            signal.clone(),
        )
        .await
        .expect("create progress card");
    outbound
        .update_live_progress(
            &target,
            &RunProgressView {
                stage: RunProgressStage::Completed,
                headline: Some("Done".to_owned()),
                assistant_preview: Some("Finished previous task".to_owned()),
                ..RunProgressView::default()
            },
            signal.clone(),
        )
        .await
        .expect("complete progress card");
    let calls_before = state.calls().await.len();

    let panel = ControlPanel {
        title: "🎛️ Pi 控制面板".to_owned(),
        badge: Some("auto（配置默认）".to_owned()),
        summary_markdown: "- **权限模式**：`auto`".to_owned(),
        rows: vec![
            ControlPanelRow::Buttons {
                label: Some("权限模式".to_owned()),
                buttons: vec![
                    ControlPanelButton {
                        action_id: "panel:mode".to_owned(),
                        value: Some("plan".to_owned()),
                        label: "Plan".to_owned(),
                        style: OutboundButtonStyle::Secondary,
                        active: false,
                    },
                    ControlPanelButton {
                        action_id: "panel:mode".to_owned(),
                        value: Some("auto".to_owned()),
                        label: "Auto".to_owned(),
                        style: OutboundButtonStyle::Primary,
                        active: true,
                    },
                ],
            },
            ControlPanelRow::Select {
                action_id: "panel:model".to_owned(),
                label: Some("切换模型".to_owned()),
                placeholder: "选择会话模型".to_owned(),
                selected_value: Some("openai/gpt-5".to_owned()),
                options: vec![ControlSelectOption {
                    label: "openai/gpt-5".to_owned(),
                    value: "openai/gpt-5".to_owned(),
                }],
            },
        ],
    };

    // Include a >28KB fallback body to prove control_panel does not chunk Markdown into continuation cards.
    let large_fallback = "x".repeat(MAX_CARD_MARKDOWN_BYTES + 4_096);
    let delivery = OutboundDelivery::new(
        "del-panel-1",
        thread,
        OutboundLevel::DirectReply,
        large_fallback,
    )
    .with_title("🎛️ Pi 控制面板")
    .with_control_panel(panel);

    let receipt = outbound
        .deliver(delivery, signal)
        .await
        .expect("deliver standalone control panel card");
    assert!(receipt.external_message_id.is_some());

    let calls_after = state.calls().await;
    let new_calls = &calls_after[calls_before..];
    assert_eq!(
        new_calls.len(),
        1,
        "control_panel must send exactly 1 standalone message with zero CardKit calls and zero chunking: {new_calls:?}"
    );
    assert_eq!(new_calls[0].method, "POST");
    assert!(
        new_calls[0].path.contains("/open-apis/im/v1/messages"),
        "unexpected path: {}",
        new_calls[0].path
    );
    assert_eq!(new_calls[0].body["msg_type"], "interactive");
    let card: Value = serde_json::from_str(
        new_calls[0].body["content"]
            .as_str()
            .expect("card content string"),
    )
    .expect("parse control panel card JSON");
    assert_eq!(card["schema"], "2.0");
    assert_eq!(card["config"]["update_multi"], true);
    let card_str = card.to_string();
    assert!(card_str.contains("column_set"));
    assert!(card_str.contains("select_static"));
    assert!(card_str.contains("✓ Auto"));
}
