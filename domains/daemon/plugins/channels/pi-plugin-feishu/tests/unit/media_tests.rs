use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use pi_channel_sdk::{
    ChannelDeliveryError, ChannelRuntimeContext, InboundEnvelope, InboundKind, InboxAdmitError,
    InboxReceipt, InboxSink, OutboundAttachment, OutboundAttachmentKind,
};
use serde::Deserialize;
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Notify};
use uuid::Uuid;

use super::*;
use crate::FeishuOptions;
use crate::auth::{FEISHU_CODE_RATE_LIMITED_1, FEISHU_CODE_TOKEN_INVALID_1};
use crate::inbound::FeishuInboundRouter;
use crate::ws::proto::MESSAGE_TYPE_EVENT;

const TEST_APP_ID: &str = "cli_attach_test_001";
const TEST_APP_SECRET: &str = "sec_attach_secret_never_leak_12345";
const PNG_BYTES: &[u8] = &[
    0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D, b'I', b'H', b'D', b'R',
];

struct TempTestDir {
    path: PathBuf,
}

impl TempTestDir {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!("pi-feishu-{label}-{}", Uuid::now_v7()));
        fs::create_dir_all(&path).expect("create temp test dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempTestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

#[derive(Default)]
struct RecordingInbox {
    envelopes: Mutex<Vec<InboundEnvelope>>,
    notify: Notify,
}

impl RecordingInbox {
    async fn snapshot(&self) -> Vec<InboundEnvelope> {
        self.envelopes.lock().await.clone()
    }

    async fn wait_for_len(&self, expected: usize, timeout: Duration) -> Vec<InboundEnvelope> {
        let deadline = Instant::now() + timeout;
        loop {
            let current = self.envelopes.lock().await.clone();
            if current.len() >= expected {
                return current;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(
                !remaining.is_zero(),
                "timed out waiting for {expected} envelopes, only got {}",
                current.len()
            );
            let _ = tokio::time::timeout(remaining, self.notify.notified()).await;
        }
    }
}

impl InboxSink for RecordingInbox {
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
            Ok(InboxReceipt::accepted(Uuid::now_v7().to_string()))
        })
    }
}

#[derive(Clone, Default)]
struct MockAttachmentServerState {
    token_hits: Arc<AtomicUsize>,
    image_upload_hits: Arc<AtomicUsize>,
    file_upload_hits: Arc<AtomicUsize>,
    last_image_upload_body: Arc<Mutex<Vec<u8>>>,
    last_file_upload_body: Arc<Mutex<Vec<u8>>>,
    force_next_image_upload_mode: Arc<Mutex<Option<String>>>,
    force_next_file_upload_mode: Arc<Mutex<Option<String>>>,
}

#[derive(Deserialize)]
struct ResourceQuery {
    #[serde(rename = "type")]
    resource_type: Option<String>,
}

async fn spawn_mock_attachment_server(state: MockAttachmentServerState) -> String {
    let app = Router::new()
        .route(
            "/open-apis/auth/v3/tenant_access_token/internal",
            post(|State(state): State<MockAttachmentServerState>| async move {
                let hit = state.token_hits.fetch_add(1, Ordering::SeqCst) + 1;
                let token = format!("t-attach-tok-v{hit}");
                (
                    StatusCode::OK,
                    Json(json!({
                        "code": 0,
                        "msg": "ok",
                        "tenant_access_token": token,
                        "expire": 7200
                    })),
                )
            }),
        )
        .route(
            "/open-apis/im/v1/messages/{message_id}/resources/{file_key}",
            get(
                |AxumPath((_message_id, file_key)): AxumPath<(String, String)>,
                 Query(query): Query<ResourceQuery>,
                 headers: HeaderMap| async move {
                    let auth = headers
                        .get(header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default();
                    assert!(auth.starts_with("Bearer t-attach-tok-"));
                    let rtype = query.resource_type.as_deref().unwrap_or("");

                    match file_key.as_str() {
                        "img_fast_1" => {
                            assert_eq!(rtype, "image");
                            (
                                StatusCode::OK,
                                [(header::CONTENT_TYPE, HeaderValue::from_static("image/png"))],
                                Bytes::from_static(PNG_BYTES),
                            )
                                .into_response()
                        }
                        "img_slow_1" => {
                            assert_eq!(rtype, "image");
                            tokio::time::sleep(Duration::from_millis(1_600)).await;
                            (
                                StatusCode::OK,
                                [(header::CONTENT_TYPE, HeaderValue::from_static("image/png"))],
                                Bytes::from_static(PNG_BYTES),
                            )
                                .into_response()
                        }
                        "key_234043" => (
                            StatusCode::BAD_REQUEST,
                            Json(json!({
                                "code": FEISHU_CODE_UNSUPPORTED_RESOURCE,
                                "msg": "The resource type is not supported"
                            })),
                        )
                            .into_response(),
                        "img_too_large_header" => {
                            let mut resp_headers = HeaderMap::new();
                            resp_headers.insert(
                                header::CONTENT_TYPE,
                                HeaderValue::from_static("image/png"),
                            );
                            resp_headers.insert(
                                header::CONTENT_LENGTH,
                                HeaderValue::from_static("10485761"),
                            );
                            (StatusCode::OK, resp_headers, Bytes::from_static(b"ignored"))
                                .into_response()
                        }
                        "file_too_large_body" => {
                            assert_eq!(rtype, "file");
                            let oversized = vec![b'x'; 2048];
                            (
                                StatusCode::OK,
                                [(
                                    header::CONTENT_TYPE,
                                    HeaderValue::from_static("application/octet-stream"),
                                )],
                                Bytes::from(oversized),
                            )
                                .into_response()
                        }
                        "file_ok_1" => {
                            assert_eq!(rtype, "file");
                            (
                                StatusCode::OK,
                                [(
                                    header::CONTENT_TYPE,
                                    HeaderValue::from_static("text/plain"),
                                )],
                                Bytes::from_static(b"hello attachment file"),
                            )
                                .into_response()
                        }
                        "file_bm25_plain" => {
                            assert_eq!(rtype, "file");
                            (
                                StatusCode::OK,
                                [(
                                    header::CONTENT_TYPE,
                                    HeaderValue::from_static("text/plain; charset=utf-8"),
                                )],
                                Bytes::from_static(
                                    b"BM25 ranking algorithm scores documents by term frequency and inverse document frequency.",
                                ),
                            )
                                .into_response()
                        }
                        "file_bm25_octet" => {
                            assert_eq!(rtype, "file");
                            (
                                StatusCode::OK,
                                [(
                                    header::CONTENT_TYPE,
                                    HeaderValue::from_static("application/octet-stream"),
                                )],
                                Bytes::from_static(
                                    b"BM25 ranking algorithm scores documents by term frequency and inverse document frequency.",
                                ),
                            )
                                .into_response()
                        }
                        "file_valid_bmp" => {
                            assert_eq!(rtype, "file");
                            let mut bmp = vec![0u8; 58];
                            bmp[0] = b'B';
                            bmp[1] = b'M';
                            bmp[2..6].copy_from_slice(&(58u32).to_le_bytes());
                            bmp[10..14].copy_from_slice(&(54u32).to_le_bytes());
                            bmp[14..18].copy_from_slice(&(40u32).to_le_bytes());
                            (
                                StatusCode::OK,
                                [(
                                    header::CONTENT_TYPE,
                                    HeaderValue::from_static("application/octet-stream"),
                                )],
                                Bytes::from(bmp),
                            )
                                .into_response()
                        }
                        _ => (
                            StatusCode::OK,
                            [(header::CONTENT_TYPE, HeaderValue::from_static("image/png"))],
                            Bytes::from_static(PNG_BYTES),
                        )
                            .into_response(),
                    }
                },
            ),
        )
        .route(
            "/open-apis/im/v1/images",
            post(
                |State(state): State<MockAttachmentServerState>,
                 headers: HeaderMap,
                 body: Bytes| async move {
                    state.image_upload_hits.fetch_add(1, Ordering::SeqCst);
                    let ct = headers
                        .get(header::CONTENT_TYPE)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default();
                    assert!(
                        ct.starts_with("multipart/form-data"),
                        "expected multipart/form-data, got {ct}"
                    );
                    let auth = headers
                        .get(header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default()
                        .to_owned();
                    let mode = state.force_next_image_upload_mode.lock().await.take();
                    match mode.as_deref() {
                        Some("token_invalid_once") => {
                            return (
                                StatusCode::OK,
                                Json(json!({
                                    "code": FEISHU_CODE_TOKEN_INVALID_1,
                                    "msg": format!("expired token {auth} secret={TEST_APP_SECRET}")
                                })),
                            )
                                .into_response();
                        }
                        Some("rate_limit_429_plain") => {
                            return (
                                StatusCode::TOO_MANY_REQUESTS,
                                [(header::RETRY_AFTER, HeaderValue::from_static("7"))],
                                "Too Many Requests",
                            )
                                .into_response();
                        }
                        Some("rate_limit_api") => {
                            return (
                                StatusCode::OK,
                                Json(json!({
                                    "code": FEISHU_CODE_RATE_LIMITED_1,
                                    "msg": "frequency limit"
                                })),
                            )
                                .into_response();
                        }
                        Some("permanent_230002") => {
                            return (
                                StatusCode::FORBIDDEN,
                                Json(json!({
                                    "code": 230002,
                                    "msg": format!("bot not in chat {TEST_APP_SECRET}")
                                })),
                            )
                                .into_response();
                        }
                        _ => {}
                    }
                    *state.last_image_upload_body.lock().await = body.to_vec();
                    (
                        StatusCode::OK,
                        Json(json!({
                            "code": 0,
                            "msg": "ok",
                            "data": {
                                "image_key": "img_v3_uploaded_001"
                            }
                        })),
                    )
                        .into_response()
                },
            ),
        )
        .route(
            "/open-apis/im/v1/files",
            post(
                |State(state): State<MockAttachmentServerState>,
                 headers: HeaderMap,
                 body: Bytes| async move {
                    state.file_upload_hits.fetch_add(1, Ordering::SeqCst);
                    let ct = headers
                        .get(header::CONTENT_TYPE)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default();
                    assert!(
                        ct.starts_with("multipart/form-data"),
                        "expected multipart/form-data, got {ct}"
                    );
                    let mode = state.force_next_file_upload_mode.lock().await.take();
                    if mode.as_deref() == Some("rate_limit_230020") {
                        return (
                            StatusCode::OK,
                            Json(json!({
                                "code": 230020,
                                "msg": "rate limited"
                            })),
                        )
                            .into_response();
                    }
                    *state.last_file_upload_body.lock().await = body.to_vec();
                    (
                        StatusCode::OK,
                        Json(json!({
                            "code": 0,
                            "msg": "ok",
                            "data": {
                                "file_key": "file_v3_uploaded_001"
                            }
                        })),
                    )
                        .into_response()
                },
            ),
        )
        .with_state(state);

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock attachment server");
    let addr = listener.local_addr().expect("mock server addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

fn p2p_image_event_bytes(event_id: &str, message_id: &str, image_key: &str) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "schema": "2.0",
        "header": {
            "event_id": event_id,
            "event_type": "im.message.receive_v1",
            "create_time": "1730000000000"
        },
        "event": {
            "sender": {
                "sender_id": { "open_id": "ou_owner_1" },
                "sender_type": "user"
            },
            "message": {
                "message_id": message_id,
                "chat_id": "oc_p2p_attach",
                "chat_type": "p2p",
                "message_type": "image",
                "content": serde_json::to_string(&json!({ "image_key": image_key })).unwrap(),
                "create_time": "1730000000000"
            }
        }
    }))
    .unwrap()
}

#[tokio::test]
async fn inbound_attachment_fast_path_saves_0700_0600_and_slow_download_returns_ack_within_1200ms_then_admits_async()
 {
    let state = MockAttachmentServerState::default();
    let base_url = spawn_mock_attachment_server(state.clone()).await;
    let tmp = TempTestDir::new("attachments");
    let root_dir = tmp.path().join("daemon").join("attachments").join("feishu");

    let options = FeishuOptions {
        domain: base_url,
        app_id: TEST_APP_ID.to_owned(),
        app_secret: Some(TEST_APP_SECRET.to_owned()),
        attachment_dir: Some(root_dir.clone()),
        ..FeishuOptions::default()
    };
    let auth = FeishuAuthClient::from_options(&options).expect("build auth client");
    let store = FeishuAttachmentStore::from_options(&options);
    assert_eq!(store.root_dir(), root_dir.as_path());

    let router = FeishuInboundRouter::new(options.clone(), auth.clone(), store.clone());
    let inbox = Arc::new(RecordingInbox::default());
    let runtime = ChannelRuntimeContext::new(inbox.clone());

    // 1. Fast path download: saves 0700 dir + 0600 file and populates local path in InboundAttachment.uri_or_data.
    let fast_payload = p2p_image_event_bytes("ev_fast_1", "om_fast_1", "img_fast_1");
    let fast_outcome = router
        .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &fast_payload, &runtime)
        .await;
    assert_eq!(fast_outcome.code, 200);
    let envelopes = inbox.snapshot().await;
    assert_eq!(envelopes.len(), 1);
    let InboundKind::Prompt { attachments, .. } = &envelopes[0].kind else {
        panic!("expected Prompt envelope, got {:?}", envelopes[0].kind);
    };
    assert_eq!(attachments.len(), 1);
    assert_eq!(attachments[0].mime_type.as_deref(), Some("image/png"));
    let saved_path = PathBuf::from(&attachments[0].uri_or_data);
    assert!(
        saved_path.starts_with(&root_dir),
        "saved path must live under attachment_dir: {}",
        saved_path.display()
    );
    assert_eq!(fs::read(&saved_path).expect("read saved image"), PNG_BYTES);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let root_mode = fs::metadata(&root_dir).unwrap().permissions().mode() & 0o777;
        let msg_dir = saved_path.parent().unwrap();
        let dir_mode = fs::metadata(msg_dir).unwrap().permissions().mode() & 0o777;
        let file_mode = fs::metadata(&saved_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(root_mode, 0o700, "attachment root_dir must be 0700");
        assert_eq!(dir_mode, 0o700, "message attachment dir must be 0700");
        assert_eq!(file_mode, 0o600, "attachment file must be 0600");
    }

    // 2. Slow download (1.6s): WS ACK returns code 200 in < 1.4s, then background task admits asynchronously.
    let slow_payload = p2p_image_event_bytes("ev_slow_1", "om_slow_1", "img_slow_1");
    let started = Instant::now();
    let slow_outcome = router
        .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &slow_payload, &runtime)
        .await;
    let elapsed = started.elapsed();
    assert_eq!(slow_outcome.code, 200);
    assert!(
        elapsed < Duration::from_millis(1_400),
        "slow download must return WS ACK within 1.4s (1.2s fast-path budget), took {elapsed:?}"
    );
    assert_eq!(inbox.snapshot().await.len(), 1);

    let after_bg = inbox.wait_for_len(2, Duration::from_secs(3)).await;
    assert_eq!(after_bg.len(), 2);
    let InboundKind::Prompt {
        attachments: slow_attachments,
        ..
    } = &after_bg[1].kind
    else {
        panic!("expected Prompt for async slow download");
    };
    assert_eq!(slow_attachments.len(), 1);
    let slow_path = PathBuf::from(&slow_attachments[0].uri_or_data);
    assert!(slow_path.starts_with(&root_dir));
    assert_eq!(
        fs::read(&slow_path).expect("read slow saved image"),
        PNG_BYTES
    );

    // 3. 234043, size limits (image & file), max 8 per message, and path traversal sanitization.
    let capped_store = FeishuAttachmentStore::new(root_dir.clone(), 10 * 1024 * 1024, 1024, 7);
    let mut specs = vec![
        InboundResourceSpec {
            kind: InboundResourceKind::Image,
            file_key: "key_234043".to_owned(),
            file_name: None,
        },
        InboundResourceSpec {
            kind: InboundResourceKind::Image,
            file_key: "img_too_large_header".to_owned(),
            file_name: Some("huge.png".to_owned()),
        },
        InboundResourceSpec {
            kind: InboundResourceKind::File,
            file_key: "file_too_large_body".to_owned(),
            file_name: Some("big.bin".to_owned()),
        },
        InboundResourceSpec {
            kind: InboundResourceKind::File,
            file_key: "file_ok_1".to_owned(),
            file_name: Some("../../.ssh/id_rsa".to_owned()),
        },
    ];
    for idx in 0..6 {
        specs.push(InboundResourceSpec {
            kind: InboundResourceKind::Image,
            file_key: format!("img_extra_{idx}"),
            file_name: None,
        });
    }
    let batch = capped_store
        .download_message_resources(&auth, "../../escape_msg", &specs)
        .await;
    assert_eq!(batch.attachments.len(), 5);
    assert!(
        batch.notes.iter().any(|n| n.contains("234043")),
        "expected 234043 skip note, got {:?}",
        batch.notes
    );
    assert!(
        batch.notes.iter().any(|n| n.contains("huge.png")),
        "expected oversized image skip note, got {:?}",
        batch.notes
    );
    assert!(
        batch.notes.iter().any(|n| n.contains("big.bin")),
        "expected oversized file skip note, got {:?}",
        batch.notes
    );
    assert!(
        batch
            .notes
            .iter()
            .any(|n| n.contains("2") && n.contains("8")),
        "expected 8-attachment cap note, got {:?}",
        batch.notes
    );
    for att in &batch.attachments {
        let p = PathBuf::from(&att.uri_or_data);
        assert!(
            p.starts_with(&root_dir),
            "path traversal must remain strictly inside root_dir: {}",
            p.display()
        );
        assert!(
            !att.uri_or_data.contains(".."),
            "sanitized path must not contain `..`: {}",
            att.uri_or_data
        );
    }

    // 4. 7-day GC removes old directories while keeping recent ones.
    let gc_root = tmp.path().join("gc_store");
    let gc_store = FeishuAttachmentStore::new(gc_root.clone(), 1024, 1024, 7);
    let old_dir = gc_root.join("om_old_8d");
    let recent_dir = gc_root.join("om_recent_2d");
    fs::create_dir_all(&old_dir).unwrap();
    fs::create_dir_all(&recent_dir).unwrap();
    fs::write(old_dir.join("a.png"), b"old").unwrap();
    fs::write(recent_dir.join("b.png"), b"new").unwrap();
    let now = SystemTime::now();
    let eight_days_ago = now - Duration::from_secs(8 * 86_400);
    let two_days_ago = now - Duration::from_secs(2 * 86_400);
    fs::File::open(&old_dir)
        .unwrap()
        .set_modified(eight_days_ago)
        .unwrap();
    fs::File::open(&recent_dir)
        .unwrap()
        .set_modified(two_days_ago)
        .unwrap();
    let now_ms = i64::try_from(now.duration_since(UNIX_EPOCH).unwrap().as_millis()).unwrap();
    let removed = gc_store.gc_expired(now_ms);
    assert_eq!(removed, 1);
    assert!(!old_dir.exists(), "8-day-old directory must be removed");
    assert!(recent_dir.exists(), "2-day-old directory must be retained");

    // 5. Outbound image & file uploads (including token retry + retryable/permanent error mapping).
    let out_img_path = tmp.path().join("plot.png");
    let out_file_path = tmp.path().join("report.txt");
    fs::write(&out_img_path, PNG_BYTES).unwrap();
    fs::write(&out_file_path, b"quarterly metrics").unwrap();

    let out_img = OutboundAttachment {
        name: "plot.png".to_owned(),
        path: out_img_path.to_string_lossy().into_owned(),
        mime_type: Some("image/png".to_owned()),
        kind: OutboundAttachmentKind::Image,
    };
    let out_file = OutboundAttachment {
        name: "report.txt".to_owned(),
        path: out_file_path.to_string_lossy().into_owned(),
        mime_type: Some("text/plain".to_owned()),
        kind: OutboundAttachmentKind::File,
    };

    *state.force_next_image_upload_mode.lock().await = Some("token_invalid_once".to_owned());
    let img_key = store
        .upload_outbound_image(&auth, &out_img)
        .await
        .expect("upload_outbound_image must retry 99991663 and return image_key");
    assert_eq!(img_key, "img_v3_uploaded_001");
    let img_body = String::from_utf8_lossy(&state.last_image_upload_body.lock().await).into_owned();
    assert!(
        img_body.contains("name=\"image_type\""),
        "missing image_type field"
    );
    assert!(img_body.contains("message"), "expected image_type=message");
    assert!(img_body.contains("name=\"image\""), "missing image field");

    let file_key = store
        .upload_outbound_file(&auth, &out_file)
        .await
        .expect("upload_outbound_file must return file_key");
    assert_eq!(file_key, "file_v3_uploaded_001");
    let file_body = String::from_utf8_lossy(&state.last_file_upload_body.lock().await).into_owned();
    assert!(
        file_body.contains("name=\"file_type\""),
        "missing file_type field"
    );
    assert!(file_body.contains("stream"), "expected file_type=stream");
    assert!(
        file_body.contains("name=\"file_name\""),
        "missing file_name field"
    );
    assert!(file_body.contains("report.txt"), "missing file_name value");
    assert!(file_body.contains("name=\"file\""), "missing file field");

    *state.force_next_image_upload_mode.lock().await = Some("rate_limit_429_plain".to_owned());
    let err_429 = store
        .upload_outbound_image(&auth, &out_img)
        .await
        .expect_err("429 must fail retryably");
    assert!(
        matches!(
            err_429,
            ChannelDeliveryError::Retryable {
                retry_after_ms: Some(7_000),
                ..
            }
        ),
        "expected Retryable with retry_after_ms=7000, got {err_429:?}"
    );

    *state.force_next_image_upload_mode.lock().await = Some("rate_limit_api".to_owned());
    let err_99991400 = store
        .upload_outbound_image(&auth, &out_img)
        .await
        .unwrap_err();
    assert!(
        err_99991400.is_retryable(),
        "99991400 must be retryable: {err_99991400:?}"
    );

    *state.force_next_file_upload_mode.lock().await = Some("rate_limit_230020".to_owned());
    let err_230020 = store
        .upload_outbound_file(&auth, &out_file)
        .await
        .unwrap_err();
    assert!(
        err_230020.is_retryable(),
        "230020 must be retryable: {err_230020:?}"
    );

    *state.force_next_image_upload_mode.lock().await = Some("permanent_230002".to_owned());
    let err_perm = store
        .upload_outbound_image(&auth, &out_img)
        .await
        .unwrap_err();
    assert!(
        matches!(err_perm, ChannelDeliveryError::Permanent { .. }),
        "230002 must be permanent, got {err_perm:?}"
    );
    assert!(
        !err_perm.to_string().contains(TEST_APP_SECRET),
        "error must redact app_secret: {err_perm}"
    );

    // Missing local outbound file fails with Permanent error without issuing network requests.
    let missing = OutboundAttachment {
        name: "missing.txt".to_owned(),
        path: tmp
            .path()
            .join("does-not-exist.txt")
            .to_string_lossy()
            .into_owned(),
        mime_type: None,
        kind: OutboundAttachmentKind::File,
    };
    let missing_err = store
        .upload_outbound_file(&auth, &missing)
        .await
        .expect_err("missing outbound file must fail permanently");
    assert!(matches!(
        missing_err,
        ChannelDeliveryError::Permanent { .. }
    ));
}

#[tokio::test]
async fn bm_prefixed_file_is_not_misclassified_as_bmp_and_long_cjk_filename_persists_under_name_max()
 {
    let state = MockAttachmentServerState::default();
    let base_url = spawn_mock_attachment_server(state).await;
    let tmp = TempTestDir::new("attachments-regressions");
    let root_dir = tmp.path().join("feishu");

    let options = FeishuOptions {
        domain: base_url,
        app_id: TEST_APP_ID.to_owned(),
        app_secret: Some(TEST_APP_SECRET.to_owned()),
        attachment_dir: Some(root_dir.clone()),
        ..FeishuOptions::default()
    };
    let auth = FeishuAuthClient::from_options(&options).expect("build auth client");
    let store = FeishuAttachmentStore::from_options(&options);

    // 1. Files starting with "BM25 ranking..." must NOT be misclassified as image/bmp,
    //    even under application/octet-stream, while a genuine BMP file still detects image/bmp.
    let long_cjk_name = format!("{}.pdf", "需求".repeat(50)); // 100 CJK chars (300 UTF-8 bytes) + ".pdf" = 304 bytes
    assert!(long_cjk_name.len() > 255);

    let specs = vec![
        InboundResourceSpec {
            kind: InboundResourceKind::File,
            file_key: "file_bm25_plain".to_owned(),
            file_name: Some("bm25_notes.txt".to_owned()),
        },
        InboundResourceSpec {
            kind: InboundResourceKind::File,
            file_key: "file_bm25_octet".to_owned(),
            file_name: Some("bm25_raw".to_owned()),
        },
        InboundResourceSpec {
            kind: InboundResourceKind::File,
            file_key: "file_valid_bmp".to_owned(),
            file_name: Some("diagram.bin".to_owned()),
        },
        InboundResourceSpec {
            kind: InboundResourceKind::File,
            file_key: "file_ok_1".to_owned(),
            file_name: Some(long_cjk_name),
        },
    ];

    let batch = store
        .download_message_resources(&auth, "om_regression_1", &specs)
        .await;
    assert!(
        batch.notes.is_empty(),
        "expected all 4 attachments to persist cleanly without ENAMETOOLONG or errors, notes: {:?}",
        batch.notes
    );
    assert_eq!(batch.attachments.len(), 4);

    // BM25 text/plain stays text/plain.
    assert_eq!(
        batch.attachments[0].mime_type.as_deref(),
        Some("text/plain")
    );
    // BM25 application/octet-stream without extension stays application/octet-stream (NOT image/bmp).
    assert_eq!(
        batch.attachments[1].mime_type.as_deref(),
        Some("application/octet-stream")
    );
    // Genuine BMP header under application/octet-stream still sniffs image/bmp.
    assert_eq!(batch.attachments[2].mime_type.as_deref(), Some("image/bmp"));
    // 100-char CJK filename is capped by UTF-8 byte length (<= 180 bytes), preserves .pdf, and exists on disk.
    let cjk_att = &batch.attachments[3];
    assert!(
        cjk_att.name.len() <= 180,
        "sanitized CJK filename must be <= 180 UTF-8 bytes, got {} bytes ({})",
        cjk_att.name.len(),
        cjk_att.name
    );
    assert!(
        cjk_att.name.ends_with(".pdf"),
        "truncated CJK filename must preserve .pdf extension: {}",
        cjk_att.name
    );
    assert_eq!(
        fs::read(&cjk_att.uri_or_data).expect("read persisted long CJK attachment"),
        b"hello attachment file"
    );

    // Explicit non-image header MIME on a File resource is respected even if bytes match image magic.
    assert_eq!(
        resolve_mime_and_ext(
            InboundResourceKind::File,
            Some("text/plain"),
            Some("dump.txt"),
            PNG_BYTES
        )
        .0
        .as_deref(),
        Some("text/plain")
    );

    // Extensionless 100-char CJK filename is also bounded to <= 180 UTF-8 bytes at a valid char boundary.
    let bare_cjk = sanitize_filename_segment(&"文档".repeat(50), "fallback");
    assert!(bare_cjk.len() <= MAX_FILENAME_BYTES);
    assert!(!bare_cjk.is_empty());
}
