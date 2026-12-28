//! Offline end-to-end acceptance suite for `pi-plugin-feishu` against a local deterministic
//! Mock Feishu Open Platform Server (`axum` HTTP + WebSocket `pbbp2`) wired to real
//! `DaemonRuntime`, `DaemonSessionRunner`, `ChannelPluginDriver`, and `FeishuChannelPlugin`.
//!
//! Covers all 9 Acceptance Criteria from `docs/superpowers/specs/2026-12-11-pi-plugin-feishu-design.md` §8:
//! - AC #1: WS endpoint handshake, ping/pong keepalive, fragmented `pbbp2` reassembly, `2 * PingInterval`
//!   stale reconnect, and `< 3s` event/card ACK.
//! - AC #2: 6-digit pairing code verification + automatic pairing confirmation receipt card.
//! - AC #3: 1A P2P main/fork routing + 2A group `@Bot` (`bot_open_id`) + `reply_in_thread: true` + non-owner drop.
//! - AC #4: CardKit v1 streaming progress (`streaming_mode: true`, monotonic `sequence`), final replacement,
//!   and guaranteed `PATCH /cards/:id/settings` (`streaming_mode: false`) across success and error paths.
//! - AC #5: Transparent `Auto` fallback to `PATCH /im/v1/messages/:id` when CardKit lacks scope (`403`/`99991672`).
//! - AC #6: Approval card 3s synchronous callback (`card.action.trigger`), non-owner guard (warning toast,
//!   no `card` overwrite), owner Approve, and owner Revise Form submission waking the session.
//! - AC #7: Inbound `post` multi-image fast download (`0700`/`0600`), `SessionInput.images` delivery with zero
//!   raw bytes in SQLite `state.db`, and `> 1.2s` slow download fast ACK + async admission.
//! - AC #8: Outbound `outbox_send` image upload (`POST /im/v1/images` -> card `img`) + file upload
//!   (`POST /im/v1/files` -> follow-up `file` msg) + sensitive/outside-root security fence.
//! - AC #9: `channel_thread_context` (`GET /im/v1/messages` chronological history) + atomic `DaemonRuntime`
//!   reload draining old WS, rejecting invalid configs without breaking the active WS, and switching cleanly.

use std::collections::{HashMap, VecDeque};
use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::body::{Body, Bytes};
use axum::extract::ws::{Message as AxumWsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch, post, put};
use axum::{Json, Router};
use base64::Engine as _;
use futures::stream;
use pi_channel_sdk::{ChannelPlugin, ChannelPluginDriver, ChannelPluginFactory};
use pi_coding::{Config, Features};
use pi_contract::PrepareContext;
use pi_daemon::{
    DaemonIpcClient, DaemonRuntime, DaemonRuntimeConfig, DaemonSessionHost, DaemonSessionRunner,
    DaemonStore, DurableInbox, DurableOutbox, OwnerPermissionMode, PairingService,
    PrivateDaemonDir, SignalRouter, SpawnedDaemonRuntime, load_signals_config,
};
use pi_plugin_feishu::{FEISHU_CHANNEL_ID, FeishuCardMode, FeishuChannelPlugin, FeishuOptions};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc, oneshot};

// ---------------------------------------------------------------------------
// Independent test-side `pbbp2` protobuf wire codec (server half)
// ---------------------------------------------------------------------------

const FRAME_METHOD_CONTROL: i32 = 0;
const FRAME_METHOD_DATA: i32 = 1;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct MockPbbp2Header {
    key: String,
    value: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct MockPbbp2Frame {
    seq_id: u64,
    log_id: u64,
    service: i32,
    method: i32,
    headers: Vec<MockPbbp2Header>,
    payload_encoding: String,
    payload_type: String,
    payload: Vec<u8>,
    log_id_new: String,
}

impl MockPbbp2Frame {
    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(64 + self.payload.len());
        pb_encode_varint_field(1, self.seq_id, &mut out);
        pb_encode_varint_field(2, self.log_id, &mut out);
        pb_encode_varint_field(3, i64::from(self.service) as u64, &mut out);
        pb_encode_varint_field(4, i64::from(self.method) as u64, &mut out);
        for h in &self.headers {
            let mut hb = Vec::new();
            pb_encode_bytes_field(1, h.key.as_bytes(), &mut hb);
            pb_encode_bytes_field(2, h.value.as_bytes(), &mut hb);
            pb_encode_bytes_field(5, &hb, &mut out);
        }
        if !self.payload_encoding.is_empty() {
            pb_encode_bytes_field(6, self.payload_encoding.as_bytes(), &mut out);
        }
        if !self.payload_type.is_empty() {
            pb_encode_bytes_field(7, self.payload_type.as_bytes(), &mut out);
        }
        if !self.payload.is_empty() {
            pb_encode_bytes_field(8, &self.payload, &mut out);
        }
        if !self.log_id_new.is_empty() {
            pb_encode_bytes_field(9, self.log_id_new.as_bytes(), &mut out);
        }
        out
    }

    fn decode(input: &[u8]) -> Result<Self, String> {
        let mut frame = Self::default();
        let mut pos = 0;
        while pos < input.len() {
            let tag = pb_decode_varint(input, &mut pos)?;
            let field = (tag >> 3) as u32;
            let wt = (tag & 0x07) as u8;
            match (field, wt) {
                (1, 0) => frame.seq_id = pb_decode_varint(input, &mut pos)?,
                (2, 0) => frame.log_id = pb_decode_varint(input, &mut pos)?,
                (3, 0) => frame.service = pb_decode_varint(input, &mut pos)? as i32,
                (4, 0) => frame.method = pb_decode_varint(input, &mut pos)? as i32,
                (5, 2) => {
                    let hb = pb_decode_bytes(input, &mut pos)?;
                    frame.headers.push(decode_header(hb)?);
                }
                (6, 2) => {
                    frame.payload_encoding =
                        String::from_utf8(pb_decode_bytes(input, &mut pos)?.to_vec())
                            .map_err(|e| e.to_string())?;
                }
                (7, 2) => {
                    frame.payload_type =
                        String::from_utf8(pb_decode_bytes(input, &mut pos)?.to_vec())
                            .map_err(|e| e.to_string())?;
                }
                (8, 2) => frame.payload = pb_decode_bytes(input, &mut pos)?.to_vec(),
                (9, 2) => {
                    frame.log_id_new =
                        String::from_utf8(pb_decode_bytes(input, &mut pos)?.to_vec())
                            .map_err(|e| e.to_string())?;
                }
                (_, 0) => {
                    let _ = pb_decode_varint(input, &mut pos)?;
                }
                (_, 2) => {
                    let _ = pb_decode_bytes(input, &mut pos)?;
                }
                _ => return Err(format!("unsupported wire type {wt} for field {field}")),
            }
        }
        Ok(frame)
    }

    fn header(&self, key: &str) -> Option<&str> {
        self.headers
            .iter()
            .rev()
            .find(|h| h.key == key)
            .map(|h| h.value.as_str())
    }
}

fn decode_header(input: &[u8]) -> Result<MockPbbp2Header, String> {
    let mut header = MockPbbp2Header::default();
    let mut pos = 0;
    while pos < input.len() {
        let tag = pb_decode_varint(input, &mut pos)?;
        let field = (tag >> 3) as u32;
        let wt = (tag & 0x07) as u8;
        match (field, wt) {
            (1, 2) => {
                header.key = String::from_utf8(pb_decode_bytes(input, &mut pos)?.to_vec())
                    .map_err(|e| e.to_string())?;
            }
            (2, 2) => {
                header.value = String::from_utf8(pb_decode_bytes(input, &mut pos)?.to_vec())
                    .map_err(|e| e.to_string())?;
            }
            (_, 0) => {
                let _ = pb_decode_varint(input, &mut pos)?;
            }
            (_, 2) => {
                let _ = pb_decode_bytes(input, &mut pos)?;
            }
            _ => return Err(format!("unexpected header wire type {wt}")),
        }
    }
    Ok(header)
}

fn pb_encode_varint(mut v: u64, out: &mut Vec<u8>) {
    loop {
        let mut b = (v & 0x7f) as u8;
        v >>= 7;
        if v != 0 {
            b |= 0x80;
        }
        out.push(b);
        if v == 0 {
            break;
        }
    }
}

fn pb_encode_varint_field(field: u32, v: u64, out: &mut Vec<u8>) {
    pb_encode_varint(u64::from(field) << 3, out);
    pb_encode_varint(v, out);
}

fn pb_encode_bytes_field(field: u32, bytes: &[u8], out: &mut Vec<u8>) {
    pb_encode_varint((u64::from(field) << 3) | 2, out);
    pb_encode_varint(bytes.len() as u64, out);
    out.extend_from_slice(bytes);
}

fn pb_decode_varint(input: &[u8], pos: &mut usize) -> Result<u64, String> {
    let mut result = 0_u64;
    let mut shift = 0_u32;
    for _ in 0..10 {
        if *pos >= input.len() {
            return Err("unexpected EOF".to_owned());
        }
        let b = input[*pos];
        *pos += 1;
        result |= u64::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            return Ok(result);
        }
        shift += 7;
    }
    Err("varint overflow".to_owned())
}

fn pb_decode_bytes<'a>(input: &'a [u8], pos: &mut usize) -> Result<&'a [u8], String> {
    let len = pb_decode_varint(input, pos)? as usize;
    let end = pos.checked_add(len).ok_or("len overflow")?;
    if end > input.len() {
        return Err("truncated bytes".to_owned());
    }
    let slice = &input[*pos..end];
    *pos = end;
    Ok(slice)
}

// ---------------------------------------------------------------------------
// Reusable Offline Mock OpenAI-compatible Server (supports streaming & errors)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum ScriptedTurn {
    ToolCalls(Vec<(&'static str, &'static str, Value)>),
    ToolCallsAfterDelay {
        delay: Duration,
        calls: Vec<(&'static str, &'static str, Value)>,
    },
    Reply(&'static str),
    StreamedReply {
        chunks: Vec<&'static str>,
        chunk_delay: Duration,
    },
    BarrierReply {
        entered: Arc<Notify>,
        release: Arc<Mutex<Option<oneshot::Receiver<()>>>>,
        content: &'static str,
        usage: Option<(u64, u64)>,
    },
    HttpError {
        status: u16,
        body: &'static str,
    },
}

struct MockOpenAiState {
    turns: VecDeque<ScriptedTurn>,
    captured_requests: Vec<Value>,
}

struct MockOpenAiServer {
    base_url: String,
    state: Arc<Mutex<MockOpenAiState>>,
    task: tokio::task::JoinHandle<()>,
}

impl MockOpenAiServer {
    async fn start(turns: Vec<ScriptedTurn>) -> Self {
        let state = Arc::new(Mutex::new(MockOpenAiState {
            turns: turns.into(),
            captured_requests: Vec::new(),
        }));
        let app = Router::new().route(
            "/v1/chat/completions",
            post({
                let state = Arc::clone(&state);
                move |Json(request): Json<Value>| {
                    let state = Arc::clone(&state);
                    async move {
                        let turn = {
                            let mut guard = state.lock().unwrap();
                            guard.captured_requests.push(request);
                            guard
                                .turns
                                .pop_front()
                                .expect("unexpected extra LLM request in scripted Feishu E2E test")
                        };
                        scripted_turn_response(turn).await
                    }
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Self {
            base_url,
            state,
            task,
        }
    }

    fn captured_requests(&self) -> Vec<Value> {
        self.state.lock().unwrap().captured_requests.clone()
    }

    fn request_count(&self) -> usize {
        self.state.lock().unwrap().captured_requests.len()
    }
}

impl Drop for MockOpenAiServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn scripted_turn_response(turn: ScriptedTurn) -> Response {
    match turn {
        ScriptedTurn::ToolCallsAfterDelay { delay, calls } => {
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            Box::pin(scripted_turn_response(ScriptedTurn::ToolCalls(calls))).await
        }
        ScriptedTurn::HttpError { status, body } => {
            let code = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            (code, body.to_owned()).into_response()
        }
        ScriptedTurn::StreamedReply {
            chunks,
            chunk_delay,
        } => {
            let events_stream = stream::unfold(
                (chunks.into_iter(), false, chunk_delay),
                |(mut iter, sent_done, delay)| async move {
                    if sent_done {
                        return None;
                    }
                    if let Some(piece) = iter.next() {
                        if !delay.is_zero() {
                            tokio::time::sleep(delay).await;
                        }
                        let chunk = json!({
                            "id": "feishu-e2e-stream",
                            "object": "chat.completion.chunk",
                            "model": "test-model",
                            "choices": [{
                                "index": 0,
                                "delta": { "role": "assistant", "content": piece },
                                "finish_reason": null
                            }]
                        });
                        Some((
                            Ok::<Bytes, std::io::Error>(Bytes::from(format!("data: {chunk}\n\n"))),
                            (iter, false, delay),
                        ))
                    } else {
                        let end = json!({
                            "id": "feishu-e2e-stream",
                            "object": "chat.completion.chunk",
                            "model": "test-model",
                            "choices": [{
                                "index": 0,
                                "delta": {},
                                "finish_reason": "stop"
                            }]
                        });
                        Some((
                            Ok::<Bytes, std::io::Error>(Bytes::from(format!(
                                "data: {end}\n\ndata: [DONE]\n\n"
                            ))),
                            (iter, true, delay),
                        ))
                    }
                },
            );
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "text/event-stream")
                .body(Body::from_stream(events_stream))
                .unwrap()
        }
        ScriptedTurn::ToolCalls(calls) => {
            let tool_calls: Vec<Value> = calls
                .into_iter()
                .enumerate()
                .map(|(index, (call_id, name, args))| {
                    json!({
                        "index": index,
                        "id": call_id,
                        "type": "function",
                        "function": {
                            "name": name,
                            "arguments": args.to_string(),
                        }
                    })
                })
                .collect();
            let chunk = json!({
                "id": "feishu-e2e",
                "object": "chat.completion.chunk",
                "model": "test-model",
                "choices": [{
                    "index": 0,
                    "delta": { "role": "assistant", "tool_calls": tool_calls },
                    "finish_reason": null
                }]
            });
            let end = json!({
                "id": "feishu-e2e",
                "object": "chat.completion.chunk",
                "model": "test-model",
                "choices": [{ "index": 0, "delta": {}, "finish_reason": "tool_calls" }]
            });
            (
                [(header::CONTENT_TYPE, "text/event-stream")],
                format!("data: {chunk}\n\ndata: {end}\n\ndata: [DONE]\n\n"),
            )
                .into_response()
        }
        ScriptedTurn::Reply(content) => {
            let chunk = json!({
                "id": "feishu-e2e",
                "object": "chat.completion.chunk",
                "model": "test-model",
                "choices": [{
                    "index": 0,
                    "delta": { "role": "assistant", "content": content },
                    "finish_reason": null
                }]
            });
            let end = json!({
                "id": "feishu-e2e",
                "object": "chat.completion.chunk",
                "model": "test-model",
                "choices": [{ "index": 0, "delta": {}, "finish_reason": "stop" }]
            });
            (
                [(header::CONTENT_TYPE, "text/event-stream")],
                format!("data: {chunk}\n\ndata: {end}\n\ndata: [DONE]\n\n"),
            )
                .into_response()
        }
        ScriptedTurn::BarrierReply {
            entered,
            release,
            content,
            usage,
        } => {
            entered.notify_waiters();
            let rx = release.lock().unwrap().take();
            if let Some(rx) = rx {
                let _ = rx.await;
            }
            let chunk = json!({
                "id": "feishu-e2e-barrier",
                "object": "chat.completion.chunk",
                "model": "test-model",
                "choices": [{
                    "index": 0,
                    "delta": { "role": "assistant", "content": content },
                    "finish_reason": null
                }]
            });
            let mut end = json!({
                "id": "feishu-e2e-barrier",
                "object": "chat.completion.chunk",
                "model": "test-model",
                "choices": [{ "index": 0, "delta": {}, "finish_reason": "stop" }]
            });
            if let Some((prompt_tokens, completion_tokens)) = usage {
                end["usage"] = json!({
                    "prompt_tokens": prompt_tokens,
                    "completion_tokens": completion_tokens,
                    "total_tokens": prompt_tokens + completion_tokens,
                });
            }
            (
                [(header::CONTENT_TYPE, "text/event-stream")],
                format!("data: {chunk}\n\ndata: {end}\n\ndata: [DONE]\n\n"),
            )
                .into_response()
        }
    }
}

// ---------------------------------------------------------------------------
// Reusable Offline Mock Feishu Open Platform Server (HTTP + WebSocket pbbp2)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct CardKitCreateCall {
    card_id: String,
    card_json: Value,
}

#[derive(Debug, Clone)]
struct CardKitElementUpdateCall {
    element_id: String,
    content: String,
}

#[derive(Debug, Clone)]
struct CardKitReplaceCall {
    card_json: Value,
}

#[derive(Debug, Clone)]
struct CardKitSettingsPatchCall {
    card_id: String,
    settings_json: Value,
}

#[derive(Debug, Clone)]
struct ImSentMessage {
    message_id: String,
    receive_id: Option<String>,
    reply_to: Option<String>,
    reply_in_thread: Option<bool>,
    msg_type: String,
    content: String,
}

impl ImSentMessage {
    fn parsed_content(&self) -> Value {
        serde_json::from_str(&self.content).unwrap_or(Value::Null)
    }
}

#[derive(Debug, Clone)]
struct ImPatchedMessage {
    message_id: String,
    card_json: Value,
}

#[derive(Debug, Clone)]
struct MockResource {
    bytes: Vec<u8>,
    content_type: String,
    delay: Duration,
}

#[derive(Debug, Clone)]
struct UploadedResource {
    key: String,
    body_bytes: Vec<u8>,
}

#[derive(Debug)]
struct AckResult {
    frame: MockPbbp2Frame,
    elapsed: Duration,
    response_code: i32,
    response_data: Option<Value>,
}

struct ActiveWsHandle {
    conn_id: usize,
    tx: mpsc::UnboundedSender<Vec<u8>>,
}

struct MockFeishuState {
    bot_open_id: String,
    expected_app_id: String,
    expected_app_secret: String,
    ws_url: Mutex<String>,

    token_issue_count: AtomicUsize,
    force_token_expired_once: AtomicBool,

    ws_endpoint_calls: AtomicUsize,
    ws_connections_opened: AtomicUsize,
    ws_connections_closed: AtomicUsize,
    ws_pings_received: AtomicUsize,
    ws_drop_pongs: AtomicBool,
    ws_ping_interval_secs: Mutex<f64>,
    ws_reconnect_interval_secs: Mutex<f64>,
    next_seq_id: AtomicU64,
    active_ws: Mutex<Option<ActiveWsHandle>>,
    pending_acks: Mutex<HashMap<u64, oneshot::Sender<(MockPbbp2Frame, Instant)>>>,
    ws_notify: Notify,

    fail_cardkit_create_permission: AtomicBool,
    cardkit_create_attempts: AtomicUsize,
    next_card_seq: AtomicUsize,
    next_msg_seq: AtomicUsize,
    next_img_seq: AtomicUsize,
    next_file_seq: AtomicUsize,

    cardkit_creates: Mutex<Vec<CardKitCreateCall>>,
    cardkit_element_updates: Mutex<Vec<CardKitElementUpdateCall>>,
    cardkit_replaces: Mutex<Vec<CardKitReplaceCall>>,
    cardkit_settings_patches: Mutex<Vec<CardKitSettingsPatchCall>>,
    /// Chronological arrival-order log of `(card_id, sequence)` across all CardKit mutations.
    cardkit_sequence_log: Mutex<Vec<(String, i32)>>,
    im_sent_messages: Mutex<Vec<ImSentMessage>>,
    im_patched_messages: Mutex<Vec<ImPatchedMessage>>,
    im_history_items: Mutex<Vec<Value>>,
    im_history_queries: Mutex<Vec<HashMap<String, String>>>,
    chat_members: Mutex<HashMap<String, Vec<(String, String)>>>,
    chat_member_queries: AtomicUsize,
    resources: Mutex<HashMap<String, MockResource>>,
    uploaded_images: Mutex<Vec<UploadedResource>>,
    uploaded_files: Mutex<Vec<UploadedResource>>,
    rest_notify: Notify,
}

impl MockFeishuState {
    fn has_delivered_text(&self, needle: &str) -> bool {
        self.im_sent_messages
            .lock()
            .unwrap()
            .iter()
            .any(|m| m.content.contains(needle))
            || self
                .im_patched_messages
                .lock()
                .unwrap()
                .iter()
                .any(|p| p.card_json.to_string().contains(needle))
            || self
                .cardkit_replaces
                .lock()
                .unwrap()
                .iter()
                .any(|r| r.card_json.to_string().contains(needle))
    }

    fn has_thread_reply_with_text(&self, expected_reply_to: &str, needle: &str) -> bool {
        let sent = self.im_sent_messages.lock().unwrap();
        let patched = self.im_patched_messages.lock().unwrap();
        sent.iter().any(|m| {
            m.reply_to.as_deref() == Some(expected_reply_to)
                && m.reply_in_thread == Some(true)
                && (m.content.contains(needle)
                    || patched.iter().any(|p| {
                        p.message_id == m.message_id && p.card_json.to_string().contains(needle)
                    }))
        })
    }
}

struct MockFeishuServer {
    base_url: String,
    state: Arc<MockFeishuState>,
    task: tokio::task::JoinHandle<()>,
}

impl MockFeishuServer {
    async fn start(app_id: &str, app_secret: &str) -> Self {
        Self::start_with_ws_timing(app_id, app_secret, 60.0, 0.05).await
    }

    async fn start_with_ws_timing(
        app_id: &str,
        app_secret: &str,
        ping_interval_secs: f64,
        reconnect_interval_secs: f64,
    ) -> Self {
        let state = Arc::new(MockFeishuState {
            bot_open_id: "ou_mock_feishu_bot".to_owned(),
            expected_app_id: app_id.to_owned(),
            expected_app_secret: app_secret.to_owned(),
            ws_url: Mutex::new(String::new()),
            token_issue_count: AtomicUsize::new(0),
            force_token_expired_once: AtomicBool::new(false),
            ws_endpoint_calls: AtomicUsize::new(0),
            ws_connections_opened: AtomicUsize::new(0),
            ws_connections_closed: AtomicUsize::new(0),
            ws_pings_received: AtomicUsize::new(0),
            ws_drop_pongs: AtomicBool::new(false),
            ws_ping_interval_secs: Mutex::new(ping_interval_secs),
            ws_reconnect_interval_secs: Mutex::new(reconnect_interval_secs),
            next_seq_id: AtomicU64::new(100),
            active_ws: Mutex::new(None),
            pending_acks: Mutex::new(HashMap::new()),
            ws_notify: Notify::new(),
            fail_cardkit_create_permission: AtomicBool::new(false),
            cardkit_create_attempts: AtomicUsize::new(0),
            next_card_seq: AtomicUsize::new(1),
            next_msg_seq: AtomicUsize::new(1),
            next_img_seq: AtomicUsize::new(1),
            next_file_seq: AtomicUsize::new(1),
            cardkit_creates: Mutex::new(Vec::new()),
            cardkit_element_updates: Mutex::new(Vec::new()),
            cardkit_replaces: Mutex::new(Vec::new()),
            cardkit_settings_patches: Mutex::new(Vec::new()),
            cardkit_sequence_log: Mutex::new(Vec::new()),
            im_sent_messages: Mutex::new(Vec::new()),
            im_patched_messages: Mutex::new(Vec::new()),
            im_history_items: Mutex::new(Vec::new()),
            im_history_queries: Mutex::new(Vec::new()),
            chat_members: Mutex::new(HashMap::new()),
            chat_member_queries: AtomicUsize::new(0),
            resources: Mutex::new(HashMap::new()),
            uploaded_images: Mutex::new(Vec::new()),
            uploaded_files: Mutex::new(Vec::new()),
            rest_notify: Notify::new(),
        });

        let app = Router::new()
            .route(
                "/open-apis/auth/v3/tenant_access_token/internal",
                post(handle_tenant_token),
            )
            .route("/open-apis/bot/v3/info", get(handle_bot_info))
            .route("/callback/ws/endpoint", post(handle_ws_endpoint))
            .route("/ws", get(handle_ws_upgrade))
            .route("/open-apis/cardkit/v1/cards", post(handle_cardkit_create))
            .route(
                "/open-apis/cardkit/v1/cards/{card_id}/elements/{element_id}/content",
                put(handle_cardkit_element_update),
            )
            .route(
                "/open-apis/cardkit/v1/cards/{card_id}",
                put(handle_cardkit_replace),
            )
            .route(
                "/open-apis/cardkit/v1/cards/{card_id}/settings",
                patch(handle_cardkit_settings),
            )
            .route(
                "/open-apis/im/v1/messages",
                post(handle_im_send_message).get(handle_im_list_messages),
            )
            .route(
                "/open-apis/im/v1/messages/{message_id}/reply",
                post(handle_im_reply_message),
            )
            .route(
                "/open-apis/im/v1/messages/{message_id}",
                patch(handle_im_patch_message),
            )
            .route(
                "/open-apis/im/v1/messages/{message_id}/resources/{file_key}",
                get(handle_im_download_resource),
            )
            .route(
                "/open-apis/im/v1/chats/{chat_id}/members",
                get(handle_im_list_chat_members),
            )
            .route("/open-apis/im/v1/images", post(handle_im_upload_image))
            .route("/open-apis/im/v1/files", post(handle_im_upload_file))
            .with_state(Arc::clone(&state));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        *state.ws_url.lock().unwrap() = format!("ws://{addr}/ws?service_id=101");
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        Self {
            base_url: format!("http://{addr}"),
            state,
            task,
        }
    }

    async fn wait_for_ws_connections(&self, min_opened: usize, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        loop {
            let notified = self.state.ws_notify.notified();
            if self.state.ws_connections_opened.load(Ordering::SeqCst) >= min_opened
                && self.state.active_ws.lock().unwrap().is_some()
            {
                return;
            }
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .expect("timed out waiting for Feishu WS connection");
            let _ = tokio::time::timeout(remaining.min(Duration::from_millis(50)), notified).await;
        }
    }

    async fn wait_for_ws_pings(&self, min_pings: usize, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        loop {
            let notified = self.state.ws_notify.notified();
            if self.state.ws_pings_received.load(Ordering::SeqCst) >= min_pings {
                return;
            }
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .expect("timed out waiting for Feishu WS ping");
            let _ = tokio::time::timeout(remaining.min(Duration::from_millis(50)), notified).await;
        }
    }

    async fn push_data_frame(
        &self,
        frame_type: &str,
        message_id: &str,
        payload: Vec<u8>,
        fragments: usize,
    ) -> AckResult {
        let tx = self
            .state
            .active_ws
            .lock()
            .unwrap()
            .as_ref()
            .expect("active WS connection must exist")
            .tx
            .clone();

        let sum = fragments.max(1);
        let chunk_size = payload.len().div_ceil(sum).max(1);
        let pieces: Vec<Vec<u8>> = if sum == 1 {
            vec![payload]
        } else {
            let mut v: Vec<Vec<u8>> = payload.chunks(chunk_size).map(|c| c.to_vec()).collect();
            while v.len() < sum {
                v.push(Vec::new());
            }
            v
        };

        // Send out-of-order when multi-fragment (last fragment arrives last so ACK corresponds to it).
        let mut send_order: Vec<usize> = (0..pieces.len()).collect();
        if pieces.len() >= 3 {
            send_order.swap(0, 1);
            // Send seq=1, seq=2, ..., seq=0 so seq=0 completes assembly!
            let first = send_order.remove(1);
            send_order.push(first);
        }

        let mut last_rx = None;
        let mut started_at = Instant::now();
        for (idx, seq) in send_order.iter().copied().enumerate() {
            let seq_id = self.state.next_seq_id.fetch_add(1, Ordering::SeqCst);
            let frame = MockPbbp2Frame {
                seq_id,
                log_id: seq_id,
                service: 101,
                method: FRAME_METHOD_DATA,
                headers: vec![
                    MockPbbp2Header {
                        key: "type".to_owned(),
                        value: frame_type.to_owned(),
                    },
                    MockPbbp2Header {
                        key: "message_id".to_owned(),
                        value: message_id.to_owned(),
                    },
                    MockPbbp2Header {
                        key: "sum".to_owned(),
                        value: pieces.len().to_string(),
                    },
                    MockPbbp2Header {
                        key: "seq".to_owned(),
                        value: seq.to_string(),
                    },
                ],
                payload: pieces[seq].clone(),
                ..MockPbbp2Frame::default()
            };
            if idx + 1 == send_order.len() {
                let (ack_tx, ack_rx) = oneshot::channel();
                self.state
                    .pending_acks
                    .lock()
                    .unwrap()
                    .insert(seq_id, ack_tx);
                started_at = Instant::now();
                last_rx = Some(ack_rx);
            }
            tx.send(frame.encode()).expect("send mock WS frame");
        }

        let (ack_frame, acked_at) = tokio::time::timeout(Duration::from_secs(5), last_rx.unwrap())
            .await
            .expect("timed out waiting for pbbp2 ACK frame")
            .expect("ACK channel dropped");
        let elapsed = acked_at.saturating_duration_since(started_at);
        let parsed: Value =
            serde_json::from_slice(&ack_frame.payload).unwrap_or_else(|_| json!({}));
        let response_code = parsed.get("code").and_then(Value::as_i64).unwrap_or(-1) as i32;
        let response_data = parsed.get("data").and_then(Value::as_str).and_then(|b64| {
            base64::engine::general_purpose::STANDARD
                .decode(b64)
                .ok()
                .and_then(|raw| serde_json::from_slice::<Value>(&raw).ok())
        });

        AckResult {
            frame: ack_frame,
            elapsed,
            response_code,
            response_data,
        }
    }

    async fn push_event(&self, message_id: &str, event: Value) -> AckResult {
        self.push_data_frame("event", message_id, serde_json::to_vec(&event).unwrap(), 1)
            .await
    }

    async fn push_fragmented_event(
        &self,
        message_id: &str,
        event: Value,
        fragments: usize,
    ) -> AckResult {
        self.push_data_frame(
            "event",
            message_id,
            serde_json::to_vec(&event).unwrap(),
            fragments,
        )
        .await
    }

    async fn push_card_action(&self, message_id: &str, event: Value) -> AckResult {
        self.push_data_frame("card", message_id, serde_json::to_vec(&event).unwrap(), 1)
            .await
    }

    fn register_resource(&self, key: &str, bytes: Vec<u8>, content_type: &str, delay: Duration) {
        self.state.resources.lock().unwrap().insert(
            key.to_owned(),
            MockResource {
                bytes,
                content_type: content_type.to_owned(),
                delay,
            },
        );
    }

    async fn wait_for_rest<F>(&self, timeout: Duration, mut pred: F)
    where
        F: FnMut(&MockFeishuState) -> bool,
    {
        let deadline = Instant::now() + timeout;
        loop {
            let notified = self.state.rest_notify.notified();
            if pred(&self.state) {
                return;
            }
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .expect("timed out waiting for expected MockFeishuServer REST condition");
            let _ = tokio::time::timeout(remaining.min(Duration::from_millis(50)), notified).await;
        }
    }
}

impl Drop for MockFeishuServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn handle_tenant_token(
    State(state): State<Arc<MockFeishuState>>,
    Json(body): Json<Value>,
) -> Response {
    let app_id = body.get("app_id").and_then(Value::as_str).unwrap_or("");
    let app_secret = body.get("app_secret").and_then(Value::as_str).unwrap_or("");
    if app_id != state.expected_app_id || app_secret != state.expected_app_secret {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "code": 10003, "msg": "invalid app credentials" })),
        )
            .into_response();
    }
    let n = state.token_issue_count.fetch_add(1, Ordering::SeqCst) + 1;
    state.rest_notify.notify_waiters();
    Json(json!({
        "code": 0,
        "msg": "ok",
        "tenant_access_token": format!("t-mock-token-{n}"),
        "expire": 7200
    }))
    .into_response()
}

fn check_token_expiry(state: &MockFeishuState) -> Option<Response> {
    if state.force_token_expired_once.swap(false, Ordering::SeqCst) {
        return Some(
            (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "code": 99_991_663, "msg": "tenant_access_token invalid" })),
            )
                .into_response(),
        );
    }
    None
}

async fn handle_bot_info(State(state): State<Arc<MockFeishuState>>) -> Response {
    if let Some(resp) = check_token_expiry(&state) {
        return resp;
    }
    state.rest_notify.notify_waiters();
    Json(json!({
        "code": 0,
        "msg": "ok",
        "bot": { "open_id": state.bot_open_id }
    }))
    .into_response()
}

async fn handle_ws_endpoint(
    State(state): State<Arc<MockFeishuState>>,
    Json(body): Json<Value>,
) -> Response {
    let app_id = body.get("AppID").and_then(Value::as_str).unwrap_or("");
    let app_secret = body.get("AppSecret").and_then(Value::as_str).unwrap_or("");
    if app_id != state.expected_app_id || app_secret != state.expected_app_secret {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "code": 10003, "msg": "invalid ws credentials" })),
        )
            .into_response();
    }
    state.ws_endpoint_calls.fetch_add(1, Ordering::SeqCst);
    let ws_url = state.ws_url.lock().unwrap().clone();
    let ping_secs = *state.ws_ping_interval_secs.lock().unwrap();
    let reconnect_secs = *state.ws_reconnect_interval_secs.lock().unwrap();
    state.ws_notify.notify_waiters();
    Json(json!({
        "code": 0,
        "msg": "ok",
        "data": {
            "URL": ws_url,
            "ClientConfig": {
                "ReconnectCount": -1,
                "ReconnectInterval": reconnect_secs,
                "ReconnectNonce": 0,
                "PingInterval": ping_secs
            }
        }
    }))
    .into_response()
}

async fn handle_ws_upgrade(
    State(state): State<Arc<MockFeishuState>>,
    ws: WebSocketUpgrade,
) -> Response {
    ws.on_upgrade(move |socket| run_mock_ws_connection(state, socket))
        .into_response()
}

async fn run_mock_ws_connection(state: Arc<MockFeishuState>, mut socket: WebSocket) {
    let (tx, mut rx) = mpsc::unbounded_channel::<Vec<u8>>();
    let conn_id = state.ws_connections_opened.fetch_add(1, Ordering::SeqCst) + 1;
    *state.active_ws.lock().unwrap() = Some(ActiveWsHandle { conn_id, tx });
    state.ws_notify.notify_waiters();

    loop {
        tokio::select! {
            Some(outbound) = rx.recv() => {
                if socket.send(AxumWsMessage::Binary(outbound.into())).await.is_err() {
                    break;
                }
            }
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(AxumWsMessage::Binary(bytes))) => {
                        let Ok(frame) = MockPbbp2Frame::decode(&bytes) else {
                            continue;
                        };
                        if frame.method == FRAME_METHOD_CONTROL && frame.header("type") == Some("ping") {
                            state.ws_pings_received.fetch_add(1, Ordering::SeqCst);
                            state.ws_notify.notify_waiters();
                            if !state.ws_drop_pongs.load(Ordering::SeqCst) {
                                let ping_secs = *state.ws_ping_interval_secs.lock().unwrap();
                                let reconnect_secs = *state.ws_reconnect_interval_secs.lock().unwrap();
                                let pong = MockPbbp2Frame {
                                    seq_id: frame.seq_id,
                                    log_id: frame.log_id,
                                    service: frame.service,
                                    method: FRAME_METHOD_CONTROL,
                                    headers: vec![MockPbbp2Header {
                                        key: "type".to_owned(),
                                        value: "pong".to_owned(),
                                    }],
                                    payload: serde_json::to_vec(&json!({
                                        "ReconnectCount": -1,
                                        "ReconnectInterval": reconnect_secs,
                                        "ReconnectNonce": 0,
                                        "PingInterval": ping_secs
                                    })).unwrap(),
                                    ..MockPbbp2Frame::default()
                                };
                                if socket.send(AxumWsMessage::Binary(pong.encode().into())).await.is_err() {
                                    break;
                                }
                            }
                        } else if frame.method == FRAME_METHOD_DATA {
                            let tx = state.pending_acks.lock().unwrap().remove(&frame.seq_id);
                            if let Some(tx) = tx {
                                let _ = tx.send((frame, Instant::now()));
                            }
                        }
                    }
                    Some(Ok(AxumWsMessage::Close(_))) | Some(Err(_)) | None => break,
                    _ => {}
                }
            }
        }
    }

    {
        let mut active = state.active_ws.lock().unwrap();
        if active.as_ref().is_some_and(|h| h.conn_id == conn_id) {
            *active = None;
        }
    }
    state.ws_connections_closed.fetch_add(1, Ordering::SeqCst);
    state.ws_notify.notify_waiters();
}

async fn handle_cardkit_create(
    State(state): State<Arc<MockFeishuState>>,
    Json(body): Json<Value>,
) -> Response {
    if let Some(resp) = check_token_expiry(&state) {
        return resp;
    }
    state.cardkit_create_attempts.fetch_add(1, Ordering::SeqCst);
    if state.fail_cardkit_create_permission.load(Ordering::SeqCst) {
        state.rest_notify.notify_waiters();
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "code": 99_991_672,
                "msg": "Access denied. One of the following scopes is required: cardkit:card:write"
            })),
        )
            .into_response();
    }
    let card_seq = state.next_card_seq.fetch_add(1, Ordering::SeqCst);
    let card_id = format!("card_mock_{card_seq}");
    let card_json = body
        .get("data")
        .and_then(Value::as_str)
        .and_then(|s| serde_json::from_str::<Value>(s).ok())
        .unwrap_or(Value::Null);
    state
        .cardkit_creates
        .lock()
        .unwrap()
        .push(CardKitCreateCall {
            card_id: card_id.clone(),
            card_json,
        });
    state.rest_notify.notify_waiters();
    Json(json!({
        "code": 0,
        "msg": "ok",
        "data": { "card_id": card_id }
    }))
    .into_response()
}

async fn handle_cardkit_element_update(
    State(state): State<Arc<MockFeishuState>>,
    AxumPath((card_id, element_id)): AxumPath<(String, String)>,
    Json(body): Json<Value>,
) -> Response {
    if let Some(resp) = check_token_expiry(&state) {
        return resp;
    }
    let content = body
        .get("content")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let sequence = body.get("sequence").and_then(Value::as_i64).unwrap_or(0) as i32;
    state
        .cardkit_sequence_log
        .lock()
        .unwrap()
        .push((card_id, sequence));
    state
        .cardkit_element_updates
        .lock()
        .unwrap()
        .push(CardKitElementUpdateCall {
            element_id,
            content,
        });
    state.rest_notify.notify_waiters();
    Json(json!({ "code": 0, "msg": "ok" })).into_response()
}

async fn handle_cardkit_replace(
    State(state): State<Arc<MockFeishuState>>,
    AxumPath(card_id): AxumPath<String>,
    Json(body): Json<Value>,
) -> Response {
    if let Some(resp) = check_token_expiry(&state) {
        return resp;
    }
    let card_json = body
        .get("card")
        .and_then(|c| c.get("data"))
        .and_then(Value::as_str)
        .and_then(|s| serde_json::from_str::<Value>(s).ok())
        .unwrap_or(Value::Null);
    let sequence = body.get("sequence").and_then(Value::as_i64).unwrap_or(0) as i32;
    state
        .cardkit_sequence_log
        .lock()
        .unwrap()
        .push((card_id, sequence));
    state
        .cardkit_replaces
        .lock()
        .unwrap()
        .push(CardKitReplaceCall { card_json });
    state.rest_notify.notify_waiters();
    Json(json!({ "code": 0, "msg": "ok" })).into_response()
}

async fn handle_cardkit_settings(
    State(state): State<Arc<MockFeishuState>>,
    AxumPath(card_id): AxumPath<String>,
    Json(body): Json<Value>,
) -> Response {
    if let Some(resp) = check_token_expiry(&state) {
        return resp;
    }
    let settings_json = body
        .get("settings")
        .and_then(Value::as_str)
        .and_then(|s| serde_json::from_str::<Value>(s).ok())
        .unwrap_or(Value::Null);
    let sequence = body.get("sequence").and_then(Value::as_i64).unwrap_or(0) as i32;
    state
        .cardkit_sequence_log
        .lock()
        .unwrap()
        .push((card_id.clone(), sequence));
    state
        .cardkit_settings_patches
        .lock()
        .unwrap()
        .push(CardKitSettingsPatchCall {
            card_id,
            settings_json,
        });
    state.rest_notify.notify_waiters();
    Json(json!({ "code": 0, "msg": "ok" })).into_response()
}

async fn handle_im_send_message(
    State(state): State<Arc<MockFeishuState>>,
    Json(body): Json<Value>,
) -> Response {
    if let Some(resp) = check_token_expiry(&state) {
        return resp;
    }
    let msg_id = format!(
        "om_sent_{}",
        state.next_msg_seq.fetch_add(1, Ordering::SeqCst)
    );
    state.im_sent_messages.lock().unwrap().push(ImSentMessage {
        message_id: msg_id.clone(),
        receive_id: body
            .get("receive_id")
            .and_then(Value::as_str)
            .map(str::to_owned),
        reply_to: None,
        reply_in_thread: None,
        msg_type: body
            .get("msg_type")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
        content: body
            .get("content")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
    });
    state.rest_notify.notify_waiters();
    Json(json!({
        "code": 0,
        "msg": "ok",
        "data": { "message_id": msg_id }
    }))
    .into_response()
}

async fn handle_im_list_chat_members(
    State(state): State<Arc<MockFeishuState>>,
    AxumPath(chat_id): AxumPath<String>,
) -> Response {
    if let Some(resp) = check_token_expiry(&state) {
        return resp;
    }
    state.chat_member_queries.fetch_add(1, Ordering::SeqCst);
    let items: Vec<Value> = state
        .chat_members
        .lock()
        .unwrap()
        .get(&chat_id)
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .map(|(member_id, name)| json!({ "member_id": member_id, "name": name }))
        .collect();
    state.rest_notify.notify_waiters();
    Json(json!({
        "code": 0,
        "msg": "ok",
        "data": {
            "has_more": false,
            "items": items
        }
    }))
    .into_response()
}

async fn handle_im_reply_message(
    State(state): State<Arc<MockFeishuState>>,
    AxumPath(reply_to): AxumPath<String>,
    Json(body): Json<Value>,
) -> Response {
    if let Some(resp) = check_token_expiry(&state) {
        return resp;
    }
    let msg_id = format!(
        "om_sent_{}",
        state.next_msg_seq.fetch_add(1, Ordering::SeqCst)
    );
    state.im_sent_messages.lock().unwrap().push(ImSentMessage {
        message_id: msg_id.clone(),
        receive_id: None,
        reply_to: Some(reply_to),
        reply_in_thread: body.get("reply_in_thread").and_then(Value::as_bool),
        msg_type: body
            .get("msg_type")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
        content: body
            .get("content")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
    });
    state.rest_notify.notify_waiters();
    Json(json!({
        "code": 0,
        "msg": "ok",
        "data": { "message_id": msg_id }
    }))
    .into_response()
}

async fn handle_im_patch_message(
    State(state): State<Arc<MockFeishuState>>,
    AxumPath(message_id): AxumPath<String>,
    Json(body): Json<Value>,
) -> Response {
    if let Some(resp) = check_token_expiry(&state) {
        return resp;
    }
    let content = body
        .get("content")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let card_json = serde_json::from_str::<Value>(&content).unwrap_or(Value::Null);
    state
        .im_patched_messages
        .lock()
        .unwrap()
        .push(ImPatchedMessage {
            message_id,
            card_json,
        });
    state.rest_notify.notify_waiters();
    Json(json!({ "code": 0, "msg": "ok" })).into_response()
}

async fn handle_im_list_messages(
    State(state): State<Arc<MockFeishuState>>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    if let Some(resp) = check_token_expiry(&state) {
        return resp;
    }
    state.im_history_queries.lock().unwrap().push(query);
    let items = state.im_history_items.lock().unwrap().clone();
    state.rest_notify.notify_waiters();
    Json(json!({
        "code": 0,
        "msg": "ok",
        "data": {
            "has_more": false,
            "items": items
        }
    }))
    .into_response()
}

async fn handle_im_download_resource(
    State(state): State<Arc<MockFeishuState>>,
    AxumPath((_message_id, file_key)): AxumPath<(String, String)>,
) -> Response {
    if let Some(resp) = check_token_expiry(&state) {
        return resp;
    }
    let maybe = state.resources.lock().unwrap().get(&file_key).cloned();
    let Some(res) = maybe else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "code": 234_001, "msg": "resource not found" })),
        )
            .into_response();
    };
    if !res.delay.is_zero() {
        tokio::time::sleep(res.delay).await;
    }
    state.rest_notify.notify_waiters();
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, res.content_type)
        .body(Body::from(res.bytes))
        .unwrap()
}

async fn handle_im_upload_image(
    State(state): State<Arc<MockFeishuState>>,
    _headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Some(resp) = check_token_expiry(&state) {
        return resp;
    }
    let key = format!(
        "img_v3_mock_{}",
        state.next_img_seq.fetch_add(1, Ordering::SeqCst)
    );
    state
        .uploaded_images
        .lock()
        .unwrap()
        .push(UploadedResource {
            key: key.clone(),
            body_bytes: body.to_vec(),
        });
    state.rest_notify.notify_waiters();
    Json(json!({
        "code": 0,
        "msg": "ok",
        "data": { "image_key": key }
    }))
    .into_response()
}

async fn handle_im_upload_file(
    State(state): State<Arc<MockFeishuState>>,
    _headers: HeaderMap,
    body: Bytes,
) -> Response {
    if let Some(resp) = check_token_expiry(&state) {
        return resp;
    }
    let key = format!(
        "file_v3_mock_{}",
        state.next_file_seq.fetch_add(1, Ordering::SeqCst)
    );
    state.uploaded_files.lock().unwrap().push(UploadedResource {
        key: key.clone(),
        body_bytes: body.to_vec(),
    });
    state.rest_notify.notify_waiters();
    Json(json!({
        "code": 0,
        "msg": "ok",
        "data": { "file_key": key }
    }))
    .into_response()
}

// ---------------------------------------------------------------------------
// Harness & Event Builders
// ---------------------------------------------------------------------------

fn init_git_repo(repo: &Path) {
    fs::create_dir_all(repo.join("src")).unwrap();
    let run = |args: &[&str]| {
        let out = Command::new("git")
            .current_dir(repo)
            .args(args)
            .env("GIT_AUTHOR_NAME", "Pi Test")
            .env("GIT_AUTHOR_EMAIL", "pi@example.com")
            .env("GIT_COMMITTER_NAME", "Pi Test")
            .env("GIT_COMMITTER_EMAIL", "pi@example.com")
            .output()
            .expect("run git");
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    };
    run(&["init", "-b", "main"]);
    fs::write(
        repo.join("src/lib.rs"),
        "pub fn health() -> &'static str { \"ok\" }\n",
    )
    .unwrap();
    run(&["add", "."]);
    run(&["commit", "-m", "initial"]);
}

fn write_daemon_fixture_files(agent_dir: &Path, openai_base_url: &str, checkout_repo: &Path) {
    fs::create_dir_all(agent_dir).unwrap();
    fs::write(
        agent_dir.join("models.json"),
        json!({
            "providers": {
                "feishu-e2e-fixture": {
                    "baseUrl": openai_base_url,
                    "api": "openai-completions",
                    "apiKey": "fixture-key",
                    "models": [{
                        "id": "test-model",
                        "input": ["text", "image"],
                        "contextWindow": 100000,
                        "maxTokens": 1024
                    }]
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    fs::write(
        agent_dir.join("memory.json"),
        r#"{"version":1,"enabled":false}"#,
    )
    .unwrap();
    fs::write(
        agent_dir.join("workspaces.json"),
        json!([{
            "name": "checkout",
            "primaryRoot": checkout_repo,
            "default": true
        }])
        .to_string(),
    )
    .unwrap();
}

fn build_coding_config(cwd: &Path, agent_dir: &Path) -> Config {
    let mut cfg = Config::new(cwd.to_path_buf(), agent_dir.to_path_buf());
    cfg.provider = "feishu-e2e-fixture".to_owned();
    cfg.model = Some("test-model".to_owned());
    cfg.offline = true;
    cfg.trust_override = Some(true);
    cfg.discover_extensions = false;
    cfg.load_mcp_config = false;
    cfg.features = Features::none();
    cfg
}

fn build_feishu_options(
    mock: &MockFeishuServer,
    agent_dir: &Path,
    card_mode: FeishuCardMode,
    throttle_ms: u64,
) -> FeishuOptions {
    FeishuOptions {
        enabled: true,
        channel_id: FEISHU_CHANNEL_ID.to_owned(),
        domain: mock.base_url.clone(),
        app_id: mock.state.expected_app_id.clone(),
        app_secret: Some(mock.state.expected_app_secret.clone()),
        app_secret_env: None,
        card_mode,
        follow_up_without_mention: false,
        throttle_ms,
        attachment_dir: Some(
            agent_dir
                .join("daemon")
                .join("attachments")
                .join(FEISHU_CHANNEL_ID),
        ),
        ..FeishuOptions::default()
    }
}

fn spawn_feishu_daemon(
    agent_dir: &Path,
    cwd: &Path,
    feishu_opts: FeishuOptions,
    progress_throttle_interval: Duration,
    reload_source: Option<Arc<Mutex<Result<FeishuOptions, String>>>>,
) -> (SpawnedDaemonRuntime, DaemonIpcClient, DaemonStore) {
    spawn_feishu_daemon_with_mode(
        agent_dir,
        cwd,
        feishu_opts,
        progress_throttle_interval,
        reload_source,
        None,
    )
}

fn spawn_feishu_daemon_with_mode(
    agent_dir: &Path,
    cwd: &Path,
    feishu_opts: FeishuOptions,
    progress_throttle_interval: Duration,
    reload_source: Option<Arc<Mutex<Result<FeishuOptions, String>>>>,
    permission_mode: Option<OwnerPermissionMode>,
) -> (SpawnedDaemonRuntime, DaemonIpcClient, DaemonStore) {
    let daemon_dir = PrivateDaemonDir::open(agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let prepare_ctx = PrepareContext::default();
    let feishu_plugin = FeishuChannelPlugin::prepare(&prepare_ctx, feishu_opts)
        .expect("prepare FeishuChannelPlugin")
        .expect("FeishuChannelPlugin enabled");
    let channel_driver = Arc::new(
        ChannelPluginDriver::prepare(
            &prepare_ctx,
            vec![ChannelPluginFactory::pinned(Arc::new(feishu_plugin))],
        )
        .expect("prepare ChannelPluginDriver"),
    );

    let cfg = build_coding_config(cwd, agent_dir);
    let mut runner = DaemonSessionRunner::new(cfg, store.clone())
        .unwrap()
        .with_channel_driver(Arc::clone(&channel_driver));
    if let Some(mode) = permission_mode {
        runner = runner.with_permission_mode(mode);
    }
    let host: Arc<dyn DaemonSessionHost> = Arc::new(runner);

    let mut engine_opts = DaemonRuntimeConfig {
        progress_throttle_interval,
        idle_check_interval: Duration::from_millis(50),
        prepare_context: prepare_ctx,
        ..DaemonRuntimeConfig::default()
    };
    if let Some(src) = reload_source {
        struct TestFeishuReload(Arc<Mutex<Result<FeishuOptions, String>>>);
        impl pi_daemon::DaemonReloadController for TestFeishuReload {
            fn stage_reload(
                &self,
                ctx: &PrepareContext,
            ) -> Result<pi_daemon::StagedDaemonReload, String> {
                let next_opts = self.0.lock().unwrap().clone()?;
                let prepared = FeishuChannelPlugin::prepare(ctx, next_opts)
                    .map_err(|err| err.to_string())?
                    .ok_or_else(|| "feishu disabled".to_owned())?;
                Ok(pi_daemon::StagedDaemonReload {
                    channel_factories: Some(vec![ChannelPluginFactory::pinned(Arc::new(prepared))]),
                    signal_config: None,
                })
            }
        }
        engine_opts.reload_controller = Some(Arc::new(TestFeishuReload(src)));
    }

    let bound = DaemonRuntime::bind_with_dir(
        daemon_dir,
        store.clone(),
        channel_driver,
        host,
        None,
        engine_opts,
    )
    .expect("bind DaemonRuntime");
    let ipc = DaemonIpcClient::for_agent_dir(agent_dir);
    (bound.spawn(), ipc, store)
}

fn p2p_text_event(
    event_id: &str,
    message_id: &str,
    chat_id: &str,
    sender_open_id: &str,
    text: &str,
    root_id: Option<&str>,
) -> Value {
    let mut msg = json!({
        "message_id": message_id,
        "chat_id": chat_id,
        "chat_type": "p2p",
        "message_type": "text",
        "create_time": "1730000001000",
        "content": json!({ "text": text }).to_string()
    });
    if let Some(rid) = root_id {
        msg["root_id"] = json!(rid);
    }
    json!({
        "schema": "2.0",
        "header": {
            "event_id": event_id,
            "event_type": "im.message.receive_v1",
            "create_time": "1730000001000"
        },
        "event": {
            "sender": {
                "sender_type": "user",
                "sender_id": { "open_id": sender_open_id }
            },
            "message": msg
        }
    })
}

fn group_text_event(
    event_id: &str,
    message_id: &str,
    chat_id: &str,
    sender_open_id: &str,
    text: &str,
    mentions: Vec<Value>,
    root_id: Option<&str>,
) -> Value {
    let mut msg = json!({
        "message_id": message_id,
        "chat_id": chat_id,
        "chat_type": "group",
        "message_type": "text",
        "create_time": "1730000002000",
        "content": json!({ "text": text }).to_string(),
        "mentions": mentions
    });
    if let Some(rid) = root_id {
        msg["root_id"] = json!(rid);
    }
    json!({
        "schema": "2.0",
        "header": {
            "event_id": event_id,
            "event_type": "im.message.receive_v1",
            "create_time": "1730000002000"
        },
        "event": {
            "sender": {
                "sender_type": "user",
                "sender_id": { "open_id": sender_open_id }
            },
            "message": msg
        }
    })
}

fn card_action_event(
    event_id: &str,
    operator_open_id: &str,
    open_chat_id: &str,
    open_message_id: &str,
    action_value: Value,
    form_value: Option<Value>,
) -> Value {
    let mut action = json!({
        "tag": "button",
        "value": action_value
    });
    if let Some(fv) = form_value {
        action["form_value"] = fv;
    }
    json!({
        "schema": "2.0",
        "header": {
            "event_id": event_id,
            "event_type": "card.action.trigger",
            "create_time": "1730000003000"
        },
        "event": {
            "operator": { "open_id": operator_open_id },
            "token": format!("tok_{event_id}"),
            "action": action,
            "context": {
                "open_chat_id": open_chat_id,
                "open_message_id": open_message_id
            }
        }
    })
}

fn find_button_value_by_decision(value: &Value, target_decision: &str) -> Option<Value> {
    match value {
        Value::Object(map) => {
            if map.get("tag").and_then(Value::as_str) == Some("button")
                && let Some(behaviors) = map.get("behaviors").and_then(Value::as_array)
            {
                for b in behaviors {
                    if b.get("type").and_then(Value::as_str) == Some("callback")
                        && let Some(val) = b.get("value")
                        && val.get("decision").and_then(Value::as_str) == Some(target_decision)
                    {
                        return Some(val.clone());
                    }
                }
            }
            for child in map.values() {
                if let Some(found) = find_button_value_by_decision(child, target_decision) {
                    return Some(found);
                }
            }
            None
        }
        Value::Array(items) => items
            .iter()
            .find_map(|item| find_button_value_by_decision(item, target_decision)),
        _ => None,
    }
}

fn find_interrupt_button_value(value: &Value) -> Option<Value> {
    match value {
        Value::Object(map) => {
            if map.get("tag").and_then(Value::as_str) == Some("button")
                && let Some(behaviors) = map.get("behaviors").and_then(Value::as_array)
            {
                for b in behaviors {
                    if b.get("type").and_then(Value::as_str) == Some("callback")
                        && let Some(val) = b.get("value")
                        && val.get("kind").and_then(Value::as_str) == Some("interrupt")
                    {
                        return Some(val.clone());
                    }
                }
            }
            for child in map.values() {
                if let Some(found) = find_interrupt_button_value(child) {
                    return Some(found);
                }
            }
            None
        }
        Value::Array(items) => items.iter().find_map(find_interrupt_button_value),
        _ => None,
    }
}

fn json_contains_img_element(value: &Value, expected_img_key: &str) -> bool {
    match value {
        Value::Object(map) => {
            if map.get("tag").and_then(Value::as_str) == Some("img")
                && map.get("img_key").and_then(Value::as_str) == Some(expected_img_key)
            {
                return true;
            }
            map.values()
                .any(|v| json_contains_img_element(v, expected_img_key))
        }
        Value::Array(items) => items
            .iter()
            .any(|v| json_contains_img_element(v, expected_img_key)),
        _ => false,
    }
}

fn json_contains_tag(value: &Value, target_tag: &str) -> bool {
    match value {
        Value::Object(map) => {
            if map.get("tag").and_then(Value::as_str) == Some(target_tag) {
                return true;
            }
            map.values().any(|v| json_contains_tag(v, target_tag))
        }
        Value::Array(items) => items.iter().any(|v| json_contains_tag(v, target_tag)),
        _ => false,
    }
}

async fn wait_until_inbox_idle(ipc: &DaemonIpcClient, min_completed: usize, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    loop {
        let status = ipc.status().await.expect("ipc status");
        if status.inbox.completed >= min_completed
            && status.inbox.pending == 0
            && status.inbox.claimed == 0
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for inbox idle (completed >= {min_completed}); status={status:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

// ---------------------------------------------------------------------------
// AC #1: WS handshake, ping/pong, multi-fragment reassembly, 2*PingInterval stale reconnect & <3s ACK
// ---------------------------------------------------------------------------

#[tokio::test]
async fn e2e_ws_handshake_ping_pong_fragment_stale_reconnect_and_3s_ack() {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let repo_dir = root.join("repo");
    init_git_repo(&repo_dir);

    let openai = MockOpenAiServer::start(vec![
        ScriptedTurn::Reply("Fragmented message acknowledged."),
        ScriptedTurn::Reply("Post-reconnect message acknowledged."),
    ])
    .await;
    write_daemon_fixture_files(&agent_dir, &openai.base_url, &repo_dir);

    let feishu =
        MockFeishuServer::start_with_ws_timing("cli_ws_e2e", "sec_ws_e2e", 0.15, 0.05).await;
    // Also exercise 99991663 bearer retry once on startup `bot/v3/info`.
    feishu
        .state
        .force_token_expired_once
        .store(true, Ordering::SeqCst);

    let opts = build_feishu_options(&feishu, &agent_dir, FeishuCardMode::Patch, 0);
    let (engine, ipc, store) =
        spawn_feishu_daemon(&agent_dir, &repo_dir, opts, Duration::from_millis(25), None);

    PairingService::new(store)
        .bind_owner(
            FEISHU_CHANNEL_ID,
            "ou_owner_ws",
            &pi_channel_sdk::ThreadKey::new(FEISHU_CHANNEL_ID, "oc_ws_dm"),
            true,
            1_000,
        )
        .unwrap();

    // 1. Handshake + live ping/pong keepalive.
    feishu
        .wait_for_ws_connections(1, Duration::from_secs(5))
        .await;
    assert_eq!(feishu.state.ws_endpoint_calls.load(Ordering::SeqCst), 1);
    feishu.wait_for_ws_pings(1, Duration::from_secs(3)).await;
    assert!(
        feishu.state.token_issue_count.load(Ordering::SeqCst) >= 2,
        "expired token (99991663) should trigger automatic token refresh"
    );

    // 2. Multi-fragment (3 out-of-order chunks) pbbp2 event frame -> < 3s ACK + delivered reply.
    let ack1 = feishu
        .push_fragmented_event(
            "pbbp2_frag_msg_1",
            p2p_text_event(
                "ev_ws_frag_1",
                "om_ws_frag_1",
                "oc_ws_dm",
                "ou_owner_ws",
                "Hello across three out-of-order protobuf fragments!",
                None,
            ),
            3,
        )
        .await;
    assert_eq!(ack1.response_code, 200);
    assert!(
        ack1.elapsed < Duration::from_secs(3),
        "event ACK must stay well under 3s, took {:?}",
        ack1.elapsed
    );
    assert!(
        ack1.frame.header("biz_rt").is_some(),
        "ACK frame must include biz_rt latency header"
    );

    feishu
        .wait_for_rest(Duration::from_secs(10), |st| {
            st.has_delivered_text("Fragmented message acknowledged.")
        })
        .await;
    assert!(
        feishu
            .state
            .im_sent_messages
            .lock()
            .unwrap()
            .iter()
            .any(|m| m.receive_id.as_deref() == Some("oc_ws_dm")),
        "P2P main reply should target chat_id oc_ws_dm"
    );
    wait_until_inbox_idle(&ipc, 1, Duration::from_secs(5)).await;

    // 3. Drop server pongs -> `2 * PingInterval` (~300ms) triggers stale close + fresh `/callback/ws/endpoint` handshake!
    feishu.state.ws_drop_pongs.store(true, Ordering::SeqCst);
    feishu
        .wait_for_ws_connections(2, Duration::from_secs(5))
        .await;
    assert!(
        feishu.state.ws_connections_closed.load(Ordering::SeqCst) >= 1,
        "stale WS session must close before reconnect"
    );
    assert!(
        feishu.state.ws_endpoint_calls.load(Ordering::SeqCst) >= 2,
        "reconnect must re-fetch fresh endpoint URL via /callback/ws/endpoint"
    );

    // 4. Resume pongs and verify post-reconnect admission + reply!
    feishu.state.ws_drop_pongs.store(false, Ordering::SeqCst);
    let ack2 = feishu
        .push_event(
            "pbbp2_after_reconnect",
            p2p_text_event(
                "ev_ws_reconnect_2",
                "om_ws_reconnect_2",
                "oc_ws_dm",
                "ou_owner_ws",
                "Still connected after stale reconnect?",
                None,
            ),
        )
        .await;
    assert_eq!(ack2.response_code, 200);
    assert!(ack2.elapsed < Duration::from_secs(3));

    feishu
        .wait_for_rest(Duration::from_secs(10), |st| {
            st.has_delivered_text("Post-reconnect message acknowledged.")
        })
        .await;

    engine.stop_and_join().await.expect("clean daemon stop");
}

// ---------------------------------------------------------------------------
// AC #2 & #3: 6-digit pairing + auto receipt + 1A/2A routing + single-owner drop
// ---------------------------------------------------------------------------

#[tokio::test]
async fn e2e_six_digit_pairing_auto_receipt_and_1a_2a_routing_drops_non_owner() {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let repo_dir = root.join("repo");
    init_git_repo(&repo_dir);

    let openai = MockOpenAiServer::start(vec![
        // 1. P2P main turn 1
        ScriptedTurn::Reply("P2P main turn 1 reply."),
        // 2. P2P main turn 2 (same session)
        ScriptedTurn::Reply("P2P main turn 2 reply."),
        // 3. P2P reply with root_id (forked independent session)
        ScriptedTurn::Reply("P2P forked thread reply."),
        // 4. Group @Bot by Owner
        ScriptedTurn::Reply("Owner group thread reply."),
    ])
    .await;
    write_daemon_fixture_files(&agent_dir, &openai.base_url, &repo_dir);

    let feishu = MockFeishuServer::start("cli_pair_e2e", "sec_pair_e2e").await;
    let opts = build_feishu_options(&feishu, &agent_dir, FeishuCardMode::Patch, 0);
    let (engine, ipc, _store) =
        spawn_feishu_daemon(&agent_dir, &repo_dir, opts, Duration::from_millis(25), None);

    feishu
        .wait_for_ws_connections(1, Duration::from_secs(5))
        .await;

    // 1. Unpaired P2P user message -> silently dropped (0 LLM calls, 0 outbound messages).
    let ack_unpaired = feishu
        .push_event(
            "m_unpaired",
            p2p_text_event(
                "ev_unpaired_1",
                "om_unpaired_1",
                "oc_dm_owner",
                "ou_owner_alice",
                "Hello before pairing",
                None,
            ),
        )
        .await;
    assert_eq!(ack_unpaired.response_code, 200);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(openai.request_count(), 0);
    assert!(feishu.state.im_sent_messages.lock().unwrap().is_empty());

    // 2. Issue 6-digit pairing code via IPC (`pi daemon pair feishu`).
    let pair_report = ipc
        .pair(Some(FEISHU_CHANNEL_ID.to_owned()), false)
        .await
        .expect("issue pairing code");
    let code = pair_report.issued_code.expect("6-digit code");
    assert_eq!(code.len(), 6);

    // 3. Owner sends 6-digit pairing code in P2P -> paired + automatic confirmation card delivered!
    let ack_pair = feishu
        .push_event(
            "m_pair",
            p2p_text_event(
                "ev_pair_1",
                "om_pair_1",
                "oc_dm_owner",
                "ou_owner_alice",
                &code,
                None,
            ),
        )
        .await;
    assert_eq!(ack_pair.response_code, 200);

    feishu
        .wait_for_rest(Duration::from_secs(5), |st| {
            st.im_sent_messages.lock().unwrap().iter().any(|m| {
                m.content.contains("Owner Pairing Confirmed")
                    && m.content.contains("ou_owner_alice")
                    && m.content.contains("/stop")
            })
        })
        .await;
    assert_eq!(
        openai.request_count(),
        0,
        "pairing code verification and auto-receipt must consume 0 LLM turns"
    );

    // 4. 1A P2P main session: two top-level DMs share ONE session.
    feishu
        .push_event(
            "m_dm_1",
            p2p_text_event(
                "ev_dm_1",
                "om_dm_1",
                "oc_dm_owner",
                "ou_owner_alice",
                "First P2P main message",
                None,
            ),
        )
        .await;
    wait_until_inbox_idle(&ipc, 1, Duration::from_secs(10)).await;

    feishu
        .push_event(
            "m_dm_2",
            p2p_text_event(
                "ev_dm_2",
                "om_dm_2",
                "oc_dm_owner",
                "ou_owner_alice",
                "Second P2P main message",
                None,
            ),
        )
        .await;
    wait_until_inbox_idle(&ipc, 2, Duration::from_secs(10)).await;
    assert_eq!(
        ipc.list_sessions().await.unwrap().len(),
        1,
        "top-level P2P messages must reuse the same main session"
    );
    let second_req = openai.captured_requests()[1].to_string();
    assert!(
        second_req.contains("P2P main turn 1 reply."),
        "second P2P main turn must carry first turn history"
    );

    // 5. 1A P2P reply with `root_id` -> forks into an independent thread session!
    feishu
        .push_event(
            "m_dm_fork",
            p2p_text_event(
                "ev_dm_fork_1",
                "om_dm_fork_1",
                "oc_dm_owner",
                "ou_owner_alice",
                "Fork this alert thread",
                Some("om_dm_1"),
            ),
        )
        .await;
    wait_until_inbox_idle(&ipc, 3, Duration::from_secs(10)).await;
    assert_eq!(
        ipc.list_sessions().await.unwrap().len(),
        2,
        "P2P reply with root_id must fork a distinct session"
    );
    feishu
        .wait_for_rest(Duration::from_secs(5), |st| {
            st.has_thread_reply_with_text("om_dm_1", "P2P forked thread reply.")
        })
        .await;

    // 6. 2A Group without @Bot -> ignored (zero new LLM calls).
    let reqs_before_unmentioned = openai.request_count();
    feishu
        .push_event(
            "m_grp_no_at",
            group_text_event(
                "ev_grp_no_at",
                "om_grp_no_at",
                "oc_group_oncall",
                "ou_owner_alice",
                "Just chatting without mentioning the bot",
                vec![json!({
                    "key": "@_user_1",
                    "id": { "open_id": "ou_someone_else" },
                    "name": "Other"
                })],
                None,
            ),
        )
        .await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        openai.request_count(),
        reqs_before_unmentioned,
        "group message not mentioning bot_open_id must be silently ignored"
    );

    // 7. 2A Group with @Bot by Owner -> creates thread session & replies with reply_in_thread: true.
    let bot_mention = vec![json!({
        "key": "@_user_1",
        "id": { "open_id": feishu.state.bot_open_id },
        "name": "PiBot"
    })];
    feishu
        .push_event(
            "m_grp_owner",
            group_text_event(
                "ev_grp_owner",
                "om_grp_owner_1",
                "oc_group_oncall",
                "ou_owner_alice",
                "@_user_1 check deployment status",
                bot_mention.clone(),
                None,
            ),
        )
        .await;
    wait_until_inbox_idle(&ipc, 4, Duration::from_secs(10)).await;
    feishu
        .wait_for_rest(Duration::from_secs(5), |st| {
            st.has_thread_reply_with_text("om_grp_owner_1", "Owner group thread reply.")
        })
        .await;

    // 8. 2A Group with @Bot by non-owner teammate -> silently dropped (strict single-owner daemon).
    let reqs_before_non_owner = openai.request_count();
    let ack_non_owner = feishu
        .push_event(
            "m_grp_non_owner",
            group_text_event(
                "ev_grp_non_owner",
                "om_grp_non_owner_1",
                "oc_group_oncall",
                "ou_teammate_bob",
                "@_user_1 inspect checkout health",
                bot_mention,
                None,
            ),
        )
        .await;
    assert_eq!(ack_non_owner.response_code, 200);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        openai.request_count(),
        reqs_before_non_owner,
        "non-owner group @Bot message must be dropped with zero LLM turns"
    );
    let status_after = ipc.status().await.unwrap();
    assert_eq!(status_after.inbox.completed, 4);
    assert_eq!(status_after.pending_approvals, 0);

    engine.stop_and_join().await.expect("clean daemon stop");
}

// ---------------------------------------------------------------------------
// AC #4 & #5: CardKit v1 streaming progress + guaranteed streaming_mode: false close + PATCH fallback
// ---------------------------------------------------------------------------

#[tokio::test]
async fn e2e_cardkit_streaming_progress_final_close_and_patch_auto_fallback() {
    // --- Part A: CardKit v1 streaming primary + success & error terminal closes (AC #4) ---
    {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let agent_dir = root.join("agent");
        let repo_dir = root.join("repo");
        init_git_repo(&repo_dir);

        let openai = MockOpenAiServer::start(vec![
            // Run 1: tool call + multi-chunk delayed SSE stream -> triggers multiple live progress ticks!
            ScriptedTurn::ToolCalls(vec![("ck-ls-1", "ls", json!({}))]),
            ScriptedTurn::StreamedReply {
                chunks: vec![
                    "Streaming chunk one. ",
                    "Streaming chunk two. ",
                    "Final CardKit answer.",
                ],
                chunk_delay: Duration::from_millis(60),
            },
            // Run 2: non-retryable HTTP 400 error after starting -> streaming_mode MUST still close!
            ScriptedTurn::ToolCalls(vec![("ck-ls-2", "ls", json!({}))]),
            ScriptedTurn::HttpError {
                status: 400,
                body: r#"{"error":{"message":"simulated invalid request error"}}"#,
            },
            // Run 3: slow stream interrupted mid-flight via the progress card's `[⏹ 中断]` button ->
            // streaming_mode MUST close immediately on Interrupted exit path!
            ScriptedTurn::ToolCalls(vec![("ck-ls-3", "ls", json!({}))]),
            ScriptedTurn::StreamedReply {
                chunks: vec!["Long stream part 1... ", "never reached after interrupt"],
                chunk_delay: Duration::from_secs(10),
            },
        ])
        .await;
        write_daemon_fixture_files(&agent_dir, &openai.base_url, &repo_dir);

        let feishu = MockFeishuServer::start("cli_ck_e2e", "sec_ck_e2e").await;
        let opts = build_feishu_options(&feishu, &agent_dir, FeishuCardMode::Auto, 15);
        let (engine, ipc, store) =
            spawn_feishu_daemon(&agent_dir, &repo_dir, opts, Duration::from_millis(20), None);
        PairingService::new(store)
            .bind_owner(
                FEISHU_CHANNEL_ID,
                "ou_owner_ck",
                &pi_channel_sdk::ThreadKey::new(FEISHU_CHANNEL_ID, "oc_dm_ck"),
                true,
                1_000,
            )
            .unwrap();

        feishu
            .wait_for_ws_connections(1, Duration::from_secs(5))
            .await;

        // Trigger Run 1 (success path).
        feishu
            .push_event(
                "m_ck_1",
                p2p_text_event(
                    "ev_ck_1",
                    "om_ck_1",
                    "oc_dm_ck",
                    "ou_owner_ck",
                    "List files and stream your answer",
                    None,
                ),
            )
            .await;

        feishu
            .wait_for_rest(Duration::from_secs(10), |st| {
                let has_final_replace = st
                    .cardkit_replaces
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|r| r.card_json.to_string().contains("Final CardKit answer."));
                let has_close =
                    st.cardkit_settings_patches.lock().unwrap().iter().any(|p| {
                        p.settings_json["config"]["streaming_mode"].as_bool() == Some(false)
                    });
                has_final_replace && has_close
            })
            .await;
        wait_until_inbox_idle(&ipc, 1, Duration::from_secs(5)).await;

        {
            let creates = feishu.state.cardkit_creates.lock().unwrap();
            assert_eq!(
                creates.len(),
                1,
                "expected 1 CardKit card created for Run 1"
            );
            assert_eq!(creates[0].card_json["schema"].as_str(), Some("2.0"));
            assert_eq!(
                creates[0].card_json["config"]["streaming_mode"].as_bool(),
                Some(true)
            );
            let card_id = creates[0].card_id.clone();

            let updates = feishu.state.cardkit_element_updates.lock().unwrap();
            assert!(
                !updates.is_empty(),
                "expected at least one CardKit streaming element content update"
            );
            assert!(
                updates.iter().all(|u| {
                    (u.element_id == "progress_status" || u.element_id == "assistant_body")
                        && !u.content.is_empty()
                }),
                "CardKit element updates must target progress_status/assistant_body with content: {updates:?}"
            );

            // Verify strictly monotonically increasing sequence in exact arrival order (NO sorting!).
            let replaces = feishu.state.cardkit_replaces.lock().unwrap();
            let patches = feishu.state.cardkit_settings_patches.lock().unwrap();
            assert!(!replaces.is_empty());
            assert!(!patches.is_empty());
            for p in patches.iter().filter(|p| p.card_id == card_id) {
                assert_eq!(
                    p.settings_json["config"]["streaming_mode"].as_bool(),
                    Some(false)
                );
            }
            let arrival_seqs: Vec<i32> = feishu
                .state
                .cardkit_sequence_log
                .lock()
                .unwrap()
                .iter()
                .filter(|(cid, _)| cid == &card_id)
                .map(|(_, seq)| *seq)
                .collect();
            assert!(
                arrival_seqs.len() >= 3,
                "expected element updates + replace + settings close in arrival log: {arrival_seqs:?}"
            );
            for win in arrival_seqs.windows(2) {
                assert!(
                    win[1] > win[0],
                    "CardKit sequences must be strictly monotonic in arrival order: {arrival_seqs:?}"
                );
            }

            // Final DirectReply card must have zero interactive buttons (no Stop button).
            let final_replace = replaces
                .iter()
                .find(|r| r.card_json.to_string().contains("Final CardKit answer."))
                .expect("final reply card replace");
            assert!(
                !json_contains_tag(&final_replace.card_json, "button"),
                "final DirectReply card must not retain Stop button"
            );
        }

        // Trigger Run 2 (provider failure path) -> streaming_mode MUST still close!
        feishu
            .push_event(
                "m_ck_err",
                p2p_text_event(
                    "ev_ck_err",
                    "om_ck_err",
                    "oc_dm_ck",
                    "ou_owner_ck",
                    "Trigger simulated error",
                    None,
                ),
            )
            .await;

        wait_until_inbox_idle(&ipc, 2, Duration::from_secs(10)).await;
        feishu
            .wait_for_rest(Duration::from_secs(5), |st| {
                let creates = st.cardkit_creates.lock().unwrap();
                if creates.len() < 2 {
                    return false;
                }
                let card2_id = &creates[1].card_id;
                st.cardkit_settings_patches.lock().unwrap().iter().any(|p| {
                    p.card_id == *card2_id
                        && p.settings_json["config"]["streaming_mode"].as_bool() == Some(false)
                })
            })
            .await;

        // Trigger Run 3 (interrupted path): click `[⏹ 中断]` button on streaming card 3 while
        // the 10-second stream is active -> run aborts immediately and closes `streaming_mode: false`!
        feishu
            .push_event(
                "m_ck_interrupt",
                p2p_text_event(
                    "ev_ck_interrupt",
                    "om_ck_interrupt",
                    "oc_dm_ck",
                    "ou_owner_ck",
                    "Start a slow streamed run to interrupt",
                    None,
                ),
            )
            .await;

        feishu
            .wait_for_rest(Duration::from_secs(5), |st| {
                let creates = st.cardkit_creates.lock().unwrap();
                if creates.len() < 3 {
                    return false;
                }
                let card3_id = &creates[2].card_id;
                st.im_sent_messages
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|m| m.content.contains(card3_id))
            })
            .await;

        let (card3_id, card3_msg_id, interrupt_value) = {
            let creates = feishu.state.cardkit_creates.lock().unwrap();
            let c3 = &creates[2];
            assert_eq!(
                c3.card_json["config"]["streaming_mode"].as_bool(),
                Some(true)
            );
            let interrupt_val = find_interrupt_button_value(&c3.card_json)
                .expect("streaming progress card 3 must include `[⏹ 中断]` callback button");
            let msg_id = feishu
                .state
                .im_sent_messages
                .lock()
                .unwrap()
                .iter()
                .find(|m| m.content.contains(&c3.card_id))
                .expect("sent message referencing card 3")
                .message_id
                .clone();
            (c3.card_id.clone(), msg_id, interrupt_val)
        };

        let interrupt_started = Instant::now();
        let interrupt_ack = feishu
            .push_card_action(
                "card_cb_interrupt_run3",
                card_action_event(
                    "ev_cb_interrupt_run3",
                    "ou_owner_ck",
                    "oc_dm_ck",
                    &card3_msg_id,
                    interrupt_value,
                    None,
                ),
            )
            .await;
        assert_eq!(interrupt_ack.response_code, 200);
        assert!(interrupt_ack.elapsed < Duration::from_secs(3));
        assert_eq!(
            interrupt_ack
                .response_data
                .as_ref()
                .and_then(|d| d["toast"]["type"].as_str()),
            Some("success"),
            "owner interrupt button click should return success toast: {:?}",
            interrupt_ack.response_data
        );

        feishu
            .wait_for_rest(Duration::from_secs(5), |st| {
                st.cardkit_settings_patches.lock().unwrap().iter().any(|p| {
                    p.card_id == card3_id
                        && p.settings_json["config"]["streaming_mode"].as_bool() == Some(false)
                })
            })
            .await;
        wait_until_inbox_idle(&ipc, 4, Duration::from_secs(5)).await;
        assert!(
            interrupt_started.elapsed() < Duration::from_secs(5),
            "clicking `[⏹ 中断]` must abort the 10s stream promptly rather than waiting for completion"
        );
        let card3_arrival_seqs: Vec<i32> = feishu
            .state
            .cardkit_sequence_log
            .lock()
            .unwrap()
            .iter()
            .filter(|(cid, _)| cid == &card3_id)
            .map(|(_, seq)| *seq)
            .collect();
        for win in card3_arrival_seqs.windows(2) {
            assert!(
                win[1] > win[0],
                "card 3 sequences must stay strictly monotonic in arrival order: {card3_arrival_seqs:?}"
            );
        }

        engine.stop_and_join().await.expect("clean daemon stop");
    }

    // --- Part B: Transparent Auto-fallback to PATCH /im/v1/messages/:id on 403/99991672 (AC #5) ---
    {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let agent_dir = root.join("agent");
        let repo_dir = root.join("repo");
        init_git_repo(&repo_dir);

        let openai = MockOpenAiServer::start(vec![
            ScriptedTurn::ToolCalls(vec![("patch-ls-1", "ls", json!({}))]),
            ScriptedTurn::StreamedReply {
                chunks: vec!["Fallback part 1. ", "Fallback part 2. ", "Fallback final."],
                chunk_delay: Duration::from_millis(60),
            },
            ScriptedTurn::Reply("Second turn stays latched on PATCH."),
        ])
        .await;
        write_daemon_fixture_files(&agent_dir, &openai.base_url, &repo_dir);

        let feishu = MockFeishuServer::start("cli_patch_e2e", "sec_patch_e2e").await;
        feishu
            .state
            .fail_cardkit_create_permission
            .store(true, Ordering::SeqCst);

        // `throttle_ms: 0` disables PATCH 1s non-terminal throttle for deterministic sub-second E2E.
        let opts = build_feishu_options(&feishu, &agent_dir, FeishuCardMode::Auto, 0);
        let (engine, ipc, store) =
            spawn_feishu_daemon(&agent_dir, &repo_dir, opts, Duration::from_millis(20), None);
        PairingService::new(store)
            .bind_owner(
                FEISHU_CHANNEL_ID,
                "ou_owner_patch",
                &pi_channel_sdk::ThreadKey::new(FEISHU_CHANNEL_ID, "oc_dm_patch"),
                true,
                1_000,
            )
            .unwrap();

        feishu
            .wait_for_ws_connections(1, Duration::from_secs(5))
            .await;

        feishu
            .push_event(
                "m_patch_1",
                p2p_text_event(
                    "ev_patch_1",
                    "om_patch_1",
                    "oc_dm_patch",
                    "ou_owner_patch",
                    "Run with missing cardkit scope",
                    None,
                ),
            )
            .await;

        feishu
            .wait_for_rest(Duration::from_secs(10), |st| {
                st.im_patched_messages
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|p| p.card_json.to_string().contains("Fallback final."))
            })
            .await;
        wait_until_inbox_idle(&ipc, 1, Duration::from_secs(5)).await;

        assert_eq!(
            feishu.state.cardkit_create_attempts.load(Ordering::SeqCst),
            1,
            "Auto mode should attempt CardKit once, hit 403/99991672, and latch PATCH fallback"
        );
        assert!(
            feishu.state.cardkit_creates.lock().unwrap().is_empty(),
            "no CardKit card should succeed under 403/99991672"
        );
        assert!(
            feishu.state.im_patched_messages.lock().unwrap().len() >= 2,
            "expected streaming PATCH updates plus final DirectReply PATCH"
        );

        // Second run must NOT retry CardKit create (latched fallback_to_patch).
        feishu
            .push_event(
                "m_patch_2",
                p2p_text_event(
                    "ev_patch_2",
                    "om_patch_2",
                    "oc_dm_patch",
                    "ou_owner_patch",
                    "Second prompt after fallback latch",
                    None,
                ),
            )
            .await;
        feishu
            .wait_for_rest(Duration::from_secs(10), |st| {
                st.im_patched_messages.lock().unwrap().iter().any(|p| {
                    p.card_json
                        .to_string()
                        .contains("Second turn stays latched on PATCH.")
                }) || st
                    .im_sent_messages
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|m| m.content.contains("Second turn stays latched on PATCH."))
            })
            .await;
        assert_eq!(
            feishu.state.cardkit_create_attempts.load(Ordering::SeqCst),
            1,
            "fallback_to_patch must stay latched without re-hitting CardKit"
        );

        engine.stop_and_join().await.expect("clean daemon stop");
    }
}

// ---------------------------------------------------------------------------
// AC #6: Approval card 3s sync callback, non-owner guard, owner approve & revise form
// ---------------------------------------------------------------------------

#[tokio::test]
async fn e2e_approval_card_sync_callback_non_owner_guard_owner_approve_and_revise_form() {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let repo_dir = root.join("repo");
    init_git_repo(&repo_dir);

    let daemon_home = agent_dir.join("daemon").join("home");
    fs::create_dir_all(&daemon_home).unwrap();
    fs::write(
        daemon_home.join("deploy.sh"),
        "#!/bin/sh\necho deployed > card_approved.marker\n",
    )
    .unwrap();
    let marker_path = daemon_home.join("card_approved.marker");

    let openai = MockOpenAiServer::start(vec![
        // Approval 1: 80ms delay lets the 20ms progress bridge create a live CardKit streaming card
        // BEFORE unallowlisted `bash` suspends on `AwaitingApproval` -> verifies `streaming_mode: false` close!
        ScriptedTurn::ToolCallsAfterDelay {
            delay: Duration::from_millis(80),
            calls: vec![(
                "feishu-appr-1",
                "bash",
                json!({ "command": "sh deploy.sh" }),
            )],
        },
        // Resumes after owner Approve click -> consumes one-time ApprovalGrant & executes!
        ScriptedTurn::ToolCalls(vec![(
            "feishu-appr-1-run",
            "bash",
            json!({ "command": "sh deploy.sh" }),
        )]),
        ScriptedTurn::Reply("Deploy succeeded after Feishu card approval!"),
        // Approval 2: attempts `git push` -> deferred -> owner submits Revise Form!
        ScriptedTurn::ToolCalls(vec![(
            "feishu-appr-2",
            "bash",
            json!({ "command": "git push origin main" }),
        )]),
        // Resumes after owner Revise Form -> sees revise instruction and replies cleanly!
        ScriptedTurn::Reply("Understood revision: skipping push and running local checks."),
        // Approval 3: attempts `rm -rf staging` -> deferred -> owner clicks Reject!
        ScriptedTurn::ToolCalls(vec![(
            "feishu-appr-3",
            "bash",
            json!({ "command": "rm -rf staging" }),
        )]),
        // Resumes after owner Reject click -> sees rejection notice and leaves staging untouched!
        ScriptedTurn::Reply("Understood: staging tables left untouched after rejection."),
    ])
    .await;
    write_daemon_fixture_files(&agent_dir, &openai.base_url, &repo_dir);
    // Explicitly gate `sh deploy.sh` via `settings.json` `permissions.ask` while running in
    // default `auto` mode (approval 1 tests declarative `ask`; approvals 2/3 test built-in
    // high-risk guardrails `git push` and `rm -rf`).
    fs::write(
        agent_dir.join("settings.json"),
        serde_json::to_string_pretty(&json!({
            "permissions": {
                "ask": ["Bash(sh deploy.sh)"]
            }
        }))
        .unwrap(),
    )
    .unwrap();

    let feishu = MockFeishuServer::start("cli_appr_e2e", "sec_appr_e2e").await;
    let opts = build_feishu_options(&feishu, &agent_dir, FeishuCardMode::Auto, 15);
    let (engine, ipc, store) =
        spawn_feishu_daemon(&agent_dir, &repo_dir, opts, Duration::from_millis(20), None);
    PairingService::new(store)
        .bind_owner(
            FEISHU_CHANNEL_ID,
            "ou_owner_appr",
            &pi_channel_sdk::ThreadKey::new(FEISHU_CHANNEL_ID, "oc_dm_appr"),
            true,
            1_000,
        )
        .unwrap();

    feishu
        .wait_for_ws_connections(1, Duration::from_secs(5))
        .await;

    // 1. Trigger deferred tool call -> ApprovalRequest Schema 2.0 card delivered!
    feishu
        .push_event(
            "m_appr_1",
            p2p_text_event(
                "ev_appr_req_1",
                "om_appr_req_1",
                "oc_dm_appr",
                "ou_owner_appr",
                "Run deploy.sh now",
                None,
            ),
        )
        .await;

    feishu
        .wait_for_rest(Duration::from_secs(10), |st| {
            st.im_sent_messages.lock().unwrap().iter().any(|m| {
                m.msg_type == "interactive"
                    && find_button_value_by_decision(&m.parsed_content(), "approve").is_some()
            })
        })
        .await;

    let (appr1_msg_id, approve1_value) = {
        let msgs = feishu.state.im_sent_messages.lock().unwrap();
        let card_msg = msgs
            .iter()
            .find(|m| {
                m.msg_type == "interactive"
                    && find_button_value_by_decision(&m.parsed_content(), "approve").is_some()
            })
            .expect("approval card 1");
        let parsed = card_msg.parsed_content();
        assert_eq!(parsed["schema"].as_str(), Some("2.0"));
        assert!(
            find_button_value_by_decision(&parsed, "reject").is_some(),
            "approval card must include Reject button"
        );
        assert!(
            find_button_value_by_decision(&parsed, "revise").is_some(),
            "approval card must include embedded Revise form submit button"
        );
        (
            card_msg.message_id.clone(),
            find_button_value_by_decision(&parsed, "approve").unwrap(),
        )
    };
    assert_eq!(
        openai.request_count(),
        1,
        "deferred run stops at 1 LLM turn"
    );
    assert!(!marker_path.exists());

    // Verify `AwaitingApproval` exit path closed `streaming_mode: false` on the active CardKit card!
    feishu
        .wait_for_rest(Duration::from_secs(5), |st| {
            let creates = st.cardkit_creates.lock().unwrap();
            let Some(first_card) = creates.first() else {
                return false;
            };
            st.cardkit_settings_patches.lock().unwrap().iter().any(|p| {
                p.card_id == first_card.card_id
                    && p.settings_json["config"]["streaming_mode"].as_bool() == Some(false)
            })
        })
        .await;

    // 2. Non-owner clicks Approve -> synchronous <3s warning toast WITHOUT `card` overwrite!
    let non_owner_ack = feishu
        .push_card_action(
            "card_cb_non_owner",
            card_action_event(
                "ev_cb_non_owner",
                "ou_intruder_999",
                "oc_dm_appr",
                &appr1_msg_id,
                approve1_value.clone(),
                None,
            ),
        )
        .await;
    assert_eq!(non_owner_ack.response_code, 200);
    assert!(
        non_owner_ack.elapsed < Duration::from_secs(3),
        "non-owner card ACK exceeded 3s: {:?}",
        non_owner_ack.elapsed
    );
    let non_owner_data = non_owner_ack
        .response_data
        .expect("synchronous card response JSON");
    assert_eq!(non_owner_data["toast"]["type"].as_str(), Some("warning"));
    assert!(
        non_owner_data.get("card").is_none(),
        "non-owner click MUST NOT overwrite the active approval card: {non_owner_data}"
    );
    assert_eq!(
        ipc.status().await.unwrap().pending_approvals,
        1,
        "approval must remain pending after non-owner click"
    );
    assert!(!marker_path.exists());

    // 3. Owner clicks Approve -> synchronous <3s success toast + locked Schema 2.0 card (0 buttons) -> resumes!
    let owner_ack = feishu
        .push_card_action(
            "card_cb_owner_approve",
            card_action_event(
                "ev_cb_owner_approve",
                "ou_owner_appr",
                "oc_dm_appr",
                &appr1_msg_id,
                approve1_value,
                None,
            ),
        )
        .await;
    assert_eq!(owner_ack.response_code, 200);
    assert!(
        owner_ack.elapsed < Duration::from_secs(3),
        "owner card ACK exceeded 3s: {:?}",
        owner_ack.elapsed
    );
    let owner_data = owner_ack.response_data.expect("owner card response JSON");
    assert_eq!(owner_data["toast"]["type"].as_str(), Some("success"));
    assert_eq!(owner_data["card"]["type"].as_str(), Some("raw"));
    assert_eq!(owner_data["card"]["data"]["schema"].as_str(), Some("2.0"));
    assert!(
        !json_contains_tag(&owner_data["card"]["data"], "button")
            && !json_contains_tag(&owner_data["card"]["data"], "form"),
        "locked approval card must strip all interactive buttons/forms: {}",
        owner_data["card"]["data"]
    );

    // Wait for resumed run to execute `deploy.sh` and deliver final reply.
    feishu
        .wait_for_rest(Duration::from_secs(10), |st| {
            st.cardkit_replaces.lock().unwrap().iter().any(|r| {
                r.card_json
                    .to_string()
                    .contains("Deploy succeeded after Feishu card approval!")
            }) || st.im_sent_messages.lock().unwrap().iter().any(|m| {
                m.content
                    .contains("Deploy succeeded after Feishu card approval!")
            })
        })
        .await;
    assert!(
        marker_path.is_file(),
        "deploy.sh must execute once owner clicks Approve"
    );
    wait_until_inbox_idle(&ipc, 2, Duration::from_secs(5)).await;

    // 4. Second approval: Owner submits embedded Revise Form -> wakes session with instruction!
    feishu
        .push_event(
            "m_appr_2",
            p2p_text_event(
                "ev_appr_req_2",
                "om_appr_req_2",
                "oc_dm_appr",
                "ou_owner_appr",
                "Push changes to main",
                None,
            ),
        )
        .await;

    feishu
        .wait_for_rest(Duration::from_secs(10), |st| {
            st.im_sent_messages
                .lock()
                .unwrap()
                .iter()
                .filter(|m| {
                    m.msg_type == "interactive"
                        && find_button_value_by_decision(&m.parsed_content(), "revise").is_some()
                })
                .count()
                >= 2
        })
        .await;

    let (appr2_msg_id, revise2_value) = {
        let msgs = feishu.state.im_sent_messages.lock().unwrap();
        let card_msg = msgs
            .iter()
            .rfind(|m| {
                m.msg_type == "interactive"
                    && find_button_value_by_decision(&m.parsed_content(), "revise").is_some()
            })
            .expect("approval card 2");
        (
            card_msg.message_id.clone(),
            find_button_value_by_decision(&card_msg.parsed_content(), "revise").unwrap(),
        )
    };

    let revise_ack = feishu
        .push_card_action(
            "card_cb_owner_revise",
            card_action_event(
                "ev_cb_owner_revise",
                "ou_owner_appr",
                "oc_dm_appr",
                &appr2_msg_id,
                revise2_value,
                Some(json!({ "revise_instruction": "Run tests first, do not push." })),
            ),
        )
        .await;
    assert_eq!(revise_ack.response_code, 200);
    assert!(revise_ack.elapsed < Duration::from_secs(3));
    let revise_data = revise_ack.response_data.expect("revise card response JSON");
    assert_eq!(revise_data["toast"]["type"].as_str(), Some("success"));
    assert_eq!(revise_data["card"]["type"].as_str(), Some("raw"));
    assert!(
        !json_contains_tag(&revise_data["card"]["data"], "button")
            && !json_contains_tag(&revise_data["card"]["data"], "form"),
        "locked revise card must remove all buttons/forms"
    );

    feishu
        .wait_for_rest(Duration::from_secs(10), |st| {
            st.cardkit_replaces.lock().unwrap().iter().any(|r| {
                r.card_json
                    .to_string()
                    .contains("Understood revision: skipping push and running local checks.")
            }) || st.im_sent_messages.lock().unwrap().iter().any(|m| {
                m.content
                    .contains("Understood revision: skipping push and running local checks.")
            })
        })
        .await;
    let last_req_str = openai.captured_requests().last().unwrap().to_string();
    assert!(
        last_req_str.contains("Run tests first, do not push."),
        "revise form instruction must reach resumed LLM turn: {last_req_str}"
    );
    wait_until_inbox_idle(&ipc, 4, Duration::from_secs(5)).await;

    // 5. Third approval: Owner clicks Reject button -> <3s locked card + resumed turn observes rejection!
    feishu
        .push_event(
            "m_appr_3",
            p2p_text_event(
                "ev_appr_req_3",
                "om_appr_req_3",
                "oc_dm_appr",
                "ou_owner_appr",
                "Drop staging tables",
                None,
            ),
        )
        .await;

    feishu
        .wait_for_rest(Duration::from_secs(10), |st| {
            st.im_sent_messages
                .lock()
                .unwrap()
                .iter()
                .filter(|m| {
                    m.msg_type == "interactive"
                        && find_button_value_by_decision(&m.parsed_content(), "reject").is_some()
                })
                .count()
                >= 3
        })
        .await;

    let (appr3_msg_id, reject3_value) = {
        let msgs = feishu.state.im_sent_messages.lock().unwrap();
        let card_msg = msgs
            .iter()
            .rfind(|m| {
                m.msg_type == "interactive"
                    && find_button_value_by_decision(&m.parsed_content(), "reject").is_some()
            })
            .expect("approval card 3");
        (
            card_msg.message_id.clone(),
            find_button_value_by_decision(&card_msg.parsed_content(), "reject").unwrap(),
        )
    };

    let reject_ack = feishu
        .push_card_action(
            "card_cb_owner_reject",
            card_action_event(
                "ev_cb_owner_reject",
                "ou_owner_appr",
                "oc_dm_appr",
                &appr3_msg_id,
                reject3_value,
                None,
            ),
        )
        .await;
    assert_eq!(reject_ack.response_code, 200);
    assert!(reject_ack.elapsed < Duration::from_secs(3));
    let reject_data = reject_ack.response_data.expect("reject card response JSON");
    assert_eq!(reject_data["toast"]["type"].as_str(), Some("success"));
    assert_eq!(reject_data["card"]["type"].as_str(), Some("raw"));
    assert_eq!(reject_data["card"]["data"]["schema"].as_str(), Some("2.0"));
    assert!(
        !json_contains_tag(&reject_data["card"]["data"], "button")
            && !json_contains_tag(&reject_data["card"]["data"], "form"),
        "locked reject card must remove all interactive buttons/forms: {}",
        reject_data["card"]["data"]
    );

    feishu
        .wait_for_rest(Duration::from_secs(10), |st| {
            st.has_delivered_text("Understood: staging tables left untouched after rejection.")
        })
        .await;
    let reject_req_str = openai
        .captured_requests()
        .last()
        .unwrap()
        .to_string()
        .to_ascii_lowercase();
    assert!(
        reject_req_str.contains("reject"),
        "resumed LLM turn must observe owner rejection: {reject_req_str}"
    );
    assert_eq!(ipc.status().await.unwrap().pending_approvals, 0);

    engine.stop_and_join().await.expect("clean daemon stop");
}

// ---------------------------------------------------------------------------
// AC #7, #8 & #9: Inbound images/slow ACK, outbound image/file + fence, thread context & atomic reload
// ---------------------------------------------------------------------------

#[tokio::test]
async fn e2e_inbound_images_slow_download_ack_outbound_image_file_fence_thread_context_and_reload()
{
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    fs::create_dir_all(&agent_dir).unwrap();

    // Place `checkout_repo` inside `CARGO_TARGET_TMPDIR` (strictly OUTSIDE `std::env::temp_dir()`)
    // so `outbox_send` allowed_attachment_roots fencing is genuinely exercised!
    let target_tmp_base = Path::new(env!("CARGO_TARGET_TMPDIR"));
    fs::create_dir_all(target_tmp_base).unwrap();
    let ws_temp = tempfile::Builder::new()
        .prefix("pi-feishu-e2e-ws-")
        .tempdir_in(target_tmp_base)
        .unwrap();
    let checkout_repo = fs::canonicalize(ws_temp.path())
        .unwrap()
        .join("checkout-repo");
    init_git_repo(&checkout_repo);

    // Prepare real valid PNG images and files for inbound & outbound assertions.
    let png_red = pi_media::image::encode_rgba_png(2, 2, [255, 0, 0, 255].repeat(4)).unwrap();
    let png_blue = pi_media::image::encode_rgba_png(2, 2, [0, 0, 255, 255].repeat(4)).unwrap();
    let png_green = pi_media::image::encode_rgba_png(2, 2, [0, 255, 0, 255].repeat(4)).unwrap();
    let png_red_b64 = base64::engine::general_purpose::STANDARD.encode(&png_red);
    let png_blue_b64 = base64::engine::general_purpose::STANDARD.encode(&png_blue);
    let png_green_b64 = base64::engine::general_purpose::STANDARD.encode(&png_green);

    let ws_chart_path = checkout_repo.join("chart.png");
    let ws_report_path = checkout_repo.join("report.txt");
    let ws_dotenv_path = checkout_repo.join(".env");
    let ws_ssh_dir = checkout_repo.join(".ssh");
    let ws_ssh_key_path = ws_ssh_dir.join("id_rsa");
    let agent_auth_path = agent_dir.join("auth.json");
    let outside_cargo_toml = Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml");
    fs::write(&ws_chart_path, &png_red).unwrap();
    fs::write(&ws_report_path, "quarterly-metrics-report-v1\n").unwrap();
    fs::write(&ws_dotenv_path, "DB_PASSWORD=top_secret_dotenv\n").unwrap();
    fs::create_dir_all(&ws_ssh_dir).unwrap();
    fs::write(&ws_ssh_key_path, "PRIVATE_SSH_KEY_SENTINEL_NEVER_EXFIL\n").unwrap();
    fs::write(
        &agent_auth_path,
        r#"{"openai":{"type":"api_key","key":"secret-auth-key"}}"#,
    )
    .unwrap();

    let openai = MockOpenAiServer::start(vec![
        // Turn 0: Inbound post multi-image fast download -> multimodal LLM reply
        ScriptedTurn::Reply("Saw both red and blue screenshots."),
        // Turn 1: Inbound slow image (>1.2s) -> async admit -> multimodal LLM reply
        ScriptedTurn::Reply("Saw delayed green screenshot."),
        // Turn 2: Positive Owner inbound `file` attachment -> local staged path provided to Owner LLM
        ScriptedTurn::Reply("Owner received staged report_in.log path."),
        // Turn 3..9: Owner (in thread `om_post_multi_1`) enters `checkout`, sends valid image+file,
        // tries `.env`, `.ssh/id_rsa`, `auth.json`, and outside-workspace `Cargo.toml`
        ScriptedTurn::ToolCalls(vec![(
            "ws-enter-att",
            "workspace_enter",
            json!({ "workspace": "checkout", "mode": "read_only" }),
        )]),
        ScriptedTurn::ToolCalls(vec![(
            "outbox-valid-both",
            "outbox_send",
            json!({
                "level": "urgent",
                "title": "Build Artifacts",
                "body": "Attached chart and metrics report.",
                "attachments": [
                    { "name": "chart.png", "path": ws_chart_path.to_string_lossy() },
                    { "name": "report.txt", "path": ws_report_path.to_string_lossy() }
                ]
            }),
        )]),
        ScriptedTurn::ToolCalls(vec![(
            "outbox-deny-dotenv",
            "outbox_send",
            json!({
                "level": "urgent",
                "body": "Attempt .env exfil",
                "attachments": [{ "name": ".env", "path": ws_dotenv_path.to_string_lossy() }]
            }),
        )]),
        ScriptedTurn::ToolCalls(vec![(
            "outbox-deny-ssh",
            "outbox_send",
            json!({
                "level": "urgent",
                "body": "Attempt .ssh/id_rsa exfil",
                "attachments": [{ "name": "id_rsa", "path": ws_ssh_key_path.to_string_lossy() }]
            }),
        )]),
        ScriptedTurn::ToolCalls(vec![(
            "outbox-deny-auth",
            "outbox_send",
            json!({
                "level": "urgent",
                "body": "Attempt auth.json exfil",
                "attachments": [{ "name": "auth.json", "path": agent_auth_path.to_string_lossy() }]
            }),
        )]),
        ScriptedTurn::ToolCalls(vec![(
            "outbox-deny-outside",
            "outbox_send",
            json!({
                "level": "urgent",
                "body": "Attempt outside file exfil",
                "attachments": [{ "name": "Cargo.toml", "path": outside_cargo_toml.to_string_lossy() }]
            }),
        )]),
        ScriptedTurn::Reply("Sent valid workspace artifacts; blocked sensitive and outside paths."),
        // Turn 10..11: `channel_thread_context` tool reading historical Feishu messages
        ScriptedTurn::ToolCalls(vec![(
            "read-ctx-1",
            "channel_thread_context",
            json!({ "limit": 5 }),
        )]),
        ScriptedTurn::Reply("Thread history loaded chronologically."),
        // Turn 12: Post-failed-reload event on gen 1 (still alive!)
        ScriptedTurn::Reply("Gen 1 stayed alive after failed reload."),
        // Turn 13: Post-successful-reload event on gen 2 (zero duplicates!)
        ScriptedTurn::Reply("Gen 2 handled event cleanly without duplicates."),
    ])
    .await;
    write_daemon_fixture_files(&agent_dir, &openai.base_url, &checkout_repo);

    let feishu = MockFeishuServer::start("cli_att_e2e", "sec_att_e2e").await;
    feishu.register_resource("img_key_red", png_red.clone(), "image/png", Duration::ZERO);
    feishu.register_resource(
        "img_key_blue",
        png_blue.clone(),
        "image/png",
        Duration::ZERO,
    );
    feishu.register_resource(
        "img_key_slow_green",
        png_green.clone(),
        "image/png",
        Duration::from_millis(2_200),
    );
    feishu.register_resource(
        "file_key_owner_report",
        b"OWNER_REPORT_CONTENTS_42\n".to_vec(),
        "text/plain",
        Duration::ZERO,
    );

    // Seed Feishu historical messages (ByCreateTimeDesc = newest first, including a deleted item).
    *feishu.state.im_history_items.lock().unwrap() = vec![
        json!({
            "message_id": "om_hist_deleted",
            "msg_type": "text",
            "deleted": true,
            "create_time": "1730000003000",
            "sender": { "id": "ou_owner_att", "sender_type": "user" },
            "body": { "content": "{\"text\":\"should be skipped\"}" }
        }),
        json!({
            "message_id": "om_hist_2",
            "msg_type": "text",
            "deleted": false,
            "create_time": "1730000002000",
            "sender": { "id": "ou_owner_att", "sender_type": "user" },
            "body": { "content": "{\"text\":\"SECOND_HIST_MSG\"}" }
        }),
        json!({
            "message_id": "om_hist_1",
            "msg_type": "text",
            "deleted": false,
            "create_time": "1730000001000",
            "sender": { "id": "ou_teammate_1", "sender_type": "user" },
            "body": { "content": "{\"text\":\"FIRST_HIST_MSG\"}" }
        }),
    ];

    let initial_opts = build_feishu_options(&feishu, &agent_dir, FeishuCardMode::Patch, 0);
    let reload_source = Arc::new(Mutex::new(Ok(initial_opts.clone())));
    let (engine, ipc, store) = spawn_feishu_daemon(
        &agent_dir,
        &checkout_repo,
        initial_opts.clone(),
        Duration::from_millis(25),
        Some(Arc::clone(&reload_source)),
    );

    let pairing = PairingService::new(store.clone());
    pairing
        .bind_owner(
            FEISHU_CHANNEL_ID,
            "ou_owner_att",
            &pi_channel_sdk::ThreadKey::new(FEISHU_CHANNEL_ID, "oc_dm_att"),
            true,
            1_000,
        )
        .unwrap();

    feishu
        .wait_for_ws_connections(1, Duration::from_secs(5))
        .await;

    // --- AC #7a: Inbound `post` multi-image fast download -> 0700/0600 -> SessionInput.images -> 0 bytes in SQLite ---
    let post_content = json!({
        "title": "Bug Screenshots",
        "content": [
            [{ "tag": "text", "text": "Compare these two images:" }],
            [{ "tag": "img", "image_key": "img_key_red" }],
            [{ "tag": "img", "image_key": "img_key_blue" }]
        ]
    })
    .to_string();
    let post_event = json!({
        "schema": "2.0",
        "header": {
            "event_id": "ev_post_multi_img",
            "event_type": "im.message.receive_v1",
            "create_time": "1730000010000"
        },
        "event": {
            "sender": {
                "sender_type": "user",
                "sender_id": { "open_id": "ou_owner_att" }
            },
            "message": {
                "message_id": "om_post_multi_1",
                "chat_id": "oc_dm_att",
                "chat_type": "p2p",
                "message_type": "post",
                "create_time": "1730000010000",
                "content": post_content
            }
        }
    });
    let ack_post = feishu.push_event("m_post_img", post_event).await;
    assert_eq!(ack_post.response_code, 200);
    assert!(ack_post.elapsed < Duration::from_secs(3));
    wait_until_inbox_idle(&ipc, 1, Duration::from_secs(10)).await;

    // Verify 0700 staging dir & 0600 files on Unix.
    let staged_msg_dir = agent_dir
        .join("daemon")
        .join("attachments")
        .join(FEISHU_CHANNEL_ID)
        .join("om_post_multi_1");
    assert!(
        staged_msg_dir.is_dir(),
        "expected staged dir {staged_msg_dir:?}"
    );
    let staged_files: Vec<_> = fs::read_dir(&staged_msg_dir)
        .unwrap()
        .filter_map(Result::ok)
        .map(|e| e.path())
        .collect();
    assert_eq!(staged_files.len(), 2, "expected 2 staged PNGs");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&staged_msg_dir).unwrap().permissions().mode() & 0o777,
            0o700
        );
        for f in &staged_files {
            assert_eq!(fs::metadata(f).unwrap().permissions().mode() & 0o777, 0o600);
        }
    }

    // Verify SQLite state.db stores file paths, NEVER raw base64 image payloads.
    let mut db_bytes = fs::read(store.path()).unwrap();
    let wal_path = store.path().with_file_name("state.db-wal");
    if wal_path.exists() {
        db_bytes.extend_from_slice(&fs::read(&wal_path).unwrap());
    }
    let db_lossy = String::from_utf8_lossy(&db_bytes);
    assert!(db_lossy.contains("om_post_multi_1"));
    assert!(
        !db_lossy.contains(&png_red_b64) && !db_lossy.contains(&png_blue_b64),
        "SQLite state.db must NEVER store base64 image bytes"
    );
    assert!(
        !db_bytes
            .windows(png_red.len())
            .any(|w| w == png_red.as_slice())
            && !db_bytes
                .windows(png_blue.len())
                .any(|w| w == png_blue.as_slice()),
        "SQLite state.db must NEVER store raw PNG image bytes"
    );

    // Verify multimodal OpenAI request received BOTH red and blue PNG image_url blocks!
    let req0_str = openai.captured_requests()[0].to_string();
    assert!(
        req0_str.contains(&format!("data:image/png;base64,{png_red_b64}"))
            && req0_str.contains(&format!("data:image/png;base64,{png_blue_b64}")),
        "multimodal provider request must receive both staged PNGs via SessionInput.images"
    );

    // --- AC #7b: Slow download (2.2s > 1.2s fast budget) -> ACK returns fast (<1.8s), async admit follows ---
    let slow_img_event = json!({
        "schema": "2.0",
        "header": {
            "event_id": "ev_slow_img",
            "event_type": "im.message.receive_v1",
            "create_time": "1730000011000"
        },
        "event": {
            "sender": {
                "sender_type": "user",
                "sender_id": { "open_id": "ou_owner_att" }
            },
            "message": {
                "message_id": "om_slow_img_1",
                "chat_id": "oc_dm_att",
                "chat_type": "p2p",
                "message_type": "image",
                "create_time": "1730000011000",
                "content": json!({ "image_key": "img_key_slow_green" }).to_string()
            }
        }
    });
    let ack_slow = feishu.push_event("m_slow_img", slow_img_event).await;
    assert_eq!(ack_slow.response_code, 200);
    assert!(
        ack_slow.elapsed < Duration::from_millis(1_800),
        "slow download MUST return WS ACK right after 1.2s budget without blocking on 2.2s fetch; took {:?}",
        ack_slow.elapsed
    );
    wait_until_inbox_idle(&ipc, 2, Duration::from_secs(10)).await;
    let req1_str = openai.captured_requests()[1].to_string();
    assert!(
        req1_str.contains(&format!("data:image/png;base64,{png_green_b64}")),
        "async-completed slow image download must still reach multimodal LLM"
    );

    // --- AC #7c (positive): Owner inbound `file` attachment staged 0600 & path passed to Owner LLM ---
    let owner_file_event = json!({
        "schema": "2.0",
        "header": {
            "event_id": "ev_owner_file",
            "event_type": "im.message.receive_v1",
            "create_time": "1730000011500"
        },
        "event": {
            "sender": {
                "sender_type": "user",
                "sender_id": { "open_id": "ou_owner_att" }
            },
            "message": {
                "message_id": "om_owner_file_1",
                "chat_id": "oc_dm_att",
                "chat_type": "p2p",
                "message_type": "file",
                "create_time": "1730000011500",
                "content": json!({
                    "file_key": "file_key_owner_report",
                    "file_name": "report_in.log"
                }).to_string()
            }
        }
    });
    let ack_owner_file = feishu.push_event("m_owner_file", owner_file_event).await;
    assert_eq!(ack_owner_file.response_code, 200);
    assert!(ack_owner_file.elapsed < Duration::from_secs(3));
    wait_until_inbox_idle(&ipc, 3, Duration::from_secs(10)).await;

    let staged_owner_file = agent_dir
        .join("daemon")
        .join("attachments")
        .join(FEISHU_CHANNEL_ID)
        .join("om_owner_file_1")
        .join("report_in.log");
    assert!(
        staged_owner_file.is_file(),
        "Owner inbound file must be staged at {staged_owner_file:?}"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(&staged_owner_file)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }
    let req2_owner_file_str = openai.captured_requests()[2].to_string();
    assert!(
        req2_owner_file_str.contains("om_owner_file_1")
            && req2_owner_file_str.contains("report_in.log"),
        "Owner LLM request must receive the staged local file path: {req2_owner_file_str}"
    );

    // --- AC #8: Threaded outbound image (`POST /im/v1/images` -> card `img`) + follow-up `file` (`reply_in_thread: true`) + security fence ---
    feishu
        .push_event(
            "m_outbound_att",
            p2p_text_event(
                "ev_outbound_att",
                "om_outbound_att",
                "oc_dm_att",
                "ou_owner_att",
                "Enter checkout and send artifacts",
                Some("om_post_multi_1"),
            ),
        )
        .await;
    wait_until_inbox_idle(&ipc, 4, Duration::from_secs(10)).await;

    feishu
        .wait_for_rest(Duration::from_secs(5), |st| {
            !st.uploaded_images.lock().unwrap().is_empty()
                && !st.uploaded_files.lock().unwrap().is_empty()
                && st.im_sent_messages.lock().unwrap().iter().any(|m| {
                    m.msg_type == "file"
                        && m.parsed_content()["file_key"].as_str() == Some("file_v3_mock_1")
                })
        })
        .await;

    {
        let imgs = feishu.state.uploaded_images.lock().unwrap();
        assert_eq!(
            imgs.len(),
            1,
            "only chart.png should upload via /im/v1/images"
        );
        assert_eq!(imgs[0].key, "img_v3_mock_1");
        assert!(
            imgs[0]
                .body_bytes
                .windows(png_red.len())
                .any(|w| w == png_red)
        );

        let files = feishu.state.uploaded_files.lock().unwrap();
        assert_eq!(
            files.len(),
            1,
            "only report.txt should upload via /im/v1/files"
        );
        assert_eq!(files[0].key, "file_v3_mock_1");
        let file_body = String::from_utf8_lossy(&files[0].body_bytes);
        assert!(file_body.contains("quarterly-metrics-report-v1"));
        assert!(!file_body.contains("top_secret_dotenv"));
        assert!(!file_body.contains("PRIVATE_SSH_KEY_SENTINEL_NEVER_EXFIL"));
        assert!(!file_body.contains("secret-auth-key"));

        let msgs = feishu.state.im_sent_messages.lock().unwrap();
        let has_structured_threaded_img_card = msgs.iter().any(|m| {
            m.msg_type == "interactive"
                && m.reply_to.as_deref() == Some("om_post_multi_1")
                && m.reply_in_thread == Some(true)
                && json_contains_img_element(&m.parsed_content(), "img_v3_mock_1")
                && m.content.contains("Attached chart and metrics report.")
        });
        assert!(
            has_structured_threaded_img_card,
            "uploaded image_key must be embedded as structured `tag: \"img\"` inside the threaded reply card"
        );

        let has_threaded_file_followup = msgs.iter().any(|m| {
            m.msg_type == "file"
                && m.reply_to.as_deref() == Some("om_post_multi_1")
                && m.reply_in_thread == Some(true)
                && m.parsed_content()["file_key"].as_str() == Some("file_v3_mock_1")
        });
        assert!(
            has_threaded_file_followup,
            "follow-up file message must target reply_to=om_post_multi_1 with reply_in_thread=true and file_key=file_v3_mock_1"
        );
    }

    // Verify tool results returned to LLM rejected `.env`, `.ssh/id_rsa`, `auth.json`, and outside `Cargo.toml`.
    let reqs_after_owner_outbox = openai.captured_requests();
    let dotenv_res = reqs_after_owner_outbox[6]["messages"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()
        .to_string();
    assert!(
        dotenv_res.contains("denied sensitive path"),
        ".env must be blocked by sensitive denylist: {dotenv_res}"
    );
    let ssh_res = reqs_after_owner_outbox[7]["messages"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()
        .to_string();
    assert!(
        ssh_res.contains("denied sensitive path"),
        ".ssh/id_rsa must be blocked by sensitive denylist: {ssh_res}"
    );
    let auth_res = reqs_after_owner_outbox[8]["messages"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()
        .to_string();
    assert!(
        auth_res.contains("denied sensitive path"),
        "auth.json must be blocked by sensitive denylist: {auth_res}"
    );
    let outside_res = reqs_after_owner_outbox[9]["messages"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()
        .to_string();
    assert!(
        outside_res.contains("outside allowed attachment roots"),
        "outside-workspace Cargo.toml must be blocked: {outside_res}"
    );

    // --- AC #9a: `channel_thread_context` tool fetches GET /im/v1/messages chronologically ---
    feishu
        .push_event(
            "m_thread_ctx",
            p2p_text_event(
                "ev_thread_ctx",
                "om_thread_ctx",
                "oc_dm_att",
                "ou_owner_att",
                "Read prior messages in this chat",
                None,
            ),
        )
        .await;
    wait_until_inbox_idle(&ipc, 5, Duration::from_secs(10)).await;
    assert!(
        !feishu.state.im_history_queries.lock().unwrap().is_empty(),
        "channel_thread_context must query GET /open-apis/im/v1/messages"
    );
    let ctx_tool_result = openai.captured_requests()[11]["messages"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()
        .to_string();
    let idx_first = ctx_tool_result
        .find("FIRST_HIST_MSG")
        .expect("FIRST_HIST_MSG in thread context");
    let idx_second = ctx_tool_result
        .find("SECOND_HIST_MSG")
        .expect("SECOND_HIST_MSG in thread context");
    assert!(
        idx_first < idx_second,
        "thread context must be reversed into chronological oldest-to-newest order"
    );
    assert!(
        !ctx_tool_result.contains("should be skipped"),
        "deleted Feishu history items must be filtered out"
    );

    // --- AC #9b: Atomic reload rollback on invalid config + clean gen 2 swap with zero duplicates ---
    *reload_source.lock().unwrap() = Err("simulated invalid channels.json".to_owned());
    let failed_reload = ipc.reload().await;
    assert!(
        failed_reload.is_err(),
        "invalid reload config must return an error"
    );
    assert_eq!(
        ipc.status().await.unwrap().channel_generation,
        1,
        "failed reload must preserve generation 1"
    );
    assert_eq!(
        feishu.state.ws_connections_closed.load(Ordering::SeqCst),
        0,
        "failed reload must NOT drop the active gen 1 WebSocket connection"
    );

    // Confirm gen 1 WS is still actively admitting events.
    feishu
        .push_event(
            "m_gen1_alive",
            p2p_text_event(
                "ev_gen1_alive",
                "om_gen1_alive",
                "oc_dm_att",
                "ou_owner_att",
                "Ping gen 1 after failed reload",
                None,
            ),
        )
        .await;
    wait_until_inbox_idle(&ipc, 6, Duration::from_secs(10)).await;

    // Now supply valid gen 2 options -> reload drains & closes gen 1 WS, opens gen 2 WS cleanly!
    *reload_source.lock().unwrap() = Ok(initial_opts);
    let ok_reload = ipc.reload().await.expect("valid reload succeeds");
    assert_eq!(ok_reload.channel_generation, 2);
    assert!(
        ok_reload
            .active_channels
            .contains(&FEISHU_CHANNEL_ID.to_owned())
    );

    feishu
        .wait_for_ws_connections(2, Duration::from_secs(5))
        .await;
    assert!(
        feishu.state.ws_connections_closed.load(Ordering::SeqCst) >= 1,
        "reload must drain and close retiring gen 1 WS connection"
    );

    let reqs_before_gen2_event = openai.request_count();
    feishu
        .push_event(
            "m_gen2_clean",
            p2p_text_event(
                "ev_gen2_clean",
                "om_gen2_clean",
                "oc_dm_att",
                "ou_owner_att",
                "Ping gen 2 after atomic reload",
                None,
            ),
        )
        .await;
    wait_until_inbox_idle(&ipc, 7, Duration::from_secs(10)).await;
    assert_eq!(
        openai.request_count(),
        reqs_before_gen2_event + 1,
        "post-reload event must be admitted exactly once with zero duplicate handling"
    );

    engine.stop_and_join().await.expect("clean daemon stop");
}

// ---------------------------------------------------------------------------
// Project A AC #5: Interactive Control Panel E2E (Schema 2.0, callbacks, zero-LLM)
// ---------------------------------------------------------------------------

fn find_panel_button_value(
    value: &Value,
    target_action_id: &str,
    target_value: Option<&str>,
) -> Option<Value> {
    match value {
        Value::Object(map) => {
            if map.get("tag").and_then(Value::as_str) == Some("button")
                && let Some(behaviors) = map.get("behaviors").and_then(Value::as_array)
            {
                for b in behaviors {
                    if b.get("type").and_then(Value::as_str) == Some("callback")
                        && let Some(val) = b.get("value")
                        && val.get("kind").and_then(Value::as_str) == Some("panel")
                        && val.get("action_id").and_then(Value::as_str) == Some(target_action_id)
                        && val.get("value").and_then(Value::as_str) == target_value
                    {
                        return Some(val.clone());
                    }
                }
            }
            map.values()
                .find_map(|child| find_panel_button_value(child, target_action_id, target_value))
        }
        Value::Array(items) => items
            .iter()
            .find_map(|item| find_panel_button_value(item, target_action_id, target_value)),
        _ => None,
    }
}

fn find_panel_button_element<'a>(
    value: &'a Value,
    target_action_id: &str,
    target_value: Option<&str>,
) -> Option<&'a Value> {
    match value {
        Value::Object(map) => {
            if map.get("tag").and_then(Value::as_str) == Some("button")
                && let Some(behaviors) = map.get("behaviors").and_then(Value::as_array)
                && behaviors.iter().any(|b| {
                    b.get("type").and_then(Value::as_str) == Some("callback")
                        && b.get("value")
                            .and_then(|v| v.get("kind"))
                            .and_then(Value::as_str)
                            == Some("panel")
                        && b.get("value")
                            .and_then(|v| v.get("action_id"))
                            .and_then(Value::as_str)
                            == Some(target_action_id)
                        && b.get("value")
                            .and_then(|v| v.get("value"))
                            .and_then(Value::as_str)
                            == target_value
                })
            {
                return Some(value);
            }
            map.values()
                .find_map(|child| find_panel_button_element(child, target_action_id, target_value))
        }
        Value::Array(items) => items
            .iter()
            .find_map(|item| find_panel_button_element(item, target_action_id, target_value)),
        _ => None,
    }
}

fn find_panel_select_element<'a>(value: &'a Value, target_action_id: &str) -> Option<&'a Value> {
    match value {
        Value::Object(map) => {
            if map.get("tag").and_then(Value::as_str) == Some("select_static")
                && let Some(behaviors) = map.get("behaviors").and_then(Value::as_array)
                && behaviors.iter().any(|b| {
                    b.get("type").and_then(Value::as_str) == Some("callback")
                        && b.get("value")
                            .and_then(|v| v.get("kind"))
                            .and_then(Value::as_str)
                            == Some("panel")
                        && b.get("value")
                            .and_then(|v| v.get("action_id"))
                            .and_then(Value::as_str)
                            == Some(target_action_id)
                })
            {
                return Some(value);
            }
            map.values()
                .find_map(|child| find_panel_select_element(child, target_action_id))
        }
        Value::Array(items) => items
            .iter()
            .find_map(|item| find_panel_select_element(item, target_action_id)),
        _ => None,
    }
}

fn select_static_action_event(
    event_id: &str,
    operator_open_id: &str,
    open_chat_id: &str,
    open_message_id: &str,
    action_value: Value,
    selected_option: &str,
) -> Value {
    json!({
        "schema": "2.0",
        "header": {
            "event_id": event_id,
            "event_type": "card.action.trigger",
            "create_time": "1730000003000"
        },
        "event": {
            "operator": { "open_id": operator_open_id },
            "token": format!("tok_{event_id}"),
            "action": {
                "tag": "select_static",
                "option": selected_option,
                "value": action_value
            },
            "context": {
                "open_chat_id": open_chat_id,
                "open_message_id": open_message_id
            }
        }
    })
}

#[tokio::test]
async fn feishu_mock_e2e_control_panel_full_lifecycle() {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let repo_dir = root.join("repo");
    let ws_alpha = root.join("ws-alpha");
    let ws_beta = root.join("ws-beta");
    init_git_repo(&repo_dir);
    init_git_repo(&ws_alpha);
    init_git_repo(&ws_beta);

    let entered = Arc::new(Notify::new());
    let (release_tx, release_rx) = oneshot::channel();
    let release_holder = Arc::new(Mutex::new(Some(release_rx)));

    let openai = MockOpenAiServer::start(vec![
        // Turn 1-2: In `bypass` mode -> bash executes immediately with 0 approval cards.
        ScriptedTurn::ToolCalls(vec![(
            "cp-bash-bypass",
            "bash",
            json!({ "command": "echo bypassed_ok > bypass.marker" }),
        )]),
        ScriptedTurn::Reply("Bypass bash succeeded."),
        // Turn 3-4: In `auto` mode -> high-risk `git push` defers for approval -> Owner rejects.
        ScriptedTurn::ToolCalls(vec![(
            "cp-bash-risk",
            "bash",
            json!({ "command": "git push origin main" }),
        )]),
        ScriptedTurn::Reply("Aborted risky push after rejection."),
        // Turn 5-6: After reload restores `plan` mode -> `write` is denied.
        ScriptedTurn::ToolCalls(vec![(
            "cp-write-plan",
            "write",
            json!({ "path": "blocked_in_plan.txt", "content": "nope" }),
        )]),
        ScriptedTurn::Reply("Denied write in plan mode."),
        // Turn 7: Barrier run on `alt-model` + `ws-beta`; returns usage exceeding $0.50 budget cap.
        ScriptedTurn::BarrierReply {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release_holder),
            content: "Busy turn completed on alt-model.",
            usage: Some((500, 500)),
        },
    ])
    .await;

    fs::create_dir_all(&agent_dir).unwrap();
    fs::write(
        agent_dir.join("models.json"),
        json!({
            "providers": {
                "feishu-e2e-fixture": {
                    "baseUrl": openai.base_url,
                    "api": "openai-completions",
                    "apiKey": "fixture-key",
                    "models": [
                        {
                            "id": "test-model",
                            "input": ["text", "image"],
                            "contextWindow": 100000,
                            "maxTokens": 1024,
                            "cost": { "input": 0.0, "output": 0.0, "cacheRead": 0.0, "cacheWrite": 0.0 }
                        },
                        {
                            "id": "alt-model",
                            "input": ["text", "image"],
                            "contextWindow": 100000,
                            "maxTokens": 1024,
                            "cost": { "input": 1000.0, "output": 1000.0, "cacheRead": 0.0, "cacheWrite": 0.0 }
                        }
                    ]
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    fs::write(
        agent_dir.join("memory.json"),
        r#"{"version":1,"enabled":false}"#,
    )
    .unwrap();
    fs::write(
        agent_dir.join("workspaces.json"),
        json!([
            { "name": "ws-alpha", "primaryRoot": ws_alpha },
            { "name": "ws-beta", "primaryRoot": ws_beta }
        ])
        .to_string(),
    )
    .unwrap();
    fs::write(
        agent_dir.join("budget.json"),
        json!({
            "enabled": true,
            "warnAt": 0.8,
            "global": {
                "start": "2025-01-01",
                "end": "2025-01-31",
                "autoRenew": true,
                "limitUsd": 0.50
            }
        })
        .to_string(),
    )
    .unwrap();

    let feishu = MockFeishuServer::start("cli_cp_e2e", "sec_cp_e2e").await;
    let opts = build_feishu_options(&feishu, &agent_dir, FeishuCardMode::Auto, 15);
    let reload_source = Arc::new(Mutex::new(Ok(opts.clone())));
    let (engine, ipc, store) = spawn_feishu_daemon_with_mode(
        &agent_dir,
        &repo_dir,
        opts,
        Duration::from_millis(20),
        Some(Arc::clone(&reload_source)),
        Some(OwnerPermissionMode::Plan),
    );
    PairingService::new(store)
        .bind_owner(
            FEISHU_CHANNEL_ID,
            "ou_owner_cp",
            &pi_channel_sdk::ThreadKey::new(FEISHU_CHANNEL_ID, "oc_dm_cp"),
            true,
            1_000,
        )
        .unwrap();

    feishu
        .wait_for_ws_connections(1, Duration::from_secs(5))
        .await;

    // 1. Owner sends `/panel` -> receives Schema 2.0 interactive panel card with 0 LLM calls.
    feishu
        .push_event(
            "m_cp_panel_1",
            p2p_text_event(
                "ev_cp_panel_1",
                "om_cp_panel_1",
                "oc_dm_cp",
                "ou_owner_cp",
                "/panel",
                None,
            ),
        )
        .await;
    feishu
        .wait_for_rest(Duration::from_secs(5), |st| {
            st.im_sent_messages.lock().unwrap().iter().any(|m| {
                m.msg_type == "interactive"
                    && m.parsed_content()["header"]["title"]["content"] == "🎛️ Pi 控制面板"
            })
        })
        .await;
    assert_eq!(
        openai.request_count(),
        0,
        "/panel must execute with 0 LLM calls"
    );

    let (panel1_msg_id, panel1_card) = {
        let msgs = feishu.state.im_sent_messages.lock().unwrap();
        let m = msgs
            .iter()
            .rfind(|m| {
                m.msg_type == "interactive"
                    && m.parsed_content()["header"]["title"]["content"] == "🎛️ Pi 控制面板"
            })
            .expect("initial panel card");
        (m.message_id.clone(), m.parsed_content())
    };
    assert_eq!(panel1_card["schema"], "2.0");
    assert_eq!(panel1_card["config"]["update_multi"], true);
    assert_eq!(
        panel1_card["header"]["text_tag_list"][0]["text"]["content"],
        "plan（配置默认）"
    );
    let plan_btn =
        find_panel_button_element(&panel1_card, "panel:mode", Some("plan")).expect("Plan button");
    assert_eq!(plan_btn["type"], "primary");
    assert_eq!(plan_btn["text"]["content"], "✓ Plan");
    assert!(json_contains_tag(&panel1_card, "column_set"));
    let model_select =
        find_panel_select_element(&panel1_card, "panel:model").expect("model select_static");
    assert_eq!(
        model_select["initial_option"],
        "feishu-e2e-fixture/test-model"
    );
    let ws_select = find_panel_select_element(&panel1_card, "panel:workspace")
        .expect("workspace select_static");
    assert!(ws_select["options"].to_string().contains("ws-beta"));

    // 1b. Non-Owner clicking panel button or dropdown gets warning toast with NO `card` field.
    let bypass_val = find_panel_button_value(&panel1_card, "panel:mode", Some("bypass")).unwrap();
    let model_select_val = model_select["behaviors"][0]["value"].clone();
    for (msg_id, ev_payload) in [
        (
            "m_cp_non_owner_btn",
            card_action_event(
                "ev_cp_non_owner_btn",
                "ou_intruder_cp",
                "oc_dm_cp",
                &panel1_msg_id,
                bypass_val.clone(),
                None,
            ),
        ),
        (
            "m_cp_non_owner_sel",
            select_static_action_event(
                "ev_cp_non_owner_sel",
                "ou_intruder_cp",
                "oc_dm_cp",
                &panel1_msg_id,
                model_select_val.clone(),
                "feishu-e2e-fixture/alt-model",
            ),
        ),
    ] {
        let ack = feishu.push_card_action(msg_id, ev_payload).await;
        assert_eq!(ack.response_code, 200);
        assert!(ack.elapsed < Duration::from_secs(3));
        let data = ack.response_data.expect("non-owner sync toast");
        assert_eq!(data["toast"]["type"], "warning");
        assert!(
            data.get("card").is_none(),
            "non-owner click MUST NOT return `card`: {data}"
        );
    }
    assert_eq!(openai.request_count(), 0);

    // 1c. Owner clicks `panel:dream` (`auto`) with no activity -> <3s sync info toast, 0 LLM calls.
    let dream_auto_val =
        find_panel_button_value(&panel1_card, "panel:dream", Some("auto")).unwrap();
    let dream_skip_ack = feishu
        .push_card_action(
            "m_cp_dream_skip",
            card_action_event(
                "ev_cp_dream_skip",
                "ou_owner_cp",
                "oc_dm_cp",
                &panel1_msg_id,
                dream_auto_val.clone(),
                None,
            ),
        )
        .await;
    assert_eq!(dream_skip_ack.response_code, 200);
    assert!(dream_skip_ack.elapsed < Duration::from_secs(3));
    let dream_skip_data = dream_skip_ack.response_data.expect("dream skip response");
    assert_eq!(dream_skip_data["toast"]["type"], "info");
    assert!(dream_skip_data.get("card").is_none());
    assert_eq!(openai.request_count(), 0);

    // 2. Owner clicks `panel:mode` (`bypass`) -> <3s sync toast + updated card -> bash runs unapproved!
    let bypass_ack = feishu
        .push_card_action(
            "m_cp_mode_bypass",
            card_action_event(
                "ev_cp_mode_bypass",
                "ou_owner_cp",
                "oc_dm_cp",
                &panel1_msg_id,
                bypass_val,
                None,
            ),
        )
        .await;
    assert_eq!(bypass_ack.response_code, 200);
    assert!(bypass_ack.elapsed < Duration::from_secs(3));
    let bypass_data = bypass_ack.response_data.expect("bypass mode ack");
    assert_eq!(bypass_data["toast"]["type"], "success");
    assert_eq!(bypass_data["card"]["type"], "raw");
    let bypass_card = &bypass_data["card"]["data"];
    assert_eq!(bypass_card["schema"], "2.0");
    assert_eq!(
        bypass_card["header"]["text_tag_list"][0]["text"]["content"],
        "bypass（运行时）"
    );
    assert_eq!(
        find_panel_button_element(bypass_card, "panel:mode", Some("bypass")).unwrap()["text"]["content"],
        "✓ Bypass"
    );
    assert_eq!(openai.request_count(), 0);

    let daemon_home = agent_dir.join("daemon").join("home");
    feishu
        .push_event(
            "m_cp_run_bypass",
            p2p_text_event(
                "ev_cp_run_bypass",
                "om_cp_run_bypass",
                "oc_dm_cp",
                "ou_owner_cp",
                "run bypass bash",
                None,
            ),
        )
        .await;
    feishu
        .wait_for_rest(Duration::from_secs(10), |st| {
            st.has_delivered_text("Bypass bash succeeded.")
        })
        .await;
    wait_until_inbox_idle(&ipc, 1, Duration::from_secs(5)).await;
    assert!(
        daemon_home.join("bypass.marker").is_file(),
        "bypass mode must execute bash without approval"
    );
    assert_eq!(openai.request_count(), 2);

    // Switch mode to `auto` -> high-risk `git push` defers for approval -> Owner rejects.
    let auto_val = find_panel_button_value(bypass_card, "panel:mode", Some("auto")).unwrap();
    let auto_ack = feishu
        .push_card_action(
            "m_cp_mode_auto",
            card_action_event(
                "ev_cp_mode_auto",
                "ou_owner_cp",
                "oc_dm_cp",
                &panel1_msg_id,
                auto_val,
                None,
            ),
        )
        .await;
    assert_eq!(auto_ack.response_code, 200);
    assert!(auto_ack.elapsed < Duration::from_secs(3));
    let auto_data = auto_ack.response_data.expect("auto mode ack");
    assert_eq!(auto_data["toast"]["type"], "success");
    assert_eq!(
        auto_data["card"]["data"]["header"]["text_tag_list"][0]["text"]["content"],
        "auto（运行时）"
    );
    assert_eq!(openai.request_count(), 2);

    feishu
        .push_event(
            "m_cp_run_auto",
            p2p_text_event(
                "ev_cp_run_auto",
                "om_cp_run_auto",
                "oc_dm_cp",
                "ou_owner_cp",
                "try risky git push in auto",
                None,
            ),
        )
        .await;
    feishu
        .wait_for_rest(Duration::from_secs(10), |st| {
            st.im_sent_messages.lock().unwrap().iter().any(|m| {
                m.msg_type == "interactive"
                    && find_button_value_by_decision(&m.parsed_content(), "reject").is_some()
            })
        })
        .await;
    let (appr_msg_id, reject_val) = {
        let msgs = feishu.state.im_sent_messages.lock().unwrap();
        let m = msgs
            .iter()
            .rfind(|m| {
                m.msg_type == "interactive"
                    && find_button_value_by_decision(&m.parsed_content(), "reject").is_some()
            })
            .expect("auto mode approval card");
        (
            m.message_id.clone(),
            find_button_value_by_decision(&m.parsed_content(), "reject").unwrap(),
        )
    };
    let reject_ack = feishu
        .push_card_action(
            "m_cp_appr_reject",
            card_action_event(
                "ev_cp_appr_reject",
                "ou_owner_cp",
                "oc_dm_cp",
                &appr_msg_id,
                reject_val,
                None,
            ),
        )
        .await;
    assert_eq!(reject_ack.response_code, 200);
    feishu
        .wait_for_rest(Duration::from_secs(10), |st| {
            st.has_delivered_text("Aborted risky push after rejection.")
        })
        .await;
    wait_until_inbox_idle(&ipc, 2, Duration::from_secs(5)).await;
    assert_eq!(openai.request_count(), 4);

    // `reload` resets runtime mode override back to configured `plan` baseline!
    let reload_status = ipc.reload().await.expect("reload succeeds");
    assert_eq!(reload_status.channel_generation, 2);
    feishu
        .wait_for_ws_connections(2, Duration::from_secs(5))
        .await;

    feishu
        .push_event(
            "m_cp_panel_2",
            p2p_text_event(
                "ev_cp_panel_2",
                "om_cp_panel_2",
                "oc_dm_cp",
                "ou_owner_cp",
                "/panel",
                None,
            ),
        )
        .await;
    feishu
        .wait_for_rest(Duration::from_secs(5), |st| {
            st.im_sent_messages
                .lock()
                .unwrap()
                .iter()
                .filter(|m| {
                    m.msg_type == "interactive"
                        && m.parsed_content()["header"]["title"]["content"] == "🎛️ Pi 控制面板"
                })
                .count()
                >= 2
        })
        .await;
    let panel2_card = {
        let msgs = feishu.state.im_sent_messages.lock().unwrap();
        msgs.iter()
            .rfind(|m| {
                m.msg_type == "interactive"
                    && m.parsed_content()["header"]["title"]["content"] == "🎛️ Pi 控制面板"
            })
            .unwrap()
            .parsed_content()
    };
    assert_eq!(
        panel2_card["header"]["text_tag_list"][0]["text"]["content"], "plan（配置默认）",
        "reload must reset runtime permission override back to configured Plan baseline"
    );
    assert_eq!(openai.request_count(), 4);

    feishu
        .push_event(
            "m_cp_run_plan_after_reload",
            p2p_text_event(
                "ev_cp_run_plan",
                "om_cp_run_plan",
                "oc_dm_cp",
                "ou_owner_cp",
                "try write in plan after reload",
                None,
            ),
        )
        .await;
    feishu
        .wait_for_rest(Duration::from_secs(10), |st| {
            st.has_delivered_text("Denied write in plan mode.")
        })
        .await;
    wait_until_inbox_idle(&ipc, 3, Duration::from_secs(5)).await;
    assert!(!daemon_home.join("blocked_in_plan.txt").exists());
    assert_eq!(openai.request_count(), 6);

    // 3. Owner selects model & workspace via `select_static` (`event.action.option`), then tests
    //    busy-thread warning toast WITHOUT `card` field while a scripted run is in flight.
    let model_sel_ack = feishu
        .push_card_action(
            "m_cp_sel_model",
            select_static_action_event(
                "ev_cp_sel_model",
                "ou_owner_cp",
                "oc_dm_cp",
                &panel1_msg_id,
                model_select_val.clone(),
                "feishu-e2e-fixture/alt-model",
            ),
        )
        .await;
    assert_eq!(model_sel_ack.response_code, 200);
    assert!(model_sel_ack.elapsed < Duration::from_secs(3));
    let model_sel_data = model_sel_ack.response_data.expect("model select ack");
    assert_eq!(model_sel_data["toast"]["type"], "success");
    assert_eq!(
        find_panel_select_element(&model_sel_data["card"]["data"], "panel:model").unwrap()["initial_option"],
        "feishu-e2e-fixture/alt-model"
    );

    let ws_select_val = ws_select["behaviors"][0]["value"].clone();
    let ws_sel_ack = feishu
        .push_card_action(
            "m_cp_sel_ws",
            select_static_action_event(
                "ev_cp_sel_ws",
                "ou_owner_cp",
                "oc_dm_cp",
                &panel1_msg_id,
                ws_select_val.clone(),
                "ws-beta",
            ),
        )
        .await;
    assert_eq!(ws_sel_ack.response_code, 200);
    assert!(ws_sel_ack.elapsed < Duration::from_secs(3));
    let ws_sel_data = ws_sel_ack.response_data.expect("workspace select ack");
    assert_eq!(ws_sel_data["toast"]["type"], "success");
    let updated_panel_card = ws_sel_data["card"]["data"].clone();
    assert_eq!(
        find_panel_select_element(&updated_panel_card, "panel:workspace").unwrap()["initial_option"],
        "ws-beta"
    );
    assert_eq!(openai.request_count(), 6);

    // Start in-flight run on `alt-model` + `ws-beta`!
    feishu
        .push_event(
            "m_cp_busy_turn",
            p2p_text_event(
                "ev_cp_busy_turn",
                "om_cp_busy_turn",
                "oc_dm_cp",
                "ou_owner_cp",
                "run busy turn on alt-model in ws-beta",
                None,
            ),
        )
        .await;
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("busy turn must reach MockOpenAiServer barrier");
    let busy_req = openai.captured_requests()[6].clone();
    assert_eq!(busy_req["model"].as_str(), Some("alt-model"));
    assert!(
        busy_req.to_string().contains("ws-beta"),
        "expected switched workspace `ws-beta` in active session request: {busy_req}"
    );

    // While run is in flight -> model & workspace select return warning toast with NO `card` field!
    for (msg_id, ev_id, val, opt) in [
        (
            "m_cp_busy_model",
            "ev_cp_busy_model",
            model_select_val.clone(),
            "feishu-e2e-fixture/test-model",
        ),
        (
            "m_cp_busy_ws",
            "ev_cp_busy_ws",
            ws_select_val.clone(),
            "ws-alpha",
        ),
    ] {
        let busy_ack = feishu
            .push_card_action(
                msg_id,
                select_static_action_event(
                    ev_id,
                    "ou_owner_cp",
                    "oc_dm_cp",
                    &panel1_msg_id,
                    val,
                    opt,
                ),
            )
            .await;
        assert_eq!(busy_ack.response_code, 200);
        assert!(busy_ack.elapsed < Duration::from_secs(3));
        let busy_data = busy_ack.response_data.expect("busy warning response");
        assert_eq!(busy_data["toast"]["type"], "warning");
        assert!(
            busy_data.get("card").is_none(),
            "busy thread rejection MUST NOT return `card`: {busy_data}"
        );
    }

    // Release busy turn -> completes cleanly with $1.00 spend (> $0.50 limit), exhausting budget!
    let _ = release_tx.send(());
    feishu
        .wait_for_rest(Duration::from_secs(10), |st| {
            st.has_delivered_text("Busy turn completed on alt-model.")
        })
        .await;
    wait_until_inbox_idle(&ipc, 4, Duration::from_secs(5)).await;
    assert_eq!(openai.request_count(), 7);

    // 4. Budget exhausted at 100%: normal prompt stops at budget gate (0 LLM calls),
    //    while `/panel`, `/budget`, and `panel:view` (`budget`) all still respond immediately!
    feishu
        .push_event(
            "m_cp_budget_blocked_prompt",
            p2p_text_event(
                "ev_cp_budget_blocked_prompt",
                "om_cp_budget_blocked_prompt",
                "oc_dm_cp",
                "ou_owner_cp",
                "this prompt should be blocked by 100% budget",
                None,
            ),
        )
        .await;
    wait_until_inbox_idle(&ipc, 5, Duration::from_secs(5)).await;
    assert_eq!(
        openai.request_count(),
        7,
        "100% budget exhaustion must block LLM prompt calls"
    );

    feishu
        .push_event(
            "m_cp_panel_budget_cmd",
            p2p_text_event(
                "ev_cp_panel_budget_cmd",
                "om_cp_panel_budget_cmd",
                "oc_dm_cp",
                "ou_owner_cp",
                "/panel",
                None,
            ),
        )
        .await;
    feishu
        .wait_for_rest(Duration::from_secs(5), |st| {
            st.im_sent_messages.lock().unwrap().iter().any(|m| {
                m.msg_type == "interactive"
                    && m.parsed_content()["header"]["title"]["content"] == "🎛️ Pi 控制面板"
                    && m.content.contains("[BLOCKED]")
            })
        })
        .await;

    feishu
        .push_event(
            "m_cp_budget_cmd",
            p2p_text_event(
                "ev_cp_budget_cmd",
                "om_cp_budget_cmd",
                "oc_dm_cp",
                "ou_owner_cp",
                "/budget",
                None,
            ),
        )
        .await;
    feishu
        .wait_for_rest(Duration::from_secs(5), |st| {
            st.im_sent_messages.lock().unwrap().iter().any(|m| {
                m.msg_type == "interactive"
                    && m.parsed_content()["header"]["title"]["content"] == "💰 预算详情"
                    && m.content.contains("$1.00")
            })
        })
        .await;

    let view_budget_val =
        find_panel_button_value(&updated_panel_card, "panel:view", Some("budget")).unwrap();
    let view_budget_ack = feishu
        .push_card_action(
            "m_cp_view_budget",
            card_action_event(
                "ev_cp_view_budget",
                "ou_owner_cp",
                "oc_dm_cp",
                &panel1_msg_id,
                view_budget_val,
                None,
            ),
        )
        .await;
    assert_eq!(view_budget_ack.response_code, 200);
    assert!(view_budget_ack.elapsed < Duration::from_secs(3));
    let view_budget_data = view_budget_ack.response_data.expect("view budget card");
    assert_eq!(
        view_budget_data["card"]["data"]["header"]["title"]["content"],
        "💰 预算详情"
    );
    assert_eq!(
        view_budget_data["card"]["data"]["header"]["text_tag_list"][0]["text"]["content"],
        "已熔断"
    );
    assert_eq!(openai.request_count(), 7);

    // 5. Clicking `panel:dream` (`auto`) with incremental sessions spawns async background Dreaming
    //    and returns `<3s` sync response without blocking WS ACK.
    let dream_async_ack = feishu
        .push_card_action(
            "m_cp_dream_async",
            card_action_event(
                "ev_cp_dream_async",
                "ou_owner_cp",
                "oc_dm_cp",
                &panel1_msg_id,
                dream_auto_val,
                None,
            ),
        )
        .await;
    assert_eq!(dream_async_ack.response_code, 200);
    assert!(dream_async_ack.elapsed < Duration::from_secs(3));
    let dream_async_data = dream_async_ack.response_data.expect("async dream ack");
    assert_eq!(dream_async_data["toast"]["type"], "success");
    assert_eq!(dream_async_data["card"]["type"], "raw");
    feishu
        .wait_for_rest(Duration::from_secs(5), |st| {
            st.has_delivered_text("Dreaming")
        })
        .await;
    assert_eq!(openai.request_count(), 7);

    // 6. Final Non-Owner check on updated panel controls -> warning toast, NO `card`, zero state mutation.
    let final_non_owner_ack = feishu
        .push_card_action(
            "m_cp_final_non_owner",
            select_static_action_event(
                "ev_cp_final_non_owner",
                "ou_intruder_cp",
                "oc_dm_cp",
                &panel1_msg_id,
                ws_select_val,
                "__clear__",
            ),
        )
        .await;
    assert_eq!(final_non_owner_ack.response_code, 200);
    assert!(final_non_owner_ack.elapsed < Duration::from_secs(3));
    let final_non_owner_data = final_non_owner_ack
        .response_data
        .expect("final non-owner response");
    assert_eq!(final_non_owner_data["toast"]["type"], "warning");
    assert!(final_non_owner_data.get("card").is_none());

    // Confirm workspace remained `ws-beta` and mode remained `plan` after non-owner attempt.
    let refresh_val = find_panel_button_value(&panel2_card, "panel:refresh", None).unwrap();
    let refresh_ack = feishu
        .push_card_action(
            "m_cp_final_refresh",
            card_action_event(
                "ev_cp_final_refresh",
                "ou_owner_cp",
                "oc_dm_cp",
                &panel1_msg_id,
                refresh_val,
                None,
            ),
        )
        .await;
    let refreshed_card = refresh_ack.response_data.unwrap()["card"]["data"].clone();
    assert_eq!(
        refreshed_card["header"]["text_tag_list"][0]["text"]["content"],
        "plan（配置默认）"
    );
    assert_eq!(
        find_panel_select_element(&refreshed_card, "panel:model").unwrap()["initial_option"],
        "feishu-e2e-fixture/alt-model"
    );
    assert_eq!(
        find_panel_select_element(&refreshed_card, "panel:workspace").unwrap()["initial_option"],
        "ws-beta"
    );
    assert_eq!(openai.request_count(), 7);

    engine.stop_and_join().await.expect("clean daemon stop");
}

fn write_private_signals_file(path: &Path, content: &str) {
    fs::write(path, content).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    }
}

fn raw_sender_group_event(
    event_id: &str,
    message_id: &str,
    chat_id: &str,
    sender: Value,
    message_type: &str,
    content: Value,
    root_id: Option<&str>,
) -> Value {
    let mut msg = json!({
        "message_id": message_id,
        "chat_id": chat_id,
        "chat_type": "group",
        "message_type": message_type,
        "create_time": "1730000002000",
        "content": serde_json::to_string(&content).unwrap(),
    });
    if let Some(rid) = root_id {
        msg["root_id"] = json!(rid);
    }
    json!({
        "schema": "2.0",
        "header": {
            "event_id": event_id,
            "event_type": "im.message.receive_v1",
            "create_time": "1730000002000"
        },
        "event": {
            "sender": sender,
            "message": msg
        }
    })
}

#[tokio::test]
async fn feishu_mock_e2e_proactive_signal_forward_wake_and_dm_quote_reply_takeover() {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let repo_dir = root.join("repo");
    init_git_repo(&repo_dir);

    let openai = MockOpenAiServer::start(vec![
        // Wake turn 1: enter isolated worktree on `checkout`.
        ScriptedTurn::ToolCalls(vec![(
            "tc-wake-wt",
            "workspace_enter",
            json!({ "workspace": "checkout", "mode": "isolated_worktree" }),
        )]),
        // Wake turn 2: write fix file inside isolated worktree.
        ScriptedTurn::ToolCalls(vec![(
            "tc-wake-write",
            "write",
            json!({
                "path": "src/fix.txt",
                "content": "patch from signal wake\n"
            }),
        )]),
        // Wake turn 3: report card sent to Owner DM.
        ScriptedTurn::Reply("Wake triage complete: wrote src/fix.txt in isolated worktree."),
        // Owner DM quote-reply interactive turn 1: inspect wake fix & write follow-up in same worktree.
        ScriptedTurn::ToolCalls(vec![
            ("tc-dm-read", "read", json!({ "path": "src/fix.txt" })),
            (
                "tc-dm-write",
                "write",
                json!({
                    "path": "src/dm_followup.txt",
                    "content": "confirmed by owner\n"
                }),
            ),
        ]),
        // Owner DM quote-reply interactive turn 2: final reply in DM thread.
        ScriptedTurn::Reply("Confirmed fix in worktree and added src/dm_followup.txt."),
    ])
    .await;
    write_daemon_fixture_files(&agent_dir, &openai.base_url, &repo_dir);

    let signals_json = json!({
        "schema": 1,
        "rules": [
            {
                "id": "pulse-forward",
                "enabled": true,
                "source": {
                    "channel": "feishu",
                    "conversationId": "oc_watch_prod",
                    "label": "Pulse Prod Watch"
                },
                "match": {
                    "senderKind": "botOnly",
                    "senderIds": ["cli_pulse_bot"],
                    "keywordsAny": ["5xx"]
                },
                "coalesce": { "windowSeconds": 1 },
                "dispatch": "forward",
                "forwardLevel": "urgent",
                "limits": {
                    "cooldownSeconds": 0,
                    "maxWakesPerDay": 20
                }
            },
            {
                "id": "ci-wake",
                "enabled": true,
                "source": {
                    "channel": "feishu",
                    "conversationId": "oc_watch_prod",
                    "label": "CI Prod Watch"
                },
                "match": {
                    "senderKind": "botOnly",
                    "keywordsAny": ["BUILD_FAIL"]
                },
                "coalesce": { "windowSeconds": 0 },
                "dispatch": "wake",
                "ceiling": {
                    "permissionMode": "default",
                    "workspaceAccess": "isolatedWorktree",
                    "workspace": "checkout",
                    "replyPolicy": "alwaysReport",
                    "outputTarget": "ownerDm"
                },
                "limits": {
                    "cooldownSeconds": 0,
                    "maxWakesPerDay": 10
                }
            }
        ]
    });
    write_private_signals_file(&agent_dir.join("signals.json"), &signals_json.to_string());

    let feishu = MockFeishuServer::start("cli_feishu_sig_e2e", "sec_feishu_sig_e2e").await;
    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let inbox = DurableInbox::new(store.clone(), pairing.clone());
    let outbox = DurableOutbox::new(store.clone(), pairing.clone());
    pairing
        .bind_owner(
            FEISHU_CHANNEL_ID,
            "ou_owner_sig",
            &pi_channel_sdk::ThreadKey::new(FEISHU_CHANNEL_ID, "oc_owner_dm"),
            true,
            1_000,
        )
        .unwrap();

    let sig_cfg = load_signals_config(&agent_dir).unwrap().unwrap();
    let watch_groups = sig_cfg.watch_conversations_for_channel(FEISHU_CHANNEL_ID);
    assert_eq!(watch_groups, vec!["oc_watch_prod".to_owned()]);

    let signal_router = Arc::new(
        SignalRouter::new(sig_cfg, inbox.clone(), outbox.clone())
            .with_coalesce_window_override_ms(120),
    );

    let mut feishu_opts = build_feishu_options(&feishu, &agent_dir, FeishuCardMode::Patch, 0);
    feishu_opts.watch_groups = watch_groups;

    let prepare_ctx = PrepareContext::default();
    let feishu_plugin = FeishuChannelPlugin::prepare(&prepare_ctx, feishu_opts)
        .expect("prepare FeishuChannelPlugin")
        .expect("FeishuChannelPlugin enabled");
    let channel_driver = Arc::new(
        ChannelPluginDriver::prepare(
            &prepare_ctx,
            vec![ChannelPluginFactory::pinned(Arc::new(feishu_plugin))],
        )
        .expect("prepare ChannelPluginDriver"),
    );

    let cfg = build_coding_config(&repo_dir, &agent_dir);
    let runner = DaemonSessionRunner::new(cfg, store.clone())
        .unwrap()
        .with_channel_driver(Arc::clone(&channel_driver))
        .with_signal_router(Arc::clone(&signal_router));
    let host: Arc<dyn DaemonSessionHost> = Arc::new(runner);

    let engine_opts = DaemonRuntimeConfig {
        progress_throttle_interval: Duration::from_millis(25),
        idle_check_interval: Duration::from_millis(30),
        prepare_context: prepare_ctx,
        signal_router: Some(Arc::clone(&signal_router)),
        ..DaemonRuntimeConfig::default()
    };
    let bound =
        DaemonRuntime::bind_with_dir(daemon_dir, store, channel_driver, host, None, engine_opts)
            .expect("bind DaemonRuntime");
    let engine = bound.spawn();
    let ipc = DaemonIpcClient::for_agent_dir(&agent_dir);

    feishu
        .wait_for_ws_connections(1, Duration::from_secs(5))
        .await;

    // 1. Unmatched chatter & self-loop in watch-group -> 0 LLM calls, 0 DB rows, 0 messages sent.
    let chatter_ack = feishu
        .push_event(
            "m_sig_chatter",
            group_text_event(
                "ev_sig_chatter",
                "om_sig_chatter",
                "oc_watch_prod",
                "ou_colleague",
                "anyone want coffee?",
                Vec::new(),
                None,
            ),
        )
        .await;
    assert_eq!(chatter_ack.response_code, 200);
    assert!(chatter_ack.elapsed < Duration::from_secs(3));

    let self_loop_ack = feishu
        .push_event(
            "m_sig_self_loop",
            raw_sender_group_event(
                "ev_sig_self_loop",
                "om_sig_self_loop",
                "oc_watch_prod",
                json!({ "sender_type": "app", "app_id": "cli_feishu_sig_e2e" }),
                "interactive",
                json!({ "title": "Self BUILD_FAIL", "elements": [[{ "tag": "text", "text": "5xx" }]] }),
                None,
            ),
        )
        .await;
    assert_eq!(self_loop_ack.response_code, 200);

    let unmatched_bot_ack = feishu
        .push_event(
            "m_sig_unmatched_bot",
            raw_sender_group_event(
                "ev_sig_unmatched_bot",
                "om_sig_unmatched_bot",
                "oc_watch_prod",
                json!({ "sender_type": "app", "app_id": "cli_pulse_bot" }),
                "interactive",
                json!({ "title": "All Green", "elements": [[{ "tag": "text", "text": "0% error rate" }]] }),
                None,
            ),
        )
        .await;
    assert_eq!(unmatched_bot_ack.response_code, 200);

    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(openai.request_count(), 0);
    let counts = inbox.queue_counts().unwrap();
    assert_eq!(counts.pending + counts.claimed + counts.completed, 0);
    assert!(feishu.state.im_sent_messages.lock().unwrap().is_empty());

    // 2. Third-party app_id-only bot sends 3 matching `forward` cards -> coalesced into 1 Owner DM card,
    //    0 LLM calls, 0 group replies.
    for idx in 1..=3 {
        let ack = feishu
            .push_event(
                &format!("m_sig_fwd_{idx}"),
                raw_sender_group_event(
                    &format!("ev_sig_fwd_{idx}"),
                    &format!("om_sig_fwd_{idx}"),
                    "oc_watch_prod",
                    json!({ "sender_type": "app", "app_id": "cli_pulse_bot" }),
                    "interactive",
                    json!({
                        "title": format!("Pulse Alert #{idx}"),
                        "elements": [[
                            { "tag": "text", "text": format!("5xx spike #{idx} on checkout") },
                            { "tag": "a", "text": "Pulse", "href": format!("https://pulse.example/{idx}") }
                        ]]
                    }),
                    None,
                ),
            )
            .await;
        assert_eq!(ack.response_code, 200);
        assert!(ack.elapsed < Duration::from_secs(3));
    }

    feishu
        .wait_for_rest(Duration::from_secs(10), |st| {
            st.has_delivered_text("5xx spike #1 on checkout")
                && st.has_delivered_text("5xx spike #3 on checkout")
        })
        .await;
    wait_until_inbox_idle(&ipc, 1, Duration::from_secs(5)).await;
    assert_eq!(
        openai.request_count(),
        0,
        "forward dispatch must make 0 LLM calls"
    );
    {
        let sent = feishu.state.im_sent_messages.lock().unwrap();
        assert_eq!(sent.len(), 1, "3 burst forward cards must coalesce into 1");
        assert_eq!(sent[0].receive_id.as_deref(), Some("oc_owner_dm"));
        assert_eq!(sent[0].reply_to, None);
    }

    // 3. Third-party bot sends matching `wake` alert card -> runs isolated signal session silently
    //    (0 group replies), delivers report card to Owner DM, then Owner quote-replies and continues
    //    the session/worktree interactively!
    let wake_ack = feishu
        .push_event(
            "m_sig_wake_1",
            raw_sender_group_event(
                "ev_sig_wake_1",
                "om_sig_wake_1",
                "oc_watch_prod",
                json!({ "sender_type": "app", "app_id": "cli_ci_bot" }),
                "interactive",
                json!({
                    "schema": "2.0",
                    "header": { "title": { "tag": "plain_text", "content": "CI Pipeline Failure" } },
                    "body": {
                        "elements": [
                            { "tag": "markdown", "content": "BUILD_FAIL in crate `pi-core`" }
                        ]
                    }
                }),
                None,
            ),
        )
        .await;
    assert_eq!(wake_ack.response_code, 200);
    assert!(wake_ack.elapsed < Duration::from_secs(3));

    feishu
        .wait_for_rest(Duration::from_secs(10), |st| {
            st.has_delivered_text("Wake triage complete: wrote src/fix.txt in isolated worktree.")
        })
        .await;
    wait_until_inbox_idle(&ipc, 2, Duration::from_secs(5)).await;
    assert_eq!(openai.request_count(), 3);

    let wake_card_msg_id = {
        let sent = feishu.state.im_sent_messages.lock().unwrap();
        assert!(
            sent.iter()
                .all(|m| m.receive_id.as_deref() != Some("oc_watch_prod")
                    && m.reply_to.as_deref() != Some("om_sig_wake_1")),
            "silent ownerDm wake must emit 0 group replies: {sent:?}"
        );
        sent.iter()
            .rfind(|m| {
                m.receive_id.as_deref() == Some("oc_owner_dm")
                    && m.content
                        .contains("Wake triage complete: wrote src/fix.txt in isolated worktree.")
            })
            .expect("wake report card delivered to Owner DM")
            .message_id
            .clone()
    };

    // Owner quote-replies the report card in DM (`root_id = wake_card_msg_id`).
    let dm_quote_ack = feishu
        .push_event(
            "m_sig_dm_quote",
            p2p_text_event(
                "ev_sig_dm_quote",
                "om_sig_dm_quote",
                "oc_owner_dm",
                "ou_owner_sig",
                "Please inspect src/fix.txt and write src/dm_followup.txt",
                Some(&wake_card_msg_id),
            ),
        )
        .await;
    assert_eq!(dm_quote_ack.response_code, 200);
    assert!(dm_quote_ack.elapsed < Duration::from_secs(3));

    feishu
        .wait_for_rest(Duration::from_secs(10), |st| {
            st.has_thread_reply_with_text(
                &wake_card_msg_id,
                "Confirmed fix in worktree and added src/dm_followup.txt.",
            )
        })
        .await;
    wait_until_inbox_idle(&ipc, 3, Duration::from_secs(5)).await;
    assert_eq!(openai.request_count(), 5);

    let reqs = openai.captured_requests();
    assert!(
        reqs[4].to_string().contains("patch from signal wake"),
        "transferred interactive DM turn must read the signal wake worktree file: {}",
        reqs[4]
    );
    assert!(!repo_dir.join("src/fix.txt").exists());
    assert!(!repo_dir.join("src/dm_followup.txt").exists());

    let sessions = ipc.list_sessions().await.unwrap();
    assert_eq!(sessions.len(), 1);
    let wt_path = sessions[0]
        .worktree_path
        .as_ref()
        .expect("transferred session keeps managed worktree");
    assert_eq!(
        fs::read_to_string(wt_path.join("src/fix.txt")).unwrap(),
        "patch from signal wake\n"
    );
    assert_eq!(
        fs::read_to_string(wt_path.join("src/dm_followup.txt")).unwrap(),
        "confirmed by owner\n"
    );

    engine.stop_and_join().await.expect("clean daemon stop");
}

#[tokio::test]
async fn feishu_watch_group_mention_resolves_sender_name_and_standalone_group_context_e2e() {
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let repo_dir = root.join("repo-a");
    fs::create_dir_all(&agent_dir).unwrap();
    init_git_repo(&repo_dir);

    let bin_dir = root.join("bin");
    fs::create_dir_all(&bin_dir).unwrap();
    let mock_agenda = bin_dir.join("mock-agenda");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::write(&mock_agenda, "#!/bin/sh\nprintf 'MEETING_10AM_SYNC\\n'\n").unwrap();
        fs::set_permissions(&mock_agenda, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let mock_agenda_str = mock_agenda.to_string_lossy().to_string();

    let signals_json = json!({
        "schema": 1,
        "rules": [{
            "id": "mention-assist-e2e",
            "enabled": true,
            "source": {
                "channel": "feishu",
                "conversationId": "oc_team_e2e",
                "label": "Team Chat"
            },
            "match": {
                "senderKind": "humanOnly",
                "keywordsAny": ["@Owner"]
            },
            "coalesce": { "windowSeconds": 1 },
            "dispatch": "wake",
            "ceiling": {
                "permissionMode": "plan",
                "workspaceAccess": "readOnly",
                "workspace": "checkout",
                "allowReadOnly": [format!("Bash({mock_agenda_str} *)")],
                "replyPolicy": "alwaysReport",
                "outputTarget": "ownerDm"
            }
        }]
    });
    write_private_signals_file(&agent_dir.join("signals.json"), &signals_json.to_string());

    let openai = MockOpenAiServer::start(vec![
        ScriptedTurn::ToolCalls(vec![
            ("tc-ctx", "channel_thread_context", json!({ "limit": 5 })),
            (
                "tc-agenda",
                "bash",
                json!({ "command": format!("{mock_agenda_str} --tomorrow") }),
            ),
        ]),
        ScriptedTurn::Reply("Draft reply ready for Alice based on group context and 10am sync."),
    ])
    .await;
    write_daemon_fixture_files(&agent_dir, &openai.base_url, &repo_dir);

    let feishu = MockFeishuServer::start("cli_feishu_ctx_e2e", "sec_feishu_ctx_e2e").await;
    feishu.state.chat_members.lock().unwrap().insert(
        "oc_team_e2e".to_owned(),
        vec![
            ("ou_alice".to_owned(), "爱丽丝".to_owned()),
            ("ou_bob".to_owned(), "鲍勃".to_owned()),
        ],
    );
    *feishu.state.im_history_items.lock().unwrap() = vec![
        json!({
            "message_id": "om_mention_top",
            "msg_type": "text",
            "create_time": "1730000003000",
            "deleted": false,
            "sender": { "id": "ou_alice", "id_type": "open_id", "sender_type": "user" },
            "body": { "content": "{\"text\":\"@Owner tomorrow meetings?\"}" }
        }),
        json!({
            "message_id": "om_prev_2",
            "msg_type": "text",
            "create_time": "1730000002000",
            "deleted": false,
            "sender": { "id": "ou_bob", "id_type": "open_id", "sender_type": "user" },
            "body": { "content": "{\"text\":\"Let us check Q4 launch sync\"}" }
        }),
        json!({
            "message_id": "om_prev_1",
            "msg_type": "text",
            "create_time": "1730000001000",
            "deleted": false,
            "sender": { "id": "ou_alice", "id_type": "open_id", "sender_type": "user" },
            "body": { "content": "{\"text\":\"We need tomorrow schedule\"}" }
        }),
    ];

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let inbox = DurableInbox::new(store.clone(), pairing.clone());
    let outbox = DurableOutbox::new(store.clone(), pairing.clone());
    pairing
        .bind_owner(
            FEISHU_CHANNEL_ID,
            "ou_owner_e2e",
            &pi_channel_sdk::ThreadKey::new(FEISHU_CHANNEL_ID, "oc_owner_dm"),
            true,
            1_000,
        )
        .unwrap();

    let sig_cfg = load_signals_config(&agent_dir).unwrap().unwrap();
    let watch_groups = sig_cfg.watch_conversations_for_channel(FEISHU_CHANNEL_ID);
    let signal_router = Arc::new(
        SignalRouter::new(sig_cfg, inbox.clone(), outbox.clone())
            .with_coalesce_window_override_ms(80),
    );
    let mut feishu_opts = build_feishu_options(&feishu, &agent_dir, FeishuCardMode::Patch, 0);
    feishu_opts.watch_groups = watch_groups;

    let prepare_ctx = PrepareContext::default();
    let feishu_plugin = FeishuChannelPlugin::prepare(&prepare_ctx, feishu_opts)
        .unwrap()
        .unwrap();
    let channel_driver = Arc::new(
        ChannelPluginDriver::prepare(
            &prepare_ctx,
            vec![ChannelPluginFactory::pinned(Arc::new(feishu_plugin))],
        )
        .unwrap(),
    );
    let runner =
        DaemonSessionRunner::new(build_coding_config(&repo_dir, &agent_dir), store.clone())
            .unwrap()
            .with_channel_driver(Arc::clone(&channel_driver))
            .with_signal_router(Arc::clone(&signal_router));
    let host: Arc<dyn DaemonSessionHost> = Arc::new(runner);

    let engine = DaemonRuntime::bind_with_dir(
        daemon_dir,
        store,
        channel_driver,
        host,
        None,
        DaemonRuntimeConfig {
            progress_throttle_interval: Duration::from_millis(25),
            idle_check_interval: Duration::from_millis(30),
            prepare_context: prepare_ctx,
            signal_router: Some(Arc::clone(&signal_router)),
            ..DaemonRuntimeConfig::default()
        },
    )
    .unwrap()
    .spawn();
    let ipc = DaemonIpcClient::for_agent_dir(&agent_dir);

    feishu
        .wait_for_ws_connections(1, Duration::from_secs(5))
        .await;

    let ack = feishu
        .push_event(
            "m_mention_top",
            group_text_event(
                "ev_mention_top",
                "om_mention_top",
                "oc_team_e2e",
                "ou_alice",
                "@Owner tomorrow meetings?",
                Vec::new(),
                None,
            ),
        )
        .await;
    assert_eq!(ack.response_code, 200);
    assert!(ack.elapsed < Duration::from_secs(3));

    feishu
        .wait_for_rest(Duration::from_secs(10), |st| {
            st.has_delivered_text("Draft reply ready for Alice")
        })
        .await;
    wait_until_inbox_idle(&ipc, 1, Duration::from_secs(5)).await;

    let reqs = openai.captured_requests();
    assert_eq!(reqs.len(), 2);
    assert!(
        reqs[0].to_string().contains("爱丽丝 (ou_alice)"),
        "first turn prompt must include resolved sender display name: {}",
        reqs[0]
    );
    let second_str = reqs[1].to_string();
    assert!(
        second_str.contains("Let us check Q4 launch sync")
            && second_str.contains("We need tomorrow schedule")
            && second_str.contains("鲍勃"),
        "standalone top-level channel_thread_context must include preceding group history with display names: {second_str}"
    );
    assert!(
        second_str.contains("MEETING_10AM_SYNC"),
        "blessed allowReadOnly bash CLI must execute in plan mode: {second_str}"
    );
    assert_eq!(
        feishu.state.chat_member_queries.load(Ordering::SeqCst),
        1,
        "shared ChatMemberNameCache should only fetch /members once across inbound and thread_context"
    );

    engine.stop_and_join().await.expect("clean daemon stop");
}

#[tokio::test]
async fn feishu_watch_group_guest_mention_replies_in_group_and_escalates_privately_to_owner_dm_e2e()
{
    let temp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(temp.path()).unwrap();
    let agent_dir = root.join("agent");
    let repo_dir = root.join("repo-a");
    fs::create_dir_all(&agent_dir).unwrap();
    init_git_repo(&repo_dir);

    let signals_json = json!({
        "schema": 1,
        "rules": [
            {
                "id": "team-owner-triage",
                "enabled": true,
                "source": {
                    "channel": "feishu",
                    "conversationId": "oc_team_chat_e2e",
                    "label": "研发讨论群"
                },
                "match": {
                    "senderKind": "humanOnly",
                    "keywordsAny": ["__owner_only_kw__"]
                },
                "coalesce": { "windowSeconds": 0 },
                "dispatch": "wake",
                "ceiling": {
                    "permissionMode": "plan",
                    "workspaceAccess": "none",
                    "replyPolicy": "alwaysReport",
                    "outputTarget": "ownerDm"
                }
            },
            {
                "id": "team-guest-chat",
                "enabled": true,
                "source": {
                    "channel": "feishu",
                    "conversationId": "oc_team_chat_e2e",
                    "label": "研发讨论群"
                },
                "match": {
                    "senderKind": "humanOnly",
                    "guestMentionBot": true
                },
                "coalesce": { "windowSeconds": 0 },
                "dispatch": "wake",
                "ceiling": {
                    "isolation": "guest",
                    "permissionMode": "plan",
                    "workspaceAccess": "none",
                    "replyPolicy": "alwaysReport",
                    "outputTarget": "sourceThread",
                    "escalateToRule": "team-owner-triage"
                }
            }
        ]
    });
    write_private_signals_file(&agent_dir.join("signals.json"), &signals_json.to_string());

    let openai = MockOpenAiServer::start(vec![
        // 1. Colleague @Bot in group -> Guest calls escalate_to_owner
        ScriptedTurn::ToolCalls(vec![(
            "tc-guest-esc",
            "escalate_to_owner",
            json!({
                "summary": "韩梅梅想约明天下午讨论方案",
                "reason": "需要主人确认时间"
            }),
        )]),
        // 2. Guest replies publicly in group thread
        ScriptedTurn::Reply("收到啦韩梅梅，我帮你私下转告主人！"),
        // 3. Escalated Owner DM triage runs privately
        ScriptedTurn::Reply("私聊分诊：韩梅梅在研发讨论群想约明天下午讨论方案。"),
        // 4. Owner @Bot in the SAME group -> enters full interactive Owner session
        ScriptedTurn::Reply("Owner interactive group reply confirmed."),
    ])
    .await;
    write_daemon_fixture_files(&agent_dir, &openai.base_url, &repo_dir);

    let feishu = MockFeishuServer::start("cli_feishu_guest_e2e", "sec_feishu_guest_e2e").await;
    feishu.state.chat_members.lock().unwrap().insert(
        "oc_team_chat_e2e".to_owned(),
        vec![
            ("ou_colleague_guest".to_owned(), "韩梅梅".to_owned()),
            ("ou_owner_e2e".to_owned(), "Alex".to_owned()),
        ],
    );

    let daemon_dir = PrivateDaemonDir::open(&agent_dir).unwrap();
    let store = DaemonStore::open(&daemon_dir).unwrap();
    let pairing = PairingService::new(store.clone());
    let inbox = DurableInbox::new(store.clone(), pairing.clone());
    let outbox = DurableOutbox::new(store.clone(), pairing.clone());
    pairing
        .bind_owner(
            FEISHU_CHANNEL_ID,
            "ou_owner_e2e",
            &pi_channel_sdk::ThreadKey::new(FEISHU_CHANNEL_ID, "oc_owner_dm"),
            true,
            1_000,
        )
        .unwrap();

    let sig_cfg = load_signals_config(&agent_dir).unwrap().unwrap();
    let watch_groups = sig_cfg.watch_conversations_for_channel(FEISHU_CHANNEL_ID);
    let signal_router = Arc::new(
        SignalRouter::new(sig_cfg, inbox.clone(), outbox.clone())
            .with_coalesce_window_override_ms(20),
    );
    let mut feishu_opts = build_feishu_options(&feishu, &agent_dir, FeishuCardMode::Patch, 0);
    feishu_opts.watch_groups = watch_groups;

    let prepare_ctx = PrepareContext::default();
    let feishu_plugin = FeishuChannelPlugin::prepare(&prepare_ctx, feishu_opts)
        .unwrap()
        .unwrap();
    let channel_driver = Arc::new(
        ChannelPluginDriver::prepare(
            &prepare_ctx,
            vec![ChannelPluginFactory::pinned(Arc::new(feishu_plugin))],
        )
        .unwrap(),
    );
    let runner =
        DaemonSessionRunner::new(build_coding_config(&repo_dir, &agent_dir), store.clone())
            .unwrap()
            .with_channel_driver(Arc::clone(&channel_driver))
            .with_signal_router(Arc::clone(&signal_router));
    let host: Arc<dyn DaemonSessionHost> = Arc::new(runner);

    let engine = DaemonRuntime::bind_with_dir(
        daemon_dir,
        store,
        channel_driver,
        host,
        None,
        DaemonRuntimeConfig {
            progress_throttle_interval: Duration::from_millis(25),
            idle_check_interval: Duration::from_millis(30),
            prepare_context: prepare_ctx,
            signal_router: Some(Arc::clone(&signal_router)),
            ..DaemonRuntimeConfig::default()
        },
    )
    .unwrap()
    .spawn();
    let ipc = DaemonIpcClient::for_agent_dir(&agent_dir);

    feishu
        .wait_for_ws_connections(1, Duration::from_secs(5))
        .await;

    let bot_mention = vec![json!({
        "key": "@_user_1",
        "id": { "open_id": feishu.state.bot_open_id },
        "name": "PiBot"
    })];

    // Step 1: Colleague @Bot in watch_group -> Guest replies in group + escalates privately to Owner DM!
    let ack_colleague = feishu
        .push_event(
            "m_guest_at_bot",
            group_text_event(
                "ev_guest_at_bot",
                "om_guest_at_bot",
                "oc_team_chat_e2e",
                "ou_colleague_guest",
                "@_user_1 帮我问下Alex明天下昼有空讨论方案吗？",
                bot_mention.clone(),
                None,
            ),
        )
        .await;
    assert_eq!(ack_colleague.response_code, 200);

    feishu
        .wait_for_rest(Duration::from_secs(10), |st| {
            st.has_thread_reply_with_text("om_guest_at_bot", "收到啦韩梅梅")
                && st.has_delivered_text("私聊分诊：韩梅梅在研发讨论群想约明天下午讨论方案。")
        })
        .await;
    wait_until_inbox_idle(&ipc, 2, Duration::from_secs(5)).await;

    {
        let sent = feishu.state.im_sent_messages.lock().unwrap();
        assert!(
            sent.iter()
                .any(|m| m.reply_to.as_deref() == Some("om_guest_at_bot")
                    && m.content.contains("收到啦韩梅梅")),
            "Guest reply must reply directly to colleague's message in group: {sent:?}"
        );
        assert!(
            sent.iter()
                .any(|m| m.receive_id.as_deref() == Some("oc_owner_dm")
                    && m.content.contains("私聊分诊：韩梅梅在研发讨论群")),
            "Escalated triage report must be delivered privately to Owner DM: {sent:?}"
        );
    }

    // Step 2: Owner @Bot in SAME group still enters full interactive Owner session!
    let ack_owner = feishu
        .push_event(
            "m_owner_at_bot",
            group_text_event(
                "ev_owner_at_bot",
                "om_owner_at_bot",
                "oc_team_chat_e2e",
                "ou_owner_e2e",
                "@_user_1 status check",
                bot_mention,
                None,
            ),
        )
        .await;
    assert_eq!(ack_owner.response_code, 200);
    feishu
        .wait_for_rest(Duration::from_secs(10), |st| {
            st.has_thread_reply_with_text(
                "om_owner_at_bot",
                "Owner interactive group reply confirmed.",
            )
        })
        .await;
    wait_until_inbox_idle(&ipc, 3, Duration::from_secs(5)).await;

    // Step 3: Non-owner P2P DM stays silently dropped (0 additional LLM calls).
    let reqs_before_stranger_p2p = openai.request_count();
    let ack_p2p = feishu
        .push_event(
            "m_stranger_p2p",
            p2p_text_event(
                "ev_stranger_p2p",
                "om_stranger_p2p",
                "oc_stranger_dm",
                "ou_colleague_guest",
                "hello from stranger p2p",
                None,
            ),
        )
        .await;
    assert_eq!(ack_p2p.response_code, 200);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        openai.request_count(),
        reqs_before_stranger_p2p,
        "Non-owner P2P DM must remain silently dropped even when Guest group rule exists"
    );

    // Verify Guest request carried resolved display name "韩梅梅" and Guest tools only.
    let captured = openai.captured_requests();
    assert!(
        captured[0].to_string().contains("韩梅梅"),
        "Guest prompt must contain resolved Feishu member display name: {}",
        captured[0]
    );
    let guest_tools: Vec<&str> = captured[0]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["function"]["name"].as_str())
        .collect();
    assert_eq!(guest_tools.len(), 2);
    assert!(guest_tools.contains(&"channel_thread_context"));
    assert!(guest_tools.contains(&"escalate_to_owner"));

    // Verify Owner's interactive request still has Owner tools (e.g. `read`).
    let owner_tools: Vec<&str> = captured[3]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["function"]["name"].as_str())
        .collect();
    assert!(
        owner_tools.contains(&"read") && owner_tools.contains(&"workspace_enter"),
        "Owner @Bot in Guest-enabled group must retain full interactive Owner tools: {owner_tools:?}"
    );

    engine.stop_and_join().await.expect("clean daemon stop");
}
