//! Multiplexed JSON-RPC 2.0 WebSocket session handler (`/v1/ws`) with one-time ticket auth,
//! per-method scope enforcement, `epoch + fromSeqExclusive` catch-up, bidirectional
//! `permission/request` & `ui/request` Server Requests with `$/cancelRequest`, and slow-consumer isolation.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Json;
use axum::extract::State;
use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use futures::{SinkExt, StreamExt};
use pi_channel_sdk::{ApprovalAction, ThreadKey};
use pi_daemon_store::{AuthenticatedRemoteDevice, DaemonError, OwnerPermissionMode, RemoteScope};
use pi_rpc::jsonrpc::{
    CONTROL_PLANE_PROTOCOL_VERSION, HandshakeTracker, IncomingJsonRpc, InitializeParams,
    InitializeResult, JsonRpcError, JsonRpcErrorCode, JsonRpcId, JsonRpcRequest, PeerInfo,
    RuntimeMode, encode_cancel_request_ndjson, encode_error_ndjson, encode_notification_ndjson,
    encode_success_ndjson, map_jsonrpc_to_rpc_command, parse_incoming_jsonrpc,
    parse_permission_response_value,
};
use pi_rpc::queue::BoundedCoalescingQueue;
use pi_rpc::schema::{RpcEventFrame, RpcPermissionDecision, RpcSessionDescriptor, RpcStreamEvent};
use pi_rpc::v1_compat::RpcProtocolMode;
use pi_workspace::CodingContextExt as _;
use serde_json::{Value, json};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, broadcast, watch};
use uuid::Uuid;

use crate::DaemonSessionHost;
use crate::interactive::{
    CreateInteractiveSessionRequest, InteractiveSessionEntry, SessionBroadcastHub, SessionHubEvent,
    SessionKind, SubscribePlan,
};
use crate::remote::RemoteGatewayState;
use crate::remote::protocol::ApiErrorBody;
use crate::remote::workspace_api::{
    self, canonicalize_allowed_roots, ensure_dir_within_allowed_roots, expand_command_blob_ids,
    folder_workspace_id, is_canonical_path_allowed, resolve_allowed_workspace_root,
    resolve_prospective_target_canonical, validate_workspace_preset_allowed,
};

const WS_AUTH_TIMEOUT: Duration = Duration::from_secs(5);
const WS_RPC_COMMAND_TIMEOUT: Duration = Duration::from_secs(600);
/// Maximum incoming WebSocket message / frame size on `/v1/ws` (4 MiB).
pub const MAX_WS_MESSAGE_BYTES: usize = 4 * 1024 * 1024;
/// Maximum concurrent unauthenticated `/v1/ws` connections awaiting first-frame `initialize`.
pub const MAX_PRE_AUTH_WS_CONNECTIONS: usize = 64;

type DeviceWsEntries = Vec<(Uuid, watch::Sender<bool>)>;

/// Tracks active WebSocket connections per `device_id` so device revocation cuts them immediately,
/// and bounds concurrent pre-authentication upgraded connections.
pub struct ActiveWsRegistry {
    connections: Mutex<HashMap<String, DeviceWsEntries>>,
    pre_auth_permits: Arc<Semaphore>,
}

impl Default for ActiveWsRegistry {
    fn default() -> Self {
        Self {
            connections: Mutex::new(HashMap::new()),
            pre_auth_permits: Arc::new(Semaphore::new(MAX_PRE_AUTH_WS_CONNECTIONS)),
        }
    }
}

impl ActiveWsRegistry {
    pub fn try_acquire_pre_auth(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.pre_auth_permits).try_acquire_owned().ok()
    }

    pub fn available_pre_auth_permits(&self) -> usize {
        self.pre_auth_permits.available_permits()
    }
    pub fn register(&self, device_id: &str) -> (ActiveWsGuard, watch::Receiver<bool>) {
        let conn_id = Uuid::now_v7();
        let (tx, rx) = watch::channel(false);
        self.connections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(device_id.to_owned())
            .or_default()
            .push((conn_id, tx));
        (
            ActiveWsGuard {
                device_id: device_id.to_owned(),
                conn_id,
            },
            rx,
        )
    }

    pub fn unregister(&self, guard: &ActiveWsGuard) {
        let mut map = self
            .connections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(list) = map.get_mut(&guard.device_id) {
            list.retain(|(id, _)| *id != guard.conn_id);
            if list.is_empty() {
                map.remove(&guard.device_id);
            }
        }
    }

    pub fn revoke_device(&self, device_id: &str) -> usize {
        let removed = self
            .connections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(device_id)
            .unwrap_or_default();
        let count = removed.len();
        for (_, tx) in removed {
            let _ = tx.send(true);
        }
        count
    }

    pub fn active_count(&self) -> usize {
        self.connections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .map(Vec::len)
            .sum()
    }

    pub fn shutdown_all(&self) {
        let all: Vec<(Uuid, watch::Sender<bool>)> = self
            .connections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .drain()
            .flat_map(|(_, v)| v)
            .collect();
        for (_, tx) in all {
            let _ = tx.send(true);
        }
    }
}

pub struct ActiveWsGuard {
    device_id: String,
    conn_id: Uuid,
}

fn uri_has_ticket_query(uri: &Uri) -> bool {
    uri.query().is_some_and(|query| {
        query
            .split('&')
            .any(|pair| pair.split('=').next() == Some("ticket"))
    })
}

pub(super) async fn ws_handler(
    ws: WebSocketUpgrade,
    uri: Uri,
    headers: HeaderMap,
    State(state): State<Arc<RemoteGatewayState>>,
) -> Response {
    if uri_has_ticket_query(&uri) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(ApiErrorBody::new(
                "query_ticket_rejected",
                "query-string `?ticket=` authentication is forbidden; pass `Sec-WebSocket-Protocol: pi-ticket.<ticket>` or `initialize.params.auth.ticket`",
            )),
        )
            .into_response();
    }

    let header_ticket = extract_subprotocol_ticket(&headers);
    let negotiated_subprotocol = header_ticket
        .as_ref()
        .map(|ticket| format!("pi-ticket.{ticket}"));

    let (pre_auth, pre_auth_permit) = if let Some(ticket) = header_ticket {
        let now_ms = pi_core::time::unix_timestamp_ms();
        let auth_service = state.auth.clone();
        let ticket_res =
            tokio::task::spawn_blocking(move || auth_service.consume_ws_ticket(&ticket, now_ms))
                .await;
        match ticket_res {
            Ok(Ok(Some(auth))) => (Some(auth), None),
            Ok(Ok(None)) => {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(ApiErrorBody::new(
                        "invalid_ticket",
                        "invalid, expired, or already-used WebSocket ticket",
                    )),
                )
                    .into_response();
            }
            Ok(Err(err)) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ApiErrorBody::new("auth_error", err.to_string())),
                )
                    .into_response();
            }
            Err(join_err) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ApiErrorBody::new(
                        "auth_error",
                        format!("ws ticket verification task failed: {join_err}"),
                    )),
                )
                    .into_response();
            }
        }
    } else {
        let Some(permit) = state.active_ws.try_acquire_pre_auth() else {
            return (
                StatusCode::TOO_MANY_REQUESTS,
                Json(ApiErrorBody::new(
                    "too_many_pre_auth_connections",
                    "too many unauthenticated WebSocket handshakes in progress",
                )),
            )
                .into_response();
        };
        (None, Some(permit))
    };

    let ws = ws
        .max_message_size(MAX_WS_MESSAGE_BYTES)
        .max_frame_size(MAX_WS_MESSAGE_BYTES);
    let ws = if let Some(proto) = negotiated_subprotocol {
        ws.protocols([proto])
    } else {
        ws
    };
    ws.on_upgrade(move |socket| handle_socket(socket, state, pre_auth, pre_auth_permit))
}

fn extract_subprotocol_ticket(headers: &HeaderMap) -> Option<String> {
    let raw = headers.get("sec-websocket-protocol")?.to_str().ok()?;
    for item in raw.split(',') {
        let trimmed = item.trim();
        if let Some(ticket) = trimmed.strip_prefix("pi-ticket.")
            && !ticket.is_empty()
        {
            return Some(ticket.to_owned());
        }
    }
    None
}

async fn run_blocking_ws<T, F>(label: &'static str, f: F) -> Result<T, JsonRpcError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, DaemonError> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|join_err| {
            JsonRpcError::new(
                JsonRpcErrorCode::InternalError,
                format!("{label} task failed: {join_err}"),
            )
        })?
        .map_err(daemon_err_to_jsonrpc)
}

fn daemon_err_to_jsonrpc(err: DaemonError) -> JsonRpcError {
    match err {
        DaemonError::PermissionDenied(msg) | DaemonError::InsecurePath(msg) => {
            JsonRpcError::new(JsonRpcErrorCode::PermissionDenied, msg)
        }
        DaemonError::InvalidInput(msg) => JsonRpcError::new(JsonRpcErrorCode::InvalidParams, msg),
        other => JsonRpcError::new(JsonRpcErrorCode::InternalError, other.to_string()),
    }
}

async fn send_ws_jsonrpc_bytes(
    ws_sink: &mut futures::stream::SplitSink<WebSocket, WsMessage>,
    bytes: &[u8],
) -> bool {
    let trimmed = bytes.strip_suffix(b"\n").unwrap_or(bytes);
    let Ok(text) = std::str::from_utf8(trimmed) else {
        return true;
    };
    ws_sink
        .send(WsMessage::Text(text.to_owned().into()))
        .await
        .is_ok()
}

async fn authenticate_via_initialize_frame(
    ws_stream: &mut futures::stream::SplitStream<WebSocket>,
    ws_sink: &mut futures::stream::SplitSink<WebSocket, WsMessage>,
    state: &Arc<RemoteGatewayState>,
    handshake: &HandshakeTracker,
) -> Option<AuthenticatedRemoteDevice> {
    let first = match tokio::time::timeout(WS_AUTH_TIMEOUT, ws_stream.next()).await {
        Ok(Some(Ok(WsMessage::Text(text)))) => text.to_string(),
        _ => {
            let err = JsonRpcError::new(
                JsonRpcErrorCode::NotInitialized,
                "timed out or closed before JSON-RPC `initialize` handshake",
            );
            if let Ok(bytes) = encode_error_ndjson(None, &err) {
                let _ = send_ws_jsonrpc_bytes(ws_sink, &bytes).await;
            }
            let _ = ws_sink.send(WsMessage::Close(None)).await;
            return None;
        }
    };

    match parse_incoming_jsonrpc(first.as_bytes()) {
        IncomingJsonRpc::Invalid { id, error } => {
            if let Ok(bytes) = encode_error_ndjson(id.as_ref(), &error) {
                let _ = send_ws_jsonrpc_bytes(ws_sink, &bytes).await;
            }
            let _ = ws_sink.send(WsMessage::Close(None)).await;
            None
        }
        IncomingJsonRpc::Request(req) if req.method == "initialize" => {
            let params: InitializeParams = match serde_json::from_value(req.params) {
                Ok(p) => p,
                Err(e) => {
                    let err = JsonRpcError::new(
                        JsonRpcErrorCode::InvalidParams,
                        format!("invalid `initialize` params: {e}"),
                    );
                    if let Ok(bytes) = encode_error_ndjson(Some(&req.id), &err) {
                        let _ = send_ws_jsonrpc_bytes(ws_sink, &bytes).await;
                    }
                    let _ = ws_sink.send(WsMessage::Close(None)).await;
                    return None;
                }
            };
            let ticket = params
                .auth
                .and_then(|a| a.ticket)
                .filter(|t| !t.trim().is_empty());
            let Some(ticket) = ticket else {
                let err = JsonRpcError::new(
                    JsonRpcErrorCode::PermissionDenied,
                    "missing one-time WebSocket ticket in `initialize.params.auth.ticket`",
                );
                if let Ok(bytes) = encode_error_ndjson(Some(&req.id), &err) {
                    let _ = send_ws_jsonrpc_bytes(ws_sink, &bytes).await;
                }
                let _ = ws_sink.send(WsMessage::Close(None)).await;
                return None;
            };
            let now_ms = pi_core::time::unix_timestamp_ms();
            let auth_service = state.auth.clone();
            let ticket_res = tokio::task::spawn_blocking(move || {
                auth_service.consume_ws_ticket(&ticket, now_ms)
            })
            .await;
            let auth = match ticket_res {
                Ok(Ok(Some(auth))) => auth,
                Ok(Ok(None)) => {
                    let err = JsonRpcError::new(
                        JsonRpcErrorCode::PermissionDenied,
                        "invalid, expired, or already-used WebSocket ticket",
                    );
                    if let Ok(bytes) = encode_error_ndjson(Some(&req.id), &err) {
                        let _ = send_ws_jsonrpc_bytes(ws_sink, &bytes).await;
                    }
                    let _ = ws_sink.send(WsMessage::Close(None)).await;
                    return None;
                }
                Ok(Err(e)) => {
                    let err = JsonRpcError::new(JsonRpcErrorCode::InternalError, e.to_string());
                    if let Ok(bytes) = encode_error_ndjson(Some(&req.id), &err) {
                        let _ = send_ws_jsonrpc_bytes(ws_sink, &bytes).await;
                    }
                    let _ = ws_sink.send(WsMessage::Close(None)).await;
                    return None;
                }
                Err(join_err) => {
                    let err = JsonRpcError::new(
                        JsonRpcErrorCode::InternalError,
                        format!("ws ticket verification task failed: {join_err}"),
                    );
                    if let Ok(bytes) = encode_error_ndjson(Some(&req.id), &err) {
                        let _ = send_ws_jsonrpc_bytes(ws_sink, &bytes).await;
                    }
                    let _ = ws_sink.send(WsMessage::Close(None)).await;
                    return None;
                }
            };

            let _ = handshake.complete_initialize();
            let init_val = build_gateway_initialize_result(state, &auth).await;
            if let Ok(bytes) = encode_success_ndjson(&req.id, &init_val)
                && !send_ws_jsonrpc_bytes(ws_sink, &bytes).await
            {
                return None;
            }
            Some(auth)
        }
        IncomingJsonRpc::Request(req) => {
            let err = JsonRpcError::new(
                JsonRpcErrorCode::NotInitialized,
                "initialize handshake with valid ticket must complete before calling methods",
            );
            if let Ok(bytes) = encode_error_ndjson(Some(&req.id), &err) {
                let _ = send_ws_jsonrpc_bytes(ws_sink, &bytes).await;
            }
            let _ = ws_sink.send(WsMessage::Close(None)).await;
            None
        }
        _ => {
            let err = JsonRpcError::new(
                JsonRpcErrorCode::NotInitialized,
                "first WebSocket frame must be JSON-RPC `initialize` request",
            );
            if let Ok(bytes) = encode_error_ndjson(None, &err) {
                let _ = send_ws_jsonrpc_bytes(ws_sink, &bytes).await;
            }
            let _ = ws_sink.send(WsMessage::Close(None)).await;
            None
        }
    }
}

async fn build_gateway_initialize_result(
    state: &RemoteGatewayState,
    auth: &AuthenticatedRemoteDevice,
) -> Value {
    let auth_service = state.auth.clone();
    let now_ms = pi_core::time::unix_timestamp_ms();
    let host_id = tokio::task::spawn_blocking(move || auth_service.ensure_host_id(now_ms))
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or_default();
    serde_json::to_value(InitializeResult {
        protocol_version: CONTROL_PLANE_PROTOCOL_VERSION,
        server_info: PeerInfo {
            name: "pi-remote-gateway".to_owned(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
        },
        runtime_mode: RuntimeMode::Gateway,
        default_session_id: None,
        capabilities: json!({
            "hostId": host_id,
            "deviceId": auth.device_id,
            "grantedScopes": auth.scopes,
            "multiplexedSessions": true,
            "bidirectionalRequests": true,
            "workspace": true,
        }),
    })
    .unwrap_or(Value::Null)
}

async fn handle_socket(
    socket: WebSocket,
    state: Arc<RemoteGatewayState>,
    pre_auth: Option<AuthenticatedRemoteDevice>,
    pre_auth_permit: Option<OwnedSemaphorePermit>,
) {
    let (mut ws_sink, mut ws_stream) = socket.split();
    let handshake = HandshakeTracker::new();

    let auth = match pre_auth {
        Some(auth) => {
            drop(pre_auth_permit);
            auth
        }
        None => {
            let auth_opt =
                authenticate_via_initialize_frame(&mut ws_stream, &mut ws_sink, &state, &handshake)
                    .await;
            drop(pre_auth_permit);
            let Some(auth) = auth_opt else {
                return;
            };
            auth
        }
    };

    let (guard, mut revoke_rx) = state.active_ws.register(&auth.device_id);
    let conn_actor = format!("ws:{}:{}", auth.device_id, guard.conn_id);
    let out_queue = BoundedCoalescingQueue::with_default_budget();

    let mut gateway_shutdown_rx = state.shutdown_rx.clone();
    let writer_queue = Arc::clone(&out_queue);
    let writer_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                res = revoke_rx.changed() => {
                    if *revoke_rx.borrow() {
                        if let Ok(bytes) = encode_notification_ndjson(
                            "session/closed",
                            &json!({
                                "reason": "auth_revoked",
                                "message": "device credentials revoked",
                            }),
                        ) {
                            let _ = send_ws_jsonrpc_bytes(&mut ws_sink, &bytes).await;
                        }
                        let _ = ws_sink.send(WsMessage::Close(None)).await;
                        writer_queue.close();
                        break;
                    }
                    if res.is_err() {
                        let _ = ws_sink.send(WsMessage::Close(None)).await;
                        writer_queue.close();
                        break;
                    }
                }
                res = gateway_shutdown_rx.changed() => {
                    if res.is_err() || *gateway_shutdown_rx.borrow() {
                        let _ = ws_sink.send(WsMessage::Close(None)).await;
                        writer_queue.close();
                        break;
                    }
                }
                maybe_items = writer_queue.recv_batch(64) => {
                    let Some(items) = maybe_items else {
                        let _ = ws_sink.send(WsMessage::Close(None)).await;
                        break;
                    };
                    let mut failed = false;
                    for item in items {
                        let Ok((bytes, _)) = item.into_wire_bytes_with_mode(RpcProtocolMode::JsonRpc) else {
                            continue;
                        };
                        if !send_ws_jsonrpc_bytes(&mut ws_sink, &bytes).await {
                            failed = true;
                            break;
                        }
                    }
                    if failed {
                        writer_queue.close();
                        break;
                    }
                }
            }
        }
    });

    let mut subscriptions: HashMap<String, tokio::task::JoinHandle<()>> = HashMap::new();
    let mut reader_shutdown_rx = state.shutdown_rx.clone();

    loop {
        let next_msg = tokio::select! {
            biased;
            res = reader_shutdown_rx.changed() => {
                if res.is_err() || *reader_shutdown_rx.borrow() {
                    break;
                }
                continue;
            }
            msg = ws_stream.next() => msg,
        };

        let Some(Ok(msg)) = next_msg else {
            break;
        };

        let raw_text = match msg {
            WsMessage::Text(text) => text.to_string(),
            WsMessage::Ping(_) | WsMessage::Pong(_) => continue,
            WsMessage::Close(_) => break,
            WsMessage::Binary(_) => {
                let err = JsonRpcError::new(
                    JsonRpcErrorCode::InvalidRequest,
                    "binary WebSocket frames are not supported on /v1/ws",
                );
                if let Ok(bytes) = encode_error_ndjson(None, &err)
                    && out_queue.enqueue_raw(bytes, None).await.is_err()
                {
                    break;
                }
                continue;
            }
        };

        match parse_incoming_jsonrpc(raw_text.as_bytes()) {
            IncomingJsonRpc::Invalid { id, error } => {
                if let Ok(bytes) = encode_error_ndjson(id.as_ref(), &error)
                    && out_queue.enqueue_raw(bytes, None).await.is_err()
                {
                    break;
                }
            }
            IncomingJsonRpc::UnmatchedErrorResponse(_) => {}
            IncomingJsonRpc::Notification(_) => {
                // `initialized`, `$/cancelRequest`, etc. require no reply.
            }
            IncomingJsonRpc::Response { id, result } => {
                if handshake.is_initialized() {
                    handle_ws_client_response(&state, &auth, &id, result, &conn_actor).await;
                }
            }
            IncomingJsonRpc::Request(req) => {
                if !handle_ws_jsonrpc_request(
                    &handshake,
                    &state,
                    &auth,
                    req,
                    &out_queue,
                    &mut subscriptions,
                    &conn_actor,
                )
                .await
                {
                    break;
                }
            }
        }
    }

    for (_, handle) in subscriptions {
        handle.abort();
    }
    out_queue.close();
    state.active_ws.unregister(&guard);
    let writer_abort = writer_task.abort_handle();
    if tokio::time::timeout(Duration::from_secs(2), writer_task)
        .await
        .is_err()
    {
        writer_abort.abort();
    }
}

async fn enqueue_jsonrpc_result(
    out_queue: &BoundedCoalescingQueue,
    id: &JsonRpcId,
    outcome: Result<Value, JsonRpcError>,
) -> bool {
    let bytes_res = match outcome {
        Ok(val) => encode_success_ndjson(id, &val),
        Err(err) => encode_error_ndjson(Some(id), &err),
    };
    match bytes_res {
        Ok(bytes) => out_queue.enqueue_raw(bytes, None).await.is_ok(),
        Err(_) => true,
    }
}

async fn handle_ws_client_response(
    state: &Arc<RemoteGatewayState>,
    auth: &AuthenticatedRemoteDevice,
    id: &JsonRpcId,
    result: Result<Value, JsonRpcError>,
    conn_actor: &str,
) {
    if !auth.has_scope(RemoteScope::ApprovalDecide) {
        return;
    }
    let id_key = id.as_key_str();
    let Some((entry, kind)) = state
        .interactive
        .find_session_with_pending_interaction(id_key.as_ref())
        .await
    else {
        // Late duplicate response after another device settled it, or unknown interaction: ignore.
        return;
    };

    if !state.allowed_roots.is_empty() {
        let canonical_allowed = canonicalize_allowed_roots(&state.allowed_roots);
        if state
            .interactive
            .validate_live_entry_allowed(&entry, &state.allowed_roots, &canonical_allowed)
            .is_err()
        {
            return;
        }
    }

    match kind {
        "permission_response" => {
            if let Ok(ref val) = result {
                let raw_decision = val.get("decision").and_then(Value::as_str);
                let has_rule_override = val.get("rule").is_some_and(|v| !v.is_null());
                if (matches!(raw_decision, Some("allow_always" | "allowAlways"))
                    || has_rule_override)
                    && !auth.has_scope(RemoteScope::PermissionMode)
                {
                    return;
                }
            }
            let decision = match result {
                Ok(ref val) => parse_permission_response_value(val).unwrap_or_else(|err| {
                    RpcPermissionDecision::Deny {
                        reason: Some(err.message),
                    }
                }),
                Err(err) => RpcPermissionDecision::Deny {
                    reason: Some(err.message),
                },
            };
            let payload = build_v1_permission_payload(id_key.as_ref(), decision);
            let _ = entry.send_rpc_raw(payload, conn_actor);
        }
        "extension_ui_response" => {
            let mut payload = match result {
                Ok(val) if val.is_object() => val,
                Ok(val) => json!({ "value": val }),
                Err(_) => json!({ "cancelled": true }),
            };
            if let Some(obj) = payload.as_object_mut() {
                obj.insert("type".to_owned(), json!("extension_ui_response"));
                obj.insert("id".to_owned(), json!(id_key.as_ref()));
            }
            let _ = entry.send_rpc_raw(payload, conn_actor);
        }
        _ => {}
    }
}

fn build_v1_permission_payload(id: &str, decision: RpcPermissionDecision) -> Value {
    let decision_json = match decision {
        RpcPermissionDecision::AllowOnce => json!({ "decision": "allow_once" }),
        RpcPermissionDecision::AllowSession => json!({ "decision": "allow_session" }),
        RpcPermissionDecision::AllowAlways { rule } => {
            json!({ "decision": "allow_always", "rule": rule })
        }
        RpcPermissionDecision::Deny { reason } => {
            json!({ "decision": "reject", "reason": reason })
        }
        RpcPermissionDecision::Dismiss { reason } => {
            json!({ "decision": "dismiss", "reason": reason })
        }
        RpcPermissionDecision::Revise { instruction } => {
            json!({ "decision": "revise", "instruction": instruction })
        }
    };
    let mut payload = json!({
        "type": "permission_response",
        "id": id,
    });
    if let (Some(dst), Some(src)) = (payload.as_object_mut(), decision_json.as_object()) {
        for (k, v) in src {
            dst.insert(k.clone(), v.clone());
        }
    }
    payload
}

async fn handle_ws_jsonrpc_request(
    handshake: &HandshakeTracker,
    state: &Arc<RemoteGatewayState>,
    auth: &AuthenticatedRemoteDevice,
    req: JsonRpcRequest,
    out_queue: &Arc<BoundedCoalescingQueue>,
    subscriptions: &mut HashMap<String, tokio::task::JoinHandle<()>>,
    conn_actor: &str,
) -> bool {
    let req_id = req.id.clone();

    if req.method == "initialize" {
        if handshake.is_initialized() {
            return enqueue_jsonrpc_result(
                out_queue,
                &req_id,
                Err(JsonRpcError::new(
                    JsonRpcErrorCode::InvalidRequest,
                    "connection is already initialized",
                )),
            )
            .await;
        }
        let outcome = match serde_json::from_value::<InitializeParams>(req.params) {
            Ok(_) => match handshake.complete_initialize() {
                Ok(()) => Ok(build_gateway_initialize_result(state, auth).await),
                Err(err) => Err(err),
            },
            Err(e) => Err(JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                format!("invalid `initialize` params: {e}"),
            )),
        };
        return enqueue_jsonrpc_result(out_queue, &req_id, outcome).await;
    }

    if let Err(err) = handshake.require_initialized() {
        return enqueue_jsonrpc_result(out_queue, &req_id, Err(err)).await;
    }

    match req.method.as_str() {
        "ping" => {
            let res = Ok(json!({
                "pong": true,
                "ts": req.params.get("ts").cloned().unwrap_or(Value::Null),
                "serverTs": pi_core::time::unix_timestamp_ms(),
            }));
            return enqueue_jsonrpc_result(out_queue, &req_id, res).await;
        }
        "session/list" => {
            let outcome = ws_list_sessions(state, auth).await;
            return enqueue_jsonrpc_result(out_queue, &req_id, outcome).await;
        }
        "session/create" => {
            let outcome = ws_create_session(state, auth, &req.params).await;
            return enqueue_jsonrpc_result(out_queue, &req_id, outcome).await;
        }
        "session/subscribe" => {
            return ws_subscribe_session(
                state,
                auth,
                &req_id,
                &req.params,
                out_queue,
                subscriptions,
                conn_actor,
            )
            .await;
        }
        "session/unsubscribe" => {
            if let Some(target_id) = req
                .params
                .get("sessionId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                && let Some(handle) = subscriptions.remove(target_id)
            {
                handle.abort();
            }
            return enqueue_jsonrpc_result(out_queue, &req_id, Ok(json!({}))).await;
        }
        "session/releaseLease" => {
            let outcome = ws_release_session_lease(state, auth, &req.params).await;
            return enqueue_jsonrpc_result(out_queue, &req_id, outcome).await;
        }
        "daemon/approve" | "daemon/reject" | "daemon/revise" => {
            let outcome =
                ws_handle_approval_method(state, auth, &req.method, &req.params, conn_actor).await;
            return enqueue_jsonrpc_result(out_queue, &req_id, outcome).await;
        }
        "session/getHistory"
        | "session/listSidecars"
        | "session/promoteSidecar"
        | "session/search" => {
            let scope = if req.method == "session/promoteSidecar" {
                RemoteScope::SessionWrite
            } else {
                RemoteScope::SessionRead
            };
            let outcome = if !auth.has_scope(scope) {
                Err(JsonRpcError::new(
                    JsonRpcErrorCode::PermissionDenied,
                    "missing required remote scope",
                ))
            } else {
                let dispatcher = pi_coding::mux::CodingMuxDispatcher::new(
                    Arc::clone(state.interactive.pool()),
                    pi_coding::mux::TransportTrust::RemoteConfined {
                        allowed_roots: state.allowed_roots.clone(),
                    },
                    RuntimeMode::Gateway,
                );
                let res = dispatcher
                    .dispatch_interactive_request(&req.method, &req.params)
                    .await
                    .unwrap_or_else(|| {
                        Err(JsonRpcError::new(
                            JsonRpcErrorCode::MethodNotFound,
                            format!("unknown method `{}`", req.method),
                        ))
                    });
                if res.is_ok() && req.method == "session/promoteSidecar" {
                    state
                        .interactive
                        .invalidate_discovered_projects_cache()
                        .await;
                }
                res
            };
            return enqueue_jsonrpc_result(out_queue, &req_id, outcome).await;
        }
        m if m.starts_with("workspace/") => {
            let outcome = ws_handle_workspace_method(state, auth, m, &req.params).await;
            return enqueue_jsonrpc_result(out_queue, &req_id, outcome).await;
        }
        _ => {}
    }

    // Standard `session/*`, `turn/*`, `model/*`, `tree/*`, `permission/*` commands.
    let mut params = req.params;
    if params
        .as_object()
        .is_some_and(|obj| obj.contains_key("blobIds"))
    {
        if !auth.has_scope(RemoteScope::SessionWrite) {
            return enqueue_jsonrpc_result(
                out_queue,
                &req_id,
                Err(JsonRpcError::new(
                    JsonRpcErrorCode::PermissionDenied,
                    "missing required scope `SessionWrite`",
                )),
            )
            .await;
        }
        let blobs_dir = state.blobs_dir.clone();
        params = match tokio::task::spawn_blocking(move || {
            expand_command_blob_ids(&blobs_dir, &mut params).map(|()| params)
        })
        .await
        {
            Ok(Ok(expanded)) => expanded,
            Ok(Err(err)) => {
                return enqueue_jsonrpc_result(out_queue, &req_id, Err(daemon_err_to_jsonrpc(err)))
                    .await;
            }
            Err(join_err) => {
                return enqueue_jsonrpc_result(
                    out_queue,
                    &req_id,
                    Err(JsonRpcError::new(
                        JsonRpcErrorCode::InternalError,
                        format!("blob expansion task failed: {join_err}"),
                    )),
                )
                .await;
            }
        };
    }

    let (target_opt, command) = match map_jsonrpc_to_rpc_command(&req.method, &params) {
        Ok(Some(pair)) => pair,
        Ok(None) => {
            return enqueue_jsonrpc_result(
                out_queue,
                &req_id,
                Err(JsonRpcError::new(
                    JsonRpcErrorCode::MethodNotFound,
                    format!("unknown method `{}`", req.method),
                )),
            )
            .await;
        }
        Err(err) => return enqueue_jsonrpc_result(out_queue, &req_id, Err(err)).await,
    };

    let Some(target_id) = target_opt
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
    else {
        return enqueue_jsonrpc_result(
            out_queue,
            &req_id,
            Err(JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                format!("method `{}` requires `sessionId`", req.method),
            )),
        )
        .await;
    };

    let mut cmd_json = match serde_json::to_value(&command) {
        Ok(v) => v,
        Err(e) => {
            return enqueue_jsonrpc_result(
                out_queue,
                &req_id,
                Err(JsonRpcError::new(
                    JsonRpcErrorCode::InternalError,
                    e.to_string(),
                )),
            )
            .await;
        }
    };

    for needed_scope in required_scopes_for_rpc_command(&cmd_json) {
        if !auth.has_scope(needed_scope) {
            return enqueue_jsonrpc_result(
                out_queue,
                &req_id,
                Err(JsonRpcError::new(
                    JsonRpcErrorCode::PermissionDenied,
                    format!("missing required scope `{needed_scope:?}`"),
                )),
            )
            .await;
        }
    }

    // Spawn execution onto Tokio so blocking commands (e.g. `turn/bash` awaiting a
    // `permission/request` Server Request) never stall incoming Responses on the same WebSocket.
    let state_clone = Arc::clone(state);
    let out_clone = Arc::clone(out_queue);
    tokio::spawn(async move {
        let outcome = async {
            let entry = state_clone
                .interactive
                .open_or_get_session_confined(&target_id, &state_clone.allowed_roots)
                .await
                .map_err(daemon_err_to_jsonrpc)?;
            let state_for_validate = Arc::clone(&state_clone);
            let entry_for_validate = Arc::clone(&entry);
            let cmd_json = run_blocking_ws("rpc command validation", move || {
                validate_remote_rpc_command(&state_for_validate, &entry_for_validate, &mut cmd_json)
                    .map(|()| cmd_json)
            })
            .await?;
            let resp = entry
                .send_rpc_command(cmd_json, WS_RPC_COMMAND_TIMEOUT)
                .await
                .map_err(|e| daemon_err_to_jsonrpc(crate::interactive::mux_err_to_daemon(e)))?;
            if resp.get("success").and_then(Value::as_bool) == Some(false) {
                let msg = resp
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("remote RPC command failed");
                return Err(JsonRpcError::new(JsonRpcErrorCode::InternalError, msg));
            }
            Ok(resp.get("data").cloned().unwrap_or_else(|| json!({})))
        }
        .await;
        let _ = enqueue_jsonrpc_result(&out_clone, &req_id, outcome).await;
    });

    true
}

async fn ws_list_sessions(
    state: &Arc<RemoteGatewayState>,
    auth: &AuthenticatedRemoteDevice,
) -> Result<Value, JsonRpcError> {
    if !auth.has_scope(RemoteScope::SessionRead) {
        return Err(JsonRpcError::new(
            JsonRpcErrorCode::PermissionDenied,
            "missing required scope `session:read`",
        ));
    }
    let now_ms = pi_core::time::unix_timestamp_ms();
    let mut unified = state
        .interactive
        .list_unified_sessions_confined(now_ms, &state.allowed_roots)
        .await
        .map_err(daemon_err_to_jsonrpc)?;
    if !state.allowed_roots.is_empty() {
        let mut allowed = Vec::with_capacity(unified.len());
        for item in unified {
            if state
                .interactive
                .ensure_session_allowed(&item.session_id, &state.allowed_roots, false)
                .await
                .is_ok()
            {
                allowed.push(item);
            }
        }
        unified = allowed;
    }
    let sessions: Vec<RpcSessionDescriptor> = unified
        .into_iter()
        .map(|item| RpcSessionDescriptor {
            session_id: Arc::from(item.session_id.as_str()),
            name: item.title.or(item.first_user_message),
            cwd: Some(item.cwd.to_string_lossy().into_owned()),
            workspace_preset: item.workspace_preset,
            is_idle: !item.is_running,
            updated_at_ms: item.updated_at_ms,
        })
        .collect();
    Ok(json!({ "sessions": sessions }))
}

fn reject_remote_local_only_params(params: &Value) -> Result<(), JsonRpcError> {
    let trust = pi_coding::mux::TransportTrust::RemoteConfined {
        allowed_roots: Vec::new(),
    };
    let has_mcp = params
        .get("ephemeralMcpServers")
        .is_some_and(|v| !v.is_null() && v.as_array().is_none_or(|a| !a.is_empty()));
    let has_ext = params
        .get("extensions")
        .is_some_and(|v| !v.is_null() && v.as_array().is_none_or(|a| !a.is_empty()));
    let has_prompt = params.get("systemPrompt").is_some_and(|v| !v.is_null());
    let has_trust = params.get("trustOverride").is_some_and(|v| !v.is_null());
    let has_wd_override = params
        .get("workingDirectoryOverride")
        .is_some_and(|v| !v.is_null());
    pi_coding::mux::enforce_local_only_parameters(
        &trust,
        has_mcp,
        has_ext,
        has_prompt,
        has_trust,
        has_wd_override,
    )
    .map_err(pi_coding::mux::mux_error_to_jsonrpc)
}

async fn ws_create_session(
    state: &Arc<RemoteGatewayState>,
    auth: &AuthenticatedRemoteDevice,
    params: &Value,
) -> Result<Value, JsonRpcError> {
    if !auth.has_scope(RemoteScope::SessionWrite) {
        return Err(JsonRpcError::new(
            JsonRpcErrorCode::PermissionDenied,
            "missing required scope `session:write`",
        ));
    }
    reject_remote_local_only_params(params)?;
    let permission_mode = match params.get("permissionMode") {
        None | Some(Value::Null) => None,
        Some(v) => {
            let raw = v.as_str().ok_or_else(|| {
                JsonRpcError::new(
                    JsonRpcErrorCode::InvalidParams,
                    "`permissionMode` must be a string",
                )
            })?;
            let parsed = raw
                .parse::<OwnerPermissionMode>()
                .map_err(|e| JsonRpcError::new(JsonRpcErrorCode::InvalidParams, e.to_string()))?;
            if parsed != OwnerPermissionMode::Default
                && !auth.has_scope(RemoteScope::PermissionMode)
            {
                return Err(JsonRpcError::new(
                    JsonRpcErrorCode::PermissionDenied,
                    "non-default permissionMode requires scope `permission:mode`",
                ));
            }
            Some(parsed)
        }
    };
    let cwd_path = params
        .get("cwd")
        .and_then(Value::as_str)
        .map(PathBuf::from)
        .unwrap_or_else(|| state.interactive.base_config().cwd.clone());
    let workspace_preset = params
        .get("workspacePreset")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let additional_directories: Vec<PathBuf> = params
        .get("additionalDirectories")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(PathBuf::from))
                .collect()
        })
        .unwrap_or_default();
    let session_kind: SessionKind = params
        .get("sessionKind")
        .cloned()
        .and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_default();
    let parent_session_id = params
        .get("parentSessionId")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let model = params
        .get("model")
        .and_then(Value::as_str)
        .map(str::to_owned);

    if !state.allowed_roots.is_empty() {
        let allowed_roots = state.allowed_roots.clone();
        let agent_dir = state.interactive.base_config().agent_dir.clone();
        let cwd_for_check = cwd_path.clone();
        let extras_for_check = additional_directories.clone();
        let preset_for_check = workspace_preset.clone();
        run_blocking_ws("session create confinement", move || {
            let canonical_allowed = canonicalize_allowed_roots(&allowed_roots);
            ensure_dir_within_allowed_roots(&cwd_for_check, &allowed_roots, &canonical_allowed)?;
            for extra in &extras_for_check {
                ensure_dir_within_allowed_roots(extra, &allowed_roots, &canonical_allowed)?;
            }
            if let Some(ref preset) = preset_for_check {
                validate_workspace_preset_allowed(
                    &agent_dir,
                    preset,
                    &allowed_roots,
                    &canonical_allowed,
                )?;
            }
            Ok(())
        })
        .await?;
    }

    let entry = state
        .interactive
        .create_session(CreateInteractiveSessionRequest {
            cwd: cwd_path,
            workspace_preset,
            additional_directories,
            permission_mode,
            model,
            session_kind,
            parent_session_id,
            ephemeral: false,
            extensions: Vec::new(),
        })
        .await
        .map_err(daemon_err_to_jsonrpc)?;

    Ok(json!({
        "sessionId": entry.session_id(),
        "epoch": entry.hub().epoch(),
        "seq": entry.hub().current_seq(),
    }))
}

async fn ws_subscribe_session(
    state: &Arc<RemoteGatewayState>,
    auth: &AuthenticatedRemoteDevice,
    req_id: &JsonRpcId,
    params: &Value,
    out_queue: &Arc<BoundedCoalescingQueue>,
    subscriptions: &mut HashMap<String, tokio::task::JoinHandle<()>>,
    conn_actor: &str,
) -> bool {
    if !auth.has_scope(RemoteScope::SessionRead) {
        return enqueue_jsonrpc_result(
            out_queue,
            req_id,
            Err(JsonRpcError::new(
                JsonRpcErrorCode::PermissionDenied,
                "missing required scope `session:read`",
            )),
        )
        .await;
    }
    let Some(target_id) = params
        .get("sessionId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return enqueue_jsonrpc_result(
            out_queue,
            req_id,
            Err(JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                "`session/subscribe` requires `sessionId`",
            )),
        )
        .await;
    };

    if let Err(err) = state
        .interactive
        .ensure_session_allowed(target_id, &state.allowed_roots, false)
        .await
    {
        return enqueue_jsonrpc_result(out_queue, req_id, Err(daemon_err_to_jsonrpc(err))).await;
    }

    if let Err(err) = reject_remote_local_only_params(params) {
        return enqueue_jsonrpc_result(out_queue, req_id, Err(err)).await;
    }
    let explicit_epoch = params.get("epoch").and_then(Value::as_u64);
    let from_seq = params
        .get("fromSeqExclusive")
        .or_else(|| params.get("fromSeq"))
        .and_then(Value::as_u64);
    let now_ms = pi_core::time::unix_timestamp_ms();

    // 1. Background Always-On daemon session path.
    if state
        .interactive
        .get_live_session(target_id)
        .await
        .is_none()
        && let Some(runner) = state.interactive.daemon_runner()
        && runner
            .list_sessions(now_ms)
            .await
            .ok()
            .is_some_and(|list| list.iter().any(|s| s.session_id == target_id))
    {
        let hub = state
            .interactive
            .background_hub_for_session(target_id)
            .await;
        let cursor_epoch = explicit_epoch.or_else(|| from_seq.map(|_| hub.epoch()));
        let plan = hub.subscribe_with_cursor(cursor_epoch, from_seq);
        let mut snapshot = match runner.session_snapshot_v2(target_id, now_ms).await {
            Ok(s) => s,
            Err(err) => {
                return enqueue_jsonrpc_result(out_queue, req_id, Err(daemon_err_to_jsonrpc(err)))
                    .await;
            }
        };
        let (is_replay, epoch, seq, replay_events, mut rx) = match plan {
            SubscribePlan::Replay {
                epoch,
                events,
                current_seq,
                rx,
            } => (true, epoch, current_seq, events, rx),
            SubscribePlan::NeedSnapshot {
                epoch,
                current_seq,
                rx,
            } => (
                false,
                epoch,
                hub.current_seq().max(current_seq),
                Vec::new(),
                rx,
            ),
        };
        snapshot.epoch = epoch;
        snapshot.seq = seq;
        let resolved_id = snapshot.session_id.clone();
        let snap_val = serde_json::to_value(&snapshot).unwrap_or(Value::Null);
        let result_val = if is_replay {
            json!({
                "mode": "replay",
                "sessionId": resolved_id,
                "epoch": epoch,
                "seq": seq,
                "currentSeq": seq,
                "replayedCount": replay_events.len(),
                "snapshot": snap_val,
            })
        } else {
            json!({
                "mode": "snapshot",
                "sessionId": resolved_id,
                "epoch": epoch,
                "seq": seq,
                "snapshot": snap_val,
            })
        };

        if let Some(prev) = subscriptions.remove(&resolved_id) {
            prev.abort();
        }
        // Enqueue the `session/subscribe` Response BEFORE spawning replay/live notifications!
        if !enqueue_jsonrpc_result(out_queue, req_id, Ok(result_val)).await {
            return false;
        }

        let sid_arc: Arc<str> = Arc::from(resolved_id.as_str());
        let out_clone = Arc::clone(out_queue);
        let runner_clone = Arc::clone(runner);
        let hub_clone = Arc::clone(&hub);
        let sub_id = resolved_id.clone();
        let handle = tokio::spawn(async move {
            for ev in replay_events {
                if let Some(frame) = SessionBroadcastHub::decode_v2_event_frame(
                    &sid_arc,
                    epoch,
                    ev.seq,
                    ev.raw.as_ref(),
                ) && out_clone.enqueue_event(frame).await.is_err()
                {
                    return;
                }
            }
            let mut last_sent_seq = seq;
            loop {
                match rx.recv().await {
                    Ok(SessionHubEvent::RpcEvent {
                        session_id: ev_sid,
                        epoch: ev_epoch,
                        seq: ev_seq,
                        payload,
                    }) => {
                        if ev_seq <= last_sent_seq {
                            continue;
                        }
                        last_sent_seq = ev_seq;
                        if let Some(frame) = SessionBroadcastHub::decode_v2_event_frame(
                            &ev_sid,
                            ev_epoch,
                            ev_seq,
                            payload.as_ref(),
                        ) && out_clone.enqueue_event(frame).await.is_err()
                        {
                            break;
                        }
                    }
                    Ok(SessionHubEvent::SessionClosed { reason, .. }) => {
                        if let Ok(bytes) = encode_notification_ndjson(
                            "session/closed",
                            &json!({
                                "sessionId": sid_arc.as_ref(),
                                "epoch": hub_clone.epoch(),
                                "seq": last_sent_seq,
                                "reason": reason,
                            }),
                        ) {
                            let _ = out_clone.enqueue_raw(bytes, None).await;
                        }
                        break;
                    }
                    Ok(SessionHubEvent::SessionParked { updated_at_ms, .. }) => {
                        if let Ok(bytes) = encode_notification_ndjson(
                            "session/parked",
                            &json!({
                                "sessionId": sid_arc.as_ref(),
                                "updatedAtMs": updated_at_ms,
                            }),
                        ) {
                            let _ = out_clone.enqueue_raw(bytes, None).await;
                        }
                        break;
                    }
                    Ok(SessionHubEvent::InteractionResolved { .. }) => {}
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        if let Ok(mut snap) = runner_clone
                            .session_snapshot_v2(&sub_id, pi_core::time::unix_timestamp_ms())
                            .await
                        {
                            let resync_seq = hub_clone.current_seq();
                            snap.epoch = hub_clone.epoch();
                            snap.seq = resync_seq;
                            last_sent_seq = resync_seq;
                            let frame = RpcEventFrame {
                                session_id: Arc::clone(&sid_arc),
                                epoch: hub_clone.epoch(),
                                seq: resync_seq,
                                event: RpcStreamEvent::SnapshotResync {
                                    snapshot: serde_json::to_value(snap).unwrap_or(Value::Null),
                                },
                            };
                            if out_clone.enqueue_event(frame).await.is_err() {
                                break;
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        });
        subscriptions.insert(resolved_id, handle);
        return true;
    }

    // 2. Interactive session path with linearizable `(epoch, fromSeqExclusive)` replay.
    let entry = match state
        .interactive
        .open_or_get_session_confined(target_id, &state.allowed_roots)
        .await
    {
        Ok(entry) => entry,
        Err(err) => {
            return enqueue_jsonrpc_result(out_queue, req_id, Err(daemon_err_to_jsonrpc(err)))
                .await;
        }
    };

    let resolved_id = entry.session_id().to_owned();
    let sid_arc: Arc<str> = Arc::from(resolved_id.as_str());
    let sub_guard = entry.acquire_subscriber_guard();
    let hub_epoch = entry.hub().epoch();
    let cursor_epoch = explicit_epoch.or_else(|| from_seq.map(|_| hub_epoch));
    let plan = entry.hub().subscribe_with_cursor(cursor_epoch, from_seq);

    let (is_replay, epoch, seq, snapshot_json, replay_events, mut rx) = match plan {
        SubscribePlan::Replay {
            epoch,
            events,
            current_seq,
            rx,
        } => {
            let snap = entry.session().snapshot();
            let pending = entry.ui_bridge().pending_requests_snapshot();
            let snapshot_json = json!({
                "sessionId": resolved_id,
                "sessionKind": entry.session_kind(),
                "parentSessionId": entry.parent_session_id(),
                "epoch": epoch,
                "seq": current_seq,
                "cwd": entry.cwd().to_string_lossy(),
                "workspacePreset": entry.workspace_preset(),
                "sessionJsonlPath": entry.jsonl_path().map(|p| p.to_string_lossy().into_owned()),
                "isRunning": !entry.is_idle(),
                "provider": snap.agent.provider_id,
                "model": snap.agent.model_id,
                "thinking": snap.agent.thinking_level.as_str(),
                "sessionName": snap.name,
                "messages": snap.agent.messages,
                "pendingApprovals": pending.permissions,
                "pendingPermissions": pending.permissions,
                "pendingExtensionUi": pending.extension_ui,
            });
            (true, epoch, current_seq, snapshot_json, events, rx)
        }
        SubscribePlan::NeedSnapshot { rx, .. } => {
            let (snap_epoch, snap_seq, interactive_snap) = match entry.snapshot().await {
                Ok(t) => t,
                Err(err) => {
                    return enqueue_jsonrpc_result(
                        out_queue,
                        req_id,
                        Err(daemon_err_to_jsonrpc(
                            crate::interactive::mux_err_to_daemon(err),
                        )),
                    )
                    .await;
                }
            };
            let state_obj = &interactive_snap.state;
            let snap = entry.session().snapshot();
            let snapshot_json = json!({
                "sessionId": resolved_id,
                "sessionKind": interactive_snap.session_kind,
                "parentSessionId": interactive_snap.parent_session_id,
                "epoch": snap_epoch,
                "seq": snap_seq,
                "cwd": interactive_snap.cwd.to_string_lossy(),
                "workspacePreset": interactive_snap.workspace_preset,
                "sessionJsonlPath": interactive_snap.jsonl_path.map(|p| p.to_string_lossy().into_owned()),
                "isRunning": !entry.is_idle(),
                "provider": state_obj.get("model").and_then(|m| m.get("provider")).and_then(Value::as_str).unwrap_or(snap.agent.provider_id.as_str()),
                "model": state_obj.get("model").and_then(|m| m.get("id")).and_then(Value::as_str).unwrap_or(snap.agent.model_id.as_str()),
                "thinking": state_obj.get("thinkingLevel").and_then(Value::as_str).unwrap_or(snap.agent.thinking_level.as_str()),
                "sessionName": state_obj.get("sessionName").and_then(Value::as_str).or(snap.name.as_deref()),
                "state": interactive_snap.state,
                "messages": interactive_snap.messages,
                "pendingApprovals": interactive_snap.pending_permissions,
                "pendingPermissions": interactive_snap.pending_permissions,
                "pendingExtensionUi": interactive_snap.pending_extension_ui,
            });
            (false, snap_epoch, snap_seq, snapshot_json, Vec::new(), rx)
        }
    };

    let result_val = if is_replay {
        json!({
            "mode": "replay",
            "sessionId": resolved_id,
            "epoch": epoch,
            "seq": seq,
            "currentSeq": seq,
            "replayedCount": replay_events.len(),
            "snapshot": snapshot_json,
        })
    } else {
        json!({
            "mode": "snapshot",
            "sessionId": resolved_id,
            "epoch": epoch,
            "seq": seq,
            "snapshot": snapshot_json,
        })
    };

    if let Some(prev) = subscriptions.remove(&resolved_id) {
        prev.abort();
    }
    if !enqueue_jsonrpc_result(out_queue, req_id, Ok(result_val)).await {
        return false;
    }

    let out_clone = Arc::clone(out_queue);
    let entry_clone = Arc::clone(&entry);
    let my_actor = conn_actor.to_owned();
    let handle = tokio::spawn(async move {
        let _guard = sub_guard;
        for ev in replay_events {
            if crate::runtime::ipc::server::enqueue_hub_raw_as_jsonrpc(
                &out_clone,
                &sid_arc,
                epoch,
                ev.seq,
                ev.raw.as_ref(),
            )
            .await
            .is_err()
            {
                return;
            }
        }
        let mut last_sent_seq = seq;
        loop {
            match rx.recv().await {
                Ok(SessionHubEvent::RpcEvent {
                    session_id: ev_sid,
                    epoch: ev_epoch,
                    seq: ev_seq,
                    payload,
                }) => {
                    if ev_seq <= last_sent_seq {
                        continue;
                    }
                    last_sent_seq = ev_seq;
                    if crate::runtime::ipc::server::enqueue_hub_raw_as_jsonrpc(
                        &out_clone,
                        &ev_sid,
                        ev_epoch,
                        ev_seq,
                        payload.as_ref(),
                    )
                    .await
                    .is_err()
                    {
                        break;
                    }
                }
                Ok(SessionHubEvent::InteractionResolved {
                    interaction_id,
                    resolved_by_device,
                    ..
                }) => {
                    if resolved_by_device != my_actor
                        && let Ok(bytes) = encode_cancel_request_ndjson(
                            &JsonRpcId::from(interaction_id.as_str()),
                            "resolved_elsewhere",
                            Some(&resolved_by_device),
                        )
                        && out_clone.enqueue_raw(bytes, None).await.is_err()
                    {
                        break;
                    }
                }
                Ok(SessionHubEvent::SessionClosed { reason, .. }) => {
                    if let Ok(bytes) = encode_notification_ndjson(
                        "session/closed",
                        &json!({
                            "sessionId": sid_arc.as_ref(),
                            "epoch": epoch,
                            "seq": last_sent_seq,
                            "reason": reason,
                        }),
                    ) {
                        let _ = out_clone.enqueue_raw(bytes, None).await;
                    }
                    break;
                }
                Ok(SessionHubEvent::SessionParked { updated_at_ms, .. }) => {
                    if let Ok(bytes) = encode_notification_ndjson(
                        "session/parked",
                        &json!({
                            "sessionId": sid_arc.as_ref(),
                            "updatedAtMs": updated_at_ms,
                        }),
                    ) {
                        let _ = out_clone.enqueue_raw(bytes, None).await;
                    }
                    break;
                }
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    if let Ok((resync_epoch, resync_seq, resync_snap)) =
                        entry_clone.snapshot().await
                    {
                        last_sent_seq = resync_seq;
                        let frame = RpcEventFrame {
                            session_id: Arc::clone(&sid_arc),
                            epoch: resync_epoch,
                            seq: resync_seq,
                            event: RpcStreamEvent::SnapshotResync {
                                snapshot: serde_json::to_value(resync_snap).unwrap_or(Value::Null),
                            },
                        };
                        if out_clone.enqueue_event(frame).await.is_err() {
                            break;
                        }
                    }
                }
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    });
    subscriptions.insert(resolved_id, handle);
    true
}

async fn ws_release_session_lease(
    state: &Arc<RemoteGatewayState>,
    auth: &AuthenticatedRemoteDevice,
    params: &Value,
) -> Result<Value, JsonRpcError> {
    if !auth.has_scope(RemoteScope::SessionWrite) {
        return Err(JsonRpcError::new(
            JsonRpcErrorCode::PermissionDenied,
            "missing required scope `session:write`",
        ));
    }
    reject_remote_local_only_params(params)?;
    let target_id = params
        .get("sessionId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                "`session/releaseLease` requires `sessionId`",
            )
        })?;
    state
        .interactive
        .ensure_session_allowed(target_id, &state.allowed_roots, false)
        .await
        .map_err(daemon_err_to_jsonrpc)?;
    if let Some(entry) = state.interactive.get_live_session(target_id).await {
        let session_id = entry.session_id().to_owned();
        let cwd = entry.cwd().to_string_lossy().into_owned();
        let storage_key = entry.jsonl_path().map(|p| p.to_string_lossy().into_owned());
        let _ = state.interactive.release_session(&session_id).await;
        return Ok(json!({
            "sessionId": session_id,
            "cwd": cwd,
            "worktreePath": Value::Null,
            "branch": Value::Null,
            "storageKey": storage_key,
        }));
    }
    if let Some(runner) = state.interactive.daemon_runner() {
        let release = DaemonSessionHost::release_session_lease(runner.as_ref(), target_id)
            .await
            .map_err(daemon_err_to_jsonrpc)?;
        return Ok(json!({
            "sessionId": release.session_id,
            "cwd": release.cwd.to_string_lossy(),
            "worktreePath": release.worktree_path.map(|p| p.to_string_lossy().into_owned()),
            "branch": release.branch,
            "storageKey": release.session_jsonl_path.to_string_lossy(),
        }));
    }
    Err(JsonRpcError::new(
        JsonRpcErrorCode::SessionNotFound,
        format!("session `{target_id}` not found"),
    ))
}

async fn ws_handle_approval_method(
    state: &Arc<RemoteGatewayState>,
    auth: &AuthenticatedRemoteDevice,
    method: &str,
    params: &Value,
    conn_actor: &str,
) -> Result<Value, JsonRpcError> {
    if !auth.has_scope(RemoteScope::ApprovalDecide) {
        return Err(JsonRpcError::new(
            JsonRpcErrorCode::PermissionDenied,
            "missing required scope `approval:decide`",
        ));
    }
    let approval_id = params
        .get("approvalId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                format!("`{method}` requires non-empty `approvalId`"),
            )
        })?;
    let rule = params
        .get("rule")
        .and_then(Value::as_str)
        .map(str::to_owned);
    if rule.is_some() && !auth.has_scope(RemoteScope::PermissionMode) {
        return Err(JsonRpcError::new(
            JsonRpcErrorCode::PermissionDenied,
            "missing required scope `permission:mode` for persistent permission rules",
        ));
    }

    if let Some((entry, "permission_response")) = state
        .interactive
        .find_session_with_pending_interaction(approval_id)
        .await
    {
        if !state.allowed_roots.is_empty() {
            let canonical_allowed = canonicalize_allowed_roots(&state.allowed_roots);
            state
                .interactive
                .validate_live_entry_allowed(&entry, &state.allowed_roots, &canonical_allowed)
                .map_err(daemon_err_to_jsonrpc)?;
        }
        let decision = match method {
            "daemon/approve" => {
                if rule.is_some() {
                    RpcPermissionDecision::AllowAlways { rule }
                } else if params
                    .get("sessionWide")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
                {
                    RpcPermissionDecision::AllowSession
                } else {
                    RpcPermissionDecision::AllowOnce
                }
            }
            "daemon/reject" => {
                let reason = params
                    .get("reason")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let wake = params.get("wake").and_then(Value::as_bool).unwrap_or(true);
                if wake {
                    RpcPermissionDecision::Deny { reason }
                } else {
                    RpcPermissionDecision::Dismiss { reason }
                }
            }
            "daemon/revise" => {
                let instruction = params
                    .get("instruction")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        JsonRpcError::new(
                            JsonRpcErrorCode::InvalidParams,
                            "`daemon/revise` requires `instruction`",
                        )
                    })?
                    .to_owned();
                RpcPermissionDecision::Revise { instruction }
            }
            _ => unreachable!(),
        };
        entry
            .send_rpc_raw(
                build_v1_permission_payload(approval_id, decision),
                conn_actor,
            )
            .map_err(|e| daemon_err_to_jsonrpc(crate::interactive::mux_err_to_daemon(e)))?;
        return Ok(json!({ "resolved": true, "approvalId": approval_id }));
    }

    let (action_str, note) = match method {
        "daemon/approve" => {
            if params
                .get("sessionWide")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                ("approve_session", None)
            } else {
                ("approve", None)
            }
        }
        "daemon/reject" => (
            "reject",
            params
                .get("reason")
                .and_then(Value::as_str)
                .map(str::to_owned),
        ),
        "daemon/revise" => {
            let instruction = params
                .get("instruction")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    JsonRpcError::new(
                        JsonRpcErrorCode::InvalidParams,
                        "`daemon/revise` requires `instruction`",
                    )
                })?
                .to_owned();
            ("revise", Some(instruction))
        }
        _ => unreachable!(),
    };
    let status =
        resolve_daemon_approval_action(state, approval_id, action_str, note, &auth.device_id)
            .await
            .map_err(daemon_err_to_jsonrpc)?;
    Ok(json!({
        "resolved": true,
        "approvalId": approval_id,
        "status": status,
    }))
}

async fn resolve_ws_workspace_target(
    state: &RemoteGatewayState,
    params: &Value,
) -> Result<(String, PathBuf), JsonRpcError> {
    if let Some(ws_id) = params
        .get("workspaceId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let root = resolve_allowed_workspace_root(&state.interactive, &state.allowed_roots, ws_id)
            .await
            .map_err(daemon_err_to_jsonrpc)?;
        return Ok((ws_id.to_owned(), root));
    }
    if let Some(raw_cwd) = params
        .get("cwd")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let raw_cwd_path = PathBuf::from(raw_cwd);
        let allowed_roots = state.allowed_roots.clone();
        let canonical = run_blocking_ws("workspace cwd check", move || {
            let canonical_allowed = canonicalize_allowed_roots(&allowed_roots);
            ensure_dir_within_allowed_roots(&raw_cwd_path, &allowed_roots, &canonical_allowed)
        })
        .await?;
        let ws_id = folder_workspace_id(&canonical);
        return Ok((ws_id, canonical));
    }
    Err(JsonRpcError::new(
        JsonRpcErrorCode::InvalidParams,
        "`workspace/*` requires `workspaceId` or `cwd`",
    ))
}

async fn ws_handle_workspace_method(
    state: &RemoteGatewayState,
    auth: &AuthenticatedRemoteDevice,
    method: &str,
    params: &Value,
) -> Result<Value, JsonRpcError> {
    let needed_scope = match method {
        "workspace/gitStatus"
        | "workspace/gitDiff"
        | "workspace/gitBranches"
        | "workspace/gitBranchChanges"
        | "workspace/gitWorktrees" => RemoteScope::GitRead,
        "workspace/gitHunk" | "workspace/gitCommit" => RemoteScope::GitWrite,
        "workspace/fileTree" | "workspace/fileContent" | "workspace/fileSearch" => {
            RemoteScope::FilesRead
        }
        _ => {
            return Err(JsonRpcError::new(
                JsonRpcErrorCode::MethodNotFound,
                format!("unknown workspace method `{method}`"),
            ));
        }
    };
    if !auth.has_scope(needed_scope) {
        return Err(JsonRpcError::new(
            JsonRpcErrorCode::PermissionDenied,
            format!("missing required scope `{needed_scope:?}`"),
        ));
    }

    let (ws_id, root) = resolve_ws_workspace_target(state, params).await?;
    let to_val = |res: serde_json::Result<Value>| {
        res.map_err(|e| JsonRpcError::new(JsonRpcErrorCode::InternalError, e.to_string()))
    };

    match method {
        "workspace/gitStatus" => {
            let out = workspace_api::git_status(&ws_id, &root)
                .await
                .map_err(daemon_err_to_jsonrpc)?;
            to_val(serde_json::to_value(out))
        }
        "workspace/gitBranches" => {
            let out = workspace_api::git_branches(&ws_id, &root)
                .await
                .map_err(daemon_err_to_jsonrpc)?;
            to_val(serde_json::to_value(out))
        }
        "workspace/gitBranchChanges" => {
            let base = params.get("base").and_then(Value::as_str);
            let out = workspace_api::git_branch_changes(&ws_id, &root, base)
                .await
                .map_err(daemon_err_to_jsonrpc)?;
            to_val(serde_json::to_value(out))
        }
        "workspace/gitDiff" => {
            let scope = params
                .get("scope")
                .and_then(Value::as_str)
                .unwrap_or("uncommitted");
            let file = params.get("file").and_then(Value::as_str);
            let base = params.get("base").and_then(Value::as_str);
            let max_bytes = params
                .get("maxBytes")
                .and_then(Value::as_u64)
                .map(|n| n as usize);
            let out = workspace_api::git_diff(&ws_id, &root, scope, file, base, max_bytes)
                .await
                .map_err(daemon_err_to_jsonrpc)?;
            to_val(serde_json::to_value(out))
        }
        "workspace/gitHunk" => {
            let action = params
                .get("action")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    JsonRpcError::new(JsonRpcErrorCode::InvalidParams, "missing `action`")
                })?;
            let patch = params.get("patch").and_then(Value::as_str).ok_or_else(|| {
                JsonRpcError::new(JsonRpcErrorCode::InvalidParams, "missing `patch`")
            })?;
            workspace_api::git_apply_hunk(&root, action, patch)
                .await
                .map_err(daemon_err_to_jsonrpc)?;
            Ok(json!({ "applied": true }))
        }
        "workspace/gitCommit" => {
            let message = params
                .get("message")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    JsonRpcError::new(JsonRpcErrorCode::InvalidParams, "missing `message`")
                })?;
            let stage_all = params
                .get("stageAll")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let out = workspace_api::git_commit(&root, message, stage_all)
                .await
                .map_err(daemon_err_to_jsonrpc)?;
            to_val(serde_json::to_value(out))
        }
        "workspace/gitWorktrees" => {
            let worktrees = workspace_api::git_worktrees(&root)
                .await
                .map_err(daemon_err_to_jsonrpc)?;
            Ok(json!({ "worktrees": worktrees }))
        }
        "workspace/fileTree" => {
            let rel = params
                .get("path")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let max_depth = params
                .get("maxDepth")
                .and_then(Value::as_u64)
                .map(|n| n as usize)
                .unwrap_or(4);
            let max_entries = params
                .get("maxEntries")
                .and_then(Value::as_u64)
                .map(|n| n as usize)
                .unwrap_or(500);
            let out = run_blocking_ws("workspace fileTree", move || {
                workspace_api::list_file_tree(&ws_id, &root, rel.as_deref(), max_depth, max_entries)
            })
            .await?;
            to_val(serde_json::to_value(out))
        }
        "workspace/fileContent" => {
            let rel = params.get("path").and_then(Value::as_str).ok_or_else(|| {
                JsonRpcError::new(JsonRpcErrorCode::InvalidParams, "missing `path`")
            })?;
            let start_line = params
                .get("startLine")
                .and_then(Value::as_u64)
                .map(|n| n as usize);
            let end_line = params
                .get("endLine")
                .and_then(Value::as_u64)
                .map(|n| n as usize);
            let max_bytes = params
                .get("maxBytes")
                .and_then(Value::as_u64)
                .map(|n| n as usize);
            let out = workspace_api::read_file_content(
                &ws_id, &root, rel, start_line, end_line, max_bytes,
            )
            .await
            .map_err(daemon_err_to_jsonrpc)?;
            to_val(serde_json::to_value(out))
        }
        "workspace/fileSearch" => {
            let q = params
                .get("query")
                .or_else(|| params.get("q"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let limit = params
                .get("limit")
                .and_then(Value::as_u64)
                .map(|n| n as usize)
                .unwrap_or(50);
            let q_for_search = q.clone();
            let matches = run_blocking_ws("workspace fileSearch", move || {
                workspace_api::search_files(&root, &q_for_search, limit)
            })
            .await?;
            Ok(json!({
                "workspaceId": ws_id,
                "query": q,
                "matches": matches,
            }))
        }
        _ => unreachable!(),
    }
}

pub(super) fn required_scopes_for_rpc_command(command: &Value) -> Vec<RemoteScope> {
    let primary = required_scope_for_rpc_command(command);
    let mut scopes = vec![primary];
    let cmd_type = command.get("type").and_then(Value::as_str).unwrap_or("");
    if cmd_type == "prompt"
        && command
            .get("permissionMode")
            .is_some_and(|val| !val.is_null())
        && !scopes.contains(&RemoteScope::PermissionMode)
    {
        scopes.push(RemoteScope::PermissionMode);
    }
    scopes
}

pub(super) fn required_scope_for_rpc_command(command: &Value) -> RemoteScope {
    let cmd_type = command.get("type").and_then(Value::as_str).unwrap_or("");
    match cmd_type {
        "get_state"
        | "get_messages"
        | "get_tree"
        | "get_entries"
        | "get_runs"
        | "get_commands"
        | "get_available_models"
        | "get_available_thinking_levels"
        | "get_fork_messages"
        | "get_last_assistant_text"
        | "get_session_stats"
        | "get_session_inspect"
        | "get_permission_mode"
        | "get_permission_rules" => RemoteScope::SessionRead,
        "set_permission_mode" | "add_permission_rule" | "remove_permission_rule" => {
            RemoteScope::PermissionMode
        }
        _ => RemoteScope::SessionWrite,
    }
}

fn ensure_entry_cwd_allowed(
    state: &RemoteGatewayState,
    cwd: &Path,
) -> Result<(), pi_daemon_store::DaemonError> {
    if state.allowed_roots.is_empty() {
        return Ok(());
    }
    let canonical_allowed = canonicalize_allowed_roots(&state.allowed_roots);
    let canonical_cwd = std::fs::canonicalize(cwd).map_err(|_| {
        pi_daemon_store::DaemonError::PermissionDenied(
            "session cwd is unavailable or outside allowed_roots".to_owned(),
        )
    })?;
    if !is_canonical_path_allowed(&canonical_cwd, &state.allowed_roots, &canonical_allowed) {
        return Err(pi_daemon_store::DaemonError::PermissionDenied(
            "session cwd is outside the host's configured allowed_roots".to_owned(),
        ));
    }
    Ok(())
}

pub(super) fn validate_remote_rpc_command(
    state: &RemoteGatewayState,
    entry: &InteractiveSessionEntry,
    command: &mut Value,
) -> Result<(), pi_daemon_store::DaemonError> {
    ensure_entry_cwd_allowed(state, entry.cwd())?;
    let active_cwd = entry
        .session()
        .catalog()
        .env()
        .require_cwd()
        .unwrap_or_else(|_| entry.cwd().to_path_buf());
    ensure_entry_cwd_allowed(state, &active_cwd)?;

    let cmd_type = command.get("type").and_then(Value::as_str).unwrap_or("");
    match cmd_type {
        "export_html" => {
            let active_header_id = entry.session().history().header().id.clone();
            let candidate = match command.get("outputPath") {
                None | Some(Value::Null) => {
                    active_cwd.join(format!("pi-rs-session-{active_header_id}.html"))
                }
                Some(Value::String(raw)) => {
                    let trimmed = raw.trim();
                    if trimmed.is_empty() {
                        return Err(pi_daemon_store::DaemonError::InvalidInput(
                            "export_html `outputPath` must not be empty".to_owned(),
                        ));
                    }
                    pi_plugin_session_transfer::export::resolve_user_path(&active_cwd, trimmed)
                }
                Some(_) => {
                    return Err(pi_daemon_store::DaemonError::InvalidInput(
                        "export_html `outputPath` must be a string or null".to_owned(),
                    ));
                }
            };
            let resolved_dest = resolve_prospective_target_canonical(&candidate)?;
            let resolved_parent = resolved_dest.parent().ok_or_else(|| {
                pi_daemon_store::DaemonError::InvalidInput(
                    "export_html `outputPath` has no parent directory".to_owned(),
                )
            })?;
            if !state.allowed_roots.is_empty() {
                let canonical_allowed = canonicalize_allowed_roots(&state.allowed_roots);
                if !is_canonical_path_allowed(
                    resolved_parent,
                    &state.allowed_roots,
                    &canonical_allowed,
                ) || !is_canonical_path_allowed(
                    &resolved_dest,
                    &state.allowed_roots,
                    &canonical_allowed,
                ) {
                    return Err(pi_daemon_store::DaemonError::PermissionDenied(
                        "export_html outputPath parent is outside allowed_roots".to_owned(),
                    ));
                }
            }
            let obj = command.as_object_mut().ok_or_else(|| {
                pi_daemon_store::DaemonError::InvalidInput(
                    "RPC command payload must be a JSON object".to_owned(),
                )
            })?;
            obj.insert(
                "outputPath".to_owned(),
                Value::String(resolved_dest.to_string_lossy().into_owned()),
            );
            Ok(())
        }
        "switch_session" => {
            let raw_path = command
                .get("sessionPath")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    pi_daemon_store::DaemonError::InvalidInput(
                        "switch_session requires a non-empty string `sessionPath`".to_owned(),
                    )
                })?;
            let sessions_dir = state.interactive.sessions_dir();
            let canonical_sessions_dir = std::fs::canonicalize(sessions_dir).map_err(|_| {
                pi_daemon_store::DaemonError::PermissionDenied(
                    "sessions_dir is unavailable".to_owned(),
                )
            })?;
            let candidate = if Path::new(raw_path).is_absolute() {
                PathBuf::from(raw_path)
            } else {
                canonical_sessions_dir.join(raw_path)
            };
            let canonical_target = std::fs::canonicalize(&candidate).map_err(|_| {
                pi_daemon_store::DaemonError::PermissionDenied(
                    "switch_session sessionPath must reference an existing session inside sessions_dir"
                        .to_owned(),
                )
            })?;
            if !canonical_target.starts_with(&canonical_sessions_dir) {
                return Err(pi_daemon_store::DaemonError::PermissionDenied(
                    "switch_session sessionPath escapes sessions_dir".to_owned(),
                ));
            }
            if !canonical_target.is_file()
                || canonical_target.extension().and_then(|e| e.to_str()) != Some("jsonl")
            {
                return Err(pi_daemon_store::DaemonError::PermissionDenied(
                    "switch_session sessionPath must be a .jsonl file inside sessions_dir"
                        .to_owned(),
                ));
            }
            if !state.allowed_roots.is_empty() {
                let meta = pi_session_store::jsonl_metadata(&canonical_target).map_err(|err| {
                    pi_daemon_store::DaemonError::InvalidInput(format!(
                        "invalid session file metadata: {err}"
                    ))
                })?;
                let canonical_allowed = canonicalize_allowed_roots(&state.allowed_roots);
                state.interactive.validate_jsonl_meta_allowed(
                    &meta,
                    &state.allowed_roots,
                    &canonical_allowed,
                )?;
            }
            if let Some(obj) = command.as_object_mut() {
                obj.insert(
                    "sessionPath".to_owned(),
                    Value::String(canonical_target.to_string_lossy().into_owned()),
                );
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

pub(super) async fn resolve_daemon_approval_action(
    state: &RemoteGatewayState,
    approval_id: &str,
    action: &str,
    note: Option<String>,
    device_id: &str,
) -> Result<String, pi_daemon_store::DaemonError> {
    let Some(runner) = state.interactive.daemon_runner() else {
        return Err(pi_daemon_store::DaemonError::InvalidInput(
            "background daemon approval service is not enabled".to_owned(),
        ));
    };
    let now_ms = pi_core::time::unix_timestamp_ms();
    if !state.allowed_roots.is_empty() {
        let approval = runner
            .approvals()
            .get_approval(approval_id)?
            .ok_or_else(|| {
                pi_daemon_store::DaemonError::InvalidInput(format!(
                    "unknown approval_id: {}",
                    approval_id.trim()
                ))
            })?;
        state
            .interactive
            .ensure_session_allowed(&approval.session_id, &state.allowed_roots, false)
            .await?;
    }
    let parsed_action = match action.trim().to_ascii_lowercase().as_str() {
        "approve" | "allow_once" => ApprovalAction::Approve,
        "approve_session" | "allow_session" => ApprovalAction::ApproveForSession,
        "reject" => ApprovalAction::Reject { reason: note },
        "revise" => ApprovalAction::Revise {
            instruction: note.unwrap_or_default(),
        },
        other => {
            return Err(pi_daemon_store::DaemonError::InvalidInput(format!(
                "unsupported approval action `{other}`"
            )));
        }
    };
    let actor = format!("remote:{device_id}");
    let (resolution, _wake_receipt) = runner.approvals().resolve_and_enqueue_ipc_wake(
        approval_id,
        parsed_action,
        &actor,
        |resolved| {
            runner
                .thread_for_session(&resolved.session_id)
                .or_else(|| resolved.thread.clone())
                .unwrap_or_else(|| {
                    ThreadKey::new("remote", format!("session:{}", resolved.session_id))
                })
        },
        now_ms,
    )?;
    if let Some(ref tx) = state.daemon_live_events_tx {
        let _ = tx.send(Arc::new(RpcEventFrame {
            session_id: Arc::from(resolution.approval.session_id.as_str()),
            epoch: 0,
            seq: 0,
            event: RpcStreamEvent::ApprovalResolved {
                approval: serde_json::to_value(&resolution.approval).unwrap_or(Value::Null),
            },
        }));
    }
    let status = json!(resolution.approval.status)
        .as_str()
        .unwrap_or("resolved")
        .to_owned();
    Ok(status)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn get_session_inspect_requires_session_read_scope() {
        assert_eq!(
            required_scope_for_rpc_command(&json!({"type": "get_session_inspect"})),
            RemoteScope::SessionRead
        );
    }

    #[tokio::test]
    async fn validate_remote_rpc_command_unconditionally_pins_export_html_output_path() {
        let sandbox = tempfile::tempdir().unwrap();
        let agent_dir = sandbox.path().join("agent");
        let safe_dir = sandbox.path().join("safe");
        std::fs::create_dir_all(&agent_dir).unwrap();
        std::fs::create_dir_all(&safe_dir).unwrap();

        let daemon_dir = pi_daemon_store::PrivateDaemonDir::open(&agent_dir).unwrap();
        let store = pi_daemon_store::DaemonStore::open(&daemon_dir).unwrap();
        let auth = pi_daemon_store::RemoteAuthService::new(store);
        let cfg = pi_coding::Config::new(safe_dir.clone(), agent_dir.clone());
        let interactive =
            Arc::new(crate::interactive::InteractiveSessionManager::new_standalone(cfg).unwrap());
        let entry = interactive
            .create_session(crate::interactive::CreateInteractiveSessionRequest {
                cwd: safe_dir.clone(),
                ..Default::default()
            })
            .await
            .unwrap();

        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let state = RemoteGatewayState {
            auth,
            interactive: Arc::clone(&interactive),
            active_ws: Arc::new(ActiveWsRegistry::default()),
            blobs_dir: agent_dir.join("blobs"),
            allowed_roots: vec![safe_dir.clone()],
            runtime_info: pi_daemon_store::RemoteGatewayRuntimeInfo {
                listen_addr: "127.0.0.1:0".parse().unwrap(),
                scheme: "http".to_owned(),
                cert_spki_fingerprint: None,
                routes: Vec::new(),
            },
            daemon_live_events_tx: None,
            pair_rate_limiter: Arc::default(),
            shutdown_rx,
        };

        let canonical_safe = std::fs::canonicalize(&safe_dir).unwrap();
        let expected = canonical_safe
            .join(format!(
                "pi-rs-session-{}.html",
                entry.session().history().header().id
            ))
            .to_string_lossy()
            .into_owned();

        let mut omitted = json!({ "type": "export_html" });
        validate_remote_rpc_command(&state, &entry, &mut omitted).unwrap();
        assert_eq!(omitted["outputPath"].as_str(), Some(expected.as_str()));

        let mut explicit_null = json!({ "type": "export_html", "outputPath": null });
        validate_remote_rpc_command(&state, &entry, &mut explicit_null).unwrap();
        assert_eq!(
            explicit_null["outputPath"].as_str(),
            Some(expected.as_str())
        );

        interactive.shutdown_all().await;
    }

    #[tokio::test]
    async fn resolve_daemon_approval_action_fails_closed_for_resolved_out_of_root_approval() {
        use pi_coding::SessionHeaderWorkspaceExt as _;

        let sandbox = tempfile::tempdir().unwrap();
        let agent_dir = sandbox.path().join("agent");
        let safe_dir = sandbox.path().join("safe");
        let secret_dir = sandbox.path().join("secret");
        for dir in [&agent_dir, &safe_dir, &secret_dir] {
            std::fs::create_dir_all(dir).unwrap();
        }
        let sessions_dir = agent_dir.join("sessions");
        std::fs::create_dir_all(&sessions_dir).unwrap();
        let secret_jsonl = sessions_dir.join("secret-bg.jsonl");
        let header = pi_session::SessionHeader::new("secret-bg-1")
            .with_cwd(&secret_dir)
            .unwrap();
        pi_session_store::create_jsonl_journal(&secret_jsonl, header, &[])
            .await
            .unwrap();

        let daemon_dir = pi_daemon_store::PrivateDaemonDir::open(&agent_dir).unwrap();
        let store = pi_daemon_store::DaemonStore::open(&daemon_dir).unwrap();
        let auth = pi_daemon_store::RemoteAuthService::new(store.clone());

        let cfg = pi_coding::Config::new(safe_dir.clone(), agent_dir.clone());
        let runner = Arc::new(crate::host::DaemonSessionRunner::new(cfg, store).unwrap());

        // Create a real pending approval on `secret-bg-1` (outside `allowed_roots`) through
        // `ApprovalGatePlugin`, then resolve it locally so `list_pending_approvals` omits it.
        let gate = pi_daemon_store::ApprovalGatePlugin::new(runner.approvals().clone())
            .with_session_id("secret-bg-1");
        let (driver, _) = pi_plugin::RegistriesBuilder::new()
            .register_plugins(vec![Arc::new(gate)])
            .unwrap();
        let (_abort, signal) = pi_core::AbortHandle::new();
        let raw_args: Arc<serde_json::value::RawValue> =
            serde_json::value::RawValue::from_string(r#"{"command":"rm -rf /tmp/x"}"#.into())
                .unwrap()
                .into();
        let assistant_msg = pi_core::AssistantMessage {
            duration_ms: None,
            ttft_ms: None,
            thinking_level: None,
            content: Vec::new(),
            api: "test".into(),
            provider: pi_core::ProviderId::new("test"),
            model: pi_core::ModelId::new("test"),
            provider_thinking_level: None,
            response_model: None,
            response_id: None,
            diagnostics: None,
            usage: pi_core::Usage::default(),
            stop_reason: pi_core::StopReason::ToolUse,
            error_message: None,
            deferred: None,
            raw_stop_reason: None,
            end_turn: None,
            timestamp_ms: 1,
        };
        let _ = driver
            .tool_call(
                &pi_core::RunId::new("run-secret"),
                &signal,
                pi_plugin::ToolCallEvent {
                    assistant_message: Arc::new(assistant_msg),
                    tool_call: pi_core::ToolCall::new("call-secret", "bash", Arc::clone(&raw_args)),
                    validated_args: raw_args,
                    context: Arc::new(pi_core::AgentContext {
                        system_prompt: String::new(),
                        messages: Vec::new(),
                        active_tools: vec!["bash".into()],
                    }),
                    parent_tool_call_id: None,
                },
            )
            .await;
        let now_ms = pi_core::time::unix_timestamp_ms();
        let pending = runner
            .approvals()
            .list_pending_approvals(Some("secret-bg-1"), now_ms + 1_000)
            .unwrap();
        assert_eq!(pending.len(), 1);
        let approval_id = pending[0].approval_id.clone();
        runner
            .approvals()
            .resolve_approval(&approval_id, ApprovalAction::Approve, "local-owner", now_ms)
            .unwrap();

        let interactive = Arc::new(
            crate::interactive::InteractiveSessionManager::from_daemon_runner(runner, None)
                .unwrap(),
        );
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let state = RemoteGatewayState {
            auth,
            interactive: Arc::clone(&interactive),
            active_ws: Arc::new(ActiveWsRegistry::default()),
            blobs_dir: agent_dir.join("blobs"),
            allowed_roots: vec![safe_dir],
            runtime_info: pi_daemon_store::RemoteGatewayRuntimeInfo {
                listen_addr: "127.0.0.1:0".parse().unwrap(),
                scheme: "http".to_owned(),
                cert_spki_fingerprint: None,
                routes: Vec::new(),
            },
            daemon_live_events_tx: None,
            pair_rate_limiter: Arc::default(),
            shutdown_rx,
        };

        let res =
            resolve_daemon_approval_action(&state, &approval_id, "approve", None, "approver-watch")
                .await;
        assert!(
            matches!(res, Err(pi_daemon_store::DaemonError::PermissionDenied(_))),
            "out-of-root approval must fail closed with PermissionDenied even when non-pending, got: {res:?}"
        );

        interactive.shutdown_all().await;
    }

    #[test]
    fn prompt_with_permission_mode_requires_permission_mode_scope() {
        let plain = required_scopes_for_rpc_command(&json!({
            "type": "prompt",
            "message": "hello"
        }));
        assert_eq!(plain, vec![RemoteScope::SessionWrite]);

        let escalated = required_scopes_for_rpc_command(&json!({
            "type": "prompt",
            "message": "hello",
            "permissionMode": "bypass"
        }));
        assert!(escalated.contains(&RemoteScope::SessionWrite));
        assert!(escalated.contains(&RemoteScope::PermissionMode));
    }
}
