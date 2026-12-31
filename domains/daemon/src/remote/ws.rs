//! Multiplexed JSON-RPC 2.0 WebSocket session handler (`/v1/ws`) with one-time ticket auth,
//! per-method scope enforcement, `epoch + fromSeqExclusive` catch-up, bidirectional
//! `permission/request` & `ui/request` Server Requests with `$/cancelRequest`, and slow-consumer isolation.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Json;
use axum::extract::State;
use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use futures::{SinkExt, StreamExt};
use pi_daemon_store::{AuthenticatedRemoteDevice, DaemonError, RemoteScope};
use pi_rpc::jsonrpc::{
    CONTROL_PLANE_PROTOCOL_VERSION, HandshakeTracker, IncomingJsonRpc, InitializeParams,
    InitializeResult, JsonRpcError, JsonRpcErrorCode, JsonRpcId, JsonRpcRequest, PeerInfo,
    RuntimeMode, encode_error_ndjson, encode_notification_ndjson, encode_success_ndjson,
    map_jsonrpc_to_rpc_command, parse_incoming_jsonrpc,
};
use pi_rpc::queue::BoundedCoalescingQueue;
use pi_rpc::v1_compat::RpcProtocolMode;
use serde_json::{Value, json};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use uuid::Uuid;

use super::ws_workspace::{
    required_scopes_for_rpc_command, validate_remote_rpc_command, ws_handle_workspace_method,
};
use crate::DaemonSessionHost;
use crate::mux::{
    DaemonJsonRpcMux, TransportContext, daemon_error_to_jsonrpc as daemon_err_to_jsonrpc,
    enqueue_jsonrpc_result, reject_remote_local_only_params, subscribe_background_session,
    subscribe_interactive_entry,
};
use crate::remote::RemoteGatewayState;
use crate::remote::protocol::ApiErrorBody;
use crate::remote::workspace_api::expand_command_blob_ids;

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

pub(super) async fn run_blocking_ws<T, F>(label: &'static str, f: F) -> Result<T, JsonRpcError>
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

async fn handle_ws_client_response(
    state: &Arc<RemoteGatewayState>,
    auth: &AuthenticatedRemoteDevice,
    id: &JsonRpcId,
    result: Result<Value, JsonRpcError>,
    conn_actor: &str,
) {
    let transport = TransportContext::RemoteWs {
        auth,
        allowed_roots: &state.allowed_roots,
    };
    DaemonJsonRpcMux::new(&state.interactive)
        .route_client_interaction_response(&transport, id, result, conn_actor)
        .await;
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

    let transport = TransportContext::RemoteWs {
        auth,
        allowed_roots: &state.allowed_roots,
    };
    let mux = DaemonJsonRpcMux::new(&state.interactive);
    if let Some(outcome) = mux
        .dispatch_catalog_method(&transport, &req.method, &req.params)
        .await
    {
        return enqueue_jsonrpc_result(out_queue, &req_id, outcome).await;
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
        let host_arc: Arc<dyn DaemonSessionHost> = Arc::clone(runner) as Arc<dyn DaemonSessionHost>;
        return match subscribe_background_session(
            host_arc,
            move |_| hub,
            target_id,
            req_id,
            explicit_epoch,
            from_seq,
            out_queue,
            None,
            |resolved_id| {
                let prev = subscriptions.remove(resolved_id);
                async move {
                    if let Some(prev) = prev {
                        prev.abort();
                    }
                }
            },
        )
        .await
        {
            Ok((resolved_id, handle)) => {
                if let Some(prev) = subscriptions.insert(resolved_id, handle) {
                    prev.abort();
                }
                true
            }
            Err(keep_open) => keep_open,
        };
    }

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
    if let Some(prev) = subscriptions.remove(&resolved_id) {
        prev.abort();
    }
    match subscribe_interactive_entry(
        entry,
        req_id,
        explicit_epoch,
        from_seq,
        out_queue,
        None,
        conn_actor,
    )
    .await
    {
        Ok(Some((sid, handle))) => {
            subscriptions.insert(sid, handle);
            true
        }
        Ok(None) => true,
        Err(keep_open) => keep_open,
    }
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
    let transport = TransportContext::RemoteWs {
        auth,
        allowed_roots: &state.allowed_roots,
    };
    if let Some(resolved_val) = DaemonJsonRpcMux::new(&state.interactive)
        .try_resolve_interactive_approval(&transport, method, params, approval_id, conn_actor)
        .await?
    {
        return Ok(resolved_val);
    }

    let (action_str, note, custom_rule, wake) = match method {
        "daemon/approve" => {
            let session_wide = params
                .get("sessionWide")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let rule = params
                .get("rule")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            if (session_wide || rule.is_some()) && !auth.has_scope(RemoteScope::PermissionMode) {
                return Err(JsonRpcError::new(
                    JsonRpcErrorCode::PermissionDenied,
                    "missing required scope `permission:mode` for persistent or session-wide approval",
                ));
            }
            let action = if session_wide {
                "approve_session"
            } else {
                "approve"
            };
            (action, None, rule, true)
        }
        "daemon/reject" => {
            let wake = params.get("wake").and_then(Value::as_bool).unwrap_or(true);
            (
                "reject",
                params
                    .get("reason")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                None,
                wake,
            )
        }
        "daemon/revise" => {
            let instruction = params
                .get("instruction")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    JsonRpcError::new(
                        JsonRpcErrorCode::InvalidParams,
                        "`daemon/revise` requires non-empty `instruction`",
                    )
                })?
                .to_owned();
            ("revise", Some(instruction), None, true)
        }
        _ => unreachable!(),
    };
    let status = super::ws_workspace::resolve_daemon_approval_action_with_options(
        state,
        approval_id,
        action_str,
        note,
        custom_rule,
        wake,
        &auth.device_id,
    )
    .await
    .map_err(daemon_err_to_jsonrpc)?;
    Ok(json!({
        "resolved": true,
        "approvalId": approval_id,
        "status": status,
    }))
}
