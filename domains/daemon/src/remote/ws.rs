//! Multiplexed WebSocket session handler (`/v1/ws`) with one-time ticket auth,
//! per-method scope enforcement, `epoch + fromSeqExclusive` catch-up, and slow-consumer isolation.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Json;
use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use futures::{SinkExt, StreamExt};
use pi_channel_sdk::{ApprovalAction, ThreadKey};
use pi_daemon_store::{AuthenticatedRemoteDevice, DaemonError, RemoteScope};
use pi_rpc::jsonrpc::{
    CONTROL_PLANE_PROTOCOL_VERSION, HandshakeTracker, IncomingJsonRpc, InitializeResult,
    JsonRpcError, JsonRpcErrorCode, PeerInfo, RuntimeMode, encode_error_ndjson,
    encode_success_ndjson, map_jsonrpc_to_rpc_command, parse_incoming_jsonrpc,
    rpc_data_to_jsonrpc_result, wire_error_to_jsonrpc,
};
use pi_rpc::queue::BoundedCoalescingQueue;
use pi_rpc::schema::{
    RpcCommand, RpcData, RpcErrorCode, RpcEventFrame, RpcPermissionDecision, RpcRequest,
    RpcResponse, RpcSessionDescriptor, RpcStreamEvent, RpcWireEnvelope, RpcWireError,
    encode_response_ndjson,
};
use pi_rpc::v1_compat::RpcProtocolMode;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use pi_workspace::CodingContextExt as _;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{broadcast, watch};
use uuid::Uuid;

use crate::DaemonSessionHost;

use crate::interactive::{
    CreateInteractiveSessionRequest, InteractiveSessionEntry, SessionBroadcastHub, SessionHubEvent,
    SessionProfile, SubscribePlan,
};
use crate::remote::RemoteGatewayState;
use crate::remote::protocol::{ApiErrorBody, WsClientFrame, WsServerFrame};
use crate::remote::workspace_api::{
    canonicalize_allowed_roots, expand_command_blob_ids, is_canonical_path_allowed,
    resolve_prospective_target_canonical,
};

const WS_AUTH_TIMEOUT: Duration = Duration::from_secs(5);
const WS_RPC_COMMAND_TIMEOUT: Duration = Duration::from_secs(600);

#[derive(Debug, Default, Deserialize)]
pub(super) struct WsConnectQuery {
    #[serde(default)]
    ticket: Option<String>,
}

type DeviceWsEntries = Vec<(Uuid, watch::Sender<bool>)>;

/// Tracks active WebSocket connections per `device_id` so device revocation cuts them immediately.
#[derive(Default)]
pub struct ActiveWsRegistry {
    connections: Mutex<HashMap<String, DeviceWsEntries>>,
}

impl ActiveWsRegistry {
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

pub(super) async fn ws_handler(
    ws: WebSocketUpgrade,
    Query(query): Query<WsConnectQuery>,
    headers: HeaderMap,
    State(state): State<Arc<RemoteGatewayState>>,
) -> Response {
    let header_ticket = extract_subprotocol_ticket(&headers);
    let negotiated_subprotocol = header_ticket
        .as_ref()
        .map(|ticket| format!("pi-ticket.{ticket}"));
    let ticket_candidate = header_ticket.or(query.ticket);

    let pre_auth = if let Some(ticket) = ticket_candidate {
        let now_ms = pi_core::time::unix_timestamp_ms();
        match state.auth.consume_ws_ticket(&ticket, now_ms) {
            Ok(Some(auth)) => Some(auth),
            Ok(None) => {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(ApiErrorBody::new(
                        "invalid_ticket",
                        "invalid, expired, or already-used WebSocket ticket",
                    )),
                )
                    .into_response();
            }
            Err(err) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ApiErrorBody::new("auth_error", err.to_string())),
                )
                    .into_response();
            }
        }
    } else {
        None
    };

    let ws = if let Some(proto) = negotiated_subprotocol {
        ws.protocols([proto])
    } else {
        ws
    };
    ws.on_upgrade(move |socket| handle_socket(socket, state, pre_auth))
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

async fn handle_socket(
    socket: WebSocket,
    state: Arc<RemoteGatewayState>,
    pre_auth: Option<AuthenticatedRemoteDevice>,
) {
    let (mut ws_sink, mut ws_stream) = socket.split();

    let auth = match pre_auth {
        Some(auth) => auth,
        None => match authenticate_first_frame(&mut ws_stream, &state).await {
            Ok(auth) => auth,
            Err((code, message)) => {
                let err_frame = WsServerFrame::Error {
                    req_id: None,
                    code: code.to_owned(),
                    message,
                };
                if let Ok(text) = serde_json::to_string(&err_frame) {
                    let _ = ws_sink.send(WsMessage::Text(text.into())).await;
                }
                let _ = ws_sink.send(WsMessage::Close(None)).await;
                return;
            }
        },
    };

    let (guard, mut revoke_rx) = state.active_ws.register(&auth.device_id);
    let out_queue = BoundedCoalescingQueue::with_default_budget();

    let host_id = state
        .auth
        .ensure_host_id(pi_core::time::unix_timestamp_ms())
        .unwrap_or_default();
    let _ = enqueue_ws_frame_nowait(
        &out_queue,
        &WsServerFrame::AuthOk {
            host_id,
            device_id: auth.device_id.clone(),
            server_version: env!("CARGO_PKG_VERSION").to_owned(),
            granted_scopes: auth.scopes.clone(),
        },
    );

    let mut gateway_shutdown_rx = state.shutdown_rx.clone();
    let writer_queue = Arc::clone(&out_queue);
    let use_jsonrpc_mode = Arc::new(AtomicBool::new(false));
    let writer_jsonrpc = Arc::clone(&use_jsonrpc_mode);
    let writer_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                res = revoke_rx.changed() => {
                    if *revoke_rx.borrow() {
                        let frame = WsServerFrame::Error {
                            req_id: None,
                            code: "auth_revoked".to_owned(),
                            message: "device credentials revoked".to_owned(),
                        };
                        if let Ok(text) = serde_json::to_string(&frame) {
                            let _ = ws_sink.send(WsMessage::Text(text.into())).await;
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
                    let mode = if writer_jsonrpc.load(AtomicOrdering::Acquire) {
                        RpcProtocolMode::JsonRpc
                    } else {
                        RpcProtocolMode::V2
                    };
                    let mut failed = false;
                    for item in items {
                        let Ok((bytes, _)) = item.into_wire_bytes_with_mode(mode) else {
                            continue;
                        };
                        let trimmed = bytes.strip_suffix(b"\n").unwrap_or(&bytes);
                        let Ok(text) = std::str::from_utf8(trimmed) else {
                            continue;
                        };
                        if ws_sink.send(WsMessage::Text(text.to_owned().into())).await.is_err() {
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

    let handshake = HandshakeTracker::new();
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
                let _ = enqueue_ws_frame_nowait(
                    &out_queue,
                    &WsServerFrame::Error {
                        req_id: None,
                        code: "unsupported_frame".to_owned(),
                        message: "binary WebSocket frames are not supported on /v1/ws".to_owned(),
                    },
                );
                continue;
            }
        };

        // Unified JSON-RPC 2.0 frame (`{"jsonrpc":"2.0",...}`) on `/v1/ws`.
        if raw_text.contains("\"jsonrpc\"") {
            use_jsonrpc_mode.store(true, AtomicOrdering::Release);
            match parse_incoming_jsonrpc(raw_text.as_bytes()) {
                IncomingJsonRpc::Invalid { id, error } => {
                    if let Ok(bytes) = encode_error_ndjson(id.as_ref(), &error)
                        && out_queue.enqueue_raw(bytes, None).await.is_err()
                    {
                        break;
                    }
                }
                IncomingJsonRpc::Notification(_) => {}
                IncomingJsonRpc::Response { .. } => {}
                IncomingJsonRpc::Request(req) => {
                    let req_id = req.id.clone();
                    let outcome: Result<Value, JsonRpcError> = if req.method == "initialize" {
                        handshake.complete_initialize().and_then(|()| {
                            serde_json::to_value(InitializeResult {
                                protocol_version: CONTROL_PLANE_PROTOCOL_VERSION,
                                server_info: PeerInfo {
                                    name: "pi-remote-gateway".to_owned(),
                                    version: env!("CARGO_PKG_VERSION").to_owned(),
                                },
                                runtime_mode: RuntimeMode::Gateway,
                                default_session_id: None,
                                capabilities: json!({
                                    "multiplexedSessions": true,
                                    "bidirectionalRequests": true,
                                }),
                            })
                            .map_err(|e| {
                                JsonRpcError::new(JsonRpcErrorCode::InternalError, e.to_string())
                            })
                        })
                    } else if let Err(err) = handshake.require_initialized() {
                        Err(err)
                    } else if req.method == "ping" {
                        Ok(json!({
                            "pong": true,
                            "ts": req.params.get("ts").cloned().unwrap_or(Value::Null),
                            "serverTs": pi_core::time::unix_timestamp_ms(),
                        }))
                    } else if req.method == "session/list" {
                        let legacy_req = RpcRequest {
                            id: Arc::from(req_id.as_key_str().as_ref()),
                            session_id: None,
                            command: RpcCommand::ListSessions {},
                        };
                        handle_ws_rpc_v2_request(
                            &state,
                            &auth,
                            legacy_req,
                            &out_queue,
                            &mut subscriptions,
                        )
                        .await
                        .map(rpc_data_to_jsonrpc_result)
                        .map_err(wire_error_to_jsonrpc)
                    } else {
                        match map_jsonrpc_to_rpc_command(&req.method, &req.params) {
                            Ok(Some((session_id, command))) => {
                                let legacy_req = RpcRequest {
                                    id: Arc::from(req_id.as_key_str().as_ref()),
                                    session_id,
                                    command,
                                };
                                handle_ws_rpc_v2_request(
                                    &state,
                                    &auth,
                                    legacy_req,
                                    &out_queue,
                                    &mut subscriptions,
                                )
                                .await
                                .map(rpc_data_to_jsonrpc_result)
                                .map_err(wire_error_to_jsonrpc)
                            }
                            Ok(None) => Err(JsonRpcError::new(
                                JsonRpcErrorCode::MethodNotFound,
                                format!("unknown method `{}`", req.method),
                            )),
                            Err(err) => Err(err),
                        }
                    };

                    let bytes_res = match outcome {
                        Ok(val) => encode_success_ndjson(&req_id, &val),
                        Err(err) => encode_error_ndjson(Some(&req_id), &err),
                    };
                    if let Ok(bytes) = bytes_res
                        && out_queue.enqueue_raw(bytes, None).await.is_err()
                    {
                        break;
                    }
                }
            }
            continue;
        }

        // Native multiplexed `pi-rpc` v2 envelope (`{"frame":"request",...}`) on `/v1/ws`.
        if let Ok(RpcWireEnvelope::Request(req)) =
            serde_json::from_str::<RpcWireEnvelope>(&raw_text)
        {
            let resp_id = Arc::clone(&req.id);
            let resp_session = req.session_id.clone();
            let result =
                handle_ws_rpc_v2_request(&state, &auth, req, &out_queue, &mut subscriptions).await;
            let response = RpcResponse {
                id: resp_id,
                session_id: resp_session,
                result,
            };
            if let Ok(bytes) = encode_response_ndjson(&response)
                && out_queue.enqueue_raw(bytes, None).await.is_err()
            {
                break;
            }
            continue;
        }

        let frame = match serde_json::from_str::<WsClientFrame>(&raw_text) {
            Ok(parsed) => parsed,
            Err(err) => {
                if !enqueue_ws_frame_nowait(
                    &out_queue,
                    &WsServerFrame::Error {
                        req_id: None,
                        code: "invalid_frame".to_owned(),
                        message: format!("malformed WebSocket JSON frame: {err}"),
                    },
                ) {
                    break;
                }
                continue;
            }
        };

        match frame {
            WsClientFrame::Auth { .. } => {
                let _ = enqueue_ws_frame_nowait(
                    &out_queue,
                    &WsServerFrame::Error {
                        req_id: None,
                        code: "already_authenticated".to_owned(),
                        message: "WebSocket session is already authenticated".to_owned(),
                    },
                );
            }
            WsClientFrame::Ping { ts } => {
                if !enqueue_ws_frame_nowait(
                    &out_queue,
                    &WsServerFrame::Pong {
                        ts,
                        server_ts: pi_core::time::unix_timestamp_ms(),
                    },
                ) {
                    break;
                }
            }
            WsClientFrame::Unsubscribe { req_id, session_id } => {
                if let Some(handle) = subscriptions.remove(&session_id) {
                    handle.abort();
                }
                let _ = enqueue_ws_frame_nowait(
                    &out_queue,
                    &WsServerFrame::Unsubscribed { req_id, session_id },
                );
            }
            WsClientFrame::Subscribe {
                req_id,
                session_id,
                epoch,
                from_seq_exclusive,
            } => {
                if !auth.has_scope(RemoteScope::SessionRead) {
                    let _ = enqueue_ws_frame_nowait(
                        &out_queue,
                        &WsServerFrame::Error {
                            req_id,
                            code: "forbidden".to_owned(),
                            message: "missing required scope `session:read`".to_owned(),
                        },
                    );
                    continue;
                }

                if let Some(prev) = subscriptions.remove(&session_id) {
                    prev.abort();
                }

                match subscribe_session(
                    &state,
                    req_id.clone(),
                    &session_id,
                    epoch,
                    from_seq_exclusive,
                    Arc::clone(&out_queue),
                )
                .await
                {
                    Ok(handle) => {
                        subscriptions.insert(session_id, handle);
                    }
                    Err(err) => {
                        let code = match err {
                            pi_daemon_store::DaemonError::PermissionDenied(_) => "forbidden",
                            _ => "subscribe_failed",
                        };
                        let _ = enqueue_ws_frame_nowait(
                            &out_queue,
                            &WsServerFrame::Error {
                                req_id,
                                code: code.to_owned(),
                                message: err.to_string(),
                            },
                        );
                    }
                }
            }
            WsClientFrame::RpcCommand {
                req_id,
                session_id,
                mut command,
            } => {
                let needed_scope = required_scope_for_rpc_command(&command);
                if !auth.has_scope(needed_scope) {
                    let _ = enqueue_ws_frame_nowait(
                        &out_queue,
                        &WsServerFrame::Error {
                            req_id: Some(req_id),
                            code: "forbidden".to_owned(),
                            message: format!("missing required scope `{needed_scope:?}`"),
                        },
                    );
                    continue;
                }

                if let Err(err) = expand_command_blob_ids(&state.blobs_dir, &mut command) {
                    let _ = enqueue_ws_frame_nowait(
                        &out_queue,
                        &WsServerFrame::Error {
                            req_id: Some(req_id),
                            code: "invalid_blob".to_owned(),
                            message: err.to_string(),
                        },
                    );
                    continue;
                }

                let state_clone = Arc::clone(&state);
                let out_clone = Arc::clone(&out_queue);
                tokio::spawn(async move {
                    match state_clone
                        .interactive
                        .open_or_get_session_confined(&session_id, &state_clone.allowed_roots)
                        .await
                    {
                        Ok(entry) => {
                            if let Err(err) =
                                validate_remote_rpc_command(&state_clone, &entry, &mut command)
                            {
                                let code = match err {
                                    pi_daemon_store::DaemonError::PermissionDenied(_) => {
                                        "forbidden"
                                    }
                                    _ => "invalid_command",
                                };
                                let _ = enqueue_ws_frame_async(
                                    &out_clone,
                                    &WsServerFrame::Error {
                                        req_id: Some(req_id),
                                        code: code.to_owned(),
                                        message: err.to_string(),
                                    },
                                )
                                .await;
                                return;
                            }
                            match entry
                                .send_rpc_command(command, WS_RPC_COMMAND_TIMEOUT)
                                .await
                            {
                                Ok(response) => {
                                    let _ = enqueue_ws_frame_async(
                                        &out_clone,
                                        &WsServerFrame::RpcResponse {
                                            req_id,
                                            session_id,
                                            response,
                                        },
                                    )
                                    .await;
                                }
                                Err(err) => {
                                    let _ = enqueue_ws_frame_async(
                                        &out_clone,
                                        &WsServerFrame::Error {
                                            req_id: Some(req_id),
                                            code: "rpc_failed".to_owned(),
                                            message: err.to_string(),
                                        },
                                    )
                                    .await;
                                }
                            }
                        }
                        Err(err) => {
                            let code = match err {
                                pi_daemon_store::DaemonError::PermissionDenied(_) => "forbidden",
                                _ => "session_unavailable",
                            };
                            let _ = enqueue_ws_frame_async(
                                &out_clone,
                                &WsServerFrame::Error {
                                    req_id: Some(req_id),
                                    code: code.to_owned(),
                                    message: err.to_string(),
                                },
                            )
                            .await;
                        }
                    }
                });
            }
            WsClientFrame::RpcRaw {
                session_id,
                payload,
            } => {
                if !auth.has_scope(RemoteScope::ApprovalDecide) {
                    let _ = enqueue_ws_frame_nowait(
                        &out_queue,
                        &WsServerFrame::Error {
                            req_id: None,
                            code: "forbidden".to_owned(),
                            message: "missing required scope `approval:decide`".to_owned(),
                        },
                    );
                    continue;
                }
                let msg_type = payload.get("type").and_then(Value::as_str).unwrap_or("");
                if !matches!(msg_type, "permission_response" | "extension_ui_response") {
                    let _ = enqueue_ws_frame_nowait(
                        &out_queue,
                        &WsServerFrame::Error {
                            req_id: None,
                            code: "forbidden".to_owned(),
                            message: format!(
                                "rpc_raw only accepts `permission_response` or `extension_ui_response` (got `{msg_type}`)"
                            ),
                        },
                    );
                    continue;
                }
                if msg_type == "permission_response" && !auth.has_scope(RemoteScope::PermissionMode)
                {
                    let decision = payload.get("decision").and_then(Value::as_str);
                    let has_rule_override = payload.get("rule").is_some_and(|v| !v.is_null());
                    if matches!(decision, Some("allow_always" | "allowAlways")) || has_rule_override
                    {
                        let _ = enqueue_ws_frame_nowait(
                            &out_queue,
                            &WsServerFrame::Error {
                                req_id: None,
                                code: "forbidden".to_owned(),
                                message: "missing required scope `permission:mode` for persistent permission rules".to_owned(),
                            },
                        );
                        continue;
                    }
                }
                match state.interactive.get_live_session(&session_id).await {
                    Some(entry) => {
                        if !state.allowed_roots.is_empty() {
                            let canonical_allowed =
                                canonicalize_allowed_roots(&state.allowed_roots);
                            if let Err(err) = state.interactive.validate_live_entry_allowed(
                                &entry,
                                &state.allowed_roots,
                                &canonical_allowed,
                            ) {
                                let _ = enqueue_ws_frame_nowait(
                                    &out_queue,
                                    &WsServerFrame::Error {
                                        req_id: None,
                                        code: "forbidden".to_owned(),
                                        message: err.to_string(),
                                    },
                                );
                                continue;
                            }
                        }
                        match entry.send_rpc_raw(payload, &auth.device_name) {
                            Ok(()) => {}
                            Err(pi_daemon_store::DaemonError::PermissionDenied(message)) => {
                                let _ = enqueue_ws_frame_nowait(
                                    &out_queue,
                                    &WsServerFrame::Error {
                                        req_id: None,
                                        code: "invalid_interaction".to_owned(),
                                        message,
                                    },
                                );
                            }
                            Err(err) => {
                                let _ = enqueue_ws_frame_nowait(
                                    &out_queue,
                                    &WsServerFrame::Error {
                                        req_id: None,
                                        code: "rpc_raw_failed".to_owned(),
                                        message: err.to_string(),
                                    },
                                );
                            }
                        }
                    }
                    None => {
                        let _ = enqueue_ws_frame_nowait(
                            &out_queue,
                            &WsServerFrame::Error {
                                req_id: None,
                                code: "session_not_loaded".to_owned(),
                                message: format!(
                                    "interactive session `{session_id}` is not active"
                                ),
                            },
                        );
                    }
                }
            }
            WsClientFrame::DaemonApproval {
                req_id,
                approval_id,
                action,
                note,
            } => {
                if !auth.has_scope(RemoteScope::ApprovalDecide) {
                    let _ = enqueue_ws_frame_nowait(
                        &out_queue,
                        &WsServerFrame::Error {
                            req_id,
                            code: "forbidden".to_owned(),
                            message: "missing required scope `approval:decide`".to_owned(),
                        },
                    );
                    continue;
                }
                match resolve_daemon_approval_action(
                    &state,
                    &approval_id,
                    &action,
                    note,
                    &auth.device_id,
                )
                .await
                {
                    Ok(status) => {
                        let _ = enqueue_ws_frame_nowait(
                            &out_queue,
                            &WsServerFrame::DaemonApprovalResolved {
                                req_id,
                                approval_id,
                                status,
                            },
                        );
                    }
                    Err(err) => {
                        let code = match err {
                            pi_daemon_store::DaemonError::PermissionDenied(_) => "forbidden",
                            _ => "approval_failed",
                        };
                        let _ = enqueue_ws_frame_nowait(
                            &out_queue,
                            &WsServerFrame::Error {
                                req_id,
                                code: code.to_owned(),
                                message: err.to_string(),
                            },
                        );
                    }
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

async fn authenticate_first_frame(
    ws_stream: &mut futures::stream::SplitStream<WebSocket>,
    state: &Arc<RemoteGatewayState>,
) -> Result<AuthenticatedRemoteDevice, (&'static str, String)> {
    let first = tokio::time::timeout(WS_AUTH_TIMEOUT, ws_stream.next())
        .await
        .map_err(|_| {
            (
                "auth_timeout",
                "timed out waiting for initial auth frame".to_owned(),
            )
        })?;
    let Some(Ok(WsMessage::Text(text))) = first else {
        return Err((
            "auth_required",
            "expected initial JSON `auth` frame with one-time `ticket`".to_owned(),
        ));
    };
    let parsed = serde_json::from_str::<WsClientFrame>(&text).map_err(|err| {
        (
            "invalid_frame",
            format!("malformed initial auth frame: {err}"),
        )
    })?;
    let WsClientFrame::Auth { ticket } = parsed else {
        return Err((
            "auth_required",
            "first WebSocket frame must be `{\"type\":\"auth\",\"ticket\":\"...\"}`".to_owned(),
        ));
    };
    let now_ms = pi_core::time::unix_timestamp_ms();
    match state.auth.consume_ws_ticket(&ticket, now_ms) {
        Ok(Some(auth)) => Ok(auth),
        Ok(None) => Err((
            "invalid_ticket",
            "invalid, expired, or already-used WebSocket ticket".to_owned(),
        )),
        Err(err) => Err(("auth_error", err.to_string())),
    }
}

async fn subscribe_session(
    state: &Arc<RemoteGatewayState>,
    req_id: Option<String>,
    session_id: &str,
    epoch: Option<u64>,
    from_seq_exclusive: Option<u64>,
    out_queue: Arc<BoundedCoalescingQueue>,
) -> Result<tokio::task::JoinHandle<()>, DaemonError> {
    // Enforce `allowed_roots` containment BEFORE touching background snapshots or loading JSONL sessions.
    state
        .interactive
        .ensure_session_allowed(session_id, &state.allowed_roots, false)
        .await?;

    // Check if the session is currently managed by the background Always-On daemon runner.
    if state
        .interactive
        .get_live_session(session_id)
        .await
        .is_none()
        && let Some(runner) = state.interactive.daemon_runner()
    {
        let now_ms = pi_core::time::unix_timestamp_ms();
        let is_bg = runner
            .list_sessions(now_ms)
            .await
            .ok()
            .is_some_and(|list| list.iter().any(|s| s.session_id == session_id));
        if is_bg {
            let hub = state
                .interactive
                .background_hub_for_session(session_id)
                .await;
            let plan = hub.subscribe_with_cursor(epoch, from_seq_exclusive);
            let (mut rx, mut last_sent_seq) = match plan {
                SubscribePlan::Replay {
                    epoch,
                    events,
                    current_seq,
                    rx,
                } => {
                    let _ = enqueue_ws_frame_async(
                        &out_queue,
                        &WsServerFrame::SubscribedReplay {
                            req_id,
                            session_id: session_id.to_owned(),
                            epoch,
                            replayed_count: events.len(),
                            current_seq,
                        },
                    )
                    .await;
                    for ev in events {
                        let _ = enqueue_ws_frame_async(
                            &out_queue,
                            &WsServerFrame::RpcEvent {
                                session_id: session_id.to_owned(),
                                epoch,
                                seq: ev.seq,
                                payload: ev.raw,
                            },
                        )
                        .await;
                    }
                    (rx, current_seq)
                }
                SubscribePlan::NeedSnapshot {
                    epoch,
                    current_seq,
                    rx,
                } => {
                    let mut snapshot = runner.session_snapshot_v2(session_id, now_ms).await?;
                    let post_seq = hub.current_seq().max(current_seq);
                    snapshot.epoch = epoch;
                    snapshot.seq = post_seq;
                    let sub_id = snapshot.session_id.clone();
                    let _ = enqueue_ws_frame_async(
                        &out_queue,
                        &WsServerFrame::SubscribedSnapshot {
                            req_id,
                            session_id: sub_id,
                            profile: SessionProfile::Background,
                            epoch,
                            seq: post_seq,
                            snapshot: serde_json::to_value(snapshot).unwrap_or(Value::Null),
                        },
                    )
                    .await;
                    (rx, post_seq)
                }
            };

            let runner_clone = Arc::clone(runner);
            let hub_clone = Arc::clone(&hub);
            let bg_sid = session_id.to_owned();
            let handle = tokio::spawn(async move {
                loop {
                    match rx.recv().await {
                        Ok(SessionHubEvent::RpcEvent {
                            session_id,
                            epoch,
                            seq,
                            payload,
                        }) => {
                            if seq <= last_sent_seq {
                                continue;
                            }
                            last_sent_seq = seq;
                            if !enqueue_ws_frame_async(
                                &out_queue,
                                &WsServerFrame::RpcEvent {
                                    session_id: session_id.to_string(),
                                    epoch,
                                    seq,
                                    payload,
                                },
                            )
                            .await
                            {
                                break;
                            }
                        }
                        Ok(SessionHubEvent::SessionClosed { session_id, reason }) => {
                            let _ = enqueue_ws_frame_async(
                                &out_queue,
                                &WsServerFrame::SessionClosed {
                                    session_id: session_id.to_string(),
                                    reason,
                                },
                            )
                            .await;
                            break;
                        }
                        Ok(SessionHubEvent::InteractionResolved { .. }) => {}
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            if let Ok(mut snap) = runner_clone
                                .session_snapshot_v2(&bg_sid, pi_core::time::unix_timestamp_ms())
                                .await
                            {
                                let resync_seq = hub_clone.current_seq();
                                snap.epoch = hub_clone.epoch();
                                snap.seq = resync_seq;
                                last_sent_seq = resync_seq;
                                if !enqueue_ws_frame_async(
                                    &out_queue,
                                    &WsServerFrame::SubscribedSnapshot {
                                        req_id: None,
                                        session_id: bg_sid.clone(),
                                        profile: SessionProfile::Background,
                                        epoch: hub_clone.epoch(),
                                        seq: resync_seq,
                                        snapshot: serde_json::to_value(snap).unwrap_or(Value::Null),
                                    },
                                )
                                .await
                                {
                                    break;
                                }
                            } else {
                                break;
                            }
                        }
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
            });
            return Ok(handle);
        }
    }

    // Standard interactive session path with `epoch + fromSeqExclusive` ring buffer replay.
    let entry = state
        .interactive
        .open_or_get_session_confined(session_id, &state.allowed_roots)
        .await?;
    let sub_guard = entry.acquire_subscriber_guard();
    let plan = entry.hub().subscribe_with_cursor(epoch, from_seq_exclusive);

    let (mut rx, mut last_sent_seq) = match plan {
        SubscribePlan::Replay {
            epoch,
            events,
            current_seq,
            rx,
        } => {
            let _ = enqueue_ws_frame_async(
                &out_queue,
                &WsServerFrame::SubscribedReplay {
                    req_id,
                    session_id: entry.session_id().to_owned(),
                    epoch,
                    replayed_count: events.len(),
                    current_seq,
                },
            )
            .await;
            for ev in events {
                let _ = enqueue_ws_frame_async(
                    &out_queue,
                    &WsServerFrame::RpcEvent {
                        session_id: entry.session_id().to_owned(),
                        epoch,
                        seq: ev.seq,
                        payload: ev.raw,
                    },
                )
                .await;
            }
            (rx, current_seq)
        }
        SubscribePlan::NeedSnapshot { rx, .. } => {
            let (snap_epoch, snap_seq, snapshot) = entry.snapshot().await?;
            let _ = enqueue_ws_frame_async(
                &out_queue,
                &WsServerFrame::SubscribedSnapshot {
                    req_id,
                    session_id: entry.session_id().to_owned(),
                    profile: SessionProfile::Interactive,
                    epoch: snap_epoch,
                    seq: snap_seq,
                    snapshot: serde_json::to_value(snapshot).unwrap_or(Value::Null),
                },
            )
            .await;
            (rx, snap_seq)
        }
    };

    let entry_clone = Arc::clone(&entry);
    let handle = tokio::spawn(async move {
        let _guard = sub_guard;
        loop {
            match rx.recv().await {
                Ok(SessionHubEvent::RpcEvent {
                    session_id,
                    epoch,
                    seq,
                    payload,
                }) => {
                    if seq <= last_sent_seq {
                        continue;
                    }
                    last_sent_seq = seq;
                    if !enqueue_ws_frame_async(
                        &out_queue,
                        &WsServerFrame::RpcEvent {
                            session_id: session_id.to_string(),
                            epoch,
                            seq,
                            payload,
                        },
                    )
                    .await
                    {
                        break;
                    }
                }
                Ok(SessionHubEvent::InteractionResolved {
                    session_id,
                    interaction_id,
                    resolved_by_device,
                }) => {
                    if !enqueue_ws_frame_async(
                        &out_queue,
                        &WsServerFrame::InteractionResolved {
                            session_id: session_id.to_string(),
                            interaction_id,
                            resolved_by_device,
                        },
                    )
                    .await
                    {
                        break;
                    }
                }
                Ok(SessionHubEvent::SessionClosed { session_id, reason }) => {
                    let _ = enqueue_ws_frame_async(
                        &out_queue,
                        &WsServerFrame::SessionClosed {
                            session_id: session_id.to_string(),
                            reason,
                        },
                    )
                    .await;
                    break;
                }
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    if let Ok((snap_epoch, snap_seq, snapshot)) = entry_clone.snapshot().await {
                        last_sent_seq = snap_seq;
                        if !enqueue_ws_frame_async(
                            &out_queue,
                            &WsServerFrame::SubscribedSnapshot {
                                req_id: None,
                                session_id: entry_clone.session_id().to_owned(),
                                profile: SessionProfile::Interactive,
                                epoch: snap_epoch,
                                seq: snap_seq,
                                snapshot: serde_json::to_value(snapshot).unwrap_or(Value::Null),
                            },
                        )
                        .await
                        {
                            break;
                        }
                    } else {
                        break;
                    }
                }
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    });

    Ok(handle)
}

fn enqueue_ws_frame_nowait(queue: &BoundedCoalescingQueue, frame: &WsServerFrame) -> bool {
    let Ok(bytes) = serde_json::to_vec(frame) else {
        return true;
    };
    queue.enqueue_raw_nowait(bytes, None).is_ok()
}

async fn enqueue_ws_frame_async(queue: &BoundedCoalescingQueue, frame: &WsServerFrame) -> bool {
    let Ok(bytes) = serde_json::to_vec(frame) else {
        return true;
    };
    queue.enqueue_raw(bytes, None).await.is_ok()
}

async fn handle_ws_rpc_v2_request(
    state: &Arc<RemoteGatewayState>,
    auth: &AuthenticatedRemoteDevice,
    request: RpcRequest,
    out_queue: &Arc<BoundedCoalescingQueue>,
    subscriptions: &mut HashMap<String, tokio::task::JoinHandle<()>>,
) -> Result<RpcData, RpcWireError> {
    let now_ms = pi_core::time::unix_timestamp_ms();
    let target = request
        .session_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let map_daemon_err = |err: DaemonError| {
        let code = match &err {
            DaemonError::PermissionDenied(_) => RpcErrorCode::PermissionDenied,
            DaemonError::InvalidInput(_) => RpcErrorCode::InvalidCommand,
            _ => RpcErrorCode::Internal,
        };
        RpcWireError::new(code, err.to_string())
    };

    match request.command {
        RpcCommand::ListSessions {} => {
            if !auth.has_scope(RemoteScope::SessionRead) {
                return Err(RpcWireError::new(
                    RpcErrorCode::PermissionDenied,
                    "missing required scope `session:read`",
                ));
            }
            let mut unified = state
                .interactive
                .list_unified_sessions(now_ms)
                .await
                .map_err(map_daemon_err)?;
            if !state.allowed_roots.is_empty() {
                let canonical_allowed = canonicalize_allowed_roots(&state.allowed_roots);
                unified.retain(|item| {
                    std::fs::canonicalize(&item.cwd).is_ok_and(|canon| {
                        is_canonical_path_allowed(&canon, &state.allowed_roots, &canonical_allowed)
                    })
                });
            }
            let sessions = unified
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
            Ok(RpcData::Sessions { sessions })
        }
        RpcCommand::CreateSession {
            cwd,
            workspace_preset,
            ..
        } => {
            if !auth.has_scope(RemoteScope::SessionWrite) {
                return Err(RpcWireError::new(
                    RpcErrorCode::PermissionDenied,
                    "missing required scope `session:write`",
                ));
            }
            let cwd_path = cwd
                .map(PathBuf::from)
                .unwrap_or_else(|| state.interactive.base_config().cwd.clone());
            if !state.allowed_roots.is_empty() {
                let canonical_allowed = canonicalize_allowed_roots(&state.allowed_roots);
                let canonical_cwd =
                    std::fs::canonicalize(&cwd_path).unwrap_or_else(|_| cwd_path.clone());
                if !is_canonical_path_allowed(
                    &canonical_cwd,
                    &state.allowed_roots,
                    &canonical_allowed,
                ) {
                    return Err(RpcWireError::new(
                        RpcErrorCode::PermissionDenied,
                        "cwd is outside allowed remote roots",
                    ));
                }
            }
            let entry = state
                .interactive
                .create_session(CreateInteractiveSessionRequest {
                    cwd: cwd_path,
                    workspace_preset,
                    ..Default::default()
                })
                .await
                .map_err(map_daemon_err)?;
            Ok(RpcData::SessionCreated {
                session_id: Arc::from(entry.session_id()),
                epoch: entry.hub().epoch(),
                seq: entry.hub().current_seq(),
            })
        }
        RpcCommand::SubscribeSession { from_seq } => {
            if !auth.has_scope(RemoteScope::SessionRead) {
                return Err(RpcWireError::new(
                    RpcErrorCode::PermissionDenied,
                    "missing required scope `session:read`",
                ));
            }
            let target_id = target.ok_or_else(|| {
                RpcWireError::new(
                    RpcErrorCode::InvalidCommand,
                    "subscribe_session requires sessionId",
                )
            })?;
            state
                .interactive
                .ensure_session_allowed(target_id, &state.allowed_roots, false)
                .await
                .map_err(map_daemon_err)?;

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
                let plan = hub.subscribe_with_cursor(from_seq.map(|_| hub.epoch()), from_seq);
                let mut snapshot = runner
                    .session_snapshot_v2(target_id, now_ms)
                    .await
                    .map_err(map_daemon_err)?;
                let (epoch, seq, replay_events, mut rx) = match plan {
                    SubscribePlan::Replay {
                        epoch,
                        events,
                        current_seq,
                        rx,
                    } => (epoch, current_seq, events, rx),
                    SubscribePlan::NeedSnapshot {
                        epoch,
                        current_seq,
                        rx,
                    } => (epoch, hub.current_seq().max(current_seq), Vec::new(), rx),
                };
                snapshot.epoch = epoch;
                snapshot.seq = seq;
                let resolved_id = snapshot.session_id.clone();
                let sid_arc: Arc<str> = Arc::from(resolved_id.as_str());
                let out_clone = Arc::clone(out_queue);
                let runner_clone = Arc::clone(runner);
                let hub_clone = Arc::clone(&hub);
                if let Some(prev) = subscriptions.remove(&resolved_id) {
                    prev.abort();
                }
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
                            Ok(SessionHubEvent::SessionClosed { .. }) => break,
                            Ok(SessionHubEvent::InteractionResolved { .. }) => {}
                            Err(broadcast::error::RecvError::Lagged(_)) => {
                                if let Ok(mut snap) = runner_clone
                                    .session_snapshot_v2(
                                        &sub_id,
                                        pi_core::time::unix_timestamp_ms(),
                                    )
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
                                            snapshot: serde_json::to_value(snap)
                                                .unwrap_or(Value::Null),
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
                subscriptions.insert(resolved_id.clone(), handle);
                return Ok(RpcData::SessionSubscribed {
                    session_id: Arc::from(resolved_id.as_str()),
                    epoch,
                    seq,
                    snapshot: serde_json::to_value(snapshot).unwrap_or(Value::Null),
                });
            }

            let entry = state
                .interactive
                .open_or_get_session_confined(target_id, &state.allowed_roots)
                .await
                .map_err(map_daemon_err)?;
            let resolved_id = entry.session_id().to_owned();
            let sid_arc: Arc<str> = Arc::from(resolved_id.as_str());
            let sub_guard = entry.acquire_subscriber_guard();
            let hub_epoch = entry.hub().epoch();
            let plan = entry
                .hub()
                .subscribe_with_cursor(from_seq.map(|_| hub_epoch), from_seq);
            let (epoch, seq, snapshot_json, replay_events, mut rx) = match plan {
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
                    });
                    (epoch, current_seq, snapshot_json, events, rx)
                }
                SubscribePlan::NeedSnapshot { rx, .. } => {
                    let (snap_epoch, snap_seq, interactive_snap) =
                        entry.snapshot().await.map_err(map_daemon_err)?;
                    let state_obj = &interactive_snap.state;
                    let snap = entry.session().snapshot();
                    let snapshot_json = json!({
                        "sessionId": resolved_id,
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
                        "messages": interactive_snap.messages,
                        "pendingApprovals": interactive_snap.pending_permissions,
                    });
                    (snap_epoch, snap_seq, snapshot_json, Vec::new(), rx)
                }
            };
            let out_clone = Arc::clone(out_queue);
            let entry_clone = Arc::clone(&entry);
            if let Some(prev) = subscriptions.remove(&resolved_id) {
                prev.abort();
            }
            let handle = tokio::spawn(async move {
                let _guard = sub_guard;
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
                        Ok(SessionHubEvent::SessionClosed { .. }) => break,
                        Ok(SessionHubEvent::InteractionResolved { .. }) => {}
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
                                        snapshot: serde_json::to_value(resync_snap)
                                            .unwrap_or(Value::Null),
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
            subscriptions.insert(resolved_id.clone(), handle);
            Ok(RpcData::SessionSubscribed {
                session_id: Arc::from(resolved_id.as_str()),
                epoch,
                seq,
                snapshot: snapshot_json,
            })
        }
        RpcCommand::UnsubscribeSession {} => {
            if let Some(target_id) = target
                && let Some(handle) = subscriptions.remove(target_id)
            {
                handle.abort();
            }
            Ok(RpcData::Empty)
        }
        RpcCommand::ReleaseSessionLease {} => {
            if !auth.has_scope(RemoteScope::SessionWrite) {
                return Err(RpcWireError::new(
                    RpcErrorCode::PermissionDenied,
                    "missing required scope `session:write`",
                ));
            }
            let target_id = target.ok_or_else(|| {
                RpcWireError::new(
                    RpcErrorCode::InvalidCommand,
                    "release_session_lease requires sessionId",
                )
            })?;
            state
                .interactive
                .ensure_session_allowed(target_id, &state.allowed_roots, false)
                .await
                .map_err(map_daemon_err)?;
            if let Some(entry) = state.interactive.get_live_session(target_id).await {
                let session_id = entry.session_id().to_owned();
                let cwd = entry.cwd().to_string_lossy().into_owned();
                let storage_key = entry.jsonl_path().map(|p| p.to_string_lossy().into_owned());
                let _ = state.interactive.release_session(&session_id).await;
                return Ok(RpcData::SessionLeaseReleased {
                    session_id: Arc::from(session_id.as_str()),
                    cwd,
                    worktree_path: None,
                    branch: None,
                    storage_key,
                });
            }
            if let Some(runner) = state.interactive.daemon_runner() {
                let release = DaemonSessionHost::release_session_lease(runner.as_ref(), target_id)
                    .await
                    .map_err(map_daemon_err)?;
                return Ok(RpcData::SessionLeaseReleased {
                    session_id: Arc::from(release.session_id.as_str()),
                    cwd: release.cwd.to_string_lossy().into_owned(),
                    worktree_path: release
                        .worktree_path
                        .map(|p| p.to_string_lossy().into_owned()),
                    branch: release.branch,
                    storage_key: Some(release.session_jsonl_path.to_string_lossy().into_owned()),
                });
            }
            Err(RpcWireError::new(
                RpcErrorCode::SessionNotFound,
                format!("session `{target_id}` not found"),
            ))
        }
        RpcCommand::PermissionResponse {
            request_id,
            decision,
        } => {
            if !auth.has_scope(RemoteScope::ApprovalDecide) {
                return Err(RpcWireError::new(
                    RpcErrorCode::PermissionDenied,
                    "missing required scope `approval:decide`",
                ));
            }
            if matches!(decision, RpcPermissionDecision::AllowAlways { .. })
                && !auth.has_scope(RemoteScope::PermissionMode)
            {
                return Err(RpcWireError::new(
                    RpcErrorCode::PermissionDenied,
                    "missing required scope `permission:mode` for persistent permission rules",
                ));
            }
            if let Some(target_id) = target
                && let Some(entry) = state.interactive.get_live_session(target_id).await
                && entry
                    .ui_bridge()
                    .has_pending_interaction("permission_response", request_id.as_ref())
            {
                let mut payload = json!({
                    "type": "permission_response",
                    "id": request_id.as_ref(),
                });
                let decision_json = match decision {
                    RpcPermissionDecision::AllowOnce => json!({"decision": "allow_once"}),
                    RpcPermissionDecision::AllowSession => json!({"decision": "allow_session"}),
                    RpcPermissionDecision::AllowAlways { rule } => {
                        json!({"decision": "allow_always", "rule": rule})
                    }
                    RpcPermissionDecision::Deny { reason } => {
                        json!({"decision": "reject", "reason": reason})
                    }
                    RpcPermissionDecision::Dismiss { reason } => {
                        json!({"decision": "dismiss", "reason": reason})
                    }
                    RpcPermissionDecision::Revise { instruction } => {
                        json!({"decision": "revise", "instruction": instruction})
                    }
                };
                if let (Some(dst), Some(src)) = (payload.as_object_mut(), decision_json.as_object())
                {
                    for (k, v) in src {
                        dst.insert(k.clone(), v.clone());
                    }
                }
                entry
                    .send_rpc_raw(payload, &auth.device_name)
                    .map_err(map_daemon_err)?;
                return Ok(RpcData::Empty);
            }

            let (action_str, note) = match decision {
                RpcPermissionDecision::AllowOnce => ("approve", None),
                RpcPermissionDecision::AllowSession | RpcPermissionDecision::AllowAlways { .. } => {
                    ("approve_session", None)
                }
                RpcPermissionDecision::Deny { reason } => ("reject", reason),
                RpcPermissionDecision::Dismiss { reason } => ("dismiss", reason),
                RpcPermissionDecision::Revise { instruction } => ("revise", Some(instruction)),
            };
            let _ = resolve_daemon_approval_action(
                state,
                request_id.as_ref(),
                action_str,
                note,
                &auth.device_id,
            )
            .await
            .map_err(map_daemon_err)?;
            Ok(RpcData::Empty)
        }
        RpcCommand::UiResponse { request_id, value } => {
            if !auth.has_scope(RemoteScope::ApprovalDecide) {
                return Err(RpcWireError::new(
                    RpcErrorCode::PermissionDenied,
                    "missing required scope `approval:decide`",
                ));
            }
            let target_id = target.ok_or_else(|| {
                RpcWireError::new(
                    RpcErrorCode::InvalidCommand,
                    "ui_response requires sessionId",
                )
            })?;
            let entry = state
                .interactive
                .get_live_session(target_id)
                .await
                .ok_or_else(|| {
                    RpcWireError::new(
                        RpcErrorCode::SessionNotFound,
                        format!("interactive session `{target_id}` is not active"),
                    )
                })?;
            let mut payload = if value.is_object() {
                value
            } else {
                json!({ "value": value })
            };
            if let Some(obj) = payload.as_object_mut() {
                obj.insert("type".to_owned(), json!("extension_ui_response"));
                obj.insert("id".to_owned(), json!(request_id.as_ref()));
            }
            entry
                .send_rpc_raw(payload, &auth.device_name)
                .map_err(map_daemon_err)?;
            Ok(RpcData::Empty)
        }
        other => {
            let target_id = target.ok_or_else(|| {
                RpcWireError::new(
                    RpcErrorCode::InvalidCommand,
                    format!("command `{}` requires sessionId", other.name()),
                )
            })?;
            let mut cmd_json = serde_json::to_value(&other).map_err(|err| {
                RpcWireError::new(
                    RpcErrorCode::Internal,
                    format!("failed serializing command: {err}"),
                )
            })?;
            let needed_scope = required_scope_for_rpc_command(&cmd_json);
            if !auth.has_scope(needed_scope) {
                return Err(RpcWireError::new(
                    RpcErrorCode::PermissionDenied,
                    format!("missing required scope `{needed_scope:?}`"),
                ));
            }
            expand_command_blob_ids(&state.blobs_dir, &mut cmd_json).map_err(map_daemon_err)?;
            let entry = state
                .interactive
                .open_or_get_session_confined(target_id, &state.allowed_roots)
                .await
                .map_err(map_daemon_err)?;
            validate_remote_rpc_command(state, &entry, &mut cmd_json).map_err(map_daemon_err)?;
            let resp = entry
                .send_rpc_command(cmd_json, WS_RPC_COMMAND_TIMEOUT)
                .await
                .map_err(map_daemon_err)?;
            if resp.get("success").and_then(Value::as_bool) == Some(false) {
                let msg = resp
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("remote RPC command failed");
                return Err(RpcWireError::new(RpcErrorCode::Internal, msg));
            }
            Ok(match resp.get("data").cloned() {
                Some(value) => RpcData::Payload { value },
                None => RpcData::Empty,
            })
        }
    }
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
                let meta = pi_session_jsonl::jsonl_metadata(&canonical_target).map_err(|err| {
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
        pi_session_jsonl::create_jsonl_journal(
            &secret_jsonl,
            pi_session::SessionHeader::new("secret-bg-1")
                .with_cwd(&secret_dir)
                .unwrap(),
            &[],
        )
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
        let (driver, _) = pi_contract::RegistriesBuilder::new()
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
                pi_contract::ToolCallEvent {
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

        let interactive =
            Arc::new(crate::interactive::InteractiveSessionManager::from_daemon_runner(runner));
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
}
