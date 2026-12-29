use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use pi_channel_sdk::{
    ApprovalAction, ChannelLogLevel, ChannelPrincipal, InboundEnvelope, InboundKind, ReplyPolicy,
    ThreadKey,
};
use pi_daemon_store::{
    ApprovalResolution, DaemonError, DreamingState, PAIRING_CODE_TTL_MS, RemoteDeviceRole,
    RemotePairReport, build_remote_pairing_uri, memory::dreaming::load_dreaming_state,
};
use pi_rpc::jsonrpc::{
    CONTROL_PLANE_PROTOCOL_VERSION, HandshakeTracker, IncomingJsonRpc, InitializeResult,
    JsonRpcError, JsonRpcErrorCode, JsonRpcId, PeerInfo, RuntimeMode,
    encode_cancel_request_ndjson, encode_error_ndjson, encode_request_ndjson,
    encode_success_ndjson, map_jsonrpc_to_rpc_command, parse_incoming_jsonrpc,
    parse_permission_response_value, rpc_data_to_jsonrpc_result, wire_error_to_jsonrpc,
};
use pi_rpc::queue::BoundedCoalescingQueue;
use pi_rpc::schema::{
    RpcCommand, RpcData, RpcErrorCode, RpcEventFrame, RpcPermissionDecision,
    RpcSessionDescriptor, RpcStreamEvent, RpcWireError,
};
use pi_rpc::v1_compat::RpcProtocolMode;
use serde_json::value::RawValue;
use serde_json::{Value, json};
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::sync::broadcast;
use uuid::Uuid;

use super::protocol::{
    DaemonPairReport, DaemonReloadReport, DaemonStatusReport, DaemonSteerReport,
    read_bounded_ndjson_line,
};
use crate::interactive::{
    CreateInteractiveSessionRequest, InteractiveSessionManager, SessionBroadcastHub,
    SessionHubEvent, SubscribePlan,
};
use crate::runtime::{EngineSharedState, log_daemon_event};

fn daemon_error_to_jsonrpc(err: DaemonError) -> JsonRpcError {
    match err {
        DaemonError::PermissionDenied(msg) => {
            JsonRpcError::new(JsonRpcErrorCode::PermissionDenied, msg)
        }
        DaemonError::InsecurePath(msg) => {
            JsonRpcError::new(JsonRpcErrorCode::PermissionDenied, msg)
                .with_details(json!({ "daemonError": "insecure_path" }))
        }
        DaemonError::InvalidInput(msg) => JsonRpcError::new(JsonRpcErrorCode::InvalidParams, msg),
        DaemonError::FatalStorage(msg) => JsonRpcError::new(JsonRpcErrorCode::InternalError, msg)
            .with_details(json!({ "daemonError": "fatal_storage" })),
        DaemonError::TransientStorage(msg) => {
            JsonRpcError::new(JsonRpcErrorCode::InternalError, msg)
                .with_details(json!({ "daemonError": "transient_storage" }))
        }
        other => JsonRpcError::new(JsonRpcErrorCode::InternalError, other.to_string()),
    }
}

fn daemon_error_to_rpc(err: DaemonError) -> RpcWireError {
    let code = match &err {
        DaemonError::PermissionDenied(_) => RpcErrorCode::PermissionDenied,
        DaemonError::InvalidInput(_) => RpcErrorCode::InvalidCommand,
        _ => RpcErrorCode::Internal,
    };
    RpcWireError::new(code, err.to_string())
}

fn interactive_manager(state: &EngineSharedState) -> Option<Arc<InteractiveSessionManager>> {
    state
        .interactive_sessions
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
}

pub(in crate::runtime) async fn handle_ipc_connection(
    stream: UnixStream,
    state: Arc<EngineSharedState>,
) -> Result<(), DaemonError> {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    let out_queue = BoundedCoalescingQueue::with_default_budget();
    let writer_queue = Arc::clone(&out_queue);
    let writer_task = tokio::spawn(async move {
        while let Some(items) = writer_queue.recv_batch(128).await {
            let mut batch = Vec::new();
            for item in items {
                if let Ok((bytes, _)) = item.into_wire_bytes_with_mode(RpcProtocolMode::JsonRpc) {
                    batch.extend_from_slice(&bytes);
                }
            }
            if batch.is_empty() {
                continue;
            }
            if write_half.write_all(&batch).await.is_err() {
                writer_queue.close();
                break;
            }
            if write_half.flush().await.is_err() {
                writer_queue.close();
                break;
            }
        }
    });

    let handshake = Arc::new(HandshakeTracker::new());
    let conn_actor = format!("ipc:{}", Uuid::now_v7());
    let active_subscriptions: Arc<
        tokio::sync::Mutex<HashMap<String, tokio::task::JoinHandle<()>>>,
    > = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
    let mut in_flight: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();
    let mut stop_requested = false;

    loop {
        let line = tokio::select! {
            () = state.stop_signal.wait() => break,
            Some(_) = in_flight.join_next(), if !in_flight.is_empty() => continue,
            res = read_bounded_ndjson_line(&mut reader) => match res {
                Ok(Some(line)) => line,
                Ok(None) => break,
                Err(err) => {
                    let rpc_err = JsonRpcError::new(JsonRpcErrorCode::ParseError, err.to_string());
                    if let Ok(bytes) = encode_error_ndjson(None, &rpc_err) {
                        let _ = out_queue.enqueue_raw(bytes, None).await;
                    }
                    break;
                }
            },
        };

        match parse_incoming_jsonrpc(line.as_bytes()) {
            IncomingJsonRpc::Invalid { id, error } => {
                if let Ok(bytes) = encode_error_ndjson(id.as_ref(), &error)
                    && out_queue.enqueue_raw(bytes, None).await.is_err()
                {
                    break;
                }
            }
            IncomingJsonRpc::UnmatchedErrorResponse(_) => {}
            IncomingJsonRpc::Notification(_) => {
                // `initialized`, `$/cancelRequest`, or client notifications require no reply.
            }
            IncomingJsonRpc::Response { id, result } => {
                if handshake.is_initialized() {
                    route_client_server_request_response(&state, &id, result, &conn_actor).await;
                }
            }
            IncomingJsonRpc::Request(req) => {
                let req_id = req.id.clone();
                if handshake.is_initialized() && req.method == "session/subscribe" {
                    if !handle_ipc_subscribe_session(
                        &req_id,
                        &req.params,
                        &state,
                        &out_queue,
                        &active_subscriptions,
                        &conn_actor,
                    )
                    .await
                    {
                        break;
                    }
                    continue;
                }

                let run_inline = !handshake.is_initialized()
                    || matches!(
                        req.method.as_str(),
                        "initialize" | "daemon/stop" | "session/unsubscribe"
                    );
                if run_inline {
                    let is_stop = req.method == "daemon/stop";
                    let outcome = dispatch_jsonrpc_ipc_request(
                        &handshake,
                        req.method.as_str(),
                        &req.params,
                        &state,
                        &out_queue,
                        &active_subscriptions,
                        &conn_actor,
                    )
                    .await;

                    let is_ok = outcome.is_ok();
                    let bytes_res = match outcome {
                        Ok(val) => encode_success_ndjson(&req_id, &val),
                        Err(err) => encode_error_ndjson(Some(&req_id), &err),
                    };
                    if let Ok(bytes) = bytes_res
                        && out_queue.enqueue_raw(bytes, None).await.is_err()
                    {
                        break;
                    }
                    if is_stop && is_ok {
                        stop_requested = true;
                        break;
                    }
                } else {
                    let handshake_clone = Arc::clone(&handshake);
                    let state_clone = Arc::clone(&state);
                    let out_clone = Arc::clone(&out_queue);
                    let subs_clone = Arc::clone(&active_subscriptions);
                    let actor_clone = conn_actor.clone();
                    in_flight.spawn(async move {
                        let outcome = dispatch_jsonrpc_ipc_request(
                            &handshake_clone,
                            req.method.as_str(),
                            &req.params,
                            &state_clone,
                            &out_clone,
                            &subs_clone,
                            &actor_clone,
                        )
                        .await;
                        let bytes_res = match outcome {
                            Ok(val) => encode_success_ndjson(&req_id, &val),
                            Err(err) => encode_error_ndjson(Some(&req_id), &err),
                        };
                        if let Ok(bytes) = bytes_res {
                            let _ = out_clone.enqueue_raw(bytes, None).await;
                        }
                    });
                }
            }
        }
    }

    if !stop_requested && !in_flight.is_empty() {
        let _ = tokio::time::timeout(Duration::from_millis(500), async {
            while in_flight.join_next().await.is_some() {}
        })
        .await;
    }
    in_flight.abort_all();
    {
        let mut subs = active_subscriptions.lock().await;
        for (_, task) in subs.drain() {
            task.abort();
        }
    }
    out_queue.close();
    let _ = writer_task.await;
    if stop_requested {
        state.stop_handle.abort();
        state.wake_notify.notify_waiters();
    }
    Ok(())
}

async fn route_client_server_request_response(
    state: &Arc<EngineSharedState>,
    id: &JsonRpcId,
    result: Result<Value, JsonRpcError>,
    actor: &str,
) {
    let Some(mgr) = interactive_manager(state) else {
        return;
    };
    let id_key = id.as_key_str();
    let Some((entry, kind)) = mgr.find_session_with_pending_interaction(id_key.as_ref()).await
    else {
        return;
    };

    match kind {
        "permission_response" => {
            let decision = match result {
                Ok(ref val) => parse_permission_response_value(val),
                Err(err) => RpcPermissionDecision::Deny {
                    reason: Some(err.message),
                },
            };
            let payload = build_v1_permission_response_payload(id_key.as_ref(), decision);
            let _ = entry.send_rpc_raw(payload, actor);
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
            let _ = entry.send_rpc_raw(payload, actor);
        }
        _ => {}
    }
}

fn build_v1_permission_response_payload(id: &str, decision: RpcPermissionDecision) -> Value {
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

pub(crate) async fn enqueue_hub_raw_as_jsonrpc(
    out_queue: &BoundedCoalescingQueue,
    session_id: &Arc<str>,
    epoch: u64,
    seq: u64,
    raw: &RawValue,
) -> Result<(), String> {
    if let Ok(val) = serde_json::from_str::<Value>(raw.get()) {
        match val.get("type").and_then(Value::as_str) {
            Some("permission_request") => {
                if let Some(req_id) = val.get("id").and_then(Value::as_str).filter(|s| !s.is_empty())
                {
                    let tool_name = val
                        .get("toolName")
                        .and_then(Value::as_str)
                        .unwrap_or("tool");
                    let summary = val
                        .get("summary")
                        .and_then(Value::as_str)
                        .unwrap_or(tool_name);
                    let bytes = encode_request_ndjson(
                        &JsonRpcId::from(req_id),
                        "permission/request",
                        &json!({
                            "sessionId": session_id.as_ref(),
                            "epoch": epoch,
                            "seq": seq,
                            "toolName": tool_name,
                            "summary": summary,
                            "payload": val,
                        }),
                    )
                    .map_err(|e| e.to_string())?;
                    return out_queue.enqueue_raw(bytes, None).await;
                }
            }
            Some("extension_ui_request") => {
                let dialog_method = val.get("method").and_then(Value::as_str).unwrap_or("dialog");
                if matches!(dialog_method, "select" | "confirm" | "input" | "editor")
                    && let Some(req_id) =
                        val.get("id").and_then(Value::as_str).filter(|s| !s.is_empty())
                {
                    let bytes = encode_request_ndjson(
                        &JsonRpcId::from(req_id),
                        "ui/request",
                        &json!({
                            "sessionId": session_id.as_ref(),
                            "epoch": epoch,
                            "seq": seq,
                            "dialogMethod": dialog_method,
                            "payload": val,
                        }),
                    )
                    .map_err(|e| e.to_string())?;
                    return out_queue.enqueue_raw(bytes, None).await;
                }
            }
            _ => {}
        }
    }

    if let Some(frame) = SessionBroadcastHub::decode_v2_event_frame(session_id, epoch, seq, raw) {
        out_queue.enqueue_event(frame).await?;
    }
    Ok(())
}

async fn dispatch_jsonrpc_ipc_request(
    handshake: &HandshakeTracker,
    method: &str,
    params: &Value,
    state: &Arc<EngineSharedState>,
    out_queue: &Arc<BoundedCoalescingQueue>,
    active_subscriptions: &Arc<tokio::sync::Mutex<HashMap<String, tokio::task::JoinHandle<()>>>>,
    conn_actor: &str,
) -> Result<Value, JsonRpcError> {
    if method == "initialize" {
        handshake.complete_initialize()?;
        let js_plugin_host =
            interactive_manager(state).is_some_and(|mgr| mgr.has_js_plugin_host());
        let res = InitializeResult {
            protocol_version: CONTROL_PLANE_PROTOCOL_VERSION,
            server_info: PeerInfo {
                name: "pi-daemon".to_owned(),
                version: env!("CARGO_PKG_VERSION").to_owned(),
            },
            runtime_mode: RuntimeMode::Daemon,
            default_session_id: None,
            capabilities: json!({
                "multiplexedSessions": true,
                "daemonControl": true,
                "bidirectionalRequests": true,
                "jsPluginHost": js_plugin_host,
            }),
        };
        return serde_json::to_value(res)
            .map_err(|err| JsonRpcError::new(JsonRpcErrorCode::InternalError, err.to_string()));
    }

    handshake.require_initialized()?;

    if method == "ping" {
        return Ok(json!({
            "pong": true,
            "ts": params.get("ts").cloned().unwrap_or(Value::Null),
            "serverTs": pi_core::time::unix_timestamp_ms(),
        }));
    }

    if method.starts_with("daemon/") {
        return dispatch_daemon_namespace(method, params, state, conn_actor)
            .await
            .map_err(daemon_error_to_jsonrpc);
    }

    if method == "session/create" {
        let Some(mgr) = interactive_manager(state) else {
            return Err(JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                "interactive session manager is not attached to this daemon",
            ));
        };
        let permission_mode = match params.get("permissionMode") {
            None | Some(Value::Null) => None,
            Some(v) => {
                let raw = v.as_str().ok_or_else(|| {
                    JsonRpcError::new(
                        JsonRpcErrorCode::InvalidParams,
                        "`permissionMode` must be a string",
                    )
                })?;
                Some(
                    raw.parse::<pi_daemon_store::OwnerPermissionMode>()
                        .map_err(|e| JsonRpcError::new(JsonRpcErrorCode::InvalidParams, e.to_string()))?,
                )
            }
        };
        let cwd_path = params
            .get("cwd")
            .and_then(Value::as_str)
            .map(PathBuf::from)
            .unwrap_or_else(|| mgr.base_config().cwd.clone());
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
        let session_kind: crate::interactive::SessionKind = params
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
        let ephemeral = params
            .get("ephemeral")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let extensions: Vec<PathBuf> = params
            .get("extensions")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty()))
                    .map(PathBuf::from)
                    .collect()
            })
            .unwrap_or_default();

        let entry = mgr
            .create_session(CreateInteractiveSessionRequest {
                cwd: cwd_path,
                workspace_preset,
                additional_directories,
                permission_mode,
                model,
                session_kind,
                parent_session_id,
                ephemeral,
                extensions,
            })
            .await
            .map_err(daemon_error_to_jsonrpc)?;
        return Ok(json!({
            "sessionId": entry.session_id(),
            "epoch": entry.hub().epoch(),
            "seq": entry.hub().current_seq(),
        }));
    }

    if method == "session/list" {
        let profile = params.get("profile").and_then(Value::as_str);
        if profile == Some("background") {
            let now_ms = pi_core::time::unix_timestamp_ms();
            let sessions = state
                .host
                .list_sessions(now_ms)
                .await
                .map_err(daemon_error_to_jsonrpc)?;
            return Ok(json!({ "sessions": sessions }));
        }
        let include_stats = params
            .get("includeStats")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let limit = params
            .get("limit")
            .and_then(Value::as_u64)
            .map(|n| n as usize);
        let mut workspace_filters: Vec<PathBuf> = params
            .get("workspaces")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty()))
                    .map(|s| std::fs::canonicalize(s).unwrap_or_else(|_| PathBuf::from(s)))
                    .collect()
            })
            .unwrap_or_default();
        if let Some(cwd_str) = params
            .get("cwd")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            workspace_filters.push(
                std::fs::canonicalize(cwd_str).unwrap_or_else(|_| PathBuf::from(cwd_str)),
            );
        }

        if profile == Some("interactive") || include_stats || !workspace_filters.is_empty() || limit.is_some() {
            let now_ms = pi_core::time::unix_timestamp_ms();
            let mut entries = if let Some(mgr) = interactive_manager(state) {
                mgr.list_unified_sessions_filtered(now_ms, &workspace_filters, limit)
                    .await
                    .map_err(daemon_error_to_jsonrpc)?
            } else {
                Vec::new()
            };
            if profile == Some("interactive") {
                entries.retain(|item| item.profile == crate::interactive::SessionProfile::Interactive);
            }
            if !workspace_filters.is_empty() {
                entries.retain(|item| {
                    let canon = std::fs::canonicalize(&item.cwd).unwrap_or_else(|_| item.cwd.clone());
                    workspace_filters.iter().any(|ws| ws == &canon)
                });
            }
            if let Some(max) = limit
                && max > 0
            {
                entries.truncate(max);
            }
            let sessions: Vec<Value> = entries
                .into_iter()
                .map(|item| {
                    let mut obj = json!({
                        "sessionId": item.session_id,
                        "name": item.title.clone().or_else(|| item.first_user_message.clone()),
                        "title": item.title,
                        "firstUserMessage": item.first_user_message,
                        "cwd": item.cwd.to_string_lossy(),
                        "workspacePreset": item.workspace_preset,
                        "isIdle": !item.is_running,
                        "isRunning": item.is_running,
                        "activeSubscribers": item.active_subscribers,
                        "pendingApprovals": item.pending_approvals,
                        "updatedAtMs": item.updated_at_ms,
                        "profile": item.profile,
                    });
                    if include_stats {
                        obj["messageCount"] = json!(item.message_count);
                        obj["sizeBytes"] = json!(item.size_bytes);
                        obj["storageKind"] = json!(item.storage_kind);
                        obj["isWorktree"] = json!(item.is_worktree);
                    }
                    obj
                })
                .collect();
            return Ok(json!({ "sessions": sessions }));
        }

        let data = dispatch_daemon_session_command(
            None,
            RpcCommand::ListSessions {},
            state,
            out_queue,
            active_subscriptions,
            conn_actor,
        )
        .await
        .map_err(wire_error_to_jsonrpc)?;
        return Ok(rpc_data_to_jsonrpc_result(data));
    }

    if method == "session/getSummary" {
        let Some(mgr) = interactive_manager(state) else {
            return Err(JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                "interactive session manager is not attached to this daemon",
            ));
        };
        let Some(session_id) = params
            .get("sessionId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Err(JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                "`session/getSummary` requires non-empty `sessionId`",
            ));
        };
        let now_ms = pi_core::time::unix_timestamp_ms();
        return match mgr
            .get_session_summary(session_id, now_ms)
            .await
            .map_err(daemon_error_to_jsonrpc)?
        {
            Some(item) => Ok(json!({
                "found": true,
                "sessionId": item.session_id,
                "cwd": item.cwd.to_string_lossy(),
                "name": item.title.clone().or_else(|| item.first_user_message.clone()),
                "title": item.title,
                "firstUserMessage": item.first_user_message,
                "updatedAtMs": item.updated_at_ms,
                "messageCount": item.message_count,
                "sizeBytes": item.size_bytes,
                "isRunning": item.is_running,
                "pendingApprovals": item.pending_approvals,
                "storageKind": item.storage_kind,
                "isWorktree": item.is_worktree,
            })),
            None => Ok(json!({ "found": false, "sessionId": session_id })),
        };
    }

    if method == "session/search" {
        let Some(mgr) = interactive_manager(state) else {
            return Err(JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                "interactive session manager is not attached to this daemon",
            ));
        };
        let Some(query) = params
            .get("query")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Err(JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                "`session/search` requires non-empty `query`",
            ));
        };
        let mut workspaces: Vec<PathBuf> = params
            .get("workspaces")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty()))
                    .map(PathBuf::from)
                    .collect()
            })
            .unwrap_or_default();
        if let Some(cwd_str) = params
            .get("cwd")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            workspaces.push(PathBuf::from(cwd_str));
        }
        let req = crate::interactive::InteractiveSessionSearchRequest {
            query: query.to_owned(),
            regex: params.get("regex").and_then(Value::as_bool).unwrap_or(false),
            case_sensitive: params
                .get("caseSensitive")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            role: params
                .get("role")
                .and_then(Value::as_str)
                .map(str::to_owned),
            workspaces,
            limit: params
                .get("limit")
                .and_then(Value::as_u64)
                .map_or(50, |n| n as usize),
            max_lines_per_session: params
                .get("maxLinesPerSession")
                .and_then(Value::as_u64)
                .map_or(5, |n| n as usize),
        };
        let res = mgr
            .search_sessions(req)
            .await
            .map_err(daemon_error_to_jsonrpc)?;
        return serde_json::to_value(res)
            .map_err(|err| JsonRpcError::new(JsonRpcErrorCode::InternalError, err.to_string()));
    }

    if method == "session/setName" {
        let Some(mgr) = interactive_manager(state) else {
            return Err(JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                "interactive session manager is not attached to this daemon",
            ));
        };
        let Some(session_id) = params
            .get("sessionId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Err(JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                "`session/setName` requires non-empty `sessionId`",
            ));
        };
        let Some(name) = params.get("name").and_then(Value::as_str) else {
            return Err(JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                "`session/setName` requires string `name`",
            ));
        };
        mgr.rename_session_cold_or_live(session_id, name)
            .await
            .map_err(daemon_error_to_jsonrpc)?;
        return Ok(json!({}));
    }

    if method == "session/delete" {
        let Some(mgr) = interactive_manager(state) else {
            return Err(JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                "interactive session manager is not attached to this daemon",
            ));
        };
        let Some(session_id) = params
            .get("sessionId")
            .or_else(|| params.get("locator"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Err(JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                "`session/delete` requires `sessionId` or `locator`",
            ));
        };
        let deleted = mgr
            .delete_session(session_id)
            .await
            .map_err(daemon_error_to_jsonrpc)?;
        return Ok(json!({ "deleted": deleted }));
    }

    if method == "tree/fork" || method == "tree/clone" {
        let Some(mgr) = interactive_manager(state) else {
            return Err(JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                "interactive session manager is not attached to this daemon",
            ));
        };
        let Some(session_id) = params
            .get("sessionId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Err(JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                format!("`{method}` requires non-empty `sessionId`"),
            ));
        };
        let entry_id = if method == "tree/fork" {
            let Some(eid) = params
                .get("entryId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                return Err(JsonRpcError::new(
                    JsonRpcErrorCode::InvalidParams,
                    "`tree/fork` requires non-empty `entryId`",
                ));
            };
            Some(eid)
        } else {
            None
        };
        let extensions: Vec<PathBuf> = params
            .get("extensions")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty()))
                    .map(PathBuf::from)
                    .collect()
            })
            .unwrap_or_default();
        let forked = mgr
            .fork_or_clone_session(session_id, entry_id, &extensions)
            .await
            .map_err(daemon_error_to_jsonrpc)?;
        return serde_json::to_value(forked)
            .map_err(|err| JsonRpcError::new(JsonRpcErrorCode::InternalError, err.to_string()));
    }

    // Background-rich returns for `turn/steer`, `turn/abort`, and `session/releaseLease`
    // so both `DaemonIpcClient` and `RpcClientSessionPort` share the exact same methods.
    if let Some(target_id) = params
        .get("sessionId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let is_live_interactive = if let Some(mgr) = interactive_manager(state) {
            mgr.get_live_session(target_id).await.is_some()
        } else {
            false
        };
        if !is_live_interactive {
            let now_ms = pi_core::time::unix_timestamp_ms();
            match method {
                "turn/steer" => {
                    let message = params
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .trim();
                    if message.is_empty() {
                        return Err(JsonRpcError::new(
                            JsonRpcErrorCode::InvalidParams,
                            "steer text must not be empty",
                        ));
                    }
                    let (session_id, thread, steered_live) = state
                        .host
                        .steer_or_resolve_idle_session(target_id, message)
                        .await
                        .map_err(daemon_error_to_jsonrpc)?;
                    let queued_inbox_receipt_id = if steered_live {
                        None
                    } else {
                        let envelope = InboundEnvelope::new(
                            thread.clone(),
                            ChannelPrincipal::new("cli:owner").with_verified_owner(true),
                            InboundKind::Prompt {
                                text: message.to_owned(),
                                attachments: Vec::new(),
                                workspace_hint: None,
                                reply_policy: ReplyPolicy::Conversational,
                            },
                        );
                        let outcome = state
                            .inbox
                            .admit_trusted(envelope, now_ms)
                            .map_err(daemon_error_to_jsonrpc)?;
                        state.wake_notify.notify_one();
                        outcome.receipt_id().map(str::to_owned)
                    };
                    return serde_json::to_value(DaemonSteerReport {
                        session_id,
                        thread,
                        steered_live_run: steered_live,
                        queued_inbox_receipt_id,
                    })
                    .map_err(|e| JsonRpcError::new(JsonRpcErrorCode::InternalError, e.to_string()));
                }
                "turn/abort" => {
                    let (session_id, was_running) = state
                        .host
                        .interrupt_session(target_id)
                        .await
                        .map_err(daemon_error_to_jsonrpc)?;
                    return Ok(json!({
                        "sessionId": session_id,
                        "wasRunning": was_running,
                    }));
                }
                "session/releaseLease" => {
                    let release = state
                        .host
                        .release_session_lease(target_id)
                        .await
                        .map_err(daemon_error_to_jsonrpc)?;
                    let storage_key = release.session_jsonl_path.to_string_lossy().into_owned();
                    let mut val = serde_json::to_value(&release).map_err(|e| {
                        JsonRpcError::new(JsonRpcErrorCode::InternalError, e.to_string())
                    })?;
                    if let Some(obj) = val.as_object_mut() {
                        obj.insert("storageKey".to_owned(), Value::String(storage_key));
                    }
                    return Ok(val);
                }
                _ => {}
            }
        }
    }

    let Some((session_id, command)) = map_jsonrpc_to_rpc_command(method, params)? else {
        return Err(JsonRpcError::new(
            JsonRpcErrorCode::MethodNotFound,
            format!("unknown method `{method}`"),
        ));
    };

    let data = dispatch_daemon_session_command(
        session_id.as_deref(),
        command,
        state,
        out_queue,
        active_subscriptions,
        conn_actor,
    )
    .await
    .map_err(wire_error_to_jsonrpc)?;
    Ok(rpc_data_to_jsonrpc_result(data))
}

async fn dispatch_daemon_namespace(
    method: &str,
    params: &Value,
    state: &Arc<EngineSharedState>,
    conn_actor: &str,
) -> Result<Value, DaemonError> {
    let now_ms = pi_core::time::unix_timestamp_ms();
    match method {
        "daemon/status" => {
            let _ = state.host.evict_idle_sessions().await;
            let uptime_ms = u64::try_from(now_ms.saturating_sub(state.started_at_ms)).unwrap_or(0);
            let pending_list = state.approvals.list_pending_approvals(None, now_ms)?;
            let pending_approval_ids: Vec<String> = pending_list
                .iter()
                .map(|item| item.approval_id.clone())
                .collect();
            let webhook_listen_addr = state
                .options
                .webhook_channel
                .as_ref()
                .and_then(|wh| wh.local_addr())
                .or_else(|| {
                    let tracked = state.options.webhook_channels.as_ref()?;
                    let mut guard = tracked
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    guard.retain(|weak| weak.strong_count() > 0);
                    guard
                        .iter()
                        .rev()
                        .filter_map(std::sync::Weak::upgrade)
                        .find_map(|plugin| plugin.local_addr())
                });
            let remote_gateway = state
                .remote_gateway_info
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            let (permission_mode, permission_rules) =
                if let Some(ref cfg_lock) = state.options.permission_config {
                    let cfg = cfg_lock
                        .read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    (Some(cfg.mode), Some(cfg.rules.counts()))
                } else {
                    (None, None)
                };

            let status = DaemonStatusReport {
                pid: std::process::id(),
                started_at_ms: state.started_at_ms,
                uptime_ms,
                socket_path: state.socket_path.clone(),
                webhook_listen_addr,
                remote_gateway,
                channel_generation: state.channel_driver.generation(),
                active_channels: state.channel_driver.channel_ids(),
                channel_diagnostics: state.channel_driver.diagnostics(),
                inbox: state.inbox.queue_counts()?,
                pending_approvals: pending_list.len(),
                pending_approval_ids,
                active_in_memory_sessions: state.host.active_in_memory_session_count(),
                outbox: state.outbox.status_counts()?,
                default_owner_route: state.pairing.default_owner_route()?,
                permission_mode,
                permission_rules,
                dreaming: match state.host.dreaming_state()? {
                    Some(ds) => Some(ds),
                    None => Some(load_dreaming_state(state.inbox.store())?),
                },
            };
            serde_json::to_value(status).map_err(|e| DaemonError::InvalidInput(e.to_string()))
        }
        "daemon/reload" => {
            let _reload_guard = state.reload_lock.lock().await;
            let mut diagnostics = Vec::new();
            let reload_res: Result<(u64, Vec<String>), DaemonError> = async {
                let mut staged = if let Some(ref controller) = state.options.reload_controller {
                    Some(
                        controller
                            .stage_reload(&state.options.prepare_context)
                            .map_err(DaemonError::InvalidInput)?,
                    )
                } else {
                    None
                };
                let channel_generation = if let Some(factories) =
                    staged.as_mut().and_then(|s| s.channel_factories.take())
                {
                    state
                        .channel_driver
                        .swap_generation(
                            &state.options.prepare_context,
                            factories,
                            state.channel_runtime_context(),
                            state.options.channel_drain_timeout,
                        )
                        .await
                        .map_err(|err| DaemonError::InvalidInput(err.to_string()))?
                } else {
                    state.channel_driver.generation()
                };
                if let (Some(router), Some(next_signals)) = (
                    &state.options.signal_router,
                    staged.as_mut().and_then(|s| s.signal_config.take()),
                ) {
                    router.reload(next_signals);
                }
                if let Some(ref controller) = state.options.reload_controller {
                    controller.commit_reload();
                }
                diagnostics.extend(state.host.reload_host().await?);
                diagnostics.extend(
                    state
                        .channel_driver
                        .diagnostics()
                        .into_iter()
                        .filter(|d| d.generation == channel_generation)
                        .map(|d| format!("[{}] {}", d.channel_id, d.message)),
                );
                Ok((channel_generation, state.channel_driver.channel_ids()))
            }
            .await;

            match reload_res {
                Ok((channel_generation, active_channels)) => {
                    log_daemon_event(
                        &state.options.log_writer,
                        ChannelLogLevel::Info,
                        "daemon.lifecycle",
                        &format!(
                            "daemon generation reloaded (channel_generation={channel_generation}, active_channels=[{}])",
                            active_channels.join(",")
                        ),
                    );
                    serde_json::to_value(DaemonReloadReport {
                        channel_generation,
                        active_channels,
                        diagnostics,
                    })
                    .map_err(|e| DaemonError::InvalidInput(e.to_string()))
                }
                Err(err) => {
                    log_daemon_event(
                        &state.options.log_writer,
                        ChannelLogLevel::Warn,
                        "daemon.lifecycle",
                        &format!(
                            "daemon generation reload failed; previous generation preserved: {err}"
                        ),
                    );
                    Err(err)
                }
            }
        }
        "daemon/stop" => Ok(json!({ "stopping": true })),
        "daemon/pair" => {
            if params.get("remote").and_then(Value::as_bool) == Some(true) {
                let role: RemoteDeviceRole = match params.get("role") {
                    None | Some(Value::Null) => RemoteDeviceRole::Owner,
                    Some(v) => serde_json::from_value(v.clone()).map_err(|err| {
                        DaemonError::InvalidInput(format!("invalid remote device role: {err}"))
                    })?,
                };
                let issued = state.remote_auth.issue_pairing_code(role, now_ms)?;
                let remote_gateway = state
                    .remote_gateway_info
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone();
                let pairing_uri = build_remote_pairing_uri(
                    &issued.host_id,
                    &issued.code,
                    issued.expires_at_ms,
                    remote_gateway.as_ref(),
                );
                log_daemon_event(
                    &state.options.log_writer,
                    ChannelLogLevel::Info,
                    "daemon.remote_auth",
                    &format!(
                        "issued 6-digit remote device pairing code (role={}, expires_at_ms={})",
                        issued.role.as_str(),
                        issued.expires_at_ms
                    ),
                );
                return serde_json::to_value(RemotePairReport {
                    host_id: issued.host_id,
                    code: issued.code,
                    role: issued.role,
                    issued_at_ms: issued.issued_at_ms,
                    expires_at_ms: issued.expires_at_ms,
                    remote_gateway,
                    pairing_uri,
                })
                .map_err(|e| DaemonError::InvalidInput(e.to_string()));
            }

            let list = params.get("list").and_then(Value::as_bool).unwrap_or(false);
            let target_channel = params
                .get("channelId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let mut issued_code = None;
            let mut expires_at_ms = None;
            if !list {
                let ch = target_channel.as_deref().ok_or_else(|| {
                    DaemonError::InvalidInput(
                        "channel_id is required to issue a 6-digit pairing code (or pass --list)"
                            .to_owned(),
                    )
                })?;
                let code = state.pairing.issue_code(ch, now_ms)?;
                issued_code = Some(code);
                expires_at_ms = Some(now_ms.saturating_add(PAIRING_CODE_TTL_MS));
            }
            serde_json::to_value(DaemonPairReport {
                channel_id: target_channel,
                issued_code,
                expires_at_ms,
                default_owner_route: state.pairing.default_owner_route()?,
                owner_pairings: state.pairing.list_owner_pairings()?,
            })
            .map_err(|e| DaemonError::InvalidInput(e.to_string()))
        }
        "daemon/approve" => {
            let approval_id = params
                .get("approvalId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| DaemonError::InvalidInput("missing `approvalId`".to_owned()))?;
            let actor_id = params
                .get("actorId")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let session_wide = params
                .get("sessionWide")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let rule = params
                .get("rule")
                .and_then(Value::as_str)
                .map(str::to_owned);

            if let Some(mgr) = interactive_manager(state)
                && let Some((entry, "permission_response")) =
                    mgr.find_session_with_pending_interaction(approval_id).await
            {
                let dec = if rule.is_some() {
                    RpcPermissionDecision::AllowAlways { rule }
                } else if session_wide {
                    RpcPermissionDecision::AllowSession
                } else {
                    RpcPermissionDecision::AllowOnce
                };
                entry
                    .send_rpc_raw(
                        build_v1_permission_response_payload(approval_id, dec),
                        conn_actor,
                    )
                    .map_err(crate::interactive::mux_err_to_daemon)?;
                return Ok(json!({ "resolved": true }));
            }

            if let Some(ref rule_str) = rule
                && let Some(ref persister) = state.options.rule_persister
            {
                let _ = persister(rule_str);
            }
            let (resolution, wake_receipt_id) = resolve_and_wake_approval(
                state,
                approval_id,
                if session_wide {
                    ApprovalAction::ApproveForSession
                } else {
                    ApprovalAction::Approve
                },
                actor_id,
                now_ms,
            )?;
            Ok(json!({
                "resolution": resolution,
                "wakeReceiptId": wake_receipt_id,
            }))
        }
        "daemon/reject" => {
            let approval_id = params
                .get("approvalId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| DaemonError::InvalidInput("missing `approvalId`".to_owned()))?;
            let reason = params
                .get("reason")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let actor_id = params
                .get("actorId")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let wake = params.get("wake").and_then(Value::as_bool).unwrap_or(true);

            if let Some(mgr) = interactive_manager(state)
                && let Some((entry, "permission_response")) =
                    mgr.find_session_with_pending_interaction(approval_id).await
            {
                let dec = if wake {
                    RpcPermissionDecision::Deny { reason }
                } else {
                    RpcPermissionDecision::Dismiss { reason }
                };
                entry
                    .send_rpc_raw(
                        build_v1_permission_response_payload(approval_id, dec),
                        conn_actor,
                    )
                    .map_err(crate::interactive::mux_err_to_daemon)?;
                return Ok(json!({ "resolved": true }));
            }

            let (resolution, wake_receipt_id) = if wake {
                resolve_and_wake_approval(
                    state,
                    approval_id,
                    ApprovalAction::Reject { reason },
                    actor_id,
                    now_ms,
                )?
            } else {
                let res = resolve_approval_silently(
                    state,
                    approval_id,
                    ApprovalAction::Reject { reason },
                    actor_id,
                    now_ms,
                )?;
                (res, None)
            };
            Ok(json!({
                "resolution": resolution,
                "wakeReceiptId": wake_receipt_id,
            }))
        }
        "daemon/revise" => {
            let approval_id = params
                .get("approvalId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| DaemonError::InvalidInput("missing `approvalId`".to_owned()))?;
            let instruction = params
                .get("instruction")
                .and_then(Value::as_str)
                .ok_or_else(|| DaemonError::InvalidInput("missing `instruction`".to_owned()))?
                .to_owned();
            let actor_id = params
                .get("actorId")
                .and_then(Value::as_str)
                .map(str::to_owned);

            if let Some(mgr) = interactive_manager(state)
                && let Some((entry, "permission_response")) =
                    mgr.find_session_with_pending_interaction(approval_id).await
            {
                entry
                    .send_rpc_raw(
                        build_v1_permission_response_payload(
                            approval_id,
                            RpcPermissionDecision::Revise { instruction },
                        ),
                        conn_actor,
                    )
                    .map_err(crate::interactive::mux_err_to_daemon)?;
                return Ok(json!({ "resolved": true }));
            }

            let (resolution, wake_receipt_id) = resolve_and_wake_approval(
                state,
                approval_id,
                ApprovalAction::Revise { instruction },
                actor_id,
                now_ms,
            )?;
            Ok(json!({
                "resolution": resolution,
                "wakeReceiptId": wake_receipt_id,
            }))
        }
        "daemon/handoff" => {
            let session_id_or_path = params
                .get("sessionIdOrPath")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    DaemonError::InvalidInput("missing `sessionIdOrPath`".to_owned())
                })?;
            let thread: ThreadKey = serde_json::from_value(
                params.get("thread").cloned().unwrap_or(Value::Null),
            )
            .map_err(|e| DaemonError::InvalidInput(format!("invalid `thread`: {e}")))?;
            let report = state
                .host
                .handoff_session(&thread, session_id_or_path)
                .await?;
            serde_json::to_value(report).map_err(|e| DaemonError::InvalidInput(e.to_string()))
        }
        "daemon/listWorktrees" => {
            let worktrees = state.host.list_worktrees()?;
            Ok(json!({ "worktrees": worktrees }))
        }
        "daemon/pruneWorktrees" => {
            let max_idle_ms = params
                .get("maxIdleMs")
                .and_then(Value::as_i64)
                .ok_or_else(|| DaemonError::InvalidInput("missing `maxIdleMs`".to_owned()))?;
            let pruned = state.host.prune_worktrees(max_idle_ms)?;
            Ok(json!({ "pruned": pruned }))
        }
        "daemon/dreamTrigger" => {
            let force = params
                .get("force")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let focus = params
                .get("focus")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let dry_run = params
                .get("dryRun")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let mut report = state
                .host
                .run_dream_with_options(force, focus, dry_run, now_ms)
                .await?;
            if state.host.dreaming_state()?.is_none() && report.state == DreamingState::default() {
                report.state = load_dreaming_state(state.inbox.store())?;
            }
            log_daemon_event(
                &state.options.log_writer,
                ChannelLogLevel::Info,
                "daemon.dream",
                &format!(
                    "manual dream finished (force={force}, dry_run={dry_run}, status={:?}, reviewed_sessions={}, pruned_checkpoints={})",
                    report.status, report.reviewed_sessions, report.pruned_checkpoints
                ),
            );
            serde_json::to_value(report).map_err(|e| DaemonError::InvalidInput(e.to_string()))
        }
        "daemon/dreamStatus" => {
            let mut status = state.host.dream_status()?;
            if state.host.dreaming_state()?.is_none() && status.dreaming == DreamingState::default()
            {
                status.dreaming = load_dreaming_state(state.inbox.store())?;
            }
            serde_json::to_value(status).map_err(|e| DaemonError::InvalidInput(e.to_string()))
        }
        "daemon/dreamApply" => {
            let run_id = params
                .get("runId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| DaemonError::InvalidInput("missing `runId`".to_owned()))?;
            let report = state.host.dream_apply(run_id, now_ms).await?;
            serde_json::to_value(report).map_err(|e| DaemonError::InvalidInput(e.to_string()))
        }
        "daemon/dreamDiscard" => {
            let run_id = params
                .get("runId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| DaemonError::InvalidInput("missing `runId`".to_owned()))?;
            let report = state.host.dream_discard(run_id, now_ms).await?;
            serde_json::to_value(report).map_err(|e| DaemonError::InvalidInput(e.to_string()))
        }
        "daemon/dreamHistory" => {
            let revisions = state.host.dream_history()?;
            Ok(json!({ "revisions": revisions }))
        }
        "daemon/dreamRollback" => {
            let target_revision = params.get("targetRevision").and_then(Value::as_u64);
            let report = state.host.dream_rollback(target_revision, now_ms).await?;
            serde_json::to_value(report).map_err(|e| DaemonError::InvalidInput(e.to_string()))
        }
        "daemon/listSignals" => {
            let signals = match state.options.signal_router {
                Some(ref router) => router.list_rule_statuses(now_ms)?,
                None => Vec::new(),
            };
            Ok(json!({ "signals": signals }))
        }
        "daemon/setSignalPaused" => {
            let rule_id = params
                .get("ruleId")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .trim();
            if rule_id.is_empty() {
                return Err(DaemonError::InvalidInput(
                    "signal rule_id must not be empty".to_owned(),
                ));
            }
            let paused = params
                .get("paused")
                .and_then(Value::as_bool)
                .ok_or_else(|| DaemonError::InvalidInput("missing `paused`".to_owned()))?;
            let Some(ref router) = state.options.signal_router else {
                return Err(DaemonError::InvalidInput(format!(
                    "unknown signal rule `{rule_id}` (no signals.json loaded)"
                )));
            };
            let cfg = router.config_snapshot();
            if cfg.rule(rule_id).is_none() {
                return Err(DaemonError::InvalidInput(format!(
                    "unknown signal rule `{rule_id}`"
                )));
            }
            router.rule_store().set_paused(rule_id, paused, now_ms)?;
            let updated = router
                .list_rule_statuses(now_ms)?
                .into_iter()
                .find(|snap| snap.rule_id == rule_id)
                .ok_or_else(|| {
                    DaemonError::InvalidInput(format!("unknown signal rule `{rule_id}`"))
                })?;
            log_daemon_event(
                &state.options.log_writer,
                ChannelLogLevel::Info,
                "daemon.signals",
                &format!("set signal rule `{rule_id}` paused={paused}"),
            );
            Ok(json!({ "signal": updated }))
        }
        "daemon/listDevices" => {
            let include_revoked = params
                .get("includeRevoked")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let devices = state.remote_auth.list_devices(include_revoked)?;
            Ok(json!({ "devices": devices }))
        }
        "daemon/revokeDevice" => {
            let device_id = params
                .get("deviceId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| DaemonError::InvalidInput("missing `deviceId`".to_owned()))?;
            let revoked = state.remote_auth.revoke_device(device_id, now_ms)?;
            if revoked
                && let Some(ref ws_reg) = *state
                    .active_ws
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
            {
                ws_reg.revoke_device(device_id);
            }
            Ok(json!({
                "deviceId": device_id,
                "revoked": revoked,
            }))
        }
        other => Err(DaemonError::InvalidInput(format!(
            "unknown daemon method `{other}`"
        ))),
    }
}

fn resolve_and_wake_approval(
    state: &Arc<EngineSharedState>,
    approval_id: &str,
    action: ApprovalAction,
    actor_id: Option<String>,
    now_ms: i64,
) -> Result<(ApprovalResolution, Option<String>), DaemonError> {
    let actor = actor_id
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "cli:owner".to_owned());

    let (resolution, wake_receipt_id) = state.approvals.resolve_and_enqueue_ipc_wake(
        approval_id,
        action,
        &actor,
        |resolved_approval| {
            state
                .host
                .thread_for_session(&resolved_approval.session_id)
                .or_else(|| resolved_approval.thread.clone())
                .unwrap_or_else(|| {
                    ThreadKey::new("ipc", format!("session:{}", resolved_approval.session_id))
                })
        },
        now_ms,
    )?;

    state.publish_background_live_event(Arc::new(RpcEventFrame {
        session_id: Arc::from(resolution.approval.session_id.as_str()),
        epoch: 0,
        seq: 0,
        event: RpcStreamEvent::ApprovalResolved {
            approval: serde_json::to_value(&resolution.approval).unwrap_or(Value::Null),
        },
    }));
    state.wake_notify.notify_one();

    Ok((resolution, wake_receipt_id))
}

fn resolve_approval_silently(
    state: &Arc<EngineSharedState>,
    approval_id: &str,
    action: ApprovalAction,
    actor_id: Option<String>,
    now_ms: i64,
) -> Result<ApprovalResolution, DaemonError> {
    let actor = actor_id
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "cli:owner".to_owned());

    let resolution = state
        .approvals
        .resolve_approval(approval_id, action, &actor, now_ms)?;

    state.publish_background_live_event(Arc::new(RpcEventFrame {
        session_id: Arc::from(resolution.approval.session_id.as_str()),
        epoch: 0,
        seq: 0,
        event: RpcStreamEvent::ApprovalResolved {
            approval: serde_json::to_value(&resolution.approval).unwrap_or(Value::Null),
        },
    }));

    Ok(resolution)
}

async fn handle_ipc_subscribe_session(
    req_id: &JsonRpcId,
    params: &Value,
    state: &Arc<EngineSharedState>,
    out_queue: &Arc<BoundedCoalescingQueue>,
    active_subscriptions: &Arc<tokio::sync::Mutex<HashMap<String, tokio::task::JoinHandle<()>>>>,
    conn_actor: &str,
) -> bool {
    async fn send_res(
        out_queue: &BoundedCoalescingQueue,
        req_id: &JsonRpcId,
        outcome: Result<Value, JsonRpcError>,
    ) -> bool {
        let bytes_res = match outcome {
            Ok(val) => encode_success_ndjson(req_id, &val),
            Err(err) => encode_error_ndjson(Some(req_id), &err),
        };
        match bytes_res {
            Ok(bytes) => out_queue.enqueue_raw(bytes, None).await.is_ok(),
            Err(_) => true,
        }
    }

    let Some(target_id) = params
        .get("sessionId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return send_res(
            out_queue,
            req_id,
            Err(JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                "session/subscribe requires sessionId",
            )),
        )
        .await;
    };

    let explicit_epoch = params.get("epoch").and_then(Value::as_u64);
    let from_seq = params
        .get("fromSeqExclusive")
        .or_else(|| params.get("fromSeq"))
        .and_then(Value::as_u64);
    let extensions: Vec<PathBuf> = params
        .get("extensions")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty()))
                .map(PathBuf::from)
                .collect()
        })
        .unwrap_or_default();
    let now_ms = pi_core::time::unix_timestamp_ms();

    let resolved_interactive_entry = if let Some(mgr) = interactive_manager(state) {
        if let Some(live) = mgr.get_live_session(target_id).await {
            Some(live)
        } else {
            let is_background = state
                .host
                .list_sessions(now_ms)
                .await
                .ok()
                .is_some_and(|list| list.iter().any(|s| s.session_id == target_id));
            if is_background {
                None
            } else {
                match mgr
                    .open_or_get_session_with_extensions(target_id, &[], &extensions)
                    .await
                {
                    Ok(entry) => Some(entry),
                    Err(DaemonError::InvalidInput(_)) => None,
                    Err(err) => {
                        return send_res(out_queue, req_id, Err(daemon_error_to_jsonrpc(err)))
                            .await;
                    }
                }
            }
        }
    } else {
        None
    };

    if let Some(entry) = resolved_interactive_entry {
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
                (true, epoch, current_seq, snapshot_json, events, rx)
            }
            SubscribePlan::NeedSnapshot { rx, .. } => {
                let (snap_epoch, snap_seq, interactive_snap) = match entry.snapshot().await {
                    Ok(s) => s,
                    Err(err) => {
                        return send_res(
                            out_queue,
                            req_id,
                            Err(daemon_error_to_jsonrpc(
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

        if let Some(prev) = active_subscriptions.lock().await.remove(&resolved_id) {
            prev.abort();
        }
        // Enqueue the `session/subscribe` Response BEFORE spawning replay/live notifications!
        if !send_res(out_queue, req_id, Ok(result_val)).await {
            return false;
        }

        let out_clone = Arc::clone(out_queue);
        let stop_signal = state.stop_signal.clone();
        let entry_clone = Arc::clone(&entry);
        let my_actor = conn_actor.to_owned();
        let forward_task = tokio::spawn(async move {
            let _guard = sub_guard;
            for ev in replay_events {
                if enqueue_hub_raw_as_jsonrpc(&out_clone, &sid_arc, epoch, ev.seq, ev.raw.as_ref())
                    .await
                    .is_err()
                {
                    return;
                }
            }
            let mut last_sent_seq = seq;
            loop {
                tokio::select! {
                    () = stop_signal.wait() => break,
                    recv = rx.recv() => {
                        match recv {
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
                                if enqueue_hub_raw_as_jsonrpc(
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
                            Ok(SessionHubEvent::SessionClosed { .. }) => break,
                            Ok(SessionHubEvent::SessionParked { updated_at_ms, .. }) => {
                                if let Ok(bytes) = pi_rpc::jsonrpc::encode_notification_ndjson(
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
                }
            }
        });
        active_subscriptions
            .lock()
            .await
            .insert(resolved_id, forward_task);
        return true;
    }

    let mut snapshot = match state.host.session_snapshot_v2(target_id, now_ms).await {
        Ok(s) => s,
        Err(err) => {
            let rpc_err = wire_error_to_jsonrpc(RpcWireError::new(
                RpcErrorCode::SessionNotFound,
                err.to_string(),
            ));
            return send_res(out_queue, req_id, Err(rpc_err)).await;
        }
    };
    let resolved_id = snapshot.session_id.clone();
    let sid_arc: Arc<str> = Arc::from(resolved_id.as_str());
    let hub = state.background_hub_for_session(&resolved_id);
    let cursor_epoch = explicit_epoch.or_else(|| from_seq.map(|_| hub.epoch()));
    let plan = hub.subscribe_with_cursor(cursor_epoch, from_seq);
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
        } => {
            snapshot = match state
                .host
                .session_snapshot_v2(&resolved_id, pi_core::time::unix_timestamp_ms())
                .await
            {
                Ok(s) => s,
                Err(err) => {
                    let rpc_err = wire_error_to_jsonrpc(RpcWireError::new(
                        RpcErrorCode::SessionNotFound,
                        err.to_string(),
                    ));
                    return send_res(out_queue, req_id, Err(rpc_err)).await;
                }
            };
            let post_seq = hub.current_seq().max(current_seq);
            (false, epoch, post_seq, Vec::new(), rx)
        }
    };
    snapshot.epoch = epoch;
    snapshot.seq = seq;
    let snapshot_json = match serde_json::to_value(&snapshot) {
        Ok(v) => v,
        Err(err) => {
            return send_res(
                out_queue,
                req_id,
                Err(JsonRpcError::new(
                    JsonRpcErrorCode::InternalError,
                    format!("failed to serialize session snapshot: {err}"),
                )),
            )
            .await;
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

    if let Some(prev) = active_subscriptions.lock().await.remove(&resolved_id) {
        prev.abort();
    }
    if !send_res(out_queue, req_id, Ok(result_val)).await {
        return false;
    }

    let out_clone = Arc::clone(out_queue);
    let stop_signal = state.stop_signal.clone();
    let host_clone = Arc::clone(&state.host);
    let hub_clone = Arc::clone(&hub);
    let sub_id = resolved_id.clone();
    let forward_task = tokio::spawn(async move {
        for ev in replay_events {
            if let Some(frame) =
                SessionBroadcastHub::decode_v2_event_frame(&sid_arc, epoch, ev.seq, ev.raw.as_ref())
                && out_clone.enqueue_event(frame).await.is_err()
            {
                return;
            }
        }
        let mut last_sent_seq = seq;
        loop {
            tokio::select! {
                () = stop_signal.wait() => break,
                recv = rx.recv() => {
                    match recv {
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
                        Ok(SessionHubEvent::SessionClosed { .. })
                        | Ok(SessionHubEvent::SessionParked { .. }) => break,
                        Ok(SessionHubEvent::InteractionResolved { .. }) => {}
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            if let Ok(mut resync_snap) = host_clone
                                .session_snapshot_v2(&sub_id, pi_core::time::unix_timestamp_ms())
                                .await
                            {
                                let resync_seq = hub_clone.current_seq();
                                resync_snap.epoch = hub_clone.epoch();
                                resync_snap.seq = resync_seq;
                                last_sent_seq = resync_seq;
                                let frame = RpcEventFrame {
                                    session_id: Arc::clone(&sid_arc),
                                    epoch: hub_clone.epoch(),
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
            }
        }
    });
    active_subscriptions
        .lock()
        .await
        .insert(resolved_id, forward_task);
    true
}

async fn dispatch_daemon_session_command(
    target_opt: Option<&str>,
    command: RpcCommand,
    state: &Arc<EngineSharedState>,
    _out_queue: &Arc<BoundedCoalescingQueue>,
    active_subscriptions: &Arc<tokio::sync::Mutex<HashMap<String, tokio::task::JoinHandle<()>>>>,
    _conn_actor: &str,
) -> Result<RpcData, RpcWireError> {
    let now_ms = pi_core::time::unix_timestamp_ms();
    let target = target_opt.map(str::trim).filter(|s| !s.is_empty());

    match command {
        RpcCommand::ListSessions {} => {
            let mut by_id: HashMap<String, RpcSessionDescriptor> = HashMap::new();
            let bg_sessions = state
                .host
                .list_sessions(now_ms)
                .await
                .map_err(daemon_error_to_rpc)?;
            for bg in bg_sessions {
                let cwd = bg
                    .worktree_path
                    .unwrap_or(bg.cwd)
                    .to_string_lossy()
                    .into_owned();
                by_id.insert(
                    bg.session_id.clone(),
                    RpcSessionDescriptor {
                        session_id: Arc::from(bg.session_id.as_str()),
                        name: None,
                        cwd: Some(cwd),
                        workspace_preset: bg.workspace,
                        is_idle: !bg.is_running,
                        updated_at_ms: bg.updated_at_ms,
                    },
                );
            }
            if let Some(mgr) = interactive_manager(state)
                && let Ok(unified) = mgr.list_unified_sessions(now_ms).await
            {
                for item in unified {
                    by_id.insert(
                        item.session_id.clone(),
                        RpcSessionDescriptor {
                            session_id: Arc::from(item.session_id.as_str()),
                            name: item.title.or(item.first_user_message),
                            cwd: Some(item.cwd.to_string_lossy().into_owned()),
                            workspace_preset: item.workspace_preset,
                            is_idle: !item.is_running,
                            updated_at_ms: item.updated_at_ms,
                        },
                    );
                }
            }
            let mut sessions: Vec<RpcSessionDescriptor> = by_id.into_values().collect();
            sessions.sort_by(|a, b| {
                a.is_idle
                    .cmp(&b.is_idle)
                    .then_with(|| b.updated_at_ms.cmp(&a.updated_at_ms))
                    .then_with(|| a.session_id.cmp(&b.session_id))
            });
            Ok(RpcData::Sessions { sessions })
        }
        RpcCommand::CreateSession {
            cwd,
            workspace_preset,
            ..
        } => {
            let Some(mgr) = interactive_manager(state) else {
                return Err(RpcWireError::new(
                    RpcErrorCode::InvalidCommand,
                    "interactive session manager is not attached to this daemon",
                ));
            };
            let cwd_path = cwd
                .map(PathBuf::from)
                .unwrap_or_else(|| mgr.base_config().cwd.clone());
            let entry = mgr
                .create_session(CreateInteractiveSessionRequest {
                    cwd: cwd_path,
                    workspace_preset,
                    ..Default::default()
                })
                .await
                .map_err(daemon_error_to_rpc)?;
            Ok(RpcData::SessionCreated {
                session_id: Arc::from(entry.session_id()),
                epoch: entry.hub().epoch(),
                seq: entry.hub().current_seq(),
            })
        }
        RpcCommand::UnsubscribeSession {} => {
            if let Some(target_id) = target
                && let Some(task) = active_subscriptions.lock().await.remove(target_id)
            {
                task.abort();
            }
            Ok(RpcData::Empty)
        }
        RpcCommand::Prompt {
            message,
            images,
            streaming_behavior,
        } => {
            let target_id = target.ok_or_else(|| {
                RpcWireError::new(RpcErrorCode::InvalidCommand, "turn/prompt requires sessionId")
            })?;
            let trimmed = message.trim();
            if trimmed.is_empty() && images.is_empty() {
                return Err(RpcWireError::new(
                    RpcErrorCode::InvalidCommand,
                    "prompt text must not be empty",
                ));
            }
            if let Some(mgr) = interactive_manager(state)
                && let Ok(entry) = mgr.open_or_get_session(target_id).await
            {
                let mut payload = json!({
                    "type": "prompt",
                    "message": trimmed,
                    "images": images,
                });
                if let Some(behavior) = streaming_behavior {
                    payload["streamingBehavior"] =
                        serde_json::to_value(behavior).unwrap_or(Value::Null);
                }
                let resp = entry
                    .send_rpc_command(payload, Duration::from_secs(30))
                    .await
                    .map_err(|e| daemon_error_to_rpc(crate::interactive::mux_err_to_daemon(e)))?;
                if resp.get("success").and_then(Value::as_bool) == Some(false) {
                    let msg = resp
                        .get("error")
                        .and_then(Value::as_str)
                        .unwrap_or("interactive RPC command failed");
                    return Err(RpcWireError::new(RpcErrorCode::Internal, msg));
                }
                return Ok(RpcData::Empty);
            }

            let (_session_id, thread, steered_live) = state
                .host
                .steer_or_resolve_idle_session(target_id, trimmed)
                .await
                .map_err(daemon_error_to_rpc)?;
            if !steered_live {
                let envelope = InboundEnvelope::new(
                    thread,
                    ChannelPrincipal::new("cli:owner").with_verified_owner(true),
                    InboundKind::Prompt {
                        text: trimmed.to_owned(),
                        attachments: Vec::new(),
                        workspace_hint: None,
                        reply_policy: ReplyPolicy::Conversational,
                    },
                );
                state
                    .inbox
                    .admit_trusted(envelope, now_ms)
                    .map_err(daemon_error_to_rpc)?;
                state.wake_notify.notify_one();
            }
            Ok(RpcData::Empty)
        }
        RpcCommand::Steer {
            ref message,
            ref images,
        }
        | RpcCommand::FollowUp {
            ref message,
            ref images,
        } => {
            let is_follow_up = matches!(command, RpcCommand::FollowUp { .. });
            let cmd_type = if is_follow_up { "follow_up" } else { "steer" };
            let target_id = target.ok_or_else(|| {
                RpcWireError::new(
                    RpcErrorCode::InvalidCommand,
                    format!("{cmd_type} requires sessionId"),
                )
            })?;
            let trimmed = message.trim();
            if trimmed.is_empty() && images.is_empty() {
                return Err(RpcWireError::new(
                    RpcErrorCode::InvalidCommand,
                    format!("{cmd_type} text must not be empty"),
                ));
            }
            if let Some(mgr) = interactive_manager(state)
                && let Ok(entry) = mgr.open_or_get_session(target_id).await
            {
                let resp = entry
                    .send_rpc_command(
                        json!({
                            "type": cmd_type,
                            "message": trimmed,
                            "images": images,
                        }),
                        Duration::from_secs(30),
                    )
                    .await
                    .map_err(|e| daemon_error_to_rpc(crate::interactive::mux_err_to_daemon(e)))?;
                if resp.get("success").and_then(Value::as_bool) == Some(false) {
                    let msg = resp
                        .get("error")
                        .and_then(Value::as_str)
                        .unwrap_or("interactive RPC command failed");
                    return Err(RpcWireError::new(RpcErrorCode::Internal, msg));
                }
                return Ok(RpcData::Empty);
            }

            let (_session_id, thread, steered_live) = if is_follow_up {
                let snap = state
                    .host
                    .session_snapshot_v2(target_id, now_ms)
                    .await
                    .map_err(daemon_error_to_rpc)?;
                (snap.session_id, snap.thread, false)
            } else {
                state
                    .host
                    .steer_or_resolve_idle_session(target_id, trimmed)
                    .await
                    .map_err(daemon_error_to_rpc)?
            };
            if !steered_live {
                let envelope = InboundEnvelope::new(
                    thread,
                    ChannelPrincipal::new("cli:owner").with_verified_owner(true),
                    InboundKind::Prompt {
                        text: trimmed.to_owned(),
                        attachments: Vec::new(),
                        workspace_hint: None,
                        reply_policy: ReplyPolicy::Conversational,
                    },
                );
                state
                    .inbox
                    .admit_trusted(envelope, now_ms)
                    .map_err(daemon_error_to_rpc)?;
                state.wake_notify.notify_one();
            }
            Ok(RpcData::Empty)
        }
        RpcCommand::Abort {} => {
            let target_id = target.ok_or_else(|| {
                RpcWireError::new(RpcErrorCode::InvalidCommand, "turn/abort requires sessionId")
            })?;
            if let Some(mgr) = interactive_manager(state)
                && let Some(entry) = mgr.get_live_session(target_id).await
            {
                entry.session().abort();
                return Ok(RpcData::Empty);
            }
            let _ = state
                .host
                .interrupt_session(target_id)
                .await
                .map_err(daemon_error_to_rpc)?;
            Ok(RpcData::Empty)
        }
        RpcCommand::ReleaseSessionLease {} => {
            let target_id = target.ok_or_else(|| {
                RpcWireError::new(
                    RpcErrorCode::InvalidCommand,
                    "session/releaseLease requires sessionId",
                )
            })?;
            if let Some(mgr) = interactive_manager(state)
                && let Some(entry) = mgr.get_live_session(target_id).await
            {
                let session_id = entry.session_id().to_owned();
                let cwd = entry.cwd().to_string_lossy().into_owned();
                let storage_key = entry.jsonl_path().map(|p| p.to_string_lossy().into_owned());
                let _ = mgr.release_session(&session_id).await;
                return Ok(RpcData::SessionLeaseReleased {
                    session_id: Arc::from(session_id.as_str()),
                    cwd,
                    worktree_path: None,
                    branch: None,
                    storage_key,
                });
            }
            let release = state
                .host
                .release_session_lease(target_id)
                .await
                .map_err(daemon_error_to_rpc)?;
            Ok(RpcData::SessionLeaseReleased {
                session_id: Arc::from(release.session_id.as_str()),
                cwd: release.cwd.to_string_lossy().into_owned(),
                worktree_path: release
                    .worktree_path
                    .map(|p| p.to_string_lossy().into_owned()),
                branch: release.branch,
                storage_key: Some(release.session_jsonl_path.to_string_lossy().into_owned()),
            })
        }
        other => {
            let target_id = target.ok_or_else(|| {
                RpcWireError::new(
                    RpcErrorCode::InvalidCommand,
                    format!("command `{}` requires sessionId", other.name()),
                )
            })?;
            if let Some(mgr) = interactive_manager(state)
                && let Ok(entry) = mgr.open_or_get_session(target_id).await
            {
                let cmd_json = serde_json::to_value(&other).map_err(|err| {
                    RpcWireError::new(
                        RpcErrorCode::Internal,
                        format!("failed encoding session RPC command: {err}"),
                    )
                })?;
                let resp = entry
                    .send_rpc_command(cmd_json, Duration::from_secs(30))
                    .await
                    .map_err(|e| daemon_error_to_rpc(crate::interactive::mux_err_to_daemon(e)))?;
                if resp.get("success").and_then(Value::as_bool) == Some(false) {
                    let msg = resp
                        .get("error")
                        .and_then(Value::as_str)
                        .unwrap_or("interactive RPC command failed");
                    return Err(RpcWireError::new(RpcErrorCode::Internal, msg));
                }
                return Ok(match resp.get("data").cloned() {
                    Some(value) => RpcData::Payload { value },
                    None => RpcData::Empty,
                });
            }
            Err(RpcWireError::new(
                RpcErrorCode::UnknownCommand,
                format!(
                    "command `{}` is not supported for background session `{target_id}` over daemon.sock",
                    other.name()
                ),
            ))
        }
    }
}
