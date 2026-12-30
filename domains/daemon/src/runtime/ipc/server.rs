use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use pi_channel_sdk::{ChannelPrincipal, InboundEnvelope, InboundKind, ReplyPolicy};
use pi_daemon_store::DaemonError;
use pi_rpc::jsonrpc::{
    CONTROL_PLANE_PROTOCOL_VERSION, HandshakeTracker, IncomingJsonRpc, InitializeResult,
    JsonRpcError, JsonRpcErrorCode, JsonRpcId, PeerInfo, RuntimeMode, encode_error_ndjson,
    encode_success_ndjson, map_jsonrpc_to_rpc_command, parse_incoming_jsonrpc,
    rpc_data_to_jsonrpc_result, wire_error_to_jsonrpc,
};
use pi_rpc::queue::BoundedCoalescingQueue;
use pi_rpc::schema::{RpcCommand, RpcData, RpcErrorCode, RpcSessionDescriptor, RpcWireError};
use pi_rpc::v1_compat::RpcProtocolMode;
use serde_json::{Value, json};
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use uuid::Uuid;

use super::daemon_ops::dispatch_daemon_namespace;
use super::protocol::{DaemonSteerReport, read_bounded_ndjson_line};
use crate::interactive::{CreateInteractiveSessionRequest, InteractiveSessionManager};
use crate::mux::{
    DaemonJsonRpcMux, TransportContext, daemon_error_to_jsonrpc, enqueue_jsonrpc_result,
    subscribe_background_session, subscribe_interactive_entry,
};
use crate::runtime::EngineSharedState;

fn daemon_error_to_rpc(err: DaemonError) -> RpcWireError {
    let code = match &err {
        DaemonError::PermissionDenied(_) => RpcErrorCode::PermissionDenied,
        DaemonError::InvalidInput(_) => RpcErrorCode::InvalidCommand,
        _ => RpcErrorCode::Internal,
    };
    RpcWireError::new(code, err.to_string())
}

pub(super) fn interactive_manager(
    state: &EngineSharedState,
) -> Option<Arc<InteractiveSessionManager>> {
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
    let Some(ref mgr) = interactive_manager(state) else {
        return;
    };
    let transport = TransportContext::LocalIpc {
        background_host: Some(&state.host),
    };
    DaemonJsonRpcMux::new(mgr)
        .route_client_interaction_response(&transport, id, result, actor)
        .await;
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
        let js_plugin_host = interactive_manager(state).is_some_and(|mgr| mgr.has_js_plugin_host());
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

    if matches!(
        method,
        "session/list"
            | "session/create"
            | "session/getSummary"
            | "session/getHistory"
            | "session/listSidecars"
            | "session/promoteSidecar"
            | "session/search"
            | "session/setName"
            | "session/delete"
            | "tree/fork"
            | "tree/clone"
    ) {
        if let Some(ref mgr) = interactive_manager(state) {
            // Preserve legacy fallback uniting background + interactive sessions when bare `{}` `session/list` is sent over local IPC
            let is_bare_session_list = method == "session/list"
                && params.get("profile").is_none()
                && !params
                    .get("includeStats")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
                && params.get("workspaces").is_none()
                && params.get("cwd").is_none()
                && params.get("limit").is_none();
            if !is_bare_session_list {
                let transport = TransportContext::LocalIpc {
                    background_host: Some(&state.host),
                };
                if let Some(res) = DaemonJsonRpcMux::new(mgr)
                    .dispatch_catalog_method(&transport, method, params)
                    .await
                {
                    return res;
                }
            }
        } else if method != "session/list" {
            return Err(JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                "interactive session manager is not attached to this daemon",
            ));
        }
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
                    .map_err(|e| {
                        JsonRpcError::new(JsonRpcErrorCode::InternalError, e.to_string())
                    });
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

async fn handle_ipc_subscribe_session(
    req_id: &JsonRpcId,
    params: &Value,
    state: &Arc<EngineSharedState>,
    out_queue: &Arc<BoundedCoalescingQueue>,
    active_subscriptions: &Arc<tokio::sync::Mutex<HashMap<String, tokio::task::JoinHandle<()>>>>,
    conn_actor: &str,
) -> bool {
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
                        return enqueue_jsonrpc_result(
                            out_queue,
                            req_id,
                            Err(daemon_error_to_jsonrpc(err)),
                        )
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
        if let Some(prev) = active_subscriptions.lock().await.remove(&resolved_id) {
            prev.abort();
        }
        return match subscribe_interactive_entry(
            entry,
            req_id,
            explicit_epoch,
            from_seq,
            out_queue,
            Some(state.stop_signal.clone()),
            conn_actor,
        )
        .await
        {
            Ok(Some((sid, task))) => {
                active_subscriptions.lock().await.insert(sid, task);
                true
            }
            Ok(None) => true,
            Err(keep_open) => keep_open,
        };
    }

    match subscribe_background_session(
        Arc::clone(&state.host),
        |resolved_id| state.background_hub_for_session(resolved_id),
        target_id,
        req_id,
        explicit_epoch,
        from_seq,
        out_queue,
        Some(state.stop_signal.clone()),
    )
    .await
    {
        Ok((resolved_id, forward_task)) => {
            if let Some(prev) = active_subscriptions
                .lock()
                .await
                .insert(resolved_id, forward_task)
            {
                prev.abort();
            }
            true
        }
        Err(keep_open) => keep_open,
    }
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
            model,
            thinking_level,
            permission_mode,
        } => {
            let target_id = target.ok_or_else(|| {
                RpcWireError::new(
                    RpcErrorCode::InvalidCommand,
                    "turn/prompt requires sessionId",
                )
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
                if let Some(model) = model {
                    payload["model"] = json!(model);
                }
                if let Some(level) = thinking_level {
                    payload["thinkingLevel"] = serde_json::to_value(level).unwrap_or(Value::Null);
                }
                if let Some(mode) = permission_mode {
                    payload["permissionMode"] = serde_json::to_value(mode).unwrap_or(Value::Null);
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
                RpcWireError::new(
                    RpcErrorCode::InvalidCommand,
                    "turn/abort requires sessionId",
                )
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
