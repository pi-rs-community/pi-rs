//! Parent-bound NDJSON stdio server (`pi --mode jsonrpc-mux`), live subscription tasks,
//! and bidirectional permission/UI request framing.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use pi_rpc::jsonrpc::{
    HandshakeTracker, IncomingJsonRpc, JsonRpcError, JsonRpcErrorCode, JsonRpcId,
    encode_cancel_request_ndjson, encode_error_ndjson, encode_notification_ndjson,
    encode_request_ndjson, encode_success_ndjson, parse_incoming_jsonrpc,
    parse_permission_response_value,
};
use pi_rpc::queue::BoundedCoalescingQueue;
use pi_rpc::schema::RpcPermissionDecision;
use pi_rpc::v1_compat::RpcProtocolMode;
use serde_json::value::RawValue;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::broadcast;
use uuid::Uuid;

use super::jsonrpc_router::{
    CodingMuxDispatcher, EOF_DRAIN_TIMEOUT, MAX_NDJSON_LINE_BYTES, mux_error_to_jsonrpc,
    parse_ephemeral_mcp_array, parse_path_array, require_session_id,
};
use super::{
    CodingSessionPool, SessionBroadcastHub, SessionHubEvent, SubscribeMuxSessionRequest,
    SubscribePlan,
};

impl CodingMuxDispatcher {
    /// Runs a parent-bound JSON-RPC 2.0 NDJSON multiplexing loop over `stdin` / `stdout`.
    ///
    /// When `stdin` hits `EOF` (parent IDE/host exits or crashes), aborts active sessions,
    /// flushes pending SQLite WAL commits, releases all owned `session_leases` within 1.5 s,
    /// and returns `Ok(())`.
    pub async fn serve_stdio_mux<R, W>(self, stdin: R, mut stdout: W) -> std::io::Result<()>
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let dispatcher = Arc::new(self);
        let out_queue = BoundedCoalescingQueue::with_default_budget();
        let writer_queue = Arc::clone(&out_queue);
        let writer_task = tokio::spawn(async move {
            while let Some(items) = writer_queue.recv_batch(128).await {
                let mut batch = Vec::new();
                for item in items {
                    if let Ok((bytes, _)) = item.into_wire_bytes_with_mode(RpcProtocolMode::JsonRpc)
                    {
                        batch.extend_from_slice(&bytes);
                    }
                }
                if batch.is_empty() {
                    continue;
                }
                if stdout.write_all(&batch).await.is_err() {
                    writer_queue.close();
                    break;
                }
                if stdout.flush().await.is_err() {
                    writer_queue.close();
                    break;
                }
            }
        });

        let mut reader = BufReader::new(stdin);
        let handshake = Arc::new(HandshakeTracker::new());
        let conn_actor = format!("mux:{}", Uuid::now_v7());
        let active_subscriptions: Arc<
            tokio::sync::Mutex<HashMap<String, tokio::task::JoinHandle<()>>>,
        > = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        let mut in_flight: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();
        let catalog_forward_task = {
            let mut catalog_rx = dispatcher.pool.subscribe_catalog_changes();
            let out_catalog = Arc::clone(&out_queue);
            let allowed_roots = dispatcher.trust.allowed_roots().to_vec();
            let canonical_allowed = super::confinement::canonicalize_allowed_roots(&allowed_roots);
            tokio::spawn(async move {
                loop {
                    match catalog_rx.recv().await {
                        Ok(event) => {
                            if !allowed_roots.is_empty()
                                && let Some(ref dir) = event.cwd
                                && super::confinement::ensure_dir_within_allowed_roots(
                                    dir,
                                    &allowed_roots,
                                    &canonical_allowed,
                                )
                                .is_err()
                            {
                                continue;
                            }
                            let mut params = json!({
                                "kinds": event.kinds,
                                "revision": event.revision,
                            });
                            if let Some(dir) = event.cwd {
                                params["cwd"] = json!(dir.to_string_lossy());
                            }
                            if !event.parked_session_ids.is_empty() {
                                params["parkedSessionIds"] = json!(event.parked_session_ids);
                            }
                            if let Ok(bytes) =
                                encode_notification_ndjson("catalog/changed", &params)
                                && out_catalog.enqueue_raw(bytes, None).await.is_err()
                            {
                                break;
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
            })
        };

        loop {
            let line = tokio::select! {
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
                IncomingJsonRpc::Notification(notif) => {
                    if notif.method == "$/cancelRequest"
                        && let Some(sid) = notif.params.get("sessionId").and_then(Value::as_str)
                        && let Some(entry) = dispatcher.pool.get_live_session(sid).await
                    {
                        entry.session().abort();
                    }
                }
                IncomingJsonRpc::Response { id, result } => {
                    if handshake.is_initialized() {
                        route_client_response(&dispatcher.pool, &id, result, &conn_actor).await;
                    }
                }
                IncomingJsonRpc::Request(req) => {
                    let req_id = req.id.clone();
                    if req.method == "initialize" {
                        let outcome = match handshake.complete_initialize() {
                            Ok(()) => dispatcher.build_initialize_result(),
                            Err(err) => Err(err),
                        };
                        if !enqueue_response(&out_queue, &req_id, outcome).await {
                            break;
                        }
                        continue;
                    }

                    if let Err(err) = handshake.require_initialized() {
                        if !enqueue_response(&out_queue, &req_id, Err(err)).await {
                            break;
                        }
                        continue;
                    }

                    if req.method == "session/subscribe" {
                        if !handle_stdio_subscribe(
                            &dispatcher,
                            &req_id,
                            &req.params,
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

                    if req.method == "session/unsubscribe" {
                        let outcome = handle_stdio_unsubscribe(
                            &dispatcher,
                            &req.params,
                            &active_subscriptions,
                        )
                        .await;
                        if !enqueue_response(&out_queue, &req_id, outcome).await {
                            break;
                        }
                        continue;
                    }

                    let disp = Arc::clone(&dispatcher);
                    let out = Arc::clone(&out_queue);
                    let method = req.method;
                    let params = req.params;
                    in_flight.spawn(async move {
                        let outcome =
                            match disp.dispatch_interactive_request(&method, &params).await {
                                Some(res) => res,
                                None => Err(JsonRpcError::new(
                                    JsonRpcErrorCode::MethodNotFound,
                                    format!("unknown method `{method}`"),
                                )),
                            };
                        let _ = enqueue_response(&out, &req_id, outcome).await;
                    });
                }
            }
        }

        // Parent stdin closed (EOF): abort active tasks and drain/release all SQLite leases within 1.5s.
        catalog_forward_task.abort();
        {
            let mut subs = active_subscriptions.lock().await;
            for (_, handle) in subs.drain() {
                handle.abort();
            }
        }
        in_flight.abort_all();
        let _ = tokio::time::timeout(EOF_DRAIN_TIMEOUT, dispatcher.pool.shutdown_all()).await;
        out_queue.close();
        let _ = tokio::time::timeout(Duration::from_millis(100), writer_task).await;
        Ok(())
    }
}

async fn handle_stdio_subscribe(
    dispatcher: &Arc<CodingMuxDispatcher>,
    req_id: &JsonRpcId,
    params: &Value,
    out_queue: &Arc<BoundedCoalescingQueue>,
    active_subscriptions: &Arc<tokio::sync::Mutex<HashMap<String, tokio::task::JoinHandle<()>>>>,
    conn_actor: &str,
) -> bool {
    let target_id = match require_session_id(params, "session/subscribe") {
        Ok(id) => id,
        Err(err) => return enqueue_response(out_queue, req_id, Err(err)).await,
    };
    let client_epoch = params.get("epoch").and_then(Value::as_u64);
    let from_seq = params
        .get("fromSeqExclusive")
        .or_else(|| params.get("fromSeq"))
        .and_then(Value::as_u64);
    let ephemeral_mcp_servers = match parse_ephemeral_mcp_array(params.get("ephemeralMcpServers")) {
        Ok(list) => list,
        Err(err) => return enqueue_response(out_queue, req_id, Err(err)).await,
    };
    let system_prompt = params
        .get("systemPrompt")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let trust_override = params.get("trustOverride").and_then(Value::as_bool);
    let extensions = parse_path_array(params.get("extensions"));

    let entry = match dispatcher
        .pool
        .open_or_get_session(
            SubscribeMuxSessionRequest {
                session_id: target_id.to_owned(),
                epoch: client_epoch,
                from_seq_exclusive: from_seq,
                ephemeral_mcp_servers,
                system_prompt,
                trust_override,
                extensions,
            },
            &dispatcher.trust,
        )
        .await
    {
        Ok(entry) => entry,
        Err(err) => {
            return enqueue_response(out_queue, req_id, Err(mux_error_to_jsonrpc(err))).await;
        }
    };

    let resolved_id = entry.session_id().to_owned();
    let sid_arc: Arc<str> = Arc::from(resolved_id.as_str());
    let sub_guard = entry.acquire_subscriber_guard();
    let plan = entry.hub().subscribe_with_cursor(client_epoch, from_seq);

    let (is_replay, epoch, seq, snapshot_val, replay_events, mut rx) = match plan {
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
                "isIdle": entry.is_idle(),
                "isStreaming": !entry.is_idle(),
                "messages": snap.agent.messages,
                "pendingApprovals": pending.permissions,
                "pendingExtensionUi": pending.extension_ui,
            });
            (true, epoch, current_seq, snapshot_json, events, rx)
        }
        SubscribePlan::NeedSnapshot { rx, .. } => {
            let (snap_epoch, snap_seq, interactive_snap) = match entry.snapshot().await {
                Ok(t) => t,
                Err(err) => {
                    return enqueue_response(out_queue, req_id, Err(mux_error_to_jsonrpc(err)))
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
                "isIdle": entry.is_idle(),
                "isStreaming": !entry.is_idle(),
                "state": state_obj,
                "messages": interactive_snap.messages,
                "pendingApprovals": interactive_snap.pending_permissions,
                "pendingExtensionUi": interactive_snap.pending_extension_ui,
                "sessionName": snap.name,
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
            "replayedCount": replay_events.len(),
            "snapshot": snapshot_val,
        })
    } else {
        json!({
            "mode": "snapshot",
            "sessionId": resolved_id,
            "epoch": epoch,
            "seq": seq,
            "snapshot": snapshot_val,
        })
    };

    if !enqueue_response(out_queue, req_id, Ok(result_val)).await {
        return false;
    }

    let out_clone = Arc::clone(out_queue);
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
                        if let Ok(bytes) = encode_notification_ndjson(
                            "session/snapshotResync",
                            &json!({
                                "sessionId": sid_arc.as_ref(),
                                "epoch": resync_epoch,
                                "seq": resync_seq,
                                "snapshot": resync_snap,
                            }),
                        ) && out_clone.enqueue_raw(bytes, None).await.is_err()
                        {
                            break;
                        }
                    }
                }
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    });

    let mut subs = active_subscriptions.lock().await;
    if let Some(prev) = subs.insert(resolved_id, forward_task) {
        prev.abort();
    }
    true
}

async fn handle_stdio_unsubscribe(
    dispatcher: &Arc<CodingMuxDispatcher>,
    params: &Value,
    active_subscriptions: &Arc<tokio::sync::Mutex<HashMap<String, tokio::task::JoinHandle<()>>>>,
) -> Result<Value, JsonRpcError> {
    let session_id = require_session_id(params, "session/unsubscribe")?;
    let removed = active_subscriptions.lock().await.remove(session_id);
    if let Some(handle) = removed {
        handle.abort();
        let _ = handle.await;
    }
    let close_now = params
        .get("close")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if close_now
        && let Some(entry) = dispatcher.pool.get_live_session(session_id).await
        && entry.active_subscribers() == 0
        && entry.is_idle()
        && !entry.has_pending_interactions()
    {
        let _ = dispatcher.pool.release_session(session_id).await;
    }
    Ok(json!({ "unsubscribed": true }))
}

async fn route_client_response(
    pool: &CodingSessionPool,
    id: &JsonRpcId,
    result: Result<Value, JsonRpcError>,
    conn_actor: &str,
) {
    let key = id.as_key_str();
    let Some((entry, kind)) = pool.find_session_with_pending_interaction(&key).await else {
        return;
    };
    match kind {
        "permission_response" => {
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
                "id": key.as_ref(),
            });
            if let Some(src) = decision_json.as_object()
                && let Some(dst) = payload.as_object_mut()
            {
                for (k, v) in src {
                    dst.insert(k.clone(), v.clone());
                }
            }
            let _ = entry.send_rpc_raw(payload, conn_actor);
        }
        "extension_ui_response" => {
            let mut payload = match result {
                Ok(val) if val.is_object() => val,
                Ok(val) => json!({ "value": val }),
                Err(_) => json!({ "cancelled": true }),
            };
            if let Some(dst) = payload.as_object_mut() {
                dst.insert("type".to_owned(), json!("extension_ui_response"));
                dst.insert("id".to_owned(), json!(key.as_ref()));
            }
            let _ = entry.send_rpc_raw(payload, conn_actor);
        }
        _ => {}
    }
}

pub async fn enqueue_hub_raw_as_jsonrpc(
    out_queue: &BoundedCoalescingQueue,
    session_id: &Arc<str>,
    epoch: u64,
    seq: u64,
    raw: &RawValue,
) -> Result<(), String> {
    if let Ok(val) = serde_json::from_str::<Value>(raw.get()) {
        match val.get("type").and_then(Value::as_str) {
            Some("permission_request") => {
                if let Some(req_id) = val
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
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
                let dialog_method = val
                    .get("method")
                    .and_then(Value::as_str)
                    .unwrap_or("dialog");
                if matches!(dialog_method, "select" | "confirm" | "input" | "editor")
                    && let Some(req_id) = val
                        .get("id")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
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

async fn enqueue_response(
    out_queue: &BoundedCoalescingQueue,
    id: &JsonRpcId,
    outcome: Result<Value, JsonRpcError>,
) -> bool {
    let bytes = match outcome {
        Ok(val) => encode_success_ndjson(id, &val),
        Err(err) => encode_error_ndjson(Some(id), &err),
    };
    match bytes {
        Ok(buf) => out_queue.enqueue_raw(buf, None).await.is_ok(),
        Err(_) => false,
    }
}

async fn read_bounded_ndjson_line<R: AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
) -> std::io::Result<Option<String>> {
    let mut raw = Vec::new();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            if raw.is_empty() {
                return Ok(None);
            }
            break;
        }
        if let Some(nl_pos) = available.iter().position(|&b| b == b'\n') {
            if raw.len() + nl_pos > MAX_NDJSON_LINE_BYTES {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "JSON-RPC frame exceeds maximum line size",
                ));
            }
            raw.extend_from_slice(&available[..nl_pos]);
            reader.consume(nl_pos + 1);
            break;
        }
        let len = available.len();
        if raw.len() + len > MAX_NDJSON_LINE_BYTES {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "JSON-RPC frame exceeds maximum line size",
            ));
        }
        raw.extend_from_slice(available);
        reader.consume(len);
    }
    if raw.last() == Some(&b'\r') {
        raw.pop();
    }
    String::from_utf8(raw).map(Some).map_err(|err| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("invalid UTF-8 JSON-RPC frame: {err}"),
        )
    })
}
