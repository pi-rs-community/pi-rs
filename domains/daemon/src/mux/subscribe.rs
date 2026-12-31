//! Shared `(epoch, fromSeqExclusive)` `session/subscribe` replay/snapshot streaming for
//! interactive [`InteractiveSessionEntry`] and background [`DaemonSessionHost`] sessions.

use std::sync::Arc;

use pi_core::AbortSignal;
use pi_rpc::jsonrpc::{
    JsonRpcError, JsonRpcErrorCode, JsonRpcId, encode_cancel_request_ndjson, encode_error_ndjson,
    encode_notification_ndjson, encode_request_ndjson, encode_success_ndjson,
    wire_error_to_jsonrpc,
};
use pi_rpc::queue::BoundedCoalescingQueue;
use pi_rpc::schema::{RpcErrorCode, RpcEventFrame, RpcStreamEvent, RpcWireError};
use serde_json::value::RawValue;
use serde_json::{Value, json};
use tokio::sync::broadcast;

use super::daemon_error_to_jsonrpc;
use crate::interactive::{
    InteractiveSessionEntry, SessionBroadcastHub, SessionHubEvent, SubscribePlan,
};
use crate::runtime::DaemonSessionHost;

/// Encodes and enqueues a JSON-RPC 2.0 `result` or `error` response frame onto `out_queue`.
pub async fn enqueue_jsonrpc_result(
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

/// Projects a raw `SessionBroadcastHub` v1 event payload into either a bidirectional JSON-RPC 2.0
/// Server Request (`permission/request` / `ui/request`) or a sequenced JSON-RPC Notification.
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

/// Subscribes `out_queue` to a live [`InteractiveSessionEntry`] with `(epoch, from_seq)` replay
/// or snapshot fallback, returning `(resolved_session_id, forward_task)` on success.
pub async fn subscribe_interactive_entry(
    entry: Arc<InteractiveSessionEntry>,
    req_id: &JsonRpcId,
    explicit_epoch: Option<u64>,
    from_seq: Option<u64>,
    out_queue: &Arc<BoundedCoalescingQueue>,
    stop_signal: Option<AbortSignal>,
    conn_actor: &str,
) -> Result<Option<(String, tokio::task::JoinHandle<()>)>, bool> {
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
                    let ok = enqueue_jsonrpc_result(
                        out_queue,
                        req_id,
                        Err(daemon_error_to_jsonrpc(
                            crate::interactive::mux_err_to_daemon(err),
                        )),
                    )
                    .await;
                    return Err(ok);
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

    if !enqueue_jsonrpc_result(out_queue, req_id, Ok(result_val)).await {
        return Err(false);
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
            let recv = if let Some(ref stop) = stop_signal {
                tokio::select! {
                    () = stop.wait() => break,
                    r = rx.recv() => r,
                }
            } else {
                rx.recv().await
            };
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

    Ok(Some((resolved_id, forward_task)))
}

/// Subscribes `out_queue` to a background Always-On [`DaemonSessionHost`] session via its [`SessionBroadcastHub`].
#[allow(clippy::too_many_arguments)]
pub async fn subscribe_background_session<B, F>(
    host: Arc<dyn DaemonSessionHost>,
    hub_for_session: impl FnOnce(&str) -> Arc<SessionBroadcastHub>,
    target_id: &str,
    req_id: &JsonRpcId,
    explicit_epoch: Option<u64>,
    from_seq: Option<u64>,
    out_queue: &Arc<BoundedCoalescingQueue>,
    stop_signal: Option<AbortSignal>,
    before_enqueue: B,
) -> Result<(String, tokio::task::JoinHandle<()>), bool>
where
    B: FnOnce(&str) -> F,
    F: std::future::Future<Output = ()>,
{
    let now_ms = pi_core::time::unix_timestamp_ms();
    let mut snapshot = match host.session_snapshot_v2(target_id, now_ms).await {
        Ok(s) => s,
        Err(err) => {
            let rpc_err = wire_error_to_jsonrpc(RpcWireError::new(
                RpcErrorCode::SessionNotFound,
                err.to_string(),
            ));
            let ok = enqueue_jsonrpc_result(out_queue, req_id, Err(rpc_err)).await;
            return Err(ok);
        }
    };
    let resolved_id = snapshot.session_id.clone();
    let sid_arc: Arc<str> = Arc::from(resolved_id.as_str());
    let hub = hub_for_session(&resolved_id);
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
            snapshot = match host
                .session_snapshot_v2(&resolved_id, pi_core::time::unix_timestamp_ms())
                .await
            {
                Ok(s) => s,
                Err(err) => {
                    let rpc_err = wire_error_to_jsonrpc(RpcWireError::new(
                        RpcErrorCode::SessionNotFound,
                        err.to_string(),
                    ));
                    let ok = enqueue_jsonrpc_result(out_queue, req_id, Err(rpc_err)).await;
                    return Err(ok);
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
            let ok = enqueue_jsonrpc_result(
                out_queue,
                req_id,
                Err(JsonRpcError::new(
                    JsonRpcErrorCode::InternalError,
                    format!("failed to serialize session snapshot: {err}"),
                )),
            )
            .await;
            return Err(ok);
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

    before_enqueue(&resolved_id).await;
    if !enqueue_jsonrpc_result(out_queue, req_id, Ok(result_val)).await {
        return Err(false);
    }

    let out_clone = Arc::clone(out_queue);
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
            let recv = if let Some(ref stop) = stop_signal {
                tokio::select! {
                    () = stop.wait() => break,
                    r = rx.recv() => r,
                }
            } else {
                rx.recv().await
            };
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
                    if let Ok(mut resync_snap) = host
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

    Ok((resolved_id, forward_task))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::interactive::{
        CreateInteractiveSessionRequest, InteractiveSessionManager, SessionKind,
    };
    use pi_rpc::jsonrpc::{IncomingJsonRpc, parse_incoming_jsonrpc};

    #[tokio::test]
    async fn subscribe_interactive_entry_replay_snapshot_preserves_session_kind_and_parent_session_id()
     {
        let dir = tempfile::tempdir().unwrap();
        let agent_dir = dir.path().join("agent");
        let project_dir = dir.path().join("project");
        std::fs::create_dir_all(&agent_dir).unwrap();
        std::fs::create_dir_all(&project_dir).unwrap();

        let cfg = pi_coding::Config::new(project_dir.clone(), agent_dir);
        let mgr = InteractiveSessionManager::new_standalone(cfg).unwrap();
        let sidecar = mgr
            .create_session(CreateInteractiveSessionRequest {
                cwd: project_dir,
                session_kind: SessionKind::Sidecar,
                parent_session_id: Some("parent-main-1".to_owned()),
                ..CreateInteractiveSessionRequest::default()
            })
            .await
            .unwrap();

        let epoch = sidecar.hub().epoch();
        let _seq = sidecar
            .hub()
            .publish_rpc_v2_event(RpcStreamEvent::AgentStart {});

        let out_queue = BoundedCoalescingQueue::with_default_budget();
        let res = subscribe_interactive_entry(
            Arc::clone(&sidecar),
            &JsonRpcId::from("sub-replay-1"),
            Some(epoch),
            Some(0),
            &out_queue,
            None,
            "test-conn",
        )
        .await
        .expect("subscribe_interactive_entry succeeds");
        if let Some((_, handle)) = res {
            handle.abort();
        }

        let item = out_queue
            .recv_batch(1)
            .await
            .expect("queued subscribe response")
            .into_iter()
            .next()
            .unwrap();
        let (wire, _) = item.into_wire_bytes().unwrap();
        let IncomingJsonRpc::Response {
            result: Ok(val), ..
        } = parse_incoming_jsonrpc(&wire)
        else {
            panic!(
                "expected JSON-RPC response, got: {}",
                String::from_utf8_lossy(&wire)
            );
        };
        assert_eq!(val["mode"], "replay");
        assert_eq!(
            val["snapshot"]["sessionKind"], "sidecar",
            "replay snapshot must include sessionKind: {val}"
        );
        assert_eq!(
            val["snapshot"]["parentSessionId"], "parent-main-1",
            "replay snapshot must include parentSessionId: {val}"
        );
        mgr.shutdown_all().await;
    }
}
