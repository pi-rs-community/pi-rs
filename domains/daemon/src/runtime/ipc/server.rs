use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use pi_channel_sdk::{
    ApprovalAction, ChannelLogLevel, ChannelPrincipal, InboundEnvelope, InboundKind, ReplyPolicy,
    ThreadKey,
};
use pi_daemon_store::{
    DaemonError, DreamingState, PAIRING_CODE_TTL_MS, RemotePairReport, build_remote_pairing_uri,
    memory::dreaming::load_dreaming_state,
};
use pi_rpc::queue::BoundedCoalescingQueue;
use pi_rpc::schema::{
    RpcCommand, RpcData, RpcErrorCode, RpcEventFrame, RpcPermissionDecision, RpcRequest,
    RpcResponse, RpcSessionDescriptor, RpcStreamEvent, RpcWireEnvelope, RpcWireError,
    encode_response_ndjson,
};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::broadcast;

use super::protocol::{
    DaemonPairReport, DaemonReloadReport, DaemonStatusReport, DaemonSteerReport, IpcRequest,
    IpcResponse, read_bounded_ndjson_line, read_ndjson_frame, write_ndjson_frame,
};
use crate::interactive::{
    CreateInteractiveSessionRequest, InteractiveSessionManager, SessionBroadcastHub,
    SessionHubEvent, SubscribePlan,
};
use crate::runtime::{EngineSharedState, log_daemon_event};

fn daemon_error_to_ipc(err: DaemonError) -> IpcResponse {
    let code = match &err {
        DaemonError::AlreadyRunning { .. } => "already_running",
        DaemonError::InsecurePath(_) => "insecure_path",
        DaemonError::PermissionDenied(_) => "permission_denied",
        DaemonError::FatalStorage(_) => "fatal_storage",
        DaemonError::TransientStorage(_) => "transient_storage",
        DaemonError::InvalidInput(_) => "invalid_input",
        DaemonError::Io(_) => "io_error",
    };
    IpcResponse::Error {
        code: code.to_owned(),
        message: err.to_string(),
    }
}

pub(in crate::runtime) async fn handle_ipc_connection(
    stream: UnixStream,
    state: Arc<EngineSharedState>,
) -> Result<(), DaemonError> {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    let first_line = tokio::select! {
        () = state.stop_signal.wait() => return Ok(()),
        read_res = read_bounded_ndjson_line(&mut reader) => read_res?,
    };
    let Some(first_line) = first_line else {
        return Ok(());
    };

    if let Ok(RpcWireEnvelope::Request(first_req)) =
        serde_json::from_str::<RpcWireEnvelope>(&first_line)
    {
        return handle_rpc_v2_connection(reader, write_half, first_req, state).await;
    }

    let first_request: IpcRequest = serde_json::from_str(&first_line).map_err(|err| {
        DaemonError::InvalidInput(format!("failed to decode IPC NDJSON frame: {err}"))
    })?;
    let mut next_request = Some(first_request);

    loop {
        let maybe_request = if let Some(req) = next_request.take() {
            Some(req)
        } else {
            tokio::select! {
                () = state.stop_signal.wait() => return Ok(()),
                read_res = read_ndjson_frame::<_, IpcRequest>(&mut reader) => read_res?,
            }
        };
        let Some(request) = maybe_request else {
            break;
        };
        if let IpcRequest::SubscribeSession { target } = request {
            let mut live_rx = state.live_events_tx.subscribe();
            let now_ms = pi_core::time::unix_timestamp_ms();
            match state.host.session_snapshot_v2(&target, now_ms).await {
                Ok(snapshot) => {
                    let subscribed_id = snapshot.session_id.clone();
                    let min_seq = snapshot.seq;
                    write_ndjson_frame(
                        &mut write_half,
                        &IpcResponse::Snapshot {
                            snapshot: Box::new(snapshot),
                        },
                    )
                    .await?;

                    loop {
                        tokio::select! {
                            () = state.stop_signal.wait() => break,
                            buf = reader.fill_buf() => {
                                match buf {
                                    Ok([]) | Err(_) => break,
                                    Ok(bytes) => {
                                        let len = bytes.len();
                                        reader.consume(len);
                                    }
                                }
                            }
                            recv = live_rx.recv() => {
                                match recv {
                                    Ok(event) if event.session_id.as_ref() == subscribed_id.as_str()
                                        && (min_seq == 0 || event.seq == 0 || event.seq > min_seq) =>
                                    {
                                        if write_ndjson_frame(
                                            &mut write_half,
                                            &IpcResponse::RpcEvent {
                                                event: Box::new((*event).clone()),
                                            },
                                        )
                                        .await
                                        .is_err()
                                        {
                                            break;
                                        }
                                    }
                                    Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                                    Err(broadcast::error::RecvError::Closed) => break,
                                }
                            }
                        }
                    }
                }
                Err(err) => {
                    write_ndjson_frame(&mut write_half, &daemon_error_to_ipc(err)).await?;
                }
            }
            return Ok(());
        }

        let is_stop = matches!(request, IpcRequest::Stop);
        let response = match dispatch_ipc_request(request, &state).await {
            Ok(resp) => resp,
            Err(err) => daemon_error_to_ipc(err),
        };
        write_ndjson_frame(&mut write_half, &response).await?;
        if is_stop {
            state.stop_handle.abort();
            state.wake_notify.notify_waiters();
            return Ok(());
        }
    }

    Ok(())
}

async fn dispatch_ipc_request(
    request: IpcRequest,
    state: &Arc<EngineSharedState>,
) -> Result<IpcResponse, DaemonError> {
    let now_ms = pi_core::time::unix_timestamp_ms();

    match request {
        IpcRequest::Status => {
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
            Ok(IpcResponse::Status {
                status: Box::new(status),
            })
        }
        IpcRequest::Reload => {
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
                    Ok(IpcResponse::Reloaded {
                        report: DaemonReloadReport {
                            channel_generation,
                            active_channels,
                            diagnostics,
                        },
                    })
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
        IpcRequest::Stop => Ok(IpcResponse::Stopping),
        IpcRequest::Pair { channel_id, list } => {
            let mut issued_code = None;
            let mut expires_at_ms = None;
            let target_channel = channel_id
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty());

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

            let report = DaemonPairReport {
                channel_id: target_channel,
                issued_code,
                expires_at_ms,
                default_owner_route: state.pairing.default_owner_route()?,
                owner_pairings: state.pairing.list_owner_pairings()?,
            };
            Ok(IpcResponse::Paired {
                report: Box::new(report),
            })
        }
        IpcRequest::Approve {
            approval_id,
            actor_id,
            session_wide,
        } => resolve_and_wake_approval(
            state,
            &approval_id,
            if session_wide {
                ApprovalAction::ApproveForSession
            } else {
                ApprovalAction::Approve
            },
            actor_id,
            now_ms,
        ),
        IpcRequest::Reject {
            approval_id,
            reason,
            actor_id,
            wake,
        } => {
            if wake {
                resolve_and_wake_approval(
                    state,
                    &approval_id,
                    ApprovalAction::Reject { reason },
                    actor_id,
                    now_ms,
                )
            } else {
                resolve_approval_silently(
                    state,
                    &approval_id,
                    ApprovalAction::Reject { reason },
                    actor_id,
                    now_ms,
                )
            }
        }
        IpcRequest::Revise {
            approval_id,
            instruction,
            actor_id,
        } => resolve_and_wake_approval(
            state,
            &approval_id,
            ApprovalAction::Revise { instruction },
            actor_id,
            now_ms,
        ),
        IpcRequest::Handoff {
            session_id_or_path,
            thread,
        } => {
            let report = state
                .host
                .handoff_session(&thread, &session_id_or_path)
                .await?;
            Ok(IpcResponse::HandedOff { report })
        }
        IpcRequest::WorktreeList => {
            let worktrees = state.host.list_worktrees()?;
            Ok(IpcResponse::Worktrees { worktrees })
        }
        IpcRequest::WorktreePrune { max_idle_ms } => {
            let pruned = state.host.prune_worktrees(max_idle_ms)?;
            Ok(IpcResponse::WorktreesPruned { pruned })
        }
        IpcRequest::ListSessions => {
            let sessions = state.host.list_sessions(now_ms).await?;
            Ok(IpcResponse::Sessions { sessions })
        }
        IpcRequest::SubscribeSession { .. } => Err(DaemonError::InvalidInput(
            "SubscribeSession is handled by the streaming connection loop".to_owned(),
        )),
        IpcRequest::SteerSession { target, text } => {
            let trimmed = text.trim();
            if trimmed.is_empty() {
                return Err(DaemonError::InvalidInput(
                    "steer text must not be empty".to_owned(),
                ));
            }
            let (session_id, thread, steered_live) = state
                .host
                .steer_or_resolve_idle_session(&target, trimmed)
                .await?;
            let queued_inbox_receipt_id = if steered_live {
                None
            } else {
                let envelope = InboundEnvelope::new(
                    thread.clone(),
                    ChannelPrincipal::new("cli:owner").with_verified_owner(true),
                    InboundKind::Prompt {
                        text: trimmed.to_owned(),
                        attachments: Vec::new(),
                        workspace_hint: None,
                        reply_policy: ReplyPolicy::Conversational,
                    },
                );
                let outcome = state.inbox.admit_trusted(envelope, now_ms)?;
                state.wake_notify.notify_one();
                outcome.receipt_id().map(str::to_owned)
            };
            Ok(IpcResponse::SessionSteered {
                report: DaemonSteerReport {
                    session_id,
                    thread,
                    steered_live_run: steered_live,
                    queued_inbox_receipt_id,
                },
            })
        }
        IpcRequest::InterruptSession { target } => {
            let (session_id, was_running) = state.host.interrupt_session(&target).await?;
            Ok(IpcResponse::SessionInterrupted {
                session_id,
                was_running,
            })
        }
        IpcRequest::ReleaseSessionLease { target } => {
            let release = state.host.release_session_lease(&target).await?;
            Ok(IpcResponse::LeaseReleased { release })
        }
        IpcRequest::TriggerDream {
            force,
            focus,
            dry_run,
        } => {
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
            Ok(IpcResponse::DreamReport(report))
        }
        IpcRequest::DreamStatus => {
            let mut status = state.host.dream_status()?;
            if state.host.dreaming_state()?.is_none() && status.dreaming == DreamingState::default()
            {
                status.dreaming = load_dreaming_state(state.inbox.store())?;
            }
            Ok(IpcResponse::DreamStatus(status))
        }
        IpcRequest::DreamApply { run_id } => {
            let report = state.host.dream_apply(&run_id, now_ms).await?;
            Ok(IpcResponse::DreamAction(report))
        }
        IpcRequest::DreamDiscard { run_id } => {
            let report = state.host.dream_discard(&run_id, now_ms).await?;
            Ok(IpcResponse::DreamAction(report))
        }
        IpcRequest::DreamHistory => {
            let revisions = state.host.dream_history()?;
            Ok(IpcResponse::DreamHistory { revisions })
        }
        IpcRequest::DreamRollback { target_revision } => {
            let report = state.host.dream_rollback(target_revision, now_ms).await?;
            Ok(IpcResponse::DreamAction(report))
        }
        IpcRequest::ListSignals => {
            let signals = match state.options.signal_router {
                Some(ref router) => router.list_rule_statuses(now_ms)?,
                None => Vec::new(),
            };
            Ok(IpcResponse::Signals { signals })
        }
        IpcRequest::SetSignalPaused { rule_id, paused } => {
            let trimmed = rule_id.trim();
            if trimmed.is_empty() {
                return Err(DaemonError::InvalidInput(
                    "signal rule_id must not be empty".to_owned(),
                ));
            }
            let Some(ref router) = state.options.signal_router else {
                return Err(DaemonError::InvalidInput(format!(
                    "unknown signal rule `{trimmed}` (no signals.json loaded)"
                )));
            };
            let cfg = router.config_snapshot();
            if cfg.rule(trimmed).is_none() {
                return Err(DaemonError::InvalidInput(format!(
                    "unknown signal rule `{trimmed}`"
                )));
            }
            router.rule_store().set_paused(trimmed, paused, now_ms)?;
            let updated = router
                .list_rule_statuses(now_ms)?
                .into_iter()
                .find(|snap| snap.rule_id == trimmed)
                .ok_or_else(|| {
                    DaemonError::InvalidInput(format!("unknown signal rule `{trimmed}`"))
                })?;
            log_daemon_event(
                &state.options.log_writer,
                ChannelLogLevel::Info,
                "daemon.signals",
                &format!("set signal rule `{trimmed}` paused={paused}"),
            );
            Ok(IpcResponse::SignalUpdated { signal: updated })
        }
        IpcRequest::RemotePair { role } => {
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
            Ok(IpcResponse::RemotePaired {
                report: Box::new(RemotePairReport {
                    host_id: issued.host_id,
                    code: issued.code,
                    role: issued.role,
                    issued_at_ms: issued.issued_at_ms,
                    expires_at_ms: issued.expires_at_ms,
                    remote_gateway,
                    pairing_uri,
                }),
            })
        }
        IpcRequest::RemoteDevicesList { include_revoked } => {
            let devices = state.remote_auth.list_devices(include_revoked)?;
            Ok(IpcResponse::RemoteDevices { devices })
        }
        IpcRequest::RemoteDeviceRevoke { device_id } => {
            let revoked = state.remote_auth.revoke_device(&device_id, now_ms)?;
            if revoked
                && let Some(ref ws_reg) = *state
                    .active_ws
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
            {
                ws_reg.revoke_device(&device_id);
            }
            Ok(IpcResponse::RemoteDeviceRevoked { device_id, revoked })
        }
    }
}

fn resolve_and_wake_approval(
    state: &Arc<EngineSharedState>,
    approval_id: &str,
    action: ApprovalAction,
    actor_id: Option<String>,
    now_ms: i64,
) -> Result<IpcResponse, DaemonError> {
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

    Ok(IpcResponse::ApprovalResolved {
        resolution: Box::new(resolution),
        wake_receipt_id,
    })
}

fn resolve_approval_silently(
    state: &Arc<EngineSharedState>,
    approval_id: &str,
    action: ApprovalAction,
    actor_id: Option<String>,
    now_ms: i64,
) -> Result<IpcResponse, DaemonError> {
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

    Ok(IpcResponse::ApprovalResolved {
        resolution: Box::new(resolution),
        wake_receipt_id: None,
    })
}

fn interactive_manager(state: &EngineSharedState) -> Option<Arc<InteractiveSessionManager>> {
    state
        .interactive_sessions
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
}

fn daemon_error_to_rpc(err: DaemonError) -> RpcWireError {
    let code = match &err {
        DaemonError::PermissionDenied(_) => RpcErrorCode::PermissionDenied,
        DaemonError::InvalidInput(_) => RpcErrorCode::InvalidCommand,
        _ => RpcErrorCode::Internal,
    };
    RpcWireError::new(code, err.to_string())
}

async fn handle_rpc_v2_connection(
    mut reader: BufReader<OwnedReadHalf>,
    mut write_half: OwnedWriteHalf,
    first_request: RpcRequest,
    state: Arc<EngineSharedState>,
) -> Result<(), DaemonError> {
    let out_queue = BoundedCoalescingQueue::with_default_budget();
    let writer_queue = Arc::clone(&out_queue);
    let writer_task = tokio::spawn(async move {
        while let Some(items) = writer_queue.recv_batch(128).await {
            let mut batch = Vec::new();
            for item in items {
                if let Ok((bytes, _)) = item.into_wire_bytes() {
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

    let mut active_subscriptions: HashMap<String, tokio::task::JoinHandle<()>> = HashMap::new();
    let mut pending_first = Some(first_request);

    loop {
        let request = if let Some(req) = pending_first.take() {
            req
        } else {
            let line = tokio::select! {
                () = state.stop_signal.wait() => break,
                res = read_bounded_ndjson_line(&mut reader) => match res {
                    Ok(Some(line)) => line,
                    Ok(None) => break,
                    Err(err) => {
                        let resp = RpcResponse {
                            id: Arc::from(""),
                            session_id: None,
                            result: Err(RpcWireError::new(RpcErrorCode::ParseError, err.to_string())),
                        };
                        if let Ok(bytes) = encode_response_ndjson(&resp) {
                            let _ = out_queue.enqueue_raw(bytes, None).await;
                        }
                        break;
                    }
                },
            };
            match serde_json::from_str::<RpcWireEnvelope>(&line) {
                Ok(RpcWireEnvelope::Request(req)) => req,
                Ok(_) => continue,
                Err(err) => {
                    let resp = RpcResponse {
                        id: Arc::from(""),
                        session_id: None,
                        result: Err(RpcWireError::new(
                            RpcErrorCode::ParseError,
                            format!("invalid pi-rpc v2 frame: {err}"),
                        )),
                    };
                    if let Ok(bytes) = encode_response_ndjson(&resp)
                        && out_queue.enqueue_raw(bytes, None).await.is_err()
                    {
                        break;
                    }
                    continue;
                }
            }
        };

        let resp_id = Arc::clone(&request.id);
        let resp_session = request.session_id.clone();
        let result =
            dispatch_rpc_v2_request(request, &state, &out_queue, &mut active_subscriptions).await;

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
    }

    for (_, task) in active_subscriptions {
        task.abort();
    }
    out_queue.close();
    let _ = writer_task.await;
    Ok(())
}

async fn dispatch_rpc_v2_request(
    request: RpcRequest,
    state: &Arc<EngineSharedState>,
    out_queue: &Arc<BoundedCoalescingQueue>,
    active_subscriptions: &mut HashMap<String, tokio::task::JoinHandle<()>>,
) -> Result<RpcData, RpcWireError> {
    let now_ms = pi_core::time::unix_timestamp_ms();
    let target = request
        .session_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    match request.command {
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
        RpcCommand::SubscribeSession { from_seq } => {
            let target_id = target.ok_or_else(|| {
                RpcWireError::new(
                    RpcErrorCode::InvalidCommand,
                    "subscribe_session requires sessionId",
                )
            })?;

            if let Some(mgr) = interactive_manager(state)
                && let Some(entry) = mgr.get_live_session(target_id).await
            {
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
                        // Linearizable snapshot: `rx` was registered before `entry.snapshot()`
                        // and `snap_seq` is captured inside the ordered FIFO pump at `get_messages`.
                        let (snap_epoch, snap_seq, interactive_snap) =
                            entry.snapshot().await.map_err(daemon_error_to_rpc)?;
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
                let stop_signal = state.stop_signal.clone();
                let entry_clone = Arc::clone(&entry);
                if let Some(prev) = active_subscriptions.remove(&resolved_id) {
                    prev.abort();
                }
                let forward_task = tokio::spawn(async move {
                    let _guard = sub_guard;
                    // Deliver ring-replayed events first in exact order before live broadcast.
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
                        }
                    }
                });
                active_subscriptions.insert(resolved_id.clone(), forward_task);

                return Ok(RpcData::SessionSubscribed {
                    session_id: Arc::from(resolved_id.as_str()),
                    epoch,
                    seq,
                    snapshot: snapshot_json,
                });
            }

            let mut snapshot = state
                .host
                .session_snapshot_v2(target_id, now_ms)
                .await
                .map_err(|err| RpcWireError::new(RpcErrorCode::SessionNotFound, err.to_string()))?;
            let resolved_id = snapshot.session_id.clone();
            let sid_arc: Arc<str> = Arc::from(resolved_id.as_str());
            let hub = state.background_hub_for_session(&resolved_id);
            let plan = hub.subscribe_with_cursor(from_seq.map(|_| hub.epoch()), from_seq);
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
                } => {
                    // Re-read snapshot after subscribing `rx` so any event published
                    // before/during capture is either in `snapshot` or in `rx` with `seq > current_seq`.
                    snapshot = state
                        .host
                        .session_snapshot_v2(&resolved_id, pi_core::time::unix_timestamp_ms())
                        .await
                        .map_err(|err| {
                            RpcWireError::new(RpcErrorCode::SessionNotFound, err.to_string())
                        })?;
                    let post_seq = hub.current_seq().max(current_seq);
                    (epoch, post_seq, Vec::new(), rx)
                }
            };
            snapshot.epoch = epoch;
            snapshot.seq = seq;
            let snapshot_json = serde_json::to_value(&snapshot).map_err(|err| {
                RpcWireError::new(
                    RpcErrorCode::Internal,
                    format!("failed to serialize session snapshot: {err}"),
                )
            })?;

            let out_clone = Arc::clone(out_queue);
            let stop_signal = state.stop_signal.clone();
            let host_clone = Arc::clone(&state.host);
            let hub_clone = Arc::clone(&hub);
            let sub_id = resolved_id.clone();
            if let Some(prev) = active_subscriptions.remove(&resolved_id) {
                prev.abort();
            }
            let forward_task = tokio::spawn(async move {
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
                                Ok(SessionHubEvent::SessionClosed { .. }) => break,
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
            active_subscriptions.insert(resolved_id.clone(), forward_task);

            Ok(RpcData::SessionSubscribed {
                session_id: Arc::from(resolved_id.as_str()),
                epoch,
                seq,
                snapshot: snapshot_json,
            })
        }
        RpcCommand::UnsubscribeSession {} => {
            if let Some(target_id) = target
                && let Some(task) = active_subscriptions.remove(target_id)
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
                RpcWireError::new(RpcErrorCode::InvalidCommand, "prompt requires sessionId")
            })?;
            let trimmed = message.trim();
            if trimmed.is_empty() && images.is_empty() {
                return Err(RpcWireError::new(
                    RpcErrorCode::InvalidCommand,
                    "prompt text must not be empty",
                ));
            }
            if let Some(mgr) = interactive_manager(state)
                && let Some(entry) = mgr.get_live_session(target_id).await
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
                    .map_err(daemon_error_to_rpc)?;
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
            let is_follow_up = matches!(request.command, RpcCommand::FollowUp { .. });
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
                && let Some(entry) = mgr.get_live_session(target_id).await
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
                    .map_err(daemon_error_to_rpc)?;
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
                // Follow-up queues cleanly via durable inbox rather than interrupting mid-turn.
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
                RpcWireError::new(RpcErrorCode::InvalidCommand, "abort requires sessionId")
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
        RpcCommand::UiResponse { request_id, value } => {
            let target_id = target.ok_or_else(|| {
                RpcWireError::new(
                    RpcErrorCode::InvalidCommand,
                    "ui_response requires sessionId",
                )
            })?;
            if let Some(mgr) = interactive_manager(state)
                && let Some(entry) = mgr.get_live_session(target_id).await
            {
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
                    .send_rpc_raw(payload, "cli:attach")
                    .map_err(daemon_error_to_rpc)?;
                return Ok(RpcData::Empty);
            }
            Err(RpcWireError::new(
                RpcErrorCode::SessionNotFound,
                format!("interactive session `{target_id}` not found for ui_response"),
            ))
        }
        RpcCommand::PermissionResponse {
            request_id,
            decision,
        } => {
            if let Some(target_id) = target
                && let Some(mgr) = interactive_manager(state)
                && let Some(entry) = mgr.get_live_session(target_id).await
                && entry
                    .ui_bridge()
                    .has_pending_interaction("permission_response", request_id.as_ref())
            {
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
                let mut payload = json!({
                    "type": "permission_response",
                    "id": request_id.as_ref(),
                });
                if let (Some(dst), Some(src)) = (payload.as_object_mut(), decision_json.as_object())
                {
                    for (k, v) in src {
                        dst.insert(k.clone(), v.clone());
                    }
                }
                entry
                    .send_rpc_raw(payload, "cli:attach")
                    .map_err(daemon_error_to_rpc)?;
                return Ok(RpcData::Empty);
            }

            match decision {
                RpcPermissionDecision::Dismiss { reason } => {
                    let _ = resolve_approval_silently(
                        state,
                        request_id.as_ref(),
                        ApprovalAction::Reject { reason },
                        Some("cli:attach".to_owned()),
                        now_ms,
                    )
                    .map_err(daemon_error_to_rpc)?;
                }
                other => {
                    if let RpcPermissionDecision::AllowAlways {
                        rule: Some(ref rule),
                    } = other
                        && let Some(ref persister) = state.options.rule_persister
                    {
                        let _ = persister(rule);
                    }
                    let action = match other {
                        RpcPermissionDecision::AllowOnce => ApprovalAction::Approve,
                        RpcPermissionDecision::AllowSession
                        | RpcPermissionDecision::AllowAlways { .. } => {
                            ApprovalAction::ApproveForSession
                        }
                        RpcPermissionDecision::Deny { reason } => ApprovalAction::Reject { reason },
                        RpcPermissionDecision::Revise { instruction } => {
                            ApprovalAction::Revise { instruction }
                        }
                        RpcPermissionDecision::Dismiss { .. } => unreachable!(),
                    };
                    let _ = resolve_and_wake_approval(
                        state,
                        request_id.as_ref(),
                        action,
                        Some("cli:attach".to_owned()),
                        now_ms,
                    )
                    .map_err(daemon_error_to_rpc)?;
                }
            }
            Ok(RpcData::Empty)
        }
        RpcCommand::ReleaseSessionLease {} => {
            let target_id = target.ok_or_else(|| {
                RpcWireError::new(
                    RpcErrorCode::InvalidCommand,
                    "release_session_lease requires sessionId",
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
                && let Some(entry) = mgr.get_live_session(target_id).await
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
                    .map_err(daemon_error_to_rpc)?;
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
