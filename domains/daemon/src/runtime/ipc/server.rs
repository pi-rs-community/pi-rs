use std::sync::Arc;

use pi_channel_sdk::{
    ApprovalAction, ChannelLogLevel, ChannelPrincipal, InboundEnvelope, InboundKind, ReplyPolicy,
    ThreadKey,
};
use pi_daemon_store::{
    DaemonError, DreamingState, PAIRING_CODE_TTL_MS, RemotePairReport, build_remote_pairing_uri,
    memory::dreaming::load_dreaming_state,
};
use pi_rpc::schema::{RpcEventFrame, RpcStreamEvent};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::UnixStream;
use tokio::sync::broadcast;

use super::protocol::{
    DaemonPairReport, DaemonReloadReport, DaemonStatusReport, DaemonSteerReport, IpcRequest,
    IpcResponse, read_ndjson_frame, write_ndjson_frame,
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

    loop {
        let maybe_request = tokio::select! {
            () = state.stop_signal.wait() => return Ok(()),
            read_res = read_ndjson_frame::<_, IpcRequest>(&mut reader) => read_res?,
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

    let _ = state.live_events_tx.send(Arc::new(RpcEventFrame {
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

    let _ = state.live_events_tx.send(Arc::new(RpcEventFrame {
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
