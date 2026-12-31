//! `daemon/*` control namespace handlers for local `daemon.sock` JSON-RPC 2.0 IPC.

use std::sync::Arc;

use pi_channel_sdk::{ApprovalAction, ChannelLogLevel, ThreadKey};
use pi_daemon_store::{
    ApprovalResolution, DaemonError, DreamingState, PAIRING_CODE_TTL_MS, RemoteDeviceRole,
    RemotePairReport, build_remote_pairing_uri, memory::dreaming::load_dreaming_state,
};
use pi_rpc::schema::{RpcEventFrame, RpcPermissionDecision, RpcStreamEvent};
use serde_json::{Value, json};

use super::protocol::{DaemonPairReport, DaemonReloadReport, DaemonStatusReport};
use super::server::interactive_manager;
use crate::mux::build_v1_permission_response_payload;
use crate::runtime::{EngineSharedState, log_daemon_event};

pub(super) async fn dispatch_daemon_namespace(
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
                let allow_admin_pair = match params.get("allowAdminPair") {
                    None | Some(Value::Null) => false,
                    Some(Value::Bool(flag)) => *flag,
                    Some(_) => {
                        return Err(DaemonError::InvalidInput(
                            "`allowAdminPair` must be a boolean".to_owned(),
                        ));
                    }
                };
                let issued = state.remote_auth.issue_pairing_code_with_options(
                    role,
                    allow_admin_pair,
                    now_ms,
                )?;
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
                        "issued 6-digit remote device pairing code (role={}, allow_admin_pair={}, expires_at_ms={})",
                        issued.role.as_str(),
                        issued.allow_admin_pair,
                        issued.expires_at_ms
                    ),
                );
                return serde_json::to_value(RemotePairReport {
                    host_id: issued.host_id,
                    code: issued.code,
                    role: issued.role,
                    allow_admin_pair: issued.allow_admin_pair,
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

            let (resolution, wake_receipt_id) = resolve_and_wake_approval_with_rule(
                state,
                approval_id,
                if session_wide {
                    ApprovalAction::ApproveForSession
                } else {
                    ApprovalAction::Approve
                },
                rule.as_deref(),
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
                .ok_or_else(|| DaemonError::InvalidInput("missing `sessionIdOrPath`".to_owned()))?;
            let thread: ThreadKey =
                serde_json::from_value(params.get("thread").cloned().unwrap_or(Value::Null))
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
    resolve_and_wake_approval_with_rule(state, approval_id, action, None, actor_id, now_ms)
}

fn resolve_and_wake_approval_with_rule(
    state: &Arc<EngineSharedState>,
    approval_id: &str,
    action: ApprovalAction,
    custom_rule: Option<&str>,
    actor_id: Option<String>,
    now_ms: i64,
) -> Result<(ApprovalResolution, Option<String>), DaemonError> {
    let actor = actor_id
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "cli:owner".to_owned());

    let (resolution, wake_receipt_id) = state.approvals.resolve_and_enqueue_ipc_wake_with_rule(
        approval_id,
        action,
        custom_rule,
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
