//! Pi stdin/stdout RPC Adapter.
//!
//! Commands and responses use strict LF-delimited JSON. Session events are
//! projected by `pi_json_wire`, so JSON and RPC cannot drift independently.

use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use pi_agent::permissions::{InteractivePermissionController, OwnerPermissionMode};
#[cfg(test)]
use pi_core::ModelSpec;
use pi_core::ThinkingLevel;
use pi_session::{ForkPosition, PromptDisposition, Session, ShellExecutionOptions};
use serde_json::{Value, json};

use crate::connection::run_connection_driver;
use crate::json_wire::{compaction_result_json, session_entry_json};
use crate::output::RpcOutput;
use crate::raw_frame::RpcRequestId;
use crate::schema::{
    RpcCommand, RpcData, RpcErrorCode, RpcResponse, RpcStreamingBehavior, RpcWireError,
};

mod jsonrpc_dispatch;
mod projection;
mod prompt_runner;

pub use jsonrpc_dispatch::dispatch_jsonrpc_request;
use jsonrpc_dispatch::handle_line_jsonrpc;
use projection::{
    available_thinking_levels, error_response, fork_error, last_assistant_text, model_json,
    omit_null_fields, replacement_cancelled, session_inspect_json, session_stats_json, state_json,
    success_response, tree_json, user_entry_text,
};
use prompt_runner::{
    apply_prompt_sticky_overrides, authorize_rpc_bash, disposition_json, queue_message,
    session_error_message, start_continuation, start_prompt,
};

type PromptReceipt = Box<dyn FnOnce(PromptDisposition) + Send>;

pub type HtmlExporter = fn(&Session, Option<&str>) -> Result<PathBuf, String>;

/// Maximum concurrent in-flight RPC commands per connection.
pub const MAX_CONCURRENT_RPC_COMMANDS: usize = 32;

pub async fn run(session: Session, export_html: HtmlExporter) -> Result<(), String> {
    run_connection(session, export_html, crate::ui::RpcConnection::stdio()).await
}

/// Runs with the same connection whose UI bridge was installed before session construction.
pub async fn run_connection(
    session: Session,
    export_html: HtmlExporter,
    connection: crate::ui::RpcConnection,
) -> Result<(), String> {
    run_connection_with_shutdown(session, export_html, connection, std::future::pending()).await
}

/// Extension-requested shutdown waits for outstanding responses and session settlement.
/// Closing stdin still cancels outstanding work and disposes the connection immediately.
pub async fn run_connection_with_shutdown(
    session: Session,
    export_html: HtmlExporter,
    connection: crate::ui::RpcConnection,
    shutdown: impl Future<Output = ()>,
) -> Result<(), String> {
    run_connection_with_options(session, export_html, connection, shutdown, None).await
}

/// Runs the RPC connection with an optional live [`InteractivePermissionController`]
/// exposed through `get_state`, `get_permission_mode`, `set_permission_mode`, and rule commands.
///
/// Automatically dispatches to [`run_connection_jsonrpc`] when `connection.protocol_mode()` is
/// [`crate::v1_compat::RpcProtocolMode::JsonRpc`].
pub async fn run_connection_with_options(
    session: Session,
    export_html: HtmlExporter,
    connection: crate::ui::RpcConnection,
    shutdown: impl Future<Output = ()>,
    permissions: Option<Arc<InteractivePermissionController>>,
) -> Result<(), String> {
    if connection.protocol_mode() == crate::v1_compat::RpcProtocolMode::JsonRpc {
        return run_connection_jsonrpc(session, export_html, connection, shutdown, permissions)
            .await;
    }
    run_connection_driver(
        session,
        connection,
        shutdown,
        MAX_CONCURRENT_RPC_COMMANDS,
        move |command_session, command_bridge, input| {
            let command_permissions = permissions.clone();
            async move {
                handle_line(
                    command_session,
                    command_bridge,
                    input,
                    export_html,
                    command_permissions,
                )
                .await
            }
        },
    )
    .await
}

/// Runs a unified JSON-RPC 2.0 connection over `connection` with mandatory `initialize`
/// handshake, `BoundedCoalescingQueue` delta coalescing, and bidirectional Server Requests.
pub async fn run_connection_jsonrpc(
    session: Session,
    export_html: HtmlExporter,
    connection: crate::ui::RpcConnection,
    shutdown: impl Future<Output = ()>,
    permissions: Option<Arc<InteractivePermissionController>>,
) -> Result<(), String> {
    run_connection_driver(
        session,
        connection,
        shutdown,
        MAX_CONCURRENT_RPC_COMMANDS,
        move |command_session, command_bridge, input| {
            let command_permissions = permissions.clone();
            async move {
                handle_line_jsonrpc(
                    command_session,
                    command_bridge,
                    input,
                    export_html,
                    command_permissions,
                )
                .await
            }
        },
    )
    .await
}

async fn handle_line(
    session: Session,
    bridge: Arc<crate::ui::RpcUiBridge>,
    input: crate::ui::RpcInput,
    export_html: HtmlExporter,
    permissions: Option<Arc<InteractivePermissionController>>,
) -> Result<(), String> {
    let output = &bridge.output;
    let frame = match input {
        crate::ui::RpcInput::Frame(frame) => frame,
        crate::ui::RpcInput::JsonRpc(_) => return Ok(()),
        crate::ui::RpcInput::Invalid(error) => {
            return output
                .emit(error_response(
                    None,
                    "parse",
                    &format!("Failed to parse command: {error}"),
                ))
                .await;
        }
    };
    let request_id = frame.id().cloned();
    if matches!(
        frame.command_type(),
        "extension_ui_response" | "permission_response"
    ) {
        return Ok(());
    }
    let fallback_id = match request_id.as_ref() {
        Some(RpcRequestId::String(raw)) => serde_json::from_str::<String>(raw.get()).ok(),
        _ => None,
    };
    let fallback_command = frame.command_type();
    let response = if !RpcCommand::is_known_single_session_type(fallback_command) {
        Some(error_response(
            fallback_id.as_deref(),
            fallback_command,
            &format!("Unknown command: {fallback_command}"),
        ))
    } else {
        match serde_json::from_slice::<RpcCommand>(frame.frame().as_bytes()) {
            Ok(mut command) => {
                if let RpcCommand::Bash { id, .. } = &mut command {
                    *id = fallback_id.clone();
                }
                dispatch_command(
                    &session,
                    command,
                    fallback_id,
                    export_html,
                    Some(output.clone()),
                    request_id.clone(),
                    permissions.as_deref(),
                    Some(bridge.as_ref()),
                )
                .await
            }
            Err(error) => Some(error_response(
                fallback_id.as_deref(),
                fallback_command,
                &format!("Invalid command: {error}"),
            )),
        }
    };
    if let Some(response) = response {
        let response = output.prepare_response(response, request_id.as_ref())?;
        bridge
            .publication_barrier(&session.current_generation())
            .await?;
        output.emit_prepared(response).await?;
    }
    Ok(())
}

/// Dispatches a strongly-typed `pi-rpc` v2 [`crate::schema::RpcRequest`] against an
/// in-process managed [`Session`] and returns a strongly-typed [`crate::schema::RpcResponse`].
pub async fn dispatch_v2(
    session: &Session,
    request: crate::schema::RpcRequest,
    export_html: HtmlExporter,
    permissions: Option<&InteractivePermissionController>,
) -> RpcResponse {
    dispatch_v2_with_output(session, request, export_html, permissions, None, None)
        .await
        .expect("dispatch_v2 without prompt receipt always returns a response")
}

pub(super) async fn dispatch_v2_with_output(
    session: &Session,
    request: crate::schema::RpcRequest,
    export_html: HtmlExporter,
    permissions: Option<&InteractivePermissionController>,
    prompt_output: Option<RpcOutput>,
    ui_bridge: Option<&crate::ui::RpcUiBridge>,
) -> Option<RpcResponse> {
    let req_id = request.id;
    let sid = request
        .session_id
        .unwrap_or_else(|| Arc::from(session.id()));

    let mut command = request.command;
    match &mut command {
        RpcCommand::SubscribeSession { .. } => {
            let cursor = session.subscribe(pi_session::CursorDeliveryMode::LossyUiReset);
            let epoch = cursor.ring().epoch();
            let seq = cursor.ring().head_seq();
            let snap = state_json(session, permissions).unwrap_or(Value::Null);
            return Some(RpcResponse {
                id: req_id,
                session_id: Some(Arc::clone(&sid)),
                result: Ok(RpcData::SessionSubscribed {
                    session_id: sid,
                    epoch,
                    seq,
                    snapshot: snap,
                }),
            });
        }
        RpcCommand::UnsubscribeSession {} => {
            return Some(RpcResponse {
                id: req_id,
                session_id: Some(sid),
                result: Ok(RpcData::Empty),
            });
        }
        RpcCommand::ListSessions {}
        | RpcCommand::CreateSession { .. }
        | RpcCommand::ReleaseSessionLease {}
        | RpcCommand::UiResponse { .. }
        | RpcCommand::PermissionResponse { .. } => {
            return Some(RpcResponse {
                id: req_id,
                session_id: Some(sid),
                result: Err(RpcWireError::new(
                    RpcErrorCode::InvalidCommand,
                    "multiplexed daemon lifecycle command requires DaemonRuntime SessionPool",
                )),
            });
        }
        RpcCommand::Bash { id, .. } if id.is_none() => {
            *id = Some(req_id.to_string());
        }
        _ => {}
    }

    let outcome = handle_command(
        session,
        command,
        export_html,
        None,
        permissions,
        prompt_output.as_ref(),
        ui_bridge,
    )
    .await;

    Some(match outcome {
        Ok(Some(value)) => RpcResponse {
            id: req_id,
            session_id: Some(sid),
            result: Ok(RpcData::Payload { value }),
        },
        Ok(None) => RpcResponse {
            id: req_id,
            session_id: Some(sid),
            result: Ok(RpcData::Empty),
        },
        Err(message) => RpcResponse {
            id: req_id,
            session_id: Some(sid),
            result: Err(RpcWireError::new(RpcErrorCode::Internal, message)),
        },
    })
}

/// Dispatch a Pi wire request against an in-process managed session.
pub async fn dispatch(
    session: &Session,
    parsed: Value,
    export_html: HtmlExporter,
) -> Option<Value> {
    if parsed.get("type").and_then(Value::as_str) == Some("extension_ui_response") {
        return None;
    }
    let fallback_id = parsed.get("id").and_then(Value::as_str).map(str::to_string);
    let fallback_command = parsed
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("parse")
        .to_string();
    if !RpcCommand::is_known_single_session_type(&fallback_command) {
        return Some(error_response(
            fallback_id.as_deref(),
            &fallback_command,
            &format!("Unknown command: {fallback_command}"),
        ));
    }
    let mut command_value = parsed;
    if let Some(object) = command_value.as_object_mut() {
        object.remove("id");
    }
    let mut command = match serde_json::from_value::<RpcCommand>(command_value) {
        Ok(command) => command,
        Err(error) => {
            return Some(error_response(
                fallback_id.as_deref(),
                &fallback_command,
                &format!("Invalid command: {error}"),
            ));
        }
    };
    if let RpcCommand::Bash { id, .. } = &mut command {
        *id = fallback_id.clone();
    }
    dispatch_command(
        session,
        command,
        fallback_id,
        export_html,
        None,
        None,
        None,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_command(
    session: &Session,
    command: RpcCommand,
    id: Option<String>,
    export_html: HtmlExporter,
    prompt_output: Option<RpcOutput>,
    raw_id: Option<RpcRequestId>,
    permissions: Option<&InteractivePermissionController>,
    ui_bridge: Option<&crate::ui::RpcUiBridge>,
) -> Option<Value> {
    let name = command.name();
    let sent = Arc::new(AtomicBool::new(false));
    let event_output = prompt_output.clone();
    let receipt: Option<PromptReceipt> = if matches!(
        &command,
        RpcCommand::Prompt { .. }
            | RpcCommand::ContinueSuspended { .. }
            | RpcCommand::ContinueStopped { .. }
    ) {
        let command_name = name;
        let bridge_for_receipt = ui_bridge;
        prompt_output.map(|output| {
            let sent = sent.clone();
            let id = id.clone();
            let raw_id = raw_id.clone();
            if let Some(b) = bridge_for_receipt {
                let _ = b.drain_pending_events();
            }
            Box::new(move |disposition| {
                let payload = if command_name == "prompt" {
                    disposition_json(disposition)
                } else {
                    json!({"status": "started"})
                };
                let _ = output.enqueue_response(
                    success_response(id.as_deref(), command_name, Some(payload)),
                    raw_id.as_ref(),
                );
                sent.store(true, Ordering::Release);
            }) as PromptReceipt
        })
    } else {
        None
    };
    let result = handle_command(
        session,
        command,
        export_html,
        receipt,
        permissions,
        event_output.as_ref(),
        ui_bridge,
    )
    .await;
    if sent.load(Ordering::Acquire) {
        return None;
    }
    Some(match result {
        Ok(data) => success_response(id.as_deref(), name, data),
        Err(error) => error_response(id.as_deref(), name, &error),
    })
}

pub(super) async fn handle_command(
    session: &Session,
    command: RpcCommand,
    export_html: HtmlExporter,
    receipt: Option<PromptReceipt>,
    permissions: Option<&InteractivePermissionController>,
    event_output: Option<&RpcOutput>,
    ui_bridge: Option<&crate::ui::RpcUiBridge>,
) -> Result<Option<Value>, String> {
    match command {
        RpcCommand::Prompt {
            message,
            images,
            streaming_behavior,
            model,
            thinking_level,
            permission_mode,
            ..
        } => {
            apply_prompt_sticky_overrides(
                session,
                permissions,
                event_output,
                ui_bridge,
                model,
                thinking_level.map(Into::into),
                permission_mode.map(Into::into),
            )
            .await?;
            let disposition = start_prompt(
                session.clone(),
                message,
                images.into_iter().map(Into::into).collect(),
                streaming_behavior,
                receipt,
            )
            .await?;
            Ok(Some(disposition_json(disposition)))
        }
        RpcCommand::Steer {
            message, images, ..
        } => {
            let disposition = queue_message(
                session,
                message,
                images.into_iter().map(Into::into).collect(),
                RpcStreamingBehavior::Steer,
            )
            .await?;
            Ok(Some(disposition_json(disposition)))
        }
        RpcCommand::FollowUp {
            message, images, ..
        } => {
            let disposition = queue_message(
                session,
                message,
                images.into_iter().map(Into::into).collect(),
                RpcStreamingBehavior::FollowUp,
            )
            .await?;
            Ok(Some(disposition_json(disposition)))
        }
        RpcCommand::Abort { .. } => {
            session.abort_and_wait().await;
            Ok(None)
        }
        RpcCommand::Suspend { reason } => {
            let summary = reason
                .as_deref()
                .map(str::trim)
                .filter(|text| !text.is_empty())
                .unwrap_or("Paused by user");
            let accepted = session.suspend(pi_core::SuspendReason::user_paused(summary));
            Ok(Some(json!({
                "accepted": accepted,
                "isSuspending": session.is_suspending(),
                "isSuspended": session.suspended_reason().is_some(),
            })))
        }
        RpcCommand::ContinueSuspended {} => {
            let started = start_continuation(session.clone(), false, receipt).await?;
            Ok(Some(json!({
                "status": if started { "started" } else { "nothing_to_resume" }
            })))
        }
        RpcCommand::ContinueStopped {} => {
            let started = start_continuation(session.clone(), true, receipt).await?;
            Ok(Some(json!({
                "status": if started { "started" } else { "nothing_to_resume" }
            })))
        }
        RpcCommand::ClearQueue { .. } => {
            let queue = session
                .queue()
                .clear()
                .await
                .map_err(|error| error.to_string())?;
            Ok(Some(json!({
                "steering":queue.steering,
                "followUp":queue.follow_up,
            })))
        }
        RpcCommand::NewSession { parent_session, .. } => {
            let metadata = parent_session
                .filter(|parent| !parent.is_empty())
                .map(|parent| {
                    let mut map = serde_json::Map::new();
                    map.insert("pi.coding-agent.parentSession".into(), json!(parent));
                    map
                });
            let replacement = session
                .new_session(pi_plugin::NewSessionOptions {
                    parent_session: None,
                    metadata,
                })
                .await
                .map_err(|error| error.to_string())?;
            Ok(Some(
                json!({"cancelled":replacement_cancelled(replacement)}),
            ))
        }
        RpcCommand::GetState { .. } => Ok(Some(state_json(session, permissions)?)),
        RpcCommand::SetModel {
            provider, model_id, ..
        } => {
            let model = session
                .catalog()
                .available_models()
                .into_iter()
                .find(|model| model.provider.as_str() == provider && model.id.as_str() == model_id)
                .ok_or_else(|| format!("Model not found: {provider}/{model_id}"))?;
            session
                .config()
                .set_model_with_hooks(provider.into(), model_id.into())
                .await
                .map_err(|error| error.to_string())?;
            Ok(Some(model_json(&model)?))
        }
        RpcCommand::CycleModel { .. } => {
            let Some(result) = session
                .config()
                .cycle_model_with_hooks()
                .await
                .map_err(|error| error.to_string())?
            else {
                return Ok(Some(Value::Null));
            };
            Ok(Some(json!({
                "model":model_json(&result.model)?,
                "thinkingLevel":result.thinking_level,
                "isScoped":result.is_scoped,
            })))
        }
        RpcCommand::GetAvailableModels { .. } => {
            let models = session
                .catalog()
                .available_models()
                .iter()
                .map(model_json)
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Some(json!({"models":models})))
        }
        RpcCommand::SetThinkingLevel { level, .. } => {
            session
                .config()
                .set_thinking_level(level.into())
                .await
                .map_err(|error| error.to_string())?;
            Ok(None)
        }
        RpcCommand::CycleThinkingLevel { .. } => {
            let levels = available_thinking_levels(session);
            if levels == [ThinkingLevel::Off] {
                return Ok(Some(Value::Null));
            }
            let active = session.snapshot().agent.thinking_level;
            let index = levels
                .iter()
                .position(|level| *level == active)
                .map_or(0, |index| (index + 1) % levels.len());
            session
                .config()
                .set_thinking_level(levels[index])
                .await
                .map_err(|error| error.to_string())?;
            Ok(Some(json!({"level":levels[index]})))
        }
        RpcCommand::GetAvailableThinkingLevels { .. } => Ok(Some(json!({
            "levels":available_thinking_levels(session),
        }))),
        RpcCommand::SetSteeringMode { mode, .. } => {
            session
                .config()
                .update_setting(pi_session::SessionSetting::SteeringMode(mode.into()))
                .await
                .map_err(|error| error.to_string())?;
            Ok(None)
        }
        RpcCommand::SetFollowUpMode { mode, .. } => {
            session
                .config()
                .update_setting(pi_session::SessionSetting::FollowUpMode(mode.into()))
                .await
                .map_err(|error| error.to_string())?;
            Ok(None)
        }
        RpcCommand::Compact {
            custom_instructions,
            ..
        } => {
            let completed = session
                .compaction()
                .compact_with_result(custom_instructions)
                .await
                .map_err(|error| match error {
                    pi_session::SessionError::Cancelled(_) => "Compaction cancelled".to_string(),
                    error => error.to_string(),
                })?;
            let document = session
                .history()
                .shared_document()
                .map_err(|error| error.to_string())?;
            let mut result = compaction_result_json(completed.record(), &document)?;
            result["estimatedTokensAfter"] = json!(completed.estimated_tokens_after());
            Ok(Some(result))
        }
        RpcCommand::SetAutoCompaction { enabled, .. } => {
            session
                .config()
                .update_setting(pi_session::SessionSetting::AutoCompaction(enabled))
                .await
                .map_err(|error| error.to_string())?;
            Ok(None)
        }
        RpcCommand::SetAutoRetry { enabled, .. } => {
            session
                .config()
                .update_setting(pi_session::SessionSetting::AutoRetry(enabled))
                .await
                .map_err(|error| error.to_string())?;
            Ok(None)
        }
        RpcCommand::AbortRetry { .. } => {
            session.abort_retry();
            Ok(None)
        }
        RpcCommand::Bash {
            id,
            command,
            exclude_from_context,
        } => {
            if let Some(ctrl) = permissions {
                authorize_rpc_bash(session, &command, id.as_deref(), ctrl, ui_bridge).await?;
            }
            let result = session
                .execute_shell(
                    command,
                    ShellExecutionOptions {
                        id,
                        exclude_from_context,
                        timeout: None,
                        ..ShellExecutionOptions::default()
                    },
                )
                .await
                .map_err(session_error_message)?;
            Ok(Some(omit_null_fields(json!({
                "output":result.output,
                "exitCode":result.exit_code,
                "cancelled":result.cancelled,
                "truncated":result.truncated,
                "fullOutputPath":result.full_output_path,
            }))))
        }
        RpcCommand::AbortBash { .. } => {
            session.abort_shell();
            Ok(None)
        }
        RpcCommand::GetSessionStats { .. } => Ok(Some(session_stats_json(session)?)),
        RpcCommand::GetSessionInspect { .. } => Ok(Some(session_inspect_json(session)?)),
        RpcCommand::ExportHtml { output_path, .. } => {
            let path = export_html(session, output_path.as_deref())?;
            Ok(Some(json!({"path":path})))
        }
        RpcCommand::SwitchSession { session_path, .. } => {
            let replacement = session
                .resume_session(session_path)
                .await
                .map_err(|error| error.to_string())?;
            Ok(Some(
                json!({"cancelled":replacement_cancelled(replacement)}),
            ))
        }
        RpcCommand::Fork { entry_id, .. } => {
            let selected_text = session
                .history()
                .get_entry(&entry_id)
                .and_then(|record| user_entry_text(&record));
            let replacement = session
                .fork_session(entry_id, ForkPosition::Before)
                .await
                .map_err(fork_error)?;
            Ok(Some(json!({
                "text":(!replacement_cancelled(replacement)).then_some(selected_text).flatten(),
                "cancelled":replacement_cancelled(replacement),
            }))
            .map(omit_null_fields))
        }
        RpcCommand::CloneSession { .. } => {
            let leaf = session
                .history()
                .leaf_id()
                .ok_or_else(|| "Cannot clone session: no current entry selected".to_string())?;
            let replacement = session
                .fork_session(leaf, ForkPosition::At)
                .await
                .map_err(fork_error)?;
            Ok(Some(
                json!({"cancelled":replacement_cancelled(replacement)}),
            ))
        }
        RpcCommand::GetForkMessages { .. } => {
            let document = session
                .history()
                .shared_document()
                .map_err(|error| error.to_string())?;
            let messages = document
                .entries
                .iter()
                .filter_map(|record| {
                    user_entry_text(record)
                        .filter(|text| !text.is_empty())
                        .map(|text| json!({"entryId":record.id,"text":text}))
                })
                .collect::<Vec<_>>();
            Ok(Some(json!({"messages":messages})))
        }
        RpcCommand::GetEntries { since, .. } => {
            let document = session
                .history()
                .shared_document()
                .map_err(|error| error.to_string())?;
            let start = match since {
                Some(id) => document
                    .entries
                    .iter()
                    .rposition(|entry| entry.id == id)
                    .map(|index| index + 1)
                    .ok_or_else(|| format!("Entry not found: {id}"))?,
                None => 0,
            };
            let entries = document.entries[start..]
                .iter()
                .map(|record| session_entry_json(record, &document))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(Some(json!({
                "entries":entries,
                "leafId":document.leaf_id(pi_session::MAIN_LANE).map_err(|error| error.to_string())?,
            })))
        }
        RpcCommand::GetRuns { since, .. } => {
            let document = session
                .history()
                .shared_document()
                .map_err(|error| error.to_string())?;
            let all_runs = pi_session::summarize_main_lane_runs(&document);
            let start = match since {
                Some(id) => all_runs
                    .iter()
                    .rposition(|run| run.run_id == id)
                    .map(|index| index + 1)
                    .ok_or_else(|| format!("Run not found: {id}"))?,
                None => 0,
            };
            Ok(Some(json!({
                "runs": &all_runs[start..],
            })))
        }
        RpcCommand::GetTree { .. } => {
            let document = session
                .history()
                .shared_document()
                .map_err(|error| error.to_string())?;
            Ok(Some(json!({
                "tree":tree_json(&document)?,
                "leafId":document.leaf_id(pi_session::MAIN_LANE).map_err(|error| error.to_string())?,
            })))
        }
        RpcCommand::NavigateTree {
            entry_id,
            summarize,
            custom_instructions,
            replace_instructions,
            label,
            ..
        } => {
            if summarize {
                session
                    .navigation()
                    .summarize_branch_and_checkout(
                        &entry_id,
                        custom_instructions,
                        replace_instructions,
                        label,
                    )
                    .await
                    .map_err(|error| error.to_string())?;
            } else {
                session
                    .navigation()
                    .checkout(Some(&entry_id))
                    .await
                    .map_err(|error| error.to_string())?;
                if let Some(label) = label {
                    session
                        .navigation()
                        .set_label(&entry_id, Some(label))
                        .await
                        .map_err(|error| error.to_string())?;
                }
            }
            Ok(Some(json!({"cancelled":false})))
        }
        RpcCommand::SetLabel {
            entry_id, label, ..
        } => {
            session
                .navigation()
                .set_label(&entry_id, label)
                .await
                .map_err(|error| error.to_string())?;
            Ok(None)
        }
        RpcCommand::GetLastAssistantText { .. } => Ok(Some(omit_null_fields(json!({
            "text":last_assistant_text(session),
        })))),
        RpcCommand::SetSessionName { name, .. } => {
            let name = name.trim();
            if name.is_empty() {
                return Err("Session name cannot be empty".to_string());
            }
            session
                .config()
                .set_name_detached(Some(name.to_string()))
                .await
                .map_err(|error| error.to_string())?;
            Ok(None)
        }
        RpcCommand::GetMessages { .. } => Ok(Some(json!({
            "messages":session.context_messages().map_err(|error| error.to_string())?,
        }))),
        RpcCommand::GetCommands { .. } => {
            let mut catalog = session.catalog().command_catalog();
            catalog.sort_by_key(|command| match command.metadata.source {
                pi_plugin::CommandSource::Extension => 0,
                pi_plugin::CommandSource::Prompt => 1,
                pi_plugin::CommandSource::Skill => 2,
            });
            let commands = catalog
                .into_iter()
                .map(|command| {
                    json!({
                        "name":command.spec.name,
                        "description":command.spec.description,
                        "source":command.metadata.source,
                        "sourceInfo":command.metadata.source_info,
                    })
                })
                .collect::<Vec<_>>();
            Ok(Some(json!({"commands":commands})))
        }
        RpcCommand::ResumeInterrupted { restart_limit } => {
            let options = pi_session::ReplayOptions {
                restart_limit: restart_limit
                    .unwrap_or_else(|| pi_session::ReplayOptions::default().restart_limit),
            };
            let outcome = session
                .resume_interrupted(options)
                .await
                .map_err(session_error_message)?;
            let data = match outcome {
                pi_session::ResumeOutcome::NothingToResume => {
                    if session.can_continue_suspended() {
                        match session
                            .continue_suspended()
                            .await
                            .map_err(session_error_message)?
                        {
                            pi_session::PromptOutcome::Agent(_) => json!({"status": "completed"}),
                            _ => json!({"status": "nothing_to_resume"}),
                        }
                    } else if session.can_continue_stopped() {
                        match session
                            .continue_stopped()
                            .await
                            .map_err(session_error_message)?
                        {
                            pi_session::PromptOutcome::Agent(_) => json!({"status": "completed"}),
                            _ => json!({"status": "nothing_to_resume"}),
                        }
                    } else {
                        json!({"status": "nothing_to_resume"})
                    }
                }
                pi_session::ResumeOutcome::Completed(_) => json!({"status": "completed"}),
                pi_session::ResumeOutcome::CircuitBroken { run_id, attempts } => json!({
                    "status": "circuit_broken",
                    "runId": run_id,
                    "attempts": attempts,
                }),
            };
            Ok(Some(data))
        }
        RpcCommand::AbandonInterrupted {} => {
            let abandoned = session
                .abandon_interrupted()
                .await
                .map_err(session_error_message)?;
            Ok(Some(json!({"abandoned": abandoned})))
        }
        RpcCommand::GetPermissionMode {} => {
            let ctrl = permissions
                .ok_or_else(|| "Permission engine is not enabled for this session".to_owned())?;
            Ok(Some(json!({
                "mode": ctrl.mode().as_str(),
                "rules": ctrl.rules(),
                "capabilities": { "permissions": true },
            })))
        }
        RpcCommand::SetPermissionMode { mode } => {
            let mode: OwnerPermissionMode = mode.into();
            let ctrl = permissions
                .ok_or_else(|| "Permission engine is not enabled for this session".to_owned())?;
            let previous = ctrl.set_mode(mode);
            if let Some(output) = event_output {
                if output.protocol_mode() == crate::v1_compat::RpcProtocolMode::JsonRpc {
                    if let Some(b) = ui_bridge {
                        let _ = b.drain_pending_events();
                    }
                    let (sid, epoch, seq) = ui_bridge.map_or_else(
                        || (Arc::from(session.id()), 0, 0),
                        |b| b.current_session_identity_and_next_seq(),
                    );
                    if let Ok(bytes) = crate::jsonrpc::encode_notification_ndjson(
                        "session/permissionModeChanged",
                        &json!({
                            "sessionId": sid,
                            "epoch": epoch,
                            "seq": seq,
                            "mode": mode.as_str(),
                            "previousMode": previous.as_str(),
                        }),
                    ) {
                        let _ = output.enqueue_raw_nowait(bytes);
                    }
                } else {
                    let _ = output.enqueue(json!({
                        "type": "permission_mode_changed",
                        "mode": mode.as_str(),
                        "previousMode": previous.as_str(),
                    }));
                }
            }
            Ok(Some(json!({
                "mode": mode.as_str(),
                "previousMode": previous.as_str(),
            })))
        }
        RpcCommand::GetPermissionRules {} => {
            let ctrl = permissions
                .ok_or_else(|| "Permission engine is not enabled for this session".to_owned())?;
            Ok(Some(json!({
                "mode": ctrl.mode().as_str(),
                "rules": ctrl.rules(),
            })))
        }
        RpcCommand::AddPermissionRule {
            bucket,
            rule,
            persist,
        } => {
            let ctrl = permissions
                .ok_or_else(|| "Permission engine is not enabled for this session".to_owned())?;
            let added = ctrl.add_rule(bucket.into(), &rule, persist)?;
            Ok(Some(json!({
                "added": added,
                "rules": ctrl.rules(),
            })))
        }
        RpcCommand::RemovePermissionRule {
            bucket,
            rule,
            persist,
        } => {
            let ctrl = permissions
                .ok_or_else(|| "Permission engine is not enabled for this session".to_owned())?;
            let removed = ctrl.remove_rule(bucket.into(), &rule, persist)?;
            Ok(Some(json!({
                "removed": removed,
                "rules": ctrl.rules(),
            })))
        }
        RpcCommand::ListSessions {}
        | RpcCommand::CreateSession { .. }
        | RpcCommand::SubscribeSession { .. }
        | RpcCommand::UnsubscribeSession {}
        | RpcCommand::ReleaseSessionLease {}
        | RpcCommand::UiResponse { .. }
        | RpcCommand::PermissionResponse { .. } => Err(
            "multiplexed daemon lifecycle command requires DaemonRuntime SessionPool".to_owned(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn response_wire_omits_absent_ids_and_data() {
        assert_eq!(
            success_response(None, "abort", None),
            json!({"type":"response","command":"abort","success":true})
        );
        assert_eq!(
            error_response(Some("r1"), "set_model", "missing"),
            json!({
                "id":"r1",
                "type":"response",
                "command":"set_model",
                "success":false,
                "error":"missing",
            })
        );
    }

    #[test]
    fn command_parser_uses_pi_camel_case_fields() {
        let command: RpcCommand = serde_json::from_value(json!({
            "id":"r1",
            "type":"prompt",
            "message":"hello",
            "streamingBehavior":"followUp",
            "images":[{"type":"image","data":"YWJj","mimeType":"image/png"}],
        }))
        .unwrap();
        assert_eq!(command.name(), "prompt");
        let RpcCommand::Prompt {
            images,
            streaming_behavior,
            ..
        } = command
        else {
            panic!("prompt command expected");
        };
        assert_eq!(images.len(), 1);
        assert!(matches!(
            streaming_behavior,
            Some(RpcStreamingBehavior::FollowUp)
        ));
    }

    #[test]
    fn model_wire_requires_a_string_base_url() {
        let model = ModelSpec::new("test", "model", "Model", "test-api");
        let projected = model_json(&model).unwrap();
        assert_eq!(projected["baseUrl"], "");
        assert!(projected.get("compat").is_none());
    }

    #[test]
    fn thinking_levels_respect_reasoning_and_explicit_maps() {
        let plain = ModelSpec::new("test", "plain", "Plain", "test-api");
        assert_eq!(plain.supported_thinking_levels(), vec![ThinkingLevel::Off]);

        let mut reasoning = ModelSpec::new("test", "reasoning", "Reasoning", "test-api");
        reasoning.reasoning = true;
        assert_eq!(
            reasoning.supported_thinking_levels(),
            vec![
                ThinkingLevel::Off,
                ThinkingLevel::Minimal,
                ThinkingLevel::Low,
                ThinkingLevel::Medium,
                ThinkingLevel::High,
            ]
        );

        reasoning.thinking_level_map.insert("off".to_string(), None);
        reasoning
            .thinking_level_map
            .insert("xhigh".to_string(), Some("xhigh".to_string()));
        reasoning.thinking_level_map.insert("max".to_string(), None);
        assert_eq!(
            reasoning.supported_thinking_levels(),
            vec![
                ThinkingLevel::Minimal,
                ThinkingLevel::Low,
                ThinkingLevel::Medium,
                ThinkingLevel::High,
                ThinkingLevel::XHigh,
            ]
        );
    }
}
