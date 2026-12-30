//! Pi stdin/stdout RPC Adapter.
//!
//! Commands and responses use strict LF-delimited JSON. Session events are
//! projected by `pi_json_wire`, so JSON and RPC cannot drift independently.

use std::future::{Future, poll_fn};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;

use pi_agent::QueueMode;
use pi_agent::permissions::{
    InteractivePermissionController, OwnerPermissionMode, PermissionRuleBucket,
};
use pi_core::{ContentBlock, ImageContent, Message, ModelSpec, StopReason, ThinkingLevel};
use pi_session::{
    ForkPosition, PromptDisposition, Session, SessionDocument, SessionEntry, SessionInput,
    SessionManagerError, SessionRecord, SessionReplacement, ShellExecutionOptions,
    aggregate_document_usage, current_session_context_tokens,
};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::json_wire::{compaction_result_json, session_entry_json};
use crate::output::RpcOutput;
use crate::raw_frame::RpcRequestId;

type PromptReceipt = Box<dyn FnOnce(PromptDisposition) + Send>;

#[derive(Debug, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
enum RpcCommand {
    Prompt {
        message: String,
        #[serde(default)]
        images: Vec<ImageContent>,
        streaming_behavior: Option<StreamingBehavior>,
        #[serde(default)]
        model: Option<String>,
        #[serde(default)]
        thinking_level: Option<ThinkingLevel>,
        #[serde(default)]
        permission_mode: Option<crate::schema::RpcPermissionMode>,
    },
    Steer {
        message: String,
        #[serde(default)]
        images: Vec<ImageContent>,
    },
    FollowUp {
        message: String,
        #[serde(default)]
        images: Vec<ImageContent>,
    },
    Abort {},
    Suspend {
        #[serde(default)]
        reason: Option<String>,
    },
    ContinueSuspended {},
    ContinueStopped {},
    ClearQueue {},
    NewSession {
        parent_session: Option<String>,
    },
    GetState {},
    SetModel {
        provider: String,
        model_id: String,
    },
    CycleModel {},
    GetAvailableModels {},
    SetThinkingLevel {
        level: ThinkingLevel,
    },
    CycleThinkingLevel {},
    GetAvailableThinkingLevels {},
    SetSteeringMode {
        mode: RpcQueueMode,
    },
    SetFollowUpMode {
        mode: RpcQueueMode,
    },
    Compact {
        custom_instructions: Option<String>,
    },
    SetAutoCompaction {
        enabled: bool,
    },
    SetAutoRetry {
        enabled: bool,
    },
    AbortRetry {},
    Bash {
        id: Option<String>,
        command: String,
        #[serde(default)]
        exclude_from_context: bool,
    },
    AbortBash {},
    GetSessionStats {},
    GetSessionInspect {},
    ExportHtml {
        output_path: Option<String>,
    },
    SwitchSession {
        session_path: String,
    },
    Fork {
        entry_id: String,
    },
    #[serde(rename = "clone")]
    CloneSession {},
    GetForkMessages {},
    GetEntries {
        since: Option<String>,
    },
    GetRuns {
        #[serde(default)]
        since: Option<String>,
    },
    GetTree {},
    NavigateTree {
        entry_id: String,
        #[serde(default)]
        summarize: bool,
        custom_instructions: Option<String>,
        #[serde(default)]
        replace_instructions: bool,
        label: Option<String>,
    },
    SetLabel {
        entry_id: String,
        label: Option<String>,
    },
    GetLastAssistantText {},
    SetSessionName {
        name: String,
    },
    GetMessages {},
    GetCommands {},
    ResumeInterrupted {
        #[serde(default)]
        restart_limit: Option<u32>,
    },
    AbandonInterrupted {},
    GetPermissionMode {},
    SetPermissionMode {
        mode: OwnerPermissionMode,
    },
    GetPermissionRules {},
    AddPermissionRule {
        bucket: PermissionRuleBucket,
        rule: String,
        #[serde(default = "default_persist_true")]
        persist: bool,
    },
    RemovePermissionRule {
        bucket: PermissionRuleBucket,
        rule: String,
        #[serde(default = "default_persist_true")]
        persist: bool,
    },
    #[serde(other)]
    Unknown,
}

fn default_persist_true() -> bool {
    true
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "camelCase")]
enum StreamingBehavior {
    Steer,
    FollowUp,
}

#[derive(Debug, Clone, Copy, Deserialize)]
enum RpcQueueMode {
    #[serde(rename = "all")]
    All,
    #[serde(rename = "one-at-a-time")]
    OneAtATime,
}

impl From<RpcQueueMode> for QueueMode {
    fn from(value: RpcQueueMode) -> Self {
        match value {
            RpcQueueMode::All => Self::All,
            RpcQueueMode::OneAtATime => Self::OneAtATime,
        }
    }
}

impl RpcCommand {
    const fn name(&self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Prompt { .. } => "prompt",
            Self::Steer { .. } => "steer",
            Self::FollowUp { .. } => "follow_up",
            Self::Abort { .. } => "abort",
            Self::Suspend { .. } => "suspend",
            Self::ContinueSuspended { .. } => "continue_suspended",
            Self::ContinueStopped { .. } => "continue_stopped",
            Self::ClearQueue { .. } => "clear_queue",
            Self::NewSession { .. } => "new_session",
            Self::GetState { .. } => "get_state",
            Self::SetModel { .. } => "set_model",
            Self::CycleModel { .. } => "cycle_model",
            Self::GetAvailableModels { .. } => "get_available_models",
            Self::SetThinkingLevel { .. } => "set_thinking_level",
            Self::CycleThinkingLevel { .. } => "cycle_thinking_level",
            Self::GetAvailableThinkingLevels { .. } => "get_available_thinking_levels",
            Self::SetSteeringMode { .. } => "set_steering_mode",
            Self::SetFollowUpMode { .. } => "set_follow_up_mode",
            Self::Compact { .. } => "compact",
            Self::SetAutoCompaction { .. } => "set_auto_compaction",
            Self::SetAutoRetry { .. } => "set_auto_retry",
            Self::AbortRetry { .. } => "abort_retry",
            Self::Bash { .. } => "bash",
            Self::AbortBash { .. } => "abort_bash",
            Self::GetSessionStats { .. } => "get_session_stats",
            Self::GetSessionInspect { .. } => "get_session_inspect",
            Self::ExportHtml { .. } => "export_html",
            Self::SwitchSession { .. } => "switch_session",
            Self::Fork { .. } => "fork",
            Self::CloneSession { .. } => "clone",
            Self::GetForkMessages { .. } => "get_fork_messages",
            Self::GetEntries { .. } => "get_entries",
            Self::GetRuns { .. } => "get_runs",
            Self::GetTree { .. } => "get_tree",
            Self::NavigateTree { .. } => "navigate_tree",
            Self::SetLabel { .. } => "set_label",
            Self::GetLastAssistantText { .. } => "get_last_assistant_text",
            Self::SetSessionName { .. } => "set_session_name",
            Self::GetMessages { .. } => "get_messages",
            Self::GetCommands { .. } => "get_commands",
            Self::ResumeInterrupted { .. } => "resume_interrupted",
            Self::AbandonInterrupted { .. } => "abandon_interrupted",
            Self::GetPermissionMode { .. } => "get_permission_mode",
            Self::SetPermissionMode { .. } => "set_permission_mode",
            Self::GetPermissionRules { .. } => "get_permission_rules",
            Self::AddPermissionRule { .. } => "add_permission_rule",
            Self::RemovePermissionRule { .. } => "remove_permission_rule",
        }
    }
}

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
    mut connection: crate::ui::RpcConnection,
    shutdown: impl Future<Output = ()>,
    permissions: Option<Arc<InteractivePermissionController>>,
) -> Result<(), String> {
    match connection.protocol_mode() {
        crate::v1_compat::RpcProtocolMode::JsonRpc => {
            return run_connection_jsonrpc(session, export_html, connection, shutdown, permissions)
                .await;
        }
        crate::v1_compat::RpcProtocolMode::V1Compat => {}
    }
    let output = connection.bridge.output.clone();
    connection.bridge.set_session_id(session.id());
    connection
        .bridge
        .bind_generation(&session.current_generation());
    let command_permits = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_RPC_COMMANDS));
    let mut commands = tokio::task::JoinSet::new();
    tokio::pin!(shutdown);
    let mut shutdown_requested = false;
    let result = async {
        loop {
            while let Some(result) = commands.try_join_next() {
                result.map_err(|error| error.to_string())??;
            }
            connection
                .bridge
                .bind_generation(&session.current_generation());
            let line = tokio::select! {
                biased;
                // Read commands already delivered before an idle shutdown request.
                line = connection.commands.recv() => match line {
                    Some(line) => line,
                    None => break,
                },
                () = output.closed() => return Err("RPC output closed".to_string()),
                result = commands.join_next(), if !commands.is_empty() => {
                    if let Some(result) = result {
                        result.map_err(|error| error.to_string())??;
                    }
                    continue;
                },
                () = &mut shutdown, if !shutdown_requested => {
                    shutdown_requested = true;
                    continue;
                },
                () = session.wait_for_idle(), if shutdown_requested && commands.is_empty() => break,
            };
            let input = line?;
            let permit = tokio::select! {
                biased;
                () = output.closed() => return Err("RPC output closed".to_string()),
                permit = Arc::clone(&command_permits).acquire_owned() => {
                    permit.map_err(|_| "RPC command semaphore closed".to_string())?
                }
            };
            let command_session = session.clone();
            let command_bridge = connection.bridge.clone();
            let command_permissions = permissions.clone();
            let mut command = Box::pin(async move {
                let _permit = permit;
                handle_line(
                    command_session,
                    command_bridge,
                    input,
                    export_html,
                    command_permissions,
                )
                .await
            });
            // Pi starts each async handler as its input line arrives. Poll once before
            // spawning so synchronous queries enqueue their responses before EOF can
            // cancel pending commands. The output flush below owns delivery; a handler
            // waiting on output, a hook or a long operation remains concurrent.
            match poll_fn(|cx| Poll::Ready(command.as_mut().poll(cx))).await {
                Poll::Ready(result) => result?,
                Poll::Pending => {
                    commands.spawn(command);
                }
            }
        }
        Ok::<(), String>(())
    }
    .await;

    connection.bridge.close_events();
    connection.bridge.cancel_pending();
    session.abort();
    session.abort_shell();
    commands.abort_all();
    while commands.join_next().await.is_some() {}
    let flushed = output.flush().await;
    result.and(flushed)
}

/// Runs a unified JSON-RPC 2.0 connection over `connection` with mandatory `initialize`
/// handshake, `BoundedCoalescingQueue` delta coalescing, and bidirectional Server Requests.
pub async fn run_connection_jsonrpc(
    session: Session,
    export_html: HtmlExporter,
    mut connection: crate::ui::RpcConnection,
    shutdown: impl Future<Output = ()>,
    permissions: Option<Arc<InteractivePermissionController>>,
) -> Result<(), String> {
    let output = connection.bridge.output.clone();
    connection.bridge.set_session_id(session.id());
    connection
        .bridge
        .bind_generation(&session.current_generation());
    let command_permits = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_RPC_COMMANDS));
    let mut commands = tokio::task::JoinSet::new();
    tokio::pin!(shutdown);
    let mut shutdown_requested = false;
    let result = async {
        loop {
            while let Some(result) = commands.try_join_next() {
                result.map_err(|error| error.to_string())??;
            }
            connection
                .bridge
                .bind_generation(&session.current_generation());
            let line = tokio::select! {
                biased;
                line = connection.commands.recv() => match line {
                    Some(line) => line,
                    None => break,
                },
                () = output.closed() => return Err("RPC output closed".to_string()),
                result = commands.join_next(), if !commands.is_empty() => {
                    if let Some(result) = result {
                        result.map_err(|error| error.to_string())??;
                    }
                    continue;
                },
                () = &mut shutdown, if !shutdown_requested => {
                    shutdown_requested = true;
                    continue;
                },
                () = session.wait_for_idle(), if shutdown_requested && commands.is_empty() => break,
            };
            let input = line?;
            let permit = tokio::select! {
                biased;
                () = output.closed() => return Err("RPC output closed".to_string()),
                permit = Arc::clone(&command_permits).acquire_owned() => {
                    permit.map_err(|_| "RPC command semaphore closed".to_string())?
                }
            };
            let command_session = session.clone();
            let command_bridge = connection.bridge.clone();
            let command_permissions = permissions.clone();
            let mut command = Box::pin(async move {
                let _permit = permit;
                handle_line_jsonrpc(
                    command_session,
                    command_bridge,
                    input,
                    export_html,
                    command_permissions,
                )
                .await
            });
            match poll_fn(|cx| Poll::Ready(command.as_mut().poll(cx))).await {
                Poll::Ready(result) => result?,
                Poll::Pending => {
                    commands.spawn(command);
                }
            }
        }
        Ok::<(), String>(())
    }
    .await;

    connection.bridge.close_events();
    connection.bridge.cancel_pending();
    session.abort();
    session.abort_shell();
    commands.abort_all();
    while commands.join_next().await.is_some() {}
    let flushed = output.flush().await;
    result.and(flushed)
}

async fn handle_line_jsonrpc(
    session: Session,
    bridge: Arc<crate::ui::RpcUiBridge>,
    input: crate::ui::RpcInput,
    export_html: HtmlExporter,
    permissions: Option<Arc<InteractivePermissionController>>,
) -> Result<(), String> {
    use crate::jsonrpc::{
        IncomingJsonRpc, JsonRpcError, JsonRpcErrorCode, encode_error_ndjson, encode_success_ndjson,
    };

    let output = &bridge.output;
    let incoming = match input {
        crate::ui::RpcInput::JsonRpc(frame) => frame,
        crate::ui::RpcInput::Invalid(error) => {
            let err = JsonRpcError::new(JsonRpcErrorCode::ParseError, error);
            let bytes = encode_error_ndjson(None, &err).map_err(|e| e.to_string())?;
            return output.emit_raw(bytes).await;
        }
        _ => return Ok(()),
    };

    match incoming {
        IncomingJsonRpc::Invalid { id, error } => {
            let bytes = encode_error_ndjson(id.as_ref(), &error).map_err(|e| e.to_string())?;
            output.emit_raw(bytes).await
        }
        IncomingJsonRpc::UnmatchedErrorResponse(_) => Ok(()),
        IncomingJsonRpc::Notification(notif) => {
            if notif.method == "$/cancelRequest"
                && let Some(id_val) = notif.params.get("id")
                && let Ok(cancel_id) =
                    serde_json::from_value::<crate::jsonrpc::JsonRpcId>(id_val.clone())
            {
                bridge.cancel_pending_by_id(&cancel_id);
            }
            // Per JSON-RPC 2.0, notifications never receive a response.
            Ok(())
        }
        IncomingJsonRpc::Response { id, result } => {
            bridge.answer_jsonrpc_response(&id, result);
            Ok(())
        }
        IncomingJsonRpc::Request(req) => {
            let req_id = req.id.clone();
            if let Some(outcome) = dispatch_jsonrpc_with_output(
                &session,
                req,
                export_html,
                permissions.as_deref(),
                Some(output.clone()),
                Some(bridge.as_ref()),
            )
            .await
            {
                bridge
                    .publication_barrier(&session.current_generation())
                    .await?;
                let bytes = match outcome {
                    Ok(result) => {
                        encode_success_ndjson(&req_id, &result).map_err(|e| e.to_string())?
                    }
                    Err(err) => {
                        encode_error_ndjson(Some(&req_id), &err).map_err(|e| e.to_string())?
                    }
                };
                output.emit_raw(bytes).await?;
            }
            Ok(())
        }
    }
}

/// Dispatches a strongly-typed JSON-RPC 2.0 [`crate::jsonrpc::JsonRpcRequest`] against an
/// in-process managed [`Session`] (assuming handshake already completed by caller).
pub async fn dispatch_jsonrpc_request(
    session: &Session,
    request: crate::jsonrpc::JsonRpcRequest,
    export_html: HtmlExporter,
    permissions: Option<&InteractivePermissionController>,
) -> Result<Value, crate::jsonrpc::JsonRpcError> {
    dispatch_jsonrpc_inner(session, request, export_html, permissions, None, None)
        .await
        .expect("dispatch_jsonrpc_request without prompt receipt always returns a result")
}

async fn dispatch_jsonrpc_with_output(
    session: &Session,
    request: crate::jsonrpc::JsonRpcRequest,
    export_html: HtmlExporter,
    permissions: Option<&InteractivePermissionController>,
    prompt_output: Option<RpcOutput>,
    ui_bridge: Option<&crate::ui::RpcUiBridge>,
) -> Option<Result<Value, crate::jsonrpc::JsonRpcError>> {
    use crate::jsonrpc::{
        CONTROL_PLANE_PROTOCOL_VERSION, InitializeParams, InitializeResult, JsonRpcError,
        JsonRpcErrorCode, PeerInfo, RuntimeMode,
    };

    if request.method == "initialize" {
        let _params: InitializeParams = match serde_json::from_value(request.params) {
            Ok(p) => p,
            Err(err) => {
                return Some(Err(JsonRpcError::new(
                    JsonRpcErrorCode::InvalidParams,
                    format!("invalid `initialize` params: {err}"),
                )));
            }
        };
        if let Some(bridge) = ui_bridge
            && let Err(err) = bridge.handshake.complete_initialize()
        {
            return Some(Err(err));
        }
        let result = InitializeResult {
            protocol_version: CONTROL_PLANE_PROTOCOL_VERSION,
            server_info: PeerInfo {
                name: "pi-rs".to_owned(),
                version: env!("CARGO_PKG_VERSION").to_owned(),
            },
            runtime_mode: RuntimeMode::Stdio,
            default_session_id: Some(Arc::from(session.id())),
            capabilities: json!({
                "ephemeralMcp": true,
                "workspace": true,
                "runs": true,
                "suspend": true,
                "sessionInspect": true,
                "permissions": permissions.is_some(),
                "sessionRepository": session.session_repository().is_some(),
            }),
        };
        return Some(
            serde_json::to_value(result)
                .map_err(|e| JsonRpcError::new(JsonRpcErrorCode::InternalError, e.to_string())),
        );
    }

    if let Some(bridge) = ui_bridge
        && let Err(err) = bridge.handshake.require_initialized()
    {
        return Some(Err(err));
    }

    dispatch_jsonrpc_inner(
        session,
        request,
        export_html,
        permissions,
        prompt_output,
        ui_bridge,
    )
    .await
}

async fn dispatch_jsonrpc_inner(
    session: &Session,
    request: crate::jsonrpc::JsonRpcRequest,
    export_html: HtmlExporter,
    permissions: Option<&InteractivePermissionController>,
    prompt_output: Option<RpcOutput>,
    ui_bridge: Option<&crate::ui::RpcUiBridge>,
) -> Option<Result<Value, crate::jsonrpc::JsonRpcError>> {
    use crate::jsonrpc::{
        JsonRpcError, JsonRpcErrorCode, encode_success_ndjson, map_jsonrpc_to_rpc_command,
        rpc_data_to_jsonrpc_result, wire_error_to_jsonrpc,
    };
    use crate::schema::{RpcCommand as V2Cmd, RpcData, RpcRequest};

    match request.method.as_str() {
        "ping" => {
            let ts = request.params.get("ts").cloned().unwrap_or(Value::Null);
            return Some(Ok(json!({
                "ts": ts,
                "serverTs": pi_core::time::unix_timestamp_ms(),
            })));
        }
        "session/list" => {
            return Some(repo_list_sessions(session, &request.params).await);
        }
        "session/getSummary" => {
            return Some(repo_get_session_summary(session, &request.params).await);
        }
        "session/search" => {
            return Some(repo_search_sessions(session, &request.params).await);
        }
        "session/delete" => {
            return Some(repo_delete_session(session, &request.params).await);
        }
        _ => {}
    }

    let mapped = match map_jsonrpc_to_rpc_command(&request.method, &request.params) {
        Ok(Some(pair)) => pair,
        Ok(None) => {
            return Some(Err(JsonRpcError::new(
                JsonRpcErrorCode::MethodNotFound,
                format!("unknown or unsupported method `{}`", request.method),
            )));
        }
        Err(err) => return Some(Err(err)),
    };
    let (target_sid, v2_cmd) = mapped;
    if matches!(
        &v2_cmd,
        V2Cmd::CreateSession { .. } | V2Cmd::ReleaseSessionLease {}
    ) {
        return Some(Err(JsonRpcError::new(
            JsonRpcErrorCode::MethodNotFound,
            format!("method `{}` requires daemon session pool", request.method),
        )));
    }

    // For prompt / continue_suspended / continue_stopped, emit a JSON-RPC 2.0 receipt
    // preserving the exact string/integer `JsonRpcId`.
    if matches!(
        &v2_cmd,
        V2Cmd::Prompt { .. } | V2Cmd::ContinueSuspended {} | V2Cmd::ContinueStopped {}
    ) && let Some(output) = prompt_output
    {
        let internal_cmd = match v2_cmd {
            V2Cmd::Prompt {
                message,
                images,
                streaming_behavior,
                model,
                thinking_level,
                permission_mode,
            } => RpcCommand::Prompt {
                message,
                images: images.into_iter().map(Into::into).collect(),
                streaming_behavior: streaming_behavior.map(|b| match b {
                    crate::schema::RpcStreamingBehavior::Steer => StreamingBehavior::Steer,
                    crate::schema::RpcStreamingBehavior::FollowUp => StreamingBehavior::FollowUp,
                }),
                model,
                thinking_level: thinking_level.map(Into::into),
                permission_mode,
            },
            V2Cmd::ContinueSuspended {} => RpcCommand::ContinueSuspended {},
            V2Cmd::ContinueStopped {} => RpcCommand::ContinueStopped {},
            _ => unreachable!(),
        };
        let is_prompt = matches!(&internal_cmd, RpcCommand::Prompt { .. });
        let sent = Arc::new(AtomicBool::new(false));
        let sent_cb = Arc::clone(&sent);
        let req_id_cb = request.id.clone();
        let output_cb = output.clone();
        if let Some(b) = ui_bridge {
            let _ = b.drain_pending_events();
        }
        let receipt: PromptReceipt = Box::new(move |disposition| {
            let payload = if is_prompt {
                disposition_json(disposition)
            } else {
                json!({ "status": "started" })
            };
            if let Ok(bytes) = encode_success_ndjson(&req_id_cb, &payload) {
                let _ = output_cb.enqueue_raw_nowait(bytes);
                sent_cb.store(true, Ordering::Release);
            }
        });

        let outcome = handle_command(
            session,
            internal_cmd,
            export_html,
            Some(receipt),
            permissions,
            Some(&output),
            ui_bridge,
        )
        .await;
        if sent.load(Ordering::Acquire) {
            return None;
        }
        return Some(match outcome {
            Ok(Some(val)) => Ok(val),
            Ok(None) => Ok(json!({})),
            Err(msg) => Err(JsonRpcError::new(JsonRpcErrorCode::InternalError, msg)),
        });
    }

    let synthetic_v2 = RpcRequest {
        id: Arc::from(request.id.as_key_str().as_ref()),
        session_id: target_sid,
        command: v2_cmd,
    };
    let v2_resp = dispatch_v2_with_output(
        session,
        synthetic_v2,
        export_html,
        permissions,
        prompt_output,
        ui_bridge,
    )
    .await?;
    Some(match v2_resp.result {
        Ok(RpcData::Empty) => Ok(json!({})),
        Ok(other) => Ok(rpc_data_to_jsonrpc_result(other)),
        Err(err) => Err(wire_error_to_jsonrpc(err)),
    })
}

fn extract_header_cwd(header: &pi_session::SessionHeader) -> Option<String> {
    header
        .extra
        .get("cwd")
        .and_then(|raw| serde_json::from_str::<String>(raw.get()).ok())
}

fn extract_summary_cwd(summary: &pi_session::SessionSummary) -> Option<String> {
    summary
        .wire_fields
        .get("cwd")
        .and_then(|raw| serde_json::from_str::<String>(raw.get()).ok())
}

fn extract_summary_display_title(summary: &pi_session::SessionSummary) -> Option<String> {
    summary
        .title
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            summary
                .first_user_message
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| s.lines().next().unwrap_or(s).to_owned())
        })
}

fn extract_document_title_and_messages(
    doc: &pi_session::SessionDocument,
) -> (Option<String>, usize) {
    let mut first_user: Option<String> = None;
    let mut msg_count = 0usize;
    for rec in &doc.entries {
        if let pi_session::SessionEntry::Message(m) = rec.entry.as_ref() {
            msg_count += 1;
            if first_user.is_none()
                && let Some(pi_core::Message::User(u)) = m.message.as_standard()
            {
                let text = u
                    .content
                    .iter()
                    .filter_map(|b| match b {
                        pi_core::ContentBlock::Text(t) => Some(t.text.as_str()),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                let trimmed = text.trim();
                if !trimmed.is_empty() {
                    first_user = Some(trimmed.lines().next().unwrap_or(trimmed).to_owned());
                }
            }
        }
    }
    let custom_name = doc
        .name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    (custom_name.or(first_user), msg_count)
}

async fn repo_list_sessions(
    session: &Session,
    params: &Value,
) -> Result<Value, crate::jsonrpc::JsonRpcError> {
    use crate::jsonrpc::{JsonRpcError, JsonRpcErrorCode};
    let Some(repo) = session.session_repository() else {
        return Ok(json!({ "sessions": [] }));
    };
    let cwd_filter = params
        .get("cwd")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let limit = params
        .get("limit")
        .and_then(Value::as_u64)
        .map(|n| n as usize);
    let summaries = repo
        .list()
        .await
        .map_err(|e| JsonRpcError::new(JsonRpcErrorCode::InternalError, e.to_string()))?;
    let active_id = session.id();
    let mut out = Vec::new();
    for sum in summaries {
        if limit.is_some_and(|max| out.len() >= max) {
            break;
        }
        let cwd = extract_summary_cwd(&sum);
        if let Some(target_cwd) = cwd_filter
            && cwd.as_deref() != Some(target_cwd)
        {
            continue;
        }
        let title = if sum.summary_projected {
            extract_summary_display_title(&sum)
        } else {
            repo.read_document(&sum.id)
                .await
                .ok()
                .and_then(|doc| extract_document_title_and_messages(&doc).0)
        };
        out.push(json!({
            "sessionId": sum.id,
            "storageKey": sum.storage_key,
            "cwd": cwd,
            "name": title,
            "isIdle": sum.id != active_id || !session.has_active_run(),
            "updatedAtMs": sum.modified_at as i64,
        }));
    }
    Ok(json!({ "sessions": out }))
}

async fn repo_get_session_summary(
    session: &Session,
    params: &Value,
) -> Result<Value, crate::jsonrpc::JsonRpcError> {
    use crate::jsonrpc::{JsonRpcError, JsonRpcErrorCode};
    let Some(session_id) = params
        .get("sessionId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    else {
        return Err(JsonRpcError::new(
            JsonRpcErrorCode::InvalidParams,
            "`session/getSummary` requires non-empty `sessionId`",
        ));
    };
    let Some(repo) = session.session_repository() else {
        return Err(JsonRpcError::new(
            JsonRpcErrorCode::SessionNotFound,
            format!("no repository configured to inspect session `{session_id}`"),
        ));
    };
    if let Ok(Some(sum)) = repo.find_by_id(session_id).await
        && sum.summary_projected
    {
        return Ok(json!({
            "sessionId": sum.id,
            "storageKey": sum.storage_key,
            "cwd": extract_summary_cwd(&sum),
            "title": extract_summary_display_title(&sum),
            "name": sum.title,
            "messageCount": sum.message_count,
            "updatedAtMs": sum.modified_at as i64,
        }));
    }
    let doc = repo
        .read_document(session_id)
        .await
        .map_err(|err| match err {
            pi_session::HistoryError::NotFound(_) => {
                JsonRpcError::new(JsonRpcErrorCode::SessionNotFound, err.to_string())
            }
            other => JsonRpcError::new(JsonRpcErrorCode::InternalError, other.to_string()),
        })?;
    let (title, message_count) = extract_document_title_and_messages(&doc);
    let summary_meta = repo.find_by_id(&doc.header.id).await.ok().flatten();
    Ok(json!({
        "sessionId": doc.header.id,
        "storageKey": summary_meta.as_ref().and_then(|s| s.storage_key.clone()),
        "cwd": extract_header_cwd(&doc.header),
        "title": title,
        "name": doc.name,
        "messageCount": message_count,
        "updatedAtMs": summary_meta.map_or(doc.header.created_at, |s| s.modified_at as i64),
    }))
}

async fn repo_search_sessions(
    session: &Session,
    params: &Value,
) -> Result<Value, crate::jsonrpc::JsonRpcError> {
    use crate::jsonrpc::{JsonRpcError, JsonRpcErrorCode};
    let Some(query) = params
        .get("query")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    else {
        return Err(JsonRpcError::new(
            JsonRpcErrorCode::InvalidParams,
            "`session/search` requires non-empty `query`",
        ));
    };
    let Some(repo) = session.session_repository() else {
        return Ok(json!({ "sessions": [], "matches": 0 }));
    };
    let case_sensitive = params
        .get("caseSensitive")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let use_regex = params
        .get("regex")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let compiled_regex = if use_regex {
        Some(
            regex::RegexBuilder::new(query)
                .case_insensitive(!case_sensitive)
                .build()
                .map_err(|e| {
                    JsonRpcError::new(
                        JsonRpcErrorCode::InvalidParams,
                        format!("invalid regex `{query}`: {e}"),
                    )
                })?,
        )
    } else {
        None
    };
    let cwd_filter = params
        .get("cwd")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let limit = params
        .get("limit")
        .and_then(Value::as_u64)
        .map_or(50usize, |n| n as usize);
    let needle = if case_sensitive {
        query.to_owned()
    } else {
        query.to_lowercase()
    };

    let summaries = repo
        .list()
        .await
        .map_err(|e| JsonRpcError::new(JsonRpcErrorCode::InternalError, e.to_string()))?;
    let mut matched_sessions = Vec::new();
    let mut total_matches = 0usize;

    for sum in summaries {
        if matched_sessions.len() >= limit {
            break;
        }
        let cwd = extract_summary_cwd(&sum);
        if let Some(target_cwd) = cwd_filter
            && cwd.as_deref() != Some(target_cwd)
        {
            continue;
        }
        let Ok(doc) = repo.read_document(&sum.id).await else {
            continue;
        };
        let (title, _) = extract_document_title_and_messages(&doc);
        let mut hits = Vec::new();
        for rec in &doc.entries {
            let pi_session::SessionEntry::Message(m) = rec.entry.as_ref() else {
                continue;
            };
            let Some(std_msg) = m.message.as_standard() else {
                continue;
            };
            let (role, text) = match std_msg {
                pi_core::Message::User(u) => (
                    "user",
                    u.content
                        .iter()
                        .filter_map(|b| match b {
                            pi_core::ContentBlock::Text(t) => Some(t.text.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                        .join("\n"),
                ),
                pi_core::Message::Assistant(a) => (
                    "assistant",
                    a.content
                        .iter()
                        .filter_map(|b| match b {
                            pi_core::ContentBlock::Text(t) => Some(t.text.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                        .join("\n"),
                ),
                _ => continue,
            };
            for line in text.lines() {
                let matched = if let Some(ref re) = compiled_regex {
                    re.is_match(line)
                } else if case_sensitive {
                    line.contains(&needle)
                } else {
                    line.to_lowercase().contains(&needle)
                };
                if matched {
                    total_matches += 1;
                    if hits.len() < 30 {
                        hits.push(json!({
                            "role": role,
                            "line": line.trim(),
                        }));
                    }
                }
            }
        }
        if !hits.is_empty() {
            matched_sessions.push(json!({
                "sessionId": sum.id,
                "storageKey": sum.storage_key,
                "cwd": cwd,
                "title": title.unwrap_or_default(),
                "updatedAtMs": sum.modified_at as i64,
                "hits": hits,
            }));
        }
    }

    Ok(json!({
        "sessions": matched_sessions,
        "matches": total_matches,
    }))
}

async fn repo_delete_session(
    session: &Session,
    params: &Value,
) -> Result<Value, crate::jsonrpc::JsonRpcError> {
    use crate::jsonrpc::{JsonRpcError, JsonRpcErrorCode};
    let Some(locator) = params
        .get("locator")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    else {
        return Err(JsonRpcError::new(
            JsonRpcErrorCode::InvalidParams,
            "`session/delete` requires non-empty `locator`",
        ));
    };
    if locator == session.id() || locator.ends_with(&format!("/{}", session.id())) {
        return Err(JsonRpcError::new(
            JsonRpcErrorCode::Busy,
            "cannot delete currently active session",
        ));
    }
    let Some(repo) = session.session_repository() else {
        return Err(JsonRpcError::new(
            JsonRpcErrorCode::SessionNotFound,
            "no session repository configured",
        ));
    };
    let deleted = repo
        .delete(locator)
        .await
        .map_err(|err| JsonRpcError::new(JsonRpcErrorCode::InternalError, err.to_string()))?;
    Ok(json!({ "deleted": deleted }))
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
    // Single-pass typed deserialization straight from the frame bytes, avoiding
    // intermediate `serde_json::Value` DOM construction and double-parsing.
    let response = match serde_json::from_slice::<RpcCommand>(frame.frame().as_bytes()) {
        Ok(RpcCommand::Unknown) => Some(error_response(
            fallback_id.as_deref(),
            fallback_command,
            &format!("Unknown command: {fallback_command}"),
        )),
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
    };
    if let Some(response) = response {
        let response = output.prepare_response(response, request_id.as_ref())?;
        // Publications caused by this command must enter the shared writer first.
        // This waits for synchronous projection, not I/O, so piped queries can
        // still enqueue their response during the initial poll before stdin EOF.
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
) -> crate::schema::RpcResponse {
    dispatch_v2_with_output(session, request, export_html, permissions, None, None)
        .await
        .expect("dispatch_v2 without prompt receipt always returns a response")
}

async fn dispatch_v2_with_output(
    session: &Session,
    request: crate::schema::RpcRequest,
    export_html: HtmlExporter,
    permissions: Option<&InteractivePermissionController>,
    prompt_output: Option<RpcOutput>,
    ui_bridge: Option<&crate::ui::RpcUiBridge>,
) -> Option<crate::schema::RpcResponse> {
    use crate::schema::{RpcCommand as V2Cmd, RpcData, RpcErrorCode, RpcResponse, RpcWireError};

    let req_id = request.id;
    let sid = request
        .session_id
        .unwrap_or_else(|| Arc::from(session.id()));

    let mapped: Result<RpcCommand, RpcResponse> = match request.command {
        V2Cmd::SubscribeSession { .. } => {
            // Capture `(epoch, seq)` before taking the state snapshot so any event
            // published concurrently with snapshotting is still observable from `seq`.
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
        V2Cmd::UnsubscribeSession {} => {
            return Some(RpcResponse {
                id: req_id,
                session_id: Some(sid),
                result: Ok(RpcData::Empty),
            });
        }
        V2Cmd::ListSessions {}
        | V2Cmd::CreateSession { .. }
        | V2Cmd::ReleaseSessionLease {}
        | V2Cmd::UiResponse { .. }
        | V2Cmd::PermissionResponse { .. } => {
            return Some(RpcResponse {
                id: req_id,
                session_id: Some(sid),
                result: Err(RpcWireError::new(
                    RpcErrorCode::InvalidCommand,
                    "multiplexed daemon lifecycle command requires DaemonRuntime SessionPool",
                )),
            });
        }
        V2Cmd::Prompt {
            message,
            images,
            streaming_behavior,
            model,
            thinking_level,
            permission_mode,
        } => Ok(RpcCommand::Prompt {
            message,
            images: images.into_iter().map(Into::into).collect(),
            streaming_behavior: streaming_behavior.map(|b| match b {
                crate::schema::RpcStreamingBehavior::Steer => StreamingBehavior::Steer,
                crate::schema::RpcStreamingBehavior::FollowUp => StreamingBehavior::FollowUp,
            }),
            model,
            thinking_level: thinking_level.map(Into::into),
            permission_mode,
        }),
        V2Cmd::Steer { message, images } => Ok(RpcCommand::Steer {
            message,
            images: images.into_iter().map(Into::into).collect(),
        }),
        V2Cmd::FollowUp { message, images } => Ok(RpcCommand::FollowUp {
            message,
            images: images.into_iter().map(Into::into).collect(),
        }),
        V2Cmd::Abort {} => Ok(RpcCommand::Abort {}),
        V2Cmd::Suspend { reason } => Ok(RpcCommand::Suspend { reason }),
        V2Cmd::ContinueSuspended {} => Ok(RpcCommand::ContinueSuspended {}),
        V2Cmd::ContinueStopped {} => Ok(RpcCommand::ContinueStopped {}),
        V2Cmd::ClearQueue {} => Ok(RpcCommand::ClearQueue {}),
        V2Cmd::NewSession { parent_session } => Ok(RpcCommand::NewSession { parent_session }),
        V2Cmd::GetState {} => Ok(RpcCommand::GetState {}),
        V2Cmd::SetModel { provider, model_id } => Ok(RpcCommand::SetModel { provider, model_id }),
        V2Cmd::CycleModel {} => Ok(RpcCommand::CycleModel {}),
        V2Cmd::GetAvailableModels {} => Ok(RpcCommand::GetAvailableModels {}),
        V2Cmd::SetThinkingLevel { level } => Ok(RpcCommand::SetThinkingLevel {
            level: level.into(),
        }),
        V2Cmd::CycleThinkingLevel {} => Ok(RpcCommand::CycleThinkingLevel {}),
        V2Cmd::GetAvailableThinkingLevels {} => Ok(RpcCommand::GetAvailableThinkingLevels {}),
        V2Cmd::SetSteeringMode { mode } => Ok(RpcCommand::SetSteeringMode {
            mode: match mode {
                crate::schema::RpcQueueMode::All => RpcQueueMode::All,
                crate::schema::RpcQueueMode::OneAtATime => RpcQueueMode::OneAtATime,
            },
        }),
        V2Cmd::SetFollowUpMode { mode } => Ok(RpcCommand::SetFollowUpMode {
            mode: match mode {
                crate::schema::RpcQueueMode::All => RpcQueueMode::All,
                crate::schema::RpcQueueMode::OneAtATime => RpcQueueMode::OneAtATime,
            },
        }),
        V2Cmd::Compact {
            custom_instructions,
        } => Ok(RpcCommand::Compact {
            custom_instructions,
        }),
        V2Cmd::SetAutoCompaction { enabled } => Ok(RpcCommand::SetAutoCompaction { enabled }),
        V2Cmd::SetAutoRetry { enabled } => Ok(RpcCommand::SetAutoRetry { enabled }),
        V2Cmd::AbortRetry {} => Ok(RpcCommand::AbortRetry {}),
        V2Cmd::Bash {
            id,
            command,
            exclude_from_context,
        } => Ok(RpcCommand::Bash {
            id: id.or_else(|| Some(req_id.to_string())),
            command,
            exclude_from_context,
        }),
        V2Cmd::AbortBash {} => Ok(RpcCommand::AbortBash {}),
        V2Cmd::GetSessionStats {} => Ok(RpcCommand::GetSessionStats {}),
        V2Cmd::GetSessionInspect {} => Ok(RpcCommand::GetSessionInspect {}),
        V2Cmd::ExportHtml { output_path } => Ok(RpcCommand::ExportHtml { output_path }),
        V2Cmd::SwitchSession { session_path } => Ok(RpcCommand::SwitchSession { session_path }),
        V2Cmd::Fork { entry_id } => Ok(RpcCommand::Fork { entry_id }),
        V2Cmd::CloneSession {} => Ok(RpcCommand::CloneSession {}),
        V2Cmd::GetForkMessages {} => Ok(RpcCommand::GetForkMessages {}),
        V2Cmd::GetEntries { since } => Ok(RpcCommand::GetEntries { since }),
        V2Cmd::GetRuns { since } => Ok(RpcCommand::GetRuns { since }),
        V2Cmd::GetTree {} => Ok(RpcCommand::GetTree {}),
        V2Cmd::NavigateTree {
            entry_id,
            summarize,
            custom_instructions,
            replace_instructions,
            label,
        } => Ok(RpcCommand::NavigateTree {
            entry_id,
            summarize,
            custom_instructions,
            replace_instructions,
            label,
        }),
        V2Cmd::SetLabel { entry_id, label } => Ok(RpcCommand::SetLabel { entry_id, label }),
        V2Cmd::GetLastAssistantText {} => Ok(RpcCommand::GetLastAssistantText {}),
        V2Cmd::SetSessionName { name } => Ok(RpcCommand::SetSessionName { name }),
        V2Cmd::GetMessages {} => Ok(RpcCommand::GetMessages {}),
        V2Cmd::GetCommands {} => Ok(RpcCommand::GetCommands {}),
        V2Cmd::ResumeInterrupted { restart_limit } => {
            Ok(RpcCommand::ResumeInterrupted { restart_limit })
        }
        V2Cmd::AbandonInterrupted {} => Ok(RpcCommand::AbandonInterrupted {}),
        V2Cmd::GetPermissionMode {} => Ok(RpcCommand::GetPermissionMode {}),
        V2Cmd::SetPermissionMode { mode } => {
            Ok(RpcCommand::SetPermissionMode { mode: mode.into() })
        }
        V2Cmd::GetPermissionRules {} => Ok(RpcCommand::GetPermissionRules {}),
        V2Cmd::AddPermissionRule {
            bucket,
            rule,
            persist,
        } => Ok(RpcCommand::AddPermissionRule {
            bucket: bucket.into(),
            rule,
            persist,
        }),
        V2Cmd::RemovePermissionRule {
            bucket,
            rule,
            persist,
        } => Ok(RpcCommand::RemovePermissionRule {
            bucket: bucket.into(),
            rule,
            persist,
        }),
    };

    let internal_cmd = match mapped {
        Ok(cmd) => cmd,
        Err(resp) => return Some(resp),
    };

    let outcome = handle_command(
        session,
        internal_cmd,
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
///
/// Transport adapters own delivery and event subscriptions. This shares command
/// decoding, response correlation and session operations with the stdio adapter
/// without starting a CLI process or acquiring stdin/stdout.
pub async fn dispatch(
    session: &Session,
    parsed: Value,
    export_html: HtmlExporter,
) -> Option<Value> {
    if parsed.get("type").and_then(Value::as_str) == Some("extension_ui_response") {
        // The connection routes UI responses before command dispatch. Embedders using this
        // command-only API own their UI transport; unsolicited responses remain ignored.
        return None;
    }
    let fallback_id = parsed.get("id").and_then(Value::as_str).map(str::to_string);
    let fallback_command = parsed
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("parse")
        .to_string();
    let mut command_value = parsed;
    if let Some(object) = command_value.as_object_mut() {
        object.remove("id");
    }
    let mut command = match serde_json::from_value::<RpcCommand>(command_value) {
        Ok(RpcCommand::Unknown) => {
            return Some(error_response(
                fallback_id.as_deref(),
                &fallback_command,
                &format!("Unknown command: {fallback_command}"),
            ));
        }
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
        let drain_before_receipt =
            bridge_for_receipt.map(|b| b as *const crate::ui::RpcUiBridge as usize);
        prompt_output.map(|output| {
            let sent = sent.clone();
            let id = id.clone();
            let raw_id = raw_id.clone();
            let _ = drain_before_receipt;
            // Drain any pre-prompt ring events synchronously before creating the receipt
            // so startup/prior events always precede the preflight response.
            if let Some(b) = bridge_for_receipt {
                let _ = b.drain_pending_events();
            }
            Box::new(move |disposition| {
                // The runtime invokes this before agent_start; enqueue here rather
                // than after waking a separate command task. The writer owns I/O.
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

async fn apply_prompt_sticky_overrides(
    session: &Session,
    permissions: Option<&InteractivePermissionController>,
    event_output: Option<&RpcOutput>,
    ui_bridge: Option<&crate::ui::RpcUiBridge>,
    model: Option<String>,
    thinking_level: Option<ThinkingLevel>,
    permission_mode: Option<OwnerPermissionMode>,
) -> Result<(), String> {
    // 1. Validate all overrides up front so invalid requests never partially mutate state.
    if permission_mode.is_some() && permissions.is_none() {
        return Err("Permission engine is not enabled for this session".to_owned());
    }
    let resolved_model = if let Some(raw_model) = model
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        let available = session.catalog().available_models();
        let exact = available
            .iter()
            .find(|spec| format!("{}/{}", spec.provider, spec.id) == raw_model)
            .or_else(|| {
                let (prov, mid) = raw_model.split_once('/')?;
                available
                    .iter()
                    .find(|spec| spec.provider.as_str() == prov && spec.id.as_str() == mid)
            });
        let matched = if let Some(spec) = exact {
            Some(spec)
        } else {
            let id_matches: Vec<&ModelSpec> = available
                .iter()
                .filter(|spec| spec.id.as_str() == raw_model)
                .collect();
            if id_matches.len() == 1 {
                Some(id_matches[0])
            } else if id_matches.len() > 1 {
                return Err(format!(
                    "Ambiguous model `{raw_model}`; specify `provider/modelId`"
                ));
            } else {
                None
            }
        };
        let Some(spec) = matched else {
            return Err(format!("Model not found: {raw_model}"));
        };
        Some((spec.provider.clone(), spec.id.clone()))
    } else {
        None
    };

    // 2. Apply in dependency order (permissionMode -> model -> thinkingLevel) with
    // full rollback and deferred notification so runtime failures never leave partial
    // mutations or emit spurious `permissionModeChanged` events.
    let applied_permission = if let (Some(mode), Some(ctrl)) = (permission_mode, permissions) {
        let previous = ctrl.set_mode(mode);
        Some((ctrl, previous, mode))
    } else {
        None
    };

    let mut applied_previous_model = None;
    if let Some((provider, model_id)) = resolved_model {
        let current = session.snapshot().agent;
        if current.provider_id != provider || current.model_id != model_id {
            if let Err(error) = session
                .config()
                .set_model_with_hooks(provider, model_id)
                .await
            {
                if let Some((ctrl, previous, _)) = applied_permission {
                    ctrl.set_mode(previous);
                }
                return Err(error.to_string());
            }
            applied_previous_model = Some((current.provider_id, current.model_id));
        }
    }

    if let Some(level) = thinking_level
        && let Err(error) = session.config().set_thinking_level(level).await
    {
        if let Some((ctrl, previous, _)) = applied_permission {
            ctrl.set_mode(previous);
        }
        if let Some((prev_provider, prev_model_id)) = applied_previous_model {
            let _ = session
                .config()
                .set_model_with_hooks(prev_provider, prev_model_id)
                .await;
        }
        return Err(error.to_string());
    }

    if let Some((_, previous, mode)) = applied_permission
        && previous != mode
        && let Some(output) = event_output
    {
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

    Ok(())
}

async fn handle_command(
    session: &Session,
    command: RpcCommand,
    export_html: HtmlExporter,
    receipt: Option<PromptReceipt>,
    permissions: Option<&InteractivePermissionController>,
    event_output: Option<&RpcOutput>,
    ui_bridge: Option<&crate::ui::RpcUiBridge>,
) -> Result<Option<Value>, String> {
    match command {
        RpcCommand::Unknown => Err("Unknown command".into()),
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
                thinking_level,
                permission_mode.map(Into::into),
            )
            .await?;
            let disposition = start_prompt(
                session.clone(),
                message,
                images,
                streaming_behavior,
                receipt,
            )
            .await?;
            Ok(Some(disposition_json(disposition)))
        }
        RpcCommand::Steer {
            message, images, ..
        } => {
            let disposition =
                queue_message(session, message, images, StreamingBehavior::Steer).await?;
            Ok(Some(disposition_json(disposition)))
        }
        RpcCommand::FollowUp {
            message, images, ..
        } => {
            let disposition =
                queue_message(session, message, images, StreamingBehavior::FollowUp).await?;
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
                .set_thinking_level(level)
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
            let added = ctrl.add_rule(bucket, &rule, persist)?;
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
            let removed = ctrl.remove_rule(bucket, &rule, persist)?;
            Ok(Some(json!({
                "removed": removed,
                "rules": ctrl.rules(),
            })))
        }
    }
}

async fn authorize_rpc_bash(
    session: &Session,
    command: &str,
    request_wire_id: Option<&str>,
    permissions: &InteractivePermissionController,
    ui_bridge: Option<&crate::ui::RpcUiBridge>,
) -> Result<(), String> {
    let mode = permissions.mode();
    let rules = permissions.rules();
    if mode == OwnerPermissionMode::Bypass && rules.deny.is_empty() {
        return Ok(());
    }

    let canonical_args = json!({ "command": command });
    let (decision, is_high_risk) = pi_agent::permissions::InteractivePolicyEvaluator::new()
        .with_environment(session.catalog().env())
        .evaluate(mode, &rules, "bash", &canonical_args);

    match decision {
        pi_agent::permissions::PolicyDecision::Allow => Ok(()),
        pi_agent::permissions::PolicyDecision::Deny { reason } => Err(reason),
        pi_agent::permissions::PolicyDecision::DeferForApproval { summary } => {
            if !is_high_risk && permissions.has_session_grant("bash") {
                return Ok(());
            }
            let Some(bridge) = ui_bridge else {
                return Err(format!(
                    "Approval required in non-interactive mode (fail-closed): {summary}"
                ));
            };
            let suggested_rule = pi_agent::permissions::suggest_allow_rule("bash", &canonical_args);
            let request = pi_agent::permissions::InteractiveApprovalRequest {
                request_id: uuid::Uuid::now_v7().to_string(),
                tool_call_id: request_wire_id
                    .map(ToOwned::to_owned)
                    .unwrap_or_else(|| format!("rpc-bash-{}", uuid::Uuid::now_v7())),
                tool_name: "bash".to_owned(),
                args: canonical_args,
                summary,
                risk: if is_high_risk {
                    pi_agent::permissions::InteractiveApprovalRisk::High
                } else {
                    pi_agent::permissions::InteractiveApprovalRisk::Medium
                },
                mode,
                suggested_rule: suggested_rule.clone(),
                is_subagent: false,
                source_session_id: Some(session.id().to_string()),
            };
            let (_abort_handle, signal) = pi_core::AbortHandle::new();
            let response =
                pi_agent::permissions::InteractiveApprovalPrompt::prompt(bridge, request, signal)
                    .await;
            match response {
                pi_agent::permissions::InteractiveApprovalDecision::AllowOnce => Ok(()),
                pi_agent::permissions::InteractiveApprovalDecision::AllowSession => {
                    if !is_high_risk {
                        permissions.grant_session_tool("bash");
                    }
                    Ok(())
                }
                pi_agent::permissions::InteractiveApprovalDecision::AllowAlways { rule } => {
                    let chosen_rule = rule
                        .as_deref()
                        .map(str::trim)
                        .filter(|r| !r.is_empty())
                        .map(ToOwned::to_owned)
                        .or(suggested_rule);
                    if let Some(rule_to_save) = chosen_rule {
                        let _ =
                            permissions.add_rule(PermissionRuleBucket::Allow, &rule_to_save, true);
                    }
                    Ok(())
                }
                pi_agent::permissions::InteractiveApprovalDecision::Reject { reason } => {
                    let msg = reason
                        .as_deref()
                        .map(str::trim)
                        .filter(|r| !r.is_empty())
                        .map(|r| format!("Tool `bash` rejected by user: {r}"))
                        .unwrap_or_else(|| "Tool `bash` rejected by user.".to_owned());
                    Err(msg)
                }
            }
        }
    }
}

async fn start_prompt(
    session: Session,
    message: String,
    images: Vec<ImageContent>,
    streaming_behavior: Option<StreamingBehavior>,
    receipt: Option<PromptReceipt>,
) -> Result<PromptDisposition, String> {
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let accepted = Arc::new(AtomicBool::new(false));
    let admitted = accepted.clone();
    let running = tokio::spawn(async move {
        session
            .prompt_with_streaming_behavior_and_receipt(
                session_input(message, images),
                streaming_behavior.map(|behavior| match behavior {
                    StreamingBehavior::Steer => pi_plugin::InputStreamingBehavior::Steer,
                    StreamingBehavior::FollowUp => pi_plugin::InputStreamingBehavior::FollowUp,
                }),
                move |disposition| {
                    admitted.store(true, Ordering::Release);
                    if let Some(receipt) = receipt {
                        receipt(disposition);
                    }
                    let _ = sender.send(disposition);
                },
            )
            .await
    });
    // Admission belongs to this request. A disconnected client must not leave
    // an unacknowledged command or input hook running in a detached task.
    let mut pending = PendingPrompt {
        task: Some(running.abort_handle()),
        accepted,
    };
    match receiver.await {
        Ok(disposition) => {
            // Once admitted, the session owns settlement and cancellation.
            pending.task.take();
            Ok(disposition)
        }
        Err(_) => running
            .await
            .map_err(|error| error.to_string())?
            .map(|outcome| outcome.disposition())
            .map_err(session_error_message),
    }
}

async fn start_continuation(
    session: Session,
    stopped_turn: bool,
    receipt: Option<PromptReceipt>,
) -> Result<bool, String> {
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let accepted = Arc::new(AtomicBool::new(false));
    let admitted = accepted.clone();
    let running = tokio::spawn(async move {
        let on_admitted = move || {
            admitted.store(true, Ordering::Release);
            if let Some(receipt) = receipt {
                receipt(PromptDisposition::Started);
            }
            let _ = sender.send(true);
        };
        if stopped_turn {
            session.continue_stopped_on_admission(on_admitted).await
        } else {
            session.continue_suspended_on_admission(on_admitted).await
        }
    });
    let mut pending = PendingPrompt {
        task: Some(running.abort_handle()),
        accepted,
    };
    match receiver.await {
        Ok(started) => {
            pending.task.take();
            Ok(started)
        }
        Err(_) => match running
            .await
            .map_err(|error| error.to_string())?
            .map_err(session_error_message)?
        {
            pi_session::PromptOutcome::Agent(_) => Ok(true),
            _ => Ok(false),
        },
    }
}

struct PendingPrompt {
    task: Option<tokio::task::AbortHandle>,
    accepted: Arc<AtomicBool>,
}

impl Drop for PendingPrompt {
    fn drop(&mut self) {
        if !self.accepted.load(Ordering::Acquire)
            && let Some(task) = self.task.take()
        {
            task.abort();
        }
    }
}

fn disposition_json(disposition: PromptDisposition) -> Value {
    json!({"disposition": match disposition {
        PromptDisposition::Started => "started",
        PromptDisposition::Handled => "handled",
        PromptDisposition::Queued => "queued",
    }})
}

async fn queue_message(
    session: &Session,
    text: String,
    images: Vec<ImageContent>,
    behavior: StreamingBehavior,
) -> Result<PromptDisposition, String> {
    let input = session_input(text, images);
    session
        .queue_user_input(
            input,
            match behavior {
                StreamingBehavior::Steer => pi_plugin::InputStreamingBehavior::Steer,
                StreamingBehavior::FollowUp => pi_plugin::InputStreamingBehavior::FollowUp,
            },
        )
        .await
        .map(|outcome| outcome.disposition())
        .map_err(session_error_message)
}

fn session_error_message(error: pi_session::SessionError) -> String {
    match error {
        pi_session::SessionError::Plugin(error) => error.diagnostic_message(),
        pi_session::SessionError::Runtime(message) => message,
        other => other.to_string(),
    }
}

fn session_input(text: String, images: Vec<ImageContent>) -> SessionInput {
    let input = SessionInput::new(text).with_source(pi_plugin::InputSource::Rpc);
    if images.is_empty() {
        input
    } else {
        input.with_images(images)
    }
}

fn state_json(
    session: &Session,
    permissions: Option<&InteractivePermissionController>,
) -> Result<Value, String> {
    let snapshot = session.snapshot();
    let location = session.location();
    let config = session.config();
    let model = session
        .catalog()
        .model(&snapshot.agent.provider_id, &snapshot.agent.model_id)
        .map(|model| model_json(&model))
        .transpose()?;
    let mut state = omit_null_fields(json!({
        "model": model,
        "thinkingLevel": snapshot.agent.thinking_level,
        "isStreaming": snapshot.agent.is_running || session.has_active_run(),
        "isCompacting": snapshot.compaction.is_some(),
        "isSuspending": snapshot.is_suspending,
        "isSuspended": snapshot.suspended.is_some(),
        "suspendReason": snapshot.suspended,
        "canContinueStopped": session.can_continue_stopped(),
        "steeringMode": queue_mode_name(config.steering_mode()),
        "followUpMode": queue_mode_name(config.follow_up_mode()),
        "sessionFile": location.file_path(),
        "sessionId": session.id(),
        "sessionName": snapshot.name,
        "autoCompactionEnabled": config.auto_compaction_enabled(),
        "autoRetryEnabled": config.auto_retry_enabled(),
        "messageCount": session.context_messages().map_err(|error| error.to_string())?.len(),
        "pendingMessageCount": snapshot.queue.steering.len() + snapshot.queue.follow_up.len(),
        "pendingRecovery": snapshot.pending_recovery,
    }));
    if let Value::Object(map) = &mut state {
        let mut capabilities = json!({
            "ephemeralMcp": true,
            "workspace": true,
            "runs": true,
            "suspend": true,
            "sessionInspect": true,
        });
        if let Some(workspace) = workspace_state_json(session) {
            map.insert("workspace".to_owned(), workspace);
        }
        if let Some(ctrl) = permissions {
            map.insert("permissionMode".to_owned(), json!(ctrl.mode().as_str()));
            map.insert("permissionRules".to_owned(), json!(ctrl.rules()));
            capabilities["permissions"] = json!(true);
        }
        map.insert("capabilities".to_owned(), capabilities);
    }
    Ok(state)
}

fn workspace_state_json(session: &Session) -> Option<Value> {
    let header = session.history().header();
    let raw = header.metadata.as_deref()?;
    let metadata: serde_json::Map<String, Value> = serde_json::from_str(raw.get()).ok()?;
    let workspace_obj = metadata.get("pi-rs.workspace").and_then(Value::as_object);
    let preset_name = metadata
        .get("pi-rs.workspace-preset")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|name| !name.is_empty());
    let confine_to_roots = metadata
        .get("pi-rs.workspace-confine")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    if workspace_obj.is_none() && preset_name.is_none() {
        return None;
    }

    let mut projected = serde_json::Map::new();
    if let Some(name) = preset_name {
        projected.insert("presetName".to_owned(), Value::String(name.to_owned()));
    }
    if confine_to_roots {
        projected.insert("confineToRoots".to_owned(), Value::Bool(true));
    }
    if let Some(spec) = workspace_obj {
        if let Some(primary_root) = spec.get("primaryRoot").cloned() {
            projected.insert("primaryRoot".to_owned(), primary_root);
        }
        if let Some(execution_dir) = spec.get("executionDir").cloned() {
            projected.insert("executionDir".to_owned(), execution_dir);
        }
        if let Some(roots) = spec.get("roots").cloned() {
            projected.insert("roots".to_owned(), roots);
        }
    }
    Some(Value::Object(projected))
}

fn available_thinking_levels(session: &Session) -> Vec<ThinkingLevel> {
    let state = session.snapshot().agent;
    let Some(model) = session.catalog().model(&state.provider_id, &state.model_id) else {
        return ThinkingLevel::ALL.to_vec();
    };
    model.supported_thinking_levels()
}

fn model_json(model: &ModelSpec) -> Result<Value, String> {
    let mut value = serde_json::to_value(model).map_err(|error| error.to_string())?;
    let object = value
        .as_object_mut()
        .ok_or_else(|| "model projection is not an object".to_string())?;
    if object.get("baseUrl").is_none_or(Value::is_null) {
        object.insert(
            "baseUrl".to_string(),
            Value::String(model.base_url.clone().unwrap_or_default()),
        );
    }
    Ok(value)
}

fn omit_null_fields(mut value: Value) -> Value {
    if let Value::Object(object) = &mut value {
        object.retain(|_, value| !value.is_null());
    }
    value
}

fn queue_mode_name(mode: QueueMode) -> &'static str {
    match mode {
        QueueMode::All => "all",
        QueueMode::OneAtATime => "one-at-a-time",
    }
}

fn replacement_cancelled(replacement: SessionReplacement) -> bool {
    replacement == SessionReplacement::Cancelled
}

fn success_response(id: Option<&str>, command: &str, data: Option<Value>) -> Value {
    let mut object = Map::new();
    if let Some(id) = id {
        object.insert("id".to_string(), Value::String(id.to_string()));
    }
    object.insert("type".to_string(), Value::String("response".to_string()));
    object.insert("command".to_string(), Value::String(command.to_string()));
    object.insert("success".to_string(), Value::Bool(true));
    if let Some(data) = data {
        object.insert("data".to_string(), data);
    }
    Value::Object(object)
}

fn error_response(id: Option<&str>, command: &str, error: &str) -> Value {
    let mut object = Map::new();
    if let Some(id) = id {
        object.insert("id".to_string(), Value::String(id.to_string()));
    }
    object.insert("type".to_string(), Value::String("response".to_string()));
    object.insert("command".to_string(), Value::String(command.to_string()));
    object.insert("success".to_string(), Value::Bool(false));
    object.insert("error".to_string(), Value::String(error.to_string()));
    Value::Object(object)
}

fn session_stats_json(session: &Session) -> Result<Value, String> {
    let location = session.location();
    let document = session
        .history()
        .shared_document()
        .map_err(|error| error.to_string())?;
    let mut user_messages = 0usize;
    let mut assistant_messages = 0usize;
    let mut tool_results = 0usize;
    let mut tool_calls = 0usize;
    let mut total_messages = 0usize;
    for record in &document.entries {
        if let SessionEntry::Message(message) = record.entry.as_ref() {
            total_messages += 1;
            match message.message.as_standard() {
                Some(Message::User(_)) => user_messages += 1,
                Some(Message::Assistant(message)) => {
                    assistant_messages += 1;
                    tool_calls += message.tool_calls().len();
                }
                Some(Message::ToolResult(_)) => {
                    tool_results += 1;
                }
                Some(Message::System(_) | Message::Custom(_)) | None => {}
            }
        }
    }
    let usage = aggregate_document_usage(&document);
    let mut value = json!({
        "sessionFile": location.file_path(),
        "sessionId": session.id(),
        "userMessages":user_messages,
        "assistantMessages":assistant_messages,
        "toolCalls":tool_calls,
        "toolResults":tool_results,
        "totalMessages":total_messages,
        "tokens":{
            "input":usage.input,
            "output":usage.output,
            "cacheRead":usage.cache_read,
            "cacheWrite":usage.cache_write,
            "total":usage.input.saturating_add(usage.output).saturating_add(usage.cache_read).saturating_add(usage.cache_write),
        },
        "cost":usage.cost.total,
    });
    let context_window = session.active_context_window().filter(|window| *window > 0);
    if let Some(context_window) = context_window {
        let branch = document
            .branch()
            .map_err(|error| error.to_string())?
            .into_iter()
            .cloned()
            .collect::<Vec<_>>();
        let messages = session
            .context_messages()
            .map_err(|error| error.to_string())?;
        let tokens = current_session_context_tokens(&branch, &messages)
            .map_err(|error| error.to_string())?
            .map(|usage| usage.tokens);
        value["contextUsage"] = json!({
            "tokens":tokens,
            "contextWindow":context_window,
            "percent":tokens.map(|tokens| tokens as f64 / context_window as f64 * 100.0),
        });
    }
    if let Some(budget) = session.estimated_context_budget() {
        let budget_value = serde_json::to_value(budget).map_err(|error| error.to_string())?;
        value["contextBudget"] = omit_null_fields(budget_value);
    }
    Ok(omit_null_fields(value))
}

fn estimate_bytes_tokens(bytes: usize) -> u64 {
    u64::try_from(bytes.div_ceil(4)).unwrap_or(u64::MAX)
}

fn tool_schema_estimated_tokens(spec: &pi_core::ToolSpec) -> u64 {
    let name_len = serde_json::to_string(&spec.name).map_or(spec.name.len() + 2, |s| s.len());
    let desc_len =
        serde_json::to_string(&spec.description).map_or(spec.description.len() + 2, |s| s.len());
    let schema_bytes = b"{\"name\":,\"description\":,\"parameters\":}".len()
        + name_len
        + desc_len
        + spec.parameters.get().len();
    estimate_bytes_tokens(schema_bytes)
}

fn session_inspect_json(session: &Session) -> Result<Value, String> {
    let location = session.location();
    let snapshot = session.snapshot();
    let catalog = session.catalog();
    let inventory = session.runtime_inventory();
    let inspection = session.inspect_system_prompt();

    let active_set: std::collections::HashSet<&str> =
        inspection.active_tools.iter().map(String::as_str).collect();
    let hidden_set: std::collections::HashSet<&str> =
        inspection.hidden_tools.iter().map(String::as_str).collect();

    let sections = inspection
        .sections
        .iter()
        .map(|(name, content)| {
            json!({
                "name": name,
                "content": content,
                "charCount": content.chars().count(),
                "estimatedTokens": estimate_bytes_tokens(content.len()),
            })
        })
        .collect::<Vec<_>>();

    let contributions = inspection
        .contributions
        .iter()
        .filter(|contribution| !contribution.text.is_empty())
        .map(|contribution| {
            let included = inspection.text.contains(&contribution.text);
            json!({
                "category": contribution.category,
                "name": contribution.name,
                "estimatedTokens": estimate_bytes_tokens(contribution.text.len()),
                "included": included,
            })
        })
        .collect::<Vec<_>>();

    let mut tool_catalog = catalog
        .tool_infos()
        .into_iter()
        .map(|info| {
            let origin = match info.discovery.origin {
                pi_plugin::ToolOrigin::Local => "local",
                pi_plugin::ToolOrigin::Mcp => "mcp",
            };
            let exposure = match info.discovery.exposure {
                pi_plugin::ToolExposure::Direct => "direct",
                pi_plugin::ToolExposure::Deferred => "deferred",
            };
            let is_active = active_set.contains(info.spec.name.as_str());
            let is_hidden = hidden_set.contains(info.spec.name.as_str());
            omit_null_fields(json!({
                "name": info.spec.name,
                "description": info.spec.description,
                "origin": origin,
                "exposure": exposure,
                "namespace": info.discovery.namespace.as_ref().map(|ns| ns.name.as_str()),
                "isActive": is_active,
                "isHidden": is_hidden,
                "schemaEstimatedTokens": tool_schema_estimated_tokens(&info.spec),
            }))
        })
        .collect::<Vec<_>>();
    tool_catalog.sort_by(|left, right| {
        let l_name = left.get("name").and_then(Value::as_str).unwrap_or("");
        let r_name = right.get("name").and_then(Value::as_str).unwrap_or("");
        l_name.cmp(r_name)
    });

    let project_resource = |entry: &pi_session::StartupResourceEntry| {
        omit_null_fields(json!({
            "scope": entry.scope,
            "source": entry.source,
            "name": entry.name,
            "path": entry.path,
        }))
    };

    let inventory_diagnostics = inventory
        .diagnostics()
        .iter()
        .map(|diag| {
            omit_null_fields(json!({
                "category": diag.category,
                "message": diag.message,
                "winner": diag.winner,
                "loser": diag.loser,
            }))
        })
        .collect::<Vec<_>>();

    let plugin_diagnostics = catalog
        .plugin_diagnostics()
        .into_iter()
        .map(|diag| {
            omit_null_fields(json!({
                "pluginId": diag.plugin_id,
                "hook": diag.hook,
                "sourcePath": diag.source_path,
                "message": diag.message,
            }))
        })
        .collect::<Vec<_>>();

    let resource_diagnostics = catalog
        .resource_diagnostics()
        .into_iter()
        .map(|diag| {
            omit_null_fields(json!({
                "kind": diag.kind,
                "message": diag.message,
                "path": diag.path.as_ref().map(|path| path.display().to_string()),
                "source": diag.source,
            }))
        })
        .collect::<Vec<_>>();

    let warming_mode = session.cache_warming_mode();
    let warming_status = session.cache_warming_status();
    let warming_state = match warming_status.state {
        pi_session::CacheWarmingState::Inactive => "inactive",
        pi_session::CacheWarmingState::Scheduled => "scheduled",
        pi_session::CacheWarmingState::Refreshing => "refreshing",
    };

    let cwd = session
        .history()
        .header()
        .wire_field_as::<String>("cwd")
        .ok()
        .flatten();

    Ok(omit_null_fields(json!({
        "sessionId": session.id(),
        "sessionFile": location.file_path(),
        "sessionName": snapshot.name,
        "cwd": cwd,
        "prompt": {
            "text": inspection.text,
            "charCount": inspection.text.chars().count(),
            "byteCount": inspection.text.len(),
            "estimatedTokens": estimate_bytes_tokens(inspection.text.len()),
            "isOverridden": inspection.is_overridden,
            "sections": sections,
            "contributions": contributions,
        },
        "tools": {
            "active": inspection.active_tools,
            "hidden": inspection.hidden_tools,
            "catalog": tool_catalog,
        },
        "inventory": {
            "contextFiles": inventory.context_files().iter().map(project_resource).collect::<Vec<_>>(),
            "skills": inventory.skills().iter().map(project_resource).collect::<Vec<_>>(),
            "prompts": inventory.prompts().iter().map(project_resource).collect::<Vec<_>>(),
            "jsExtensions": inventory.js_extensions(),
            "nativePlugins": inventory.configured_native_plugins(),
            "diagnostics": inventory_diagnostics,
        },
        "runtime": {
            "pluginOrder": catalog.plugin_order(),
            "pluginDiagnostics": plugin_diagnostics,
            "resourceDiagnostics": resource_diagnostics,
            "cacheWarmingMode": warming_mode.as_str(),
            "cacheWarmingState": warming_state,
            "cacheWarmingReason": warming_status.reason,
        },
    })))
}

fn tree_json(document: &SessionDocument) -> Result<Vec<Value>, String> {
    // Pre-index children by parent_id and latest legacy label record by targetId
    // in a single O(N) pass instead of scanning all entries per node (O(N^2)).
    let mut children_by_parent: std::collections::HashMap<Option<&str>, Vec<&SessionRecord>> =
        std::collections::HashMap::with_capacity(document.entries.len());
    let mut latest_label_record: std::collections::HashMap<String, &SessionRecord> =
        std::collections::HashMap::new();
    let has_labels = !document.labels.is_empty();

    for record in &document.entries {
        children_by_parent
            .entry(record.parent_id.as_deref())
            .or_default()
            .push(record);
        if has_labels
            && let SessionEntry::Custom(custom) = record.entry.as_ref()
            && custom.custom_type == "pi.coding-agent.legacy.label"
            && let Some(target_id) = custom
                .data
                .as_ref()
                .and_then(|data| crate::json_wire::raw_json_stack_safe(data).ok())
                .and_then(|data| {
                    data.get("targetId")
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned)
                })
        {
            latest_label_record.insert(target_id, record);
        }
    }

    for (parent, entries) in &mut children_by_parent {
        if parent.is_some() && entries.len() > 1 {
            entries.sort_by_key(|record| record.timestamp_ms);
        }
    }

    fn build_children(
        document: &SessionDocument,
        children_by_parent: &std::collections::HashMap<Option<&str>, Vec<&SessionRecord>>,
        latest_label_record: &std::collections::HashMap<String, &SessionRecord>,
        parent: Option<&str>,
    ) -> Result<Vec<Value>, String> {
        let Some(entries) = children_by_parent.get(&parent) else {
            return Ok(Vec::new());
        };
        entries
            .iter()
            .map(|record| {
                let mut node = json!({
                    "entry":session_entry_json(record, document)?,
                    "children":build_children(document, children_by_parent, latest_label_record, Some(&record.id))?,
                });
                if let Some(label) = document.labels.get(&record.id) {
                    node["label"] = json!(label);
                    if let Some(change) = latest_label_record.get(&record.id) {
                        node["labelTimestamp"] = session_entry_json(change, document)?["timestamp"].clone();
                    }
                }
                Ok(node)
            })
            .collect()
    }

    build_children(document, &children_by_parent, &latest_label_record, None)
}

fn user_entry_text(record: &SessionRecord) -> Option<String> {
    let SessionEntry::Message(message) = record.entry.as_ref() else {
        return None;
    };
    let Some(Message::User(user)) = message.message.as_standard() else {
        return None;
    };
    Some(
        user.content
            .iter()
            .filter_map(|content| match content {
                ContentBlock::Text(text) => Some(text.text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join(""),
    )
}

fn fork_error(error: SessionManagerError) -> String {
    match error {
        SessionManagerError::Session(pi_session::SessionError::History(
            pi_session::HistoryError::InvalidForkTarget(_),
        )) => "Invalid entry ID for forking".to_string(),
        error => error.to_string(),
    }
}

fn last_assistant_text(session: &Session) -> Option<String> {
    session
        .context_messages()
        .ok()?
        .iter()
        .rev()
        .filter_map(|message| match message.as_standard() {
            Some(Message::Assistant(message)) => Some(message),
            _ => None,
        })
        .find(|message| {
            message.stop_reason == StopReason::Stop || message.content.iter()
            .any(|block| matches!(block, ContentBlock::Text(text) if !text.text.trim().is_empty()))
        })
        .map(|message| {
            message
                .content
                .iter()
                .filter_map(|block| match block {
                    ContentBlock::Text(text) => Some(text.text.as_str()),
                    _ => None,
                })
                .collect::<String>()
                .trim()
                .to_string()
        })
        .filter(|text| !text.is_empty())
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
            Some(StreamingBehavior::FollowUp)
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
