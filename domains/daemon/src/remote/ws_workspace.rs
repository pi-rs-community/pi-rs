//! Remote Gateway `/v1/ws` `workspace/*` handlers, RPC command confinement, and persistent approval resolution.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use pi_channel_sdk::{ApprovalAction, ThreadKey};
use pi_daemon_store::{AuthenticatedRemoteDevice, RemoteScope};
use pi_rpc::jsonrpc::{JsonRpcError, JsonRpcErrorCode};
use pi_rpc::schema::{RpcEventFrame, RpcStreamEvent};
use pi_workspace::CodingContextExt as _;
use serde_json::{Value, json};

use super::ws::run_blocking_ws;
use crate::DaemonSessionHost;
use crate::interactive::InteractiveSessionEntry;
use crate::mux::daemon_error_to_jsonrpc as daemon_err_to_jsonrpc;
use crate::remote::RemoteGatewayState;
use crate::remote::workspace_api::{
    self, canonicalize_allowed_roots, ensure_dir_within_allowed_roots, folder_workspace_id,
    is_canonical_path_allowed, resolve_allowed_workspace_root,
    resolve_prospective_target_canonical,
};

async fn resolve_ws_workspace_target(
    state: &RemoteGatewayState,
    params: &Value,
) -> Result<(String, PathBuf), JsonRpcError> {
    if let Some(ws_id) = params
        .get("workspaceId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let root = resolve_allowed_workspace_root(&state.interactive, &state.allowed_roots, ws_id)
            .await
            .map_err(daemon_err_to_jsonrpc)?;
        return Ok((ws_id.to_owned(), root));
    }
    if let Some(raw_cwd) = params
        .get("cwd")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let raw_cwd_path = PathBuf::from(raw_cwd);
        let allowed_roots = state.allowed_roots.clone();
        let canonical = run_blocking_ws("workspace cwd check", move || {
            let canonical_allowed = canonicalize_allowed_roots(&allowed_roots);
            ensure_dir_within_allowed_roots(&raw_cwd_path, &allowed_roots, &canonical_allowed)
        })
        .await?;
        let ws_id = folder_workspace_id(&canonical);
        return Ok((ws_id, canonical));
    }
    Err(JsonRpcError::new(
        JsonRpcErrorCode::InvalidParams,
        "`workspace/*` requires `workspaceId` or `cwd`",
    ))
}

pub(super) async fn ws_handle_workspace_method(
    state: &RemoteGatewayState,
    auth: &AuthenticatedRemoteDevice,
    method: &str,
    params: &Value,
) -> Result<Value, JsonRpcError> {
    let needed_scope = match method {
        "workspace/gitStatus"
        | "workspace/gitDiff"
        | "workspace/gitBranches"
        | "workspace/gitBranchChanges"
        | "workspace/gitWorktrees" => RemoteScope::GitRead,
        "workspace/gitHunk" | "workspace/gitCommit" => RemoteScope::GitWrite,
        "workspace/fileTree" | "workspace/fileContent" | "workspace/fileSearch" => {
            RemoteScope::FilesRead
        }
        _ => {
            return Err(JsonRpcError::new(
                JsonRpcErrorCode::MethodNotFound,
                format!("unknown workspace method `{method}`"),
            ));
        }
    };
    if !auth.has_scope(needed_scope) {
        return Err(JsonRpcError::new(
            JsonRpcErrorCode::PermissionDenied,
            format!("missing required scope `{needed_scope:?}`"),
        ));
    }

    let (ws_id, root) = resolve_ws_workspace_target(state, params).await?;
    let to_val = |res: serde_json::Result<Value>| {
        res.map_err(|e| JsonRpcError::new(JsonRpcErrorCode::InternalError, e.to_string()))
    };

    match method {
        "workspace/gitStatus" => {
            let out = workspace_api::git_status(&ws_id, &root)
                .await
                .map_err(daemon_err_to_jsonrpc)?;
            to_val(serde_json::to_value(out))
        }
        "workspace/gitBranches" => {
            let out = workspace_api::git_branches(&ws_id, &root)
                .await
                .map_err(daemon_err_to_jsonrpc)?;
            to_val(serde_json::to_value(out))
        }
        "workspace/gitBranchChanges" => {
            let base = params.get("base").and_then(Value::as_str);
            let out = workspace_api::git_branch_changes(&ws_id, &root, base)
                .await
                .map_err(daemon_err_to_jsonrpc)?;
            to_val(serde_json::to_value(out))
        }
        "workspace/gitDiff" => {
            let scope = params
                .get("scope")
                .and_then(Value::as_str)
                .unwrap_or("uncommitted");
            let file = params.get("file").and_then(Value::as_str);
            let base = params.get("base").and_then(Value::as_str);
            let max_bytes = params
                .get("maxBytes")
                .and_then(Value::as_u64)
                .map(|n| n as usize);
            let out = workspace_api::git_diff(&ws_id, &root, scope, file, base, max_bytes)
                .await
                .map_err(daemon_err_to_jsonrpc)?;
            to_val(serde_json::to_value(out))
        }
        "workspace/gitHunk" => {
            let action = params
                .get("action")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    JsonRpcError::new(JsonRpcErrorCode::InvalidParams, "missing `action`")
                })?;
            let patch = params.get("patch").and_then(Value::as_str).ok_or_else(|| {
                JsonRpcError::new(JsonRpcErrorCode::InvalidParams, "missing `patch`")
            })?;
            workspace_api::git_apply_hunk(&root, action, patch)
                .await
                .map_err(daemon_err_to_jsonrpc)?;
            Ok(json!({ "applied": true }))
        }
        "workspace/gitCommit" => {
            let message = params
                .get("message")
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    JsonRpcError::new(JsonRpcErrorCode::InvalidParams, "missing `message`")
                })?;
            let stage_all = params
                .get("stageAll")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let out = workspace_api::git_commit(&root, message, stage_all)
                .await
                .map_err(daemon_err_to_jsonrpc)?;
            to_val(serde_json::to_value(out))
        }
        "workspace/gitWorktrees" => {
            let worktrees = workspace_api::git_worktrees(&root)
                .await
                .map_err(daemon_err_to_jsonrpc)?;
            Ok(json!({ "worktrees": worktrees }))
        }
        "workspace/fileTree" => {
            let rel = params
                .get("path")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let max_depth = params
                .get("maxDepth")
                .and_then(Value::as_u64)
                .map(|n| n as usize)
                .unwrap_or(4);
            let max_entries = params
                .get("maxEntries")
                .and_then(Value::as_u64)
                .map(|n| n as usize)
                .unwrap_or(500);
            let out = run_blocking_ws("workspace fileTree", move || {
                workspace_api::list_file_tree(&ws_id, &root, rel.as_deref(), max_depth, max_entries)
            })
            .await?;
            to_val(serde_json::to_value(out))
        }
        "workspace/fileContent" => {
            let rel = params.get("path").and_then(Value::as_str).ok_or_else(|| {
                JsonRpcError::new(JsonRpcErrorCode::InvalidParams, "missing `path`")
            })?;
            let start_line = params
                .get("startLine")
                .and_then(Value::as_u64)
                .map(|n| n as usize);
            let end_line = params
                .get("endLine")
                .and_then(Value::as_u64)
                .map(|n| n as usize);
            let max_bytes = params
                .get("maxBytes")
                .and_then(Value::as_u64)
                .map(|n| n as usize);
            let out = workspace_api::read_file_content(
                &ws_id, &root, rel, start_line, end_line, max_bytes,
            )
            .await
            .map_err(daemon_err_to_jsonrpc)?;
            to_val(serde_json::to_value(out))
        }
        "workspace/fileSearch" => {
            let q = params
                .get("query")
                .or_else(|| params.get("q"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let limit = params
                .get("limit")
                .and_then(Value::as_u64)
                .map(|n| n as usize)
                .unwrap_or(50);
            let q_for_search = q.clone();
            let matches = run_blocking_ws("workspace fileSearch", move || {
                workspace_api::search_files(&root, &q_for_search, limit)
            })
            .await?;
            Ok(json!({
                "workspaceId": ws_id,
                "query": q,
                "matches": matches,
            }))
        }
        _ => unreachable!(),
    }
}

pub(super) fn required_scopes_for_rpc_command(command: &Value) -> Vec<RemoteScope> {
    let primary = required_scope_for_rpc_command(command);
    let mut scopes = vec![primary];
    let cmd_type = command.get("type").and_then(Value::as_str).unwrap_or("");
    if cmd_type == "prompt"
        && command
            .get("permissionMode")
            .is_some_and(|val| !val.is_null())
        && !scopes.contains(&RemoteScope::PermissionMode)
    {
        scopes.push(RemoteScope::PermissionMode);
    }
    scopes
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
                let meta = pi_session_store::jsonl_metadata(&canonical_target).map_err(|err| {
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

#[cfg(test)]
pub(super) async fn resolve_daemon_approval_action(
    state: &RemoteGatewayState,
    approval_id: &str,
    action: &str,
    note: Option<String>,
    device_id: &str,
) -> Result<String, pi_daemon_store::DaemonError> {
    resolve_daemon_approval_action_with_options(
        state,
        approval_id,
        action,
        note,
        None,
        true,
        device_id,
    )
    .await
}

pub(super) async fn resolve_daemon_approval_action_with_options(
    state: &RemoteGatewayState,
    approval_id: &str,
    action: &str,
    note: Option<String>,
    custom_rule: Option<&str>,
    wake: bool,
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
    let resolution = if wake {
        let (res, _wake_receipt) = runner.approvals().resolve_and_enqueue_ipc_wake_with_rule(
            approval_id,
            parsed_action,
            custom_rule,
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
        res
    } else {
        runner
            .approvals()
            .resolve_approval(approval_id, parsed_action, &actor, now_ms)?
    };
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
    use tokio::sync::watch;

    use super::super::ws::ActiveWsRegistry;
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
        let header = pi_session::SessionHeader::new("secret-bg-1")
            .with_cwd(&secret_dir)
            .unwrap();
        pi_session_store::create_jsonl_journal(&secret_jsonl, header, &[])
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
        let (driver, _) = pi_plugin::RegistriesBuilder::new()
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
                pi_plugin::ToolCallEvent {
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

        let interactive = Arc::new(
            crate::interactive::InteractiveSessionManager::from_daemon_runner(runner, None)
                .unwrap(),
        );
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

    #[test]
    fn prompt_with_permission_mode_requires_permission_mode_scope() {
        let plain = required_scopes_for_rpc_command(&json!({
            "type": "prompt",
            "message": "hello"
        }));
        assert_eq!(plain, vec![RemoteScope::SessionWrite]);

        let escalated = required_scopes_for_rpc_command(&json!({
            "type": "prompt",
            "message": "hello",
            "permissionMode": "bypass"
        }));
        assert!(escalated.contains(&RemoteScope::SessionWrite));
        assert!(escalated.contains(&RemoteScope::PermissionMode));
    }
}
