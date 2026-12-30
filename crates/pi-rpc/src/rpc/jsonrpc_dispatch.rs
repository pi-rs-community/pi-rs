//! JSON-RPC 2.0 single-session request routing and `SessionRepository` query handlers.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use pi_agent::permissions::InteractivePermissionController;
use pi_session::Session;
use serde_json::{Value, json};

use super::{
    HtmlExporter, PromptReceipt, dispatch_v2_with_output, disposition_json, handle_command,
};
use crate::output::RpcOutput;

pub(super) async fn handle_line_jsonrpc(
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
                "pong": true,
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
    let (target_sid, mut v2_cmd) = mapped;
    if matches!(
        &v2_cmd,
        V2Cmd::CreateSession { .. } | V2Cmd::ReleaseSessionLease {}
    ) {
        return Some(Err(JsonRpcError::new(
            JsonRpcErrorCode::MethodNotFound,
            format!("method `{}` requires daemon session pool", request.method),
        )));
    }
    if let V2Cmd::Bash { id, .. } = &mut v2_cmd
        && id.is_none()
    {
        *id = Some(request.id.as_key_str().into_owned());
    }

    // For prompt / continue_suspended / continue_stopped, emit a JSON-RPC 2.0 receipt
    // preserving the exact string/integer `JsonRpcId`.
    if matches!(
        &v2_cmd,
        V2Cmd::Prompt { .. } | V2Cmd::ContinueSuspended {} | V2Cmd::ContinueStopped {}
    ) && let Some(output) = prompt_output
    {
        let is_prompt = matches!(&v2_cmd, V2Cmd::Prompt { .. });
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
            v2_cmd,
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
