//! Shared JSON-RPC 2.0 multiplexing engine (`DaemonJsonRpcMux`) across local `daemon.sock`
//! (`LocalIpc`) and remote gateway `WSS /v1/ws` (`RemoteWs`).
//!
//! Deduplicates structured `DaemonError -> JsonRpcError` projection, `CodingMuxDispatcher`
//! cold/catalog routing (`session/*`, `tree/*`), bidirectional `permission/request` and
//! `ui/request` response correlation, interactive `daemon/{approve,reject,revise}` forwarding,
//! and `(epoch, fromSeqExclusive)` `session/subscribe` replay/snapshot streaming.

mod subscribe;

pub use subscribe::{
    enqueue_hub_raw_as_jsonrpc, enqueue_jsonrpc_result, subscribe_background_session,
    subscribe_interactive_entry,
};

use std::path::PathBuf;
use std::sync::Arc;

use pi_agent::permissions::OwnerPermissionMode;
use pi_coding::mux::{
    CodingMuxDispatcher, TransportTrust, enforce_local_only_parameters, mux_error_to_jsonrpc,
};
use pi_daemon_store::{AuthenticatedRemoteDevice, DaemonError, RemoteScope};
use pi_rpc::jsonrpc::{
    JsonRpcError, JsonRpcErrorCode, JsonRpcId, RuntimeMode, parse_permission_response_value,
};
use pi_rpc::schema::RpcPermissionDecision;
use serde_json::{Value, json};

use crate::interactive::InteractiveSessionManager;
use crate::remote::workspace_api::canonicalize_allowed_roots;
use crate::runtime::DaemonSessionHost;

/// Canonical `DaemonError -> JsonRpcError` converter shared by `daemon.sock` and `WSS /v1/ws`,
/// preserving structured `data.details.daemonError` tags.
pub fn daemon_error_to_jsonrpc(err: DaemonError) -> JsonRpcError {
    match err {
        DaemonError::PermissionDenied(msg) => {
            JsonRpcError::new(JsonRpcErrorCode::PermissionDenied, msg)
        }
        DaemonError::InsecurePath(msg) => {
            JsonRpcError::new(JsonRpcErrorCode::PermissionDenied, msg)
                .with_details(json!({ "daemonError": "insecure_path" }))
        }
        DaemonError::InvalidInput(msg) => JsonRpcError::new(JsonRpcErrorCode::InvalidParams, msg),
        DaemonError::FatalStorage(msg) => JsonRpcError::new(JsonRpcErrorCode::InternalError, msg)
            .with_details(json!({ "daemonError": "fatal_storage" })),
        DaemonError::TransientStorage(msg) => {
            JsonRpcError::new(JsonRpcErrorCode::InternalError, msg)
                .with_details(json!({ "daemonError": "transient_storage" }))
        }
        other => JsonRpcError::new(JsonRpcErrorCode::InternalError, other.to_string()),
    }
}

/// Rejects local-only parameters (`ephemeralMcpServers`, `extensions`, `systemPrompt`,
/// `trustOverride`, `workingDirectoryOverride`) when arriving over an untrusted remote transport.
pub fn reject_remote_local_only_params(params: &Value) -> Result<(), JsonRpcError> {
    let trust = TransportTrust::RemoteConfined {
        allowed_roots: Vec::new(),
    };
    let has_mcp = params
        .get("ephemeralMcpServers")
        .is_some_and(|v| !v.is_null() && v.as_array().is_none_or(|a| !a.is_empty()));
    let has_ext = params
        .get("extensions")
        .is_some_and(|v| !v.is_null() && v.as_array().is_none_or(|a| !a.is_empty()));
    let has_prompt = params.get("systemPrompt").is_some_and(|v| !v.is_null());
    let has_trust = params.get("trustOverride").is_some_and(|v| !v.is_null());
    let has_wd_override = params
        .get("workingDirectoryOverride")
        .is_some_and(|v| !v.is_null());
    enforce_local_only_parameters(
        &trust,
        has_mcp,
        has_ext,
        has_prompt,
        has_trust,
        has_wd_override,
    )
    .map_err(mux_error_to_jsonrpc)
}

/// Builds the internal v1 `permission_response` JSON frame expected by an interactive session's UI bridge.
pub fn build_v1_permission_response_payload(id: &str, decision: RpcPermissionDecision) -> Value {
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
        "id": id,
    });
    if let (Some(dst), Some(src)) = (payload.as_object_mut(), decision_json.as_object()) {
        for (k, v) in src {
            dst.insert(k.clone(), v.clone());
        }
    }
    payload
}

/// Per-request transport trust, RBAC scope, and workspace confinement context.
pub enum TransportContext<'a> {
    /// Local trusted `daemon.sock` Unix domain socket / Windows named pipe.
    LocalIpc {
        background_host: Option<&'a Arc<dyn DaemonSessionHost>>,
    },
    /// Authenticated remote gateway `WSS /v1/ws` client confined by device scopes and `allowed_roots`.
    RemoteWs {
        auth: &'a AuthenticatedRemoteDevice,
        allowed_roots: &'a [PathBuf],
    },
}

impl TransportContext<'_> {
    pub fn runtime_mode(&self) -> RuntimeMode {
        match self {
            Self::LocalIpc { .. } => RuntimeMode::Daemon,
            Self::RemoteWs { .. } => RuntimeMode::Gateway,
        }
    }

    pub fn transport_trust(&self) -> TransportTrust {
        match self {
            Self::LocalIpc { .. } => TransportTrust::LocalTrusted,
            Self::RemoteWs { allowed_roots, .. } => TransportTrust::RemoteConfined {
                allowed_roots: (*allowed_roots).to_vec(),
            },
        }
    }

    pub fn require_scope(&self, scope: RemoteScope, label: &str) -> Result<(), JsonRpcError> {
        if let Self::RemoteWs { auth, .. } = self
            && !auth.has_scope(scope)
        {
            return Err(JsonRpcError::new(
                JsonRpcErrorCode::PermissionDenied,
                format!("missing required scope `{label}`"),
            ));
        }
        Ok(())
    }
}

/// Shared JSON-RPC 2.0 session and interaction multiplexer over [`InteractiveSessionManager`].
pub struct DaemonJsonRpcMux<'a> {
    interactive: &'a Arc<InteractiveSessionManager>,
}

impl<'a> DaemonJsonRpcMux<'a> {
    pub const fn new(interactive: &'a Arc<InteractiveSessionManager>) -> Self {
        Self { interactive }
    }

    /// Routes an inbound Client → Server JSON-RPC `Response` answering `permission/request` or `ui/request`.
    pub async fn route_client_interaction_response(
        &self,
        transport: &TransportContext<'_>,
        id: &JsonRpcId,
        result: Result<Value, JsonRpcError>,
        conn_actor: &str,
    ) {
        if let TransportContext::RemoteWs { auth, .. } = transport
            && !auth.has_scope(RemoteScope::ApprovalDecide)
        {
            return;
        }
        let id_key = id.as_key_str();
        let Some((entry, kind)) = self
            .interactive
            .find_session_with_pending_interaction(id_key.as_ref())
            .await
        else {
            return;
        };

        if let TransportContext::RemoteWs { allowed_roots, .. } = transport
            && !allowed_roots.is_empty()
        {
            let canonical_allowed = canonicalize_allowed_roots(allowed_roots);
            if self
                .interactive
                .validate_live_entry_allowed(&entry, allowed_roots, &canonical_allowed)
                .is_err()
            {
                return;
            }
        }

        match kind {
            "permission_response" => {
                if let TransportContext::RemoteWs { auth, .. } = transport
                    && let Ok(ref val) = result
                {
                    let raw_decision = val
                        .get("decision")
                        .or_else(|| val.get("action"))
                        .and_then(Value::as_str);
                    let has_rule_override = val.get("rule").is_some_and(|v| !v.is_null());
                    if (matches!(raw_decision, Some("allow_always" | "allowAlways"))
                        || has_rule_override)
                        && !auth.has_scope(RemoteScope::PermissionMode)
                    {
                        return;
                    }
                }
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
                let payload = build_v1_permission_response_payload(id_key.as_ref(), decision);
                let _ = entry.send_rpc_raw(payload, conn_actor);
            }
            "extension_ui_response" => {
                let mut payload = match result {
                    Ok(val) if val.is_object() => val,
                    Ok(val) => json!({ "value": val }),
                    Err(_) => json!({ "cancelled": true }),
                };
                if let Some(obj) = payload.as_object_mut() {
                    obj.insert("type".to_owned(), json!("extension_ui_response"));
                    obj.insert("id".to_owned(), json!(id_key.as_ref()));
                }
                let _ = entry.send_rpc_raw(payload, conn_actor);
            }
            _ => {}
        }
    }

    /// Resolves a pending interactive `permission_response` if `approval_id` belongs to a live
    /// interactive session. Returns `Ok(None)` when `approval_id` is not an interactive prompt
    /// (allowing the caller to fall through to persistent `ApprovalService` resolution).
    pub async fn try_resolve_interactive_approval(
        &self,
        transport: &TransportContext<'_>,
        method: &str,
        params: &Value,
        approval_id: &str,
        conn_actor: &str,
    ) -> Result<Option<Value>, JsonRpcError> {
        transport.require_scope(RemoteScope::ApprovalDecide, "approval:decide")?;
        let rule = params
            .get("rule")
            .and_then(Value::as_str)
            .map(str::to_owned);
        if rule.is_some() {
            transport.require_scope(RemoteScope::PermissionMode, "permission:mode")?;
        }

        let Some((entry, "permission_response")) = self
            .interactive
            .find_session_with_pending_interaction(approval_id)
            .await
        else {
            return Ok(None);
        };

        if let TransportContext::RemoteWs { allowed_roots, .. } = transport
            && !allowed_roots.is_empty()
        {
            let canonical_allowed = canonicalize_allowed_roots(allowed_roots);
            self.interactive
                .validate_live_entry_allowed(&entry, allowed_roots, &canonical_allowed)
                .map_err(daemon_error_to_jsonrpc)?;
        }

        let decision = match method {
            "daemon/approve" => {
                if rule.is_some() {
                    RpcPermissionDecision::AllowAlways { rule }
                } else if params
                    .get("sessionWide")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
                {
                    RpcPermissionDecision::AllowSession
                } else {
                    RpcPermissionDecision::AllowOnce
                }
            }
            "daemon/reject" => {
                let reason = params
                    .get("reason")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let wake = params.get("wake").and_then(Value::as_bool).unwrap_or(true);
                if wake {
                    RpcPermissionDecision::Deny { reason }
                } else {
                    RpcPermissionDecision::Dismiss { reason }
                }
            }
            "daemon/revise" => {
                let instruction = params
                    .get("instruction")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        JsonRpcError::new(
                            JsonRpcErrorCode::InvalidParams,
                            "`daemon/revise` requires non-empty `instruction`",
                        )
                    })?
                    .to_owned();
                RpcPermissionDecision::Revise { instruction }
            }
            _ => return Ok(None),
        };

        entry
            .send_rpc_raw(
                build_v1_permission_response_payload(approval_id, decision),
                conn_actor,
            )
            .map_err(|e| daemon_error_to_jsonrpc(crate::interactive::mux_err_to_daemon(e)))?;
        Ok(Some(json!({ "resolved": true, "approvalId": approval_id })))
    }

    /// Dispatches cold/catalog/lifecycle methods (`session/{list,getSummary,getHistory,listSidecars,search,create,setName,promoteSidecar,delete}`, `tree/{fork,clone}`)
    /// consistently across `daemon.sock` (`LocalIpc`) and `WSS /v1/ws` (`RemoteWs`).
    pub async fn dispatch_catalog_method(
        &self,
        transport: &TransportContext<'_>,
        method: &str,
        params: &Value,
    ) -> Option<Result<Value, JsonRpcError>> {
        match method {
            "session/list" => {
                if let Err(err) = transport.require_scope(RemoteScope::SessionRead, "session:read")
                {
                    return Some(Err(err));
                }
                let profile = params.get("profile").and_then(Value::as_str);
                if let TransportContext::LocalIpc {
                    background_host: Some(host),
                } = transport
                    && profile == Some("background")
                {
                    let now_ms = pi_core::time::unix_timestamp_ms();
                    return Some(
                        host.list_sessions(now_ms)
                            .await
                            .map(|sessions| json!({ "sessions": sessions }))
                            .map_err(daemon_error_to_jsonrpc),
                    );
                }
                let dispatcher = CodingMuxDispatcher::new(
                    Arc::clone(self.interactive.pool()),
                    transport.transport_trust(),
                    transport.runtime_mode(),
                );
                let mut outcome = dispatcher
                    .dispatch_interactive_request(method, params)
                    .await;
                if let TransportContext::LocalIpc {
                    background_host: Some(host),
                } = transport
                    && profile.is_none()
                    && self.interactive.daemon_runner().is_none()
                    && let Some(Ok(ref mut payload)) = outcome
                {
                    let include_stats = params
                        .get("includeStats")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    let now_ms = pi_core::time::unix_timestamp_ms();
                    if let Ok(bg_list) = host.list_sessions(now_ms).await
                        && let Some(arr) = payload.get_mut("sessions").and_then(Value::as_array_mut)
                    {
                        for bg in bg_list {
                            if arr.iter().any(|s| s["sessionId"] == bg.session_id) {
                                continue;
                            }
                            let cwd = bg
                                .worktree_path
                                .as_deref()
                                .unwrap_or(bg.cwd.as_path())
                                .to_string_lossy()
                                .into_owned();
                            let mut obj = json!({
                                "sessionId": bg.session_id,
                                "name": Value::Null,
                                "title": Value::Null,
                                "firstUserMessage": Value::Null,
                                "cwd": cwd,
                                "workspacePreset": bg.workspace,
                                "isIdle": !bg.is_running,
                                "isRunning": bg.is_running,
                                "activeSubscribers": 0,
                                "pendingApprovals": bg.pending_approvals,
                                "updatedAtMs": bg.updated_at_ms,
                                "profile": "background",
                            });
                            if include_stats {
                                obj["messageCount"] = Value::Null;
                                obj["sizeBytes"] = Value::Null;
                                obj["storageKind"] = json!("jsonl");
                                obj["isWorktree"] = json!(bg.worktree_path.is_some());
                            }
                            arr.push(obj);
                        }
                        arr.sort_by(|a, b| {
                            b["isRunning"]
                                .as_bool()
                                .unwrap_or(false)
                                .cmp(&a["isRunning"].as_bool().unwrap_or(false))
                                .then_with(|| {
                                    b["updatedAtMs"]
                                        .as_i64()
                                        .unwrap_or(0)
                                        .cmp(&a["updatedAtMs"].as_i64().unwrap_or(0))
                                })
                                .then_with(|| {
                                    a["sessionId"]
                                        .as_str()
                                        .unwrap_or("")
                                        .cmp(b["sessionId"].as_str().unwrap_or(""))
                                })
                        });
                        if let Some(max) = params.get("limit").and_then(Value::as_u64)
                            && max > 0
                        {
                            arr.truncate(max as usize);
                        }
                    }
                }
                outcome
            }
            "session/getSummary"
            | "session/getHistory"
            | "session/listSidecars"
            | "session/search" => {
                if let Err(err) = transport.require_scope(RemoteScope::SessionRead, "session:read")
                {
                    return Some(Err(err));
                }
                let dispatcher = CodingMuxDispatcher::new(
                    Arc::clone(self.interactive.pool()),
                    transport.transport_trust(),
                    transport.runtime_mode(),
                );
                dispatcher
                    .dispatch_interactive_request(method, params)
                    .await
            }
            "session/create"
            | "session/setName"
            | "session/promoteSidecar"
            | "session/delete"
            | "tree/fork"
            | "tree/clone" => {
                if let Err(err) =
                    transport.require_scope(RemoteScope::SessionWrite, "session:write")
                {
                    return Some(Err(err));
                }
                if method == "session/create"
                    && matches!(transport, TransportContext::RemoteWs { .. })
                {
                    if let Err(err) = reject_remote_local_only_params(params) {
                        return Some(Err(err));
                    }
                    if let Some(v) = params.get("permissionMode")
                        && !v.is_null()
                    {
                        let Some(raw) = v.as_str() else {
                            return Some(Err(JsonRpcError::new(
                                JsonRpcErrorCode::InvalidParams,
                                "`permissionMode` must be a string",
                            )));
                        };
                        match raw.parse::<OwnerPermissionMode>() {
                            Ok(parsed) if parsed != OwnerPermissionMode::Default => {
                                if let Err(err) = transport
                                    .require_scope(RemoteScope::PermissionMode, "permission:mode")
                                {
                                    return Some(Err(err));
                                }
                            }
                            Ok(_) => {}
                            Err(e) => {
                                return Some(Err(JsonRpcError::new(
                                    JsonRpcErrorCode::InvalidParams,
                                    e.to_string(),
                                )));
                            }
                        }
                    }
                }
                let dispatcher = CodingMuxDispatcher::new(
                    Arc::clone(self.interactive.pool()),
                    transport.transport_trust(),
                    transport.runtime_mode(),
                );
                let outcome = dispatcher
                    .dispatch_interactive_request(method, params)
                    .await
                    .unwrap_or_else(|| {
                        Err(JsonRpcError::new(
                            JsonRpcErrorCode::MethodNotFound,
                            format!("unknown method `{method}`"),
                        ))
                    });
                if outcome.is_ok()
                    && matches!(
                        method,
                        "session/create"
                            | "session/delete"
                            | "session/promoteSidecar"
                            | "tree/fork"
                            | "tree/clone"
                    )
                {
                    self.interactive
                        .invalidate_discovered_projects_cache()
                        .await;
                }
                Some(outcome)
            }
            _ => None,
        }
    }
}
