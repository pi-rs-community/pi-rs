//! Shared JSON-RPC 2.0 session dispatcher and parent-bound stdio server (`pi --mode jsonrpc-mux`).
//!
//! Used directly by `pi --mode jsonrpc-mux` (over `stdin`/`stdout` with `TransportTrust::LocalTrusted`)
//! and delegated to by `pi-daemon` (over `daemon.sock` and `WSS /v1/ws`) for all interactive
//! `session/*`, `tree/*`, `model/*`, `turn/*`, and `permission/*` methods.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use pi_agent::permissions::OwnerPermissionMode;
use pi_rpc::jsonrpc::{
    CONTROL_PLANE_PROTOCOL_VERSION, HandshakeTracker, IncomingJsonRpc, InitializeResult,
    JsonRpcError, JsonRpcErrorCode, JsonRpcId, PeerInfo, RuntimeMode, encode_cancel_request_ndjson,
    encode_error_ndjson, encode_notification_ndjson, encode_request_ndjson, encode_success_ndjson,
    map_jsonrpc_to_rpc_command, parse_incoming_jsonrpc, parse_permission_response_value,
};
use pi_rpc::queue::BoundedCoalescingQueue;
use pi_rpc::schema::RpcPermissionDecision;
use pi_rpc::v1_compat::RpcProtocolMode;
use serde_json::value::RawValue;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::{EphemeralMcpServer, parse_ephemeral_mcp_spec};

use super::{
    CodingSessionPool, CreateMuxSessionRequest, InteractiveSessionSearchRequest, MuxError,
    SessionBroadcastHub, SessionHubEvent, SessionKind, SessionProfile, SubscribeMuxSessionRequest,
    SubscribePlan, TransportTrust,
};

const MUX_RPC_COMMAND_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_NDJSON_LINE_BYTES: usize = 32 * 1024 * 1024;
const EOF_DRAIN_TIMEOUT: Duration = Duration::from_millis(1400);

/// Maps a [`MuxError`] to its canonical JSON-RPC 2.0 error code (`-32009` for lease contention,
/// `-32003` for permission denied, `-32001` for session not found).
pub fn mux_error_to_jsonrpc(err: MuxError) -> JsonRpcError {
    match err {
        MuxError::InvalidInput(msg) => JsonRpcError::new(JsonRpcErrorCode::InvalidParams, msg),
        MuxError::PermissionDenied(msg) => {
            JsonRpcError::new(JsonRpcErrorCode::PermissionDenied, msg)
        }
        MuxError::NotFound(msg) => JsonRpcError::new(JsonRpcErrorCode::SessionNotFound, msg),
        MuxError::LeasedElsewhere {
            session_id,
            holder_kind,
            holder_id,
            pid,
            expires_at_ms,
        } => JsonRpcError::new(
            JsonRpcErrorCode::SessionLeasedElsewhere,
            format!(
                "session `{session_id}` is currently active in another Pi process ({holder_kind} pid {pid})"
            ),
        )
        .with_details(json!({
            "sessionId": session_id,
            "holderKind": holder_kind,
            "holderId": holder_id,
            "pid": pid,
            "expiresAtMs": expires_at_ms,
        })),
        MuxError::Storage(msg) => JsonRpcError::new(JsonRpcErrorCode::InternalError, msg),
        MuxError::Io(io_err) => {
            JsonRpcError::new(JsonRpcErrorCode::InternalError, io_err.to_string())
        }
    }
}

/// Shared JSON-RPC 2.0 dispatcher over a [`CodingSessionPool`].
#[derive(Clone)]
pub struct CodingMuxDispatcher {
    pool: Arc<CodingSessionPool>,
    trust: TransportTrust,
    runtime_mode: RuntimeMode,
    server_name: String,
    server_version: String,
}

impl CodingMuxDispatcher {
    pub fn new(
        pool: Arc<CodingSessionPool>,
        trust: TransportTrust,
        runtime_mode: RuntimeMode,
    ) -> Self {
        Self {
            pool,
            trust,
            runtime_mode,
            server_name: "pi".to_owned(),
            server_version: env!("CARGO_PKG_VERSION").to_owned(),
        }
    }

    pub fn with_server_info(
        mut self,
        name: impl Into<String>,
        version: impl Into<String>,
    ) -> Self {
        self.server_name = name.into();
        self.server_version = version.into();
        self
    }

    pub fn pool(&self) -> &Arc<CodingSessionPool> {
        &self.pool
    }

    pub fn trust(&self) -> &TransportTrust {
        &self.trust
    }

    /// Dispatches one non-streaming interactive JSON-RPC 2.0 request against [`CodingSessionPool`].
    ///
    /// Returns `None` for methods outside the interactive coding surface (e.g., `daemon/*`,
    /// `approval/*`, `workspace/*`, or `session/subscribe` / `session/unsubscribe` which manage
    /// transport-level event streams).
    pub async fn dispatch_interactive_request(
        &self,
        method: &str,
        params: &Value,
    ) -> Option<Result<Value, JsonRpcError>> {
        match method {
            "ping" => Some(Ok(json!({
                "ok": true,
                "ts": pi_core::time::unix_timestamp_ms(),
            }))),
            "session/create" => Some(self.handle_session_create(params).await),
            "session/list" => Some(self.handle_session_list(params).await),
            "session/getSummary" => Some(self.handle_session_get_summary(params).await),
            "session/getHistory" => Some(self.handle_session_get_history(params).await),
            "session/listSidecars" => Some(self.handle_session_list_sidecars(params).await),
            "session/promoteSidecar" => Some(self.handle_session_promote_sidecar(params).await),
            "session/search" => Some(self.handle_session_search(params).await),
            "session/setName" => Some(self.handle_session_set_name(params).await),
            "session/delete" => Some(self.handle_session_delete(params).await),
            "session/releaseLease" => Some(self.handle_session_release_lease(params).await),
            "tree/fork" | "tree/clone" => Some(self.handle_tree_fork_or_clone(method, params).await),
            "model/list" if is_sessionless_params(params) => {
                Some(self.handle_sessionless_model_list(params).await)
            }
            "commands/list" => Some(self.handle_commands_list(params).await),
            "config/read" => Some(self.handle_config_read(params).await),
            "permission/getRules" if is_sessionless_params(params) => {
                Some(self.handle_sessionless_permission_get_rules(params).await)
            }
            "permission/addRule" if is_sessionless_params(params) => {
                Some(self.handle_sessionless_permission_mutate_rule(params, true).await)
            }
            "permission/removeRule" if is_sessionless_params(params) => {
                Some(self.handle_sessionless_permission_mutate_rule(params, false).await)
            }
            _ => {
                let mapped = match map_jsonrpc_to_rpc_command(method, params) {
                    Ok(Some(mapped)) => mapped,
                    Ok(None) => return None,
                    Err(err) => return Some(Err(err)),
                };
                Some(self.handle_mapped_rpc_command(method, mapped.0, mapped.1).await)
            }
        }
    }

    pub fn build_initialize_result(&self) -> Result<Value, JsonRpcError> {
        let res = InitializeResult {
            protocol_version: CONTROL_PLANE_PROTOCOL_VERSION,
            server_info: PeerInfo {
                name: self.server_name.clone(),
                version: self.server_version.clone(),
            },
            runtime_mode: self.runtime_mode,
            default_session_id: None,
            capabilities: json!({
                "multiplexedSessions": true,
                "bidirectionalRequests": true,
                "jsPluginHost": self.pool.has_js_plugin_host(),
                "coldHistory": true,
                "sidecarSqlite": true,
                "sessionEphemeralMcp": self.trust.is_local_trusted(),
                "sessionlessCatalogs": true,
                "perTurnOverrides": true,
                "catalogChangeNotifications": true,
            }),
        };
        serde_json::to_value(res)
            .map_err(|err| JsonRpcError::new(JsonRpcErrorCode::InternalError, err.to_string()))
    }

    async fn handle_session_create(&self, params: &Value) -> Result<Value, JsonRpcError> {
        let permission_mode = match params.get("permissionMode") {
            None | Some(Value::Null) => None,
            Some(v) => {
                let raw = v.as_str().ok_or_else(|| {
                    JsonRpcError::new(
                        JsonRpcErrorCode::InvalidParams,
                        "`permissionMode` must be a string",
                    )
                })?;
                Some(raw.parse::<OwnerPermissionMode>().map_err(|e| {
                    JsonRpcError::new(JsonRpcErrorCode::InvalidParams, e.to_string())
                })?)
            }
        };
        let cwd = params
            .get("cwd")
            .and_then(Value::as_str)
            .map(PathBuf::from)
            .unwrap_or_else(|| self.pool.base_config().cwd.clone());
        let workspace_preset = params
            .get("workspacePreset")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let additional_directories = parse_path_array(params.get("additionalDirectories"));
        let working_directory_override = params
            .get("workingDirectoryOverride")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(PathBuf::from);
        let session_kind: SessionKind = params
            .get("sessionKind")
            .cloned()
            .and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default();
        let isolated_parent_session_id = params
            .get("isolatedParentSessionId")
            .or_else(|| params.get("parentSessionId"))
            .and_then(Value::as_str)
            .map(str::to_owned);
        let model = params
            .get("model")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let thinking_level = params
            .get("thinkingLevel")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let system_prompt = params
            .get("systemPrompt")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let trust_override = params.get("trustOverride").and_then(Value::as_bool);
        let ephemeral = params
            .get("ephemeral")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let ephemeral_mcp_servers = parse_ephemeral_mcp_array(params.get("ephemeralMcpServers"))?;
        let extensions = parse_path_array(params.get("extensions"));

        let entry = self
            .pool
            .create_session(
                CreateMuxSessionRequest {
                    cwd,
                    workspace_preset,
                    additional_directories,
                    working_directory_override,
                    permission_mode,
                    model,
                    thinking_level,
                    system_prompt,
                    trust_override,
                    session_kind,
                    isolated_parent_session_id,
                    ephemeral,
                    ephemeral_mcp_servers,
                    extensions,
                },
                &self.trust,
            )
            .await
            .map_err(mux_error_to_jsonrpc)?;

        if let Some(name) = params
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let _ = entry
                .send_rpc_command(
                    json!({ "type": "set_session_name", "name": name }),
                    MUX_RPC_COMMAND_TIMEOUT,
                )
                .await;
        }

        Ok(json!({
            "sessionId": entry.session_id(),
            "epoch": entry.hub().epoch(),
            "seq": entry.hub().current_seq(),
        }))
    }

    async fn handle_session_list(&self, params: &Value) -> Result<Value, JsonRpcError> {
        let profile = params.get("profile").and_then(Value::as_str);
        let include_stats = params
            .get("includeStats")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let limit = params
            .get("limit")
            .and_then(Value::as_u64)
            .map(|n| n as usize);
        let mut workspace_filters = parse_path_array(params.get("workspaces"))
            .into_iter()
            .map(|p| std::fs::canonicalize(&p).unwrap_or(p))
            .collect::<Vec<_>>();
        if let Some(cwd_str) = params
            .get("cwd")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            workspace_filters.push(
                std::fs::canonicalize(cwd_str).unwrap_or_else(|_| PathBuf::from(cwd_str)),
            );
        }

        let now_ms = pi_core::time::unix_timestamp_ms();
        let mut entries = self
            .pool
            .list_unified_sessions_filtered(now_ms, &workspace_filters, limit)
            .await
            .map_err(mux_error_to_jsonrpc)?;

        if profile == Some("interactive") {
            entries.retain(|item| item.profile == SessionProfile::Interactive);
        } else if profile == Some("background") {
            entries.retain(|item| item.profile == SessionProfile::Background);
        }
        if !self.trust.allowed_roots().is_empty() {
            let allowed = self.trust.allowed_roots();
            let canonical_allowed = super::canonicalize_allowed_roots(allowed);
            entries.retain(|item| {
                let canon = std::fs::canonicalize(&item.cwd).unwrap_or_else(|_| item.cwd.clone());
                super::is_canonical_path_allowed(&canon, allowed, &canonical_allowed)
            });
        }
        if let Some(max) = limit
            && max > 0
        {
            entries.truncate(max);
        }

        let sessions: Vec<Value> = entries
            .into_iter()
            .map(|item| {
                let mut obj = json!({
                    "sessionId": item.session_id,
                    "name": item.title.clone().or_else(|| item.first_user_message.clone()),
                    "title": item.title,
                    "firstUserMessage": item.first_user_message,
                    "cwd": item.cwd.to_string_lossy(),
                    "workspacePreset": item.workspace_preset,
                    "isIdle": !item.is_running,
                    "isRunning": item.is_running,
                    "activeSubscribers": item.active_subscribers,
                    "pendingApprovals": item.pending_approvals,
                    "updatedAtMs": item.updated_at_ms,
                    "profile": item.profile,
                });
                if include_stats {
                    obj["messageCount"] = json!(item.message_count);
                    obj["sizeBytes"] = json!(item.size_bytes);
                    obj["storageKind"] = json!(item.storage_kind);
                    obj["isWorktree"] = json!(item.is_worktree);
                }
                obj
            })
            .collect();
        Ok(json!({ "sessions": sessions }))
    }

    async fn handle_session_get_summary(&self, params: &Value) -> Result<Value, JsonRpcError> {
        let session_id = require_session_id(params, "session/getSummary")?;
        if !self.trust.allowed_roots().is_empty() {
            self.pool
                .ensure_session_allowed(session_id, self.trust.allowed_roots(), true)
                .await
                .map_err(mux_error_to_jsonrpc)?;
        }
        let now_ms = pi_core::time::unix_timestamp_ms();
        match self
            .pool
            .get_session_summary(session_id, now_ms)
            .await
            .map_err(mux_error_to_jsonrpc)?
        {
            Some(item) => Ok(json!({
                "found": true,
                "sessionId": item.session_id,
                "cwd": item.cwd.to_string_lossy(),
                "name": item.title.clone().or_else(|| item.first_user_message.clone()),
                "title": item.title,
                "firstUserMessage": item.first_user_message,
                "workspacePreset": item.workspace_preset,
                "updatedAtMs": item.updated_at_ms,
                "messageCount": item.message_count,
                "sizeBytes": item.size_bytes,
                "isRunning": item.is_running,
                "pendingApprovals": item.pending_approvals,
                "storageKind": item.storage_kind,
                "isWorktree": item.is_worktree,
            })),
            None => Ok(json!({ "found": false, "sessionId": session_id })),
        }
    }

    async fn handle_session_get_history(&self, params: &Value) -> Result<Value, JsonRpcError> {
        let session_id = require_session_id(params, "session/getHistory")?;
        if !self.trust.allowed_roots().is_empty() {
            self.pool
                .ensure_session_allowed(session_id, self.trust.allowed_roots(), false)
                .await
                .map_err(mux_error_to_jsonrpc)?;
        }
        let include_tree = params
            .get("includeTree")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let history = self
            .pool
            .get_cold_history(session_id, include_tree)
            .await
            .map_err(mux_error_to_jsonrpc)?;
        serde_json::to_value(history)
            .map_err(|err| JsonRpcError::new(JsonRpcErrorCode::InternalError, err.to_string()))
    }

    async fn handle_session_list_sidecars(&self, params: &Value) -> Result<Value, JsonRpcError> {
        let parent_session_id = params
            .get("parentSessionId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                JsonRpcError::new(
                    JsonRpcErrorCode::InvalidParams,
                    "`session/listSidecars` requires non-empty `parentSessionId`",
                )
            })?;
        let allowed_roots = self.trust.allowed_roots();
        if !allowed_roots.is_empty() {
            self.pool
                .ensure_session_allowed(parent_session_id, allowed_roots, false)
                .await
                .map_err(mux_error_to_jsonrpc)?;
        }
        let mut sidecars = self
            .pool
            .list_sidecars(parent_session_id)
            .await
            .map_err(mux_error_to_jsonrpc)?;
        if !allowed_roots.is_empty() {
            let canonical_allowed = super::confinement::canonicalize_allowed_roots(allowed_roots);
            sidecars.retain(|item| {
                super::confinement::ensure_dir_within_allowed_roots(
                    &item.cwd,
                    allowed_roots,
                    &canonical_allowed,
                )
                .is_ok()
            });
        }
        serde_json::to_value(json!({ "sessions": sidecars }))
            .map_err(|err| JsonRpcError::new(JsonRpcErrorCode::InternalError, err.to_string()))
    }

    async fn handle_session_promote_sidecar(&self, params: &Value) -> Result<Value, JsonRpcError> {
        let session_id = require_session_id(params, "session/promoteSidecar")?;
        if !self.trust.allowed_roots().is_empty() {
            self.pool
                .ensure_session_allowed(session_id, self.trust.allowed_roots(), false)
                .await
                .map_err(mux_error_to_jsonrpc)?;
        }
        let promoted = self
            .pool
            .promote_sidecar_session(session_id)
            .await
            .map_err(mux_error_to_jsonrpc)?;
        serde_json::to_value(promoted)
            .map_err(|err| JsonRpcError::new(JsonRpcErrorCode::InternalError, err.to_string()))
    }

    async fn handle_session_search(&self, params: &Value) -> Result<Value, JsonRpcError> {
        let query = params
            .get("query")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                JsonRpcError::new(
                    JsonRpcErrorCode::InvalidParams,
                    "`session/search` requires non-empty `query`",
                )
            })?;
        let mut workspaces = parse_path_array(params.get("workspaces"));
        if let Some(cwd_str) = params
            .get("cwd")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            workspaces.push(PathBuf::from(cwd_str));
        }
        let req = InteractiveSessionSearchRequest {
            query: query.to_owned(),
            regex: params.get("regex").and_then(Value::as_bool).unwrap_or(false),
            case_sensitive: params
                .get("caseSensitive")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            role: params
                .get("role")
                .and_then(Value::as_str)
                .map(str::to_owned),
            workspaces,
            limit: params
                .get("limit")
                .and_then(Value::as_u64)
                .map_or(50, |n| n as usize),
            max_lines_per_session: params
                .get("maxLinesPerSession")
                .and_then(Value::as_u64)
                .map_or(5, |n| n as usize),
        };
        let mut res = self
            .pool
            .search_sessions(req)
            .await
            .map_err(mux_error_to_jsonrpc)?;
        let allowed_roots = self.trust.allowed_roots();
        if !allowed_roots.is_empty() {
            let canonical_allowed = super::confinement::canonicalize_allowed_roots(allowed_roots);
            res.sessions.retain(|item| {
                super::confinement::ensure_dir_within_allowed_roots(
                    &item.cwd,
                    allowed_roots,
                    &canonical_allowed,
                )
                .is_ok()
            });
            res.matches = res.sessions.iter().map(|s| s.hits.len()).sum();
        }
        serde_json::to_value(res)
            .map_err(|err| JsonRpcError::new(JsonRpcErrorCode::InternalError, err.to_string()))
    }

    async fn handle_session_set_name(&self, params: &Value) -> Result<Value, JsonRpcError> {
        let session_id = require_session_id(params, "session/setName")?;
        if !self.trust.allowed_roots().is_empty() {
            self.pool
                .ensure_session_allowed(session_id, self.trust.allowed_roots(), false)
                .await
                .map_err(mux_error_to_jsonrpc)?;
        }
        let name = params.get("name").and_then(Value::as_str).ok_or_else(|| {
            JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                "`session/setName` requires string `name`",
            )
        })?;
        self.pool
            .rename_session_cold_or_live(session_id, name)
            .await
            .map_err(mux_error_to_jsonrpc)?;
        Ok(json!({}))
    }

    async fn handle_session_delete(&self, params: &Value) -> Result<Value, JsonRpcError> {
        let session_id = params
            .get("sessionId")
            .or_else(|| params.get("locator"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                JsonRpcError::new(
                    JsonRpcErrorCode::InvalidParams,
                    "`session/delete` requires `sessionId` or `locator`",
                )
            })?;
        if !self.trust.allowed_roots().is_empty() {
            self.pool
                .ensure_session_allowed(session_id, self.trust.allowed_roots(), true)
                .await
                .map_err(mux_error_to_jsonrpc)?;
        }
        let deleted = self
            .pool
            .delete_session(session_id)
            .await
            .map_err(mux_error_to_jsonrpc)?;
        Ok(json!({ "deleted": deleted }))
    }

    async fn handle_session_release_lease(&self, params: &Value) -> Result<Value, JsonRpcError> {
        let session_id = require_session_id(params, "session/releaseLease")?;
        let allowed_roots = self.trust.allowed_roots();
        if !allowed_roots.is_empty() {
            self.pool
                .ensure_session_allowed(session_id, allowed_roots, true)
                .await
                .map_err(mux_error_to_jsonrpc)?;
        }
        if let Some(entry) = self.pool.get_live_session(session_id).await {
            let sid = entry.session_id().to_owned();
            let cwd = entry.cwd().to_string_lossy().into_owned();
            let storage_key = entry.jsonl_path().map(|p| p.to_string_lossy().into_owned());
            let _ = self.pool.release_session(&sid).await;
            return Ok(json!({
                "sessionId": sid,
                "cwd": cwd,
                "storageKey": storage_key,
            }));
        }
        Ok(json!({
            "sessionId": session_id,
            "released": false,
        }))
    }

    async fn handle_tree_fork_or_clone(
        &self,
        method: &str,
        params: &Value,
    ) -> Result<Value, JsonRpcError> {
        let session_id = require_session_id(params, method)?;
        let entry_id = if method == "tree/fork" {
            let eid = params
                .get("entryId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    JsonRpcError::new(
                        JsonRpcErrorCode::InvalidParams,
                        "`tree/fork` requires non-empty `entryId`",
                    )
                })?;
            Some(eid)
        } else {
            None
        };
        let extensions = parse_path_array(params.get("extensions"));
        let forked = self
            .pool
            .fork_or_clone_session(session_id, entry_id, &extensions, &self.trust)
            .await
            .map_err(mux_error_to_jsonrpc)?;
        serde_json::to_value(forked)
            .map_err(|err| JsonRpcError::new(JsonRpcErrorCode::InternalError, err.to_string()))
    }

    fn resolve_and_confine_sessionless_cwd(
        &self,
        params: &Value,
    ) -> Result<PathBuf, JsonRpcError> {
        let requested = params
            .get("cwd")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(PathBuf::from);
        let effective = requested.unwrap_or_else(|| self.pool.base_config().cwd.clone());
        if !self.trust.allowed_roots().is_empty() {
            let allowed = self.trust.allowed_roots();
            let canonical_allowed = super::confinement::canonicalize_allowed_roots(allowed);
            super::confinement::ensure_dir_within_allowed_roots(
                &effective,
                allowed,
                &canonical_allowed,
            )
            .map_err(mux_error_to_jsonrpc)?;
        }
        Ok(effective)
    }

    async fn handle_sessionless_model_list(&self, params: &Value) -> Result<Value, JsonRpcError> {
        let effective_cwd = self.resolve_and_confine_sessionless_cwd(params)?;
        self.pool
            .list_offline_models(Some(effective_cwd))
            .await
            .map_err(mux_error_to_jsonrpc)
    }

    async fn handle_commands_list(&self, params: &Value) -> Result<Value, JsonRpcError> {
        if let Some(session_id) = params
            .get("sessionId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let mut result = self
                .handle_mapped_rpc_command(
                    "commands/list",
                    Some(Arc::from(session_id)),
                    pi_rpc::schema::RpcCommand::GetCommands {},
                )
                .await?;
            if let Some(obj) = result.as_object_mut() {
                obj.entry("complete".to_owned()).or_insert(json!(true));
                obj.entry("includesExtensions".to_owned())
                    .or_insert(json!(true));
                obj.entry("diagnostics".to_owned()).or_insert(json!([]));
            }
            return Ok(result);
        }
        let effective_cwd = self.resolve_and_confine_sessionless_cwd(params)?;
        self.pool
            .list_offline_commands(Some(effective_cwd))
            .await
            .map_err(mux_error_to_jsonrpc)
    }

    async fn handle_config_read(&self, params: &Value) -> Result<Value, JsonRpcError> {
        let effective_cwd = self.resolve_and_confine_sessionless_cwd(params)?;
        let include_layers = params
            .get("includeLayers")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        self.pool
            .read_offline_config(Some(effective_cwd), include_layers)
            .await
            .map_err(mux_error_to_jsonrpc)
    }

    async fn handle_sessionless_permission_get_rules(
        &self,
        params: &Value,
    ) -> Result<Value, JsonRpcError> {
        let effective_cwd = self.resolve_and_confine_sessionless_cwd(params)?;
        self.pool
            .get_offline_permission_rules(Some(effective_cwd))
            .await
            .map_err(mux_error_to_jsonrpc)
    }

    async fn handle_sessionless_permission_mutate_rule(
        &self,
        params: &Value,
        add: bool,
    ) -> Result<Value, JsonRpcError> {
        if !self.trust.is_local_trusted() {
            return Err(JsonRpcError::new(
                JsonRpcErrorCode::PermissionDenied,
                "sessionless permission rule mutations require a local trusted connection",
            ));
        }
        let persist = params
            .get("persist")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        if !persist {
            return Err(JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                "ephemeral permission rule requires an active sessionId",
            ));
        }
        let bucket_raw = params
            .get("bucket")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                JsonRpcError::new(
                    JsonRpcErrorCode::InvalidParams,
                    "permission rule mutation requires string `bucket`",
                )
            })?;
        let bucket = match bucket_raw {
            "deny" => pi_agent::permissions::PermissionRuleBucket::Deny,
            "ask" => pi_agent::permissions::PermissionRuleBucket::Ask,
            "allow" => pi_agent::permissions::PermissionRuleBucket::Allow,
            other => {
                return Err(JsonRpcError::new(
                    JsonRpcErrorCode::InvalidParams,
                    format!("invalid permission rule bucket `{other}`"),
                ));
            }
        };
        let rule = params
            .get("rule")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                JsonRpcError::new(
                    JsonRpcErrorCode::InvalidParams,
                    "permission rule mutation requires non-empty `rule`",
                )
            })?
            .to_owned();
        let effective_cwd = self.resolve_and_confine_sessionless_cwd(params)?;
        self.pool
            .mutate_offline_permission_rule(bucket, rule, add, Some(effective_cwd))
            .await
            .map_err(mux_error_to_jsonrpc)
    }

    async fn handle_mapped_rpc_command(
        &self,
        method: &str,
        session_id: Option<Arc<str>>,
        command: pi_rpc::schema::RpcCommand,
    ) -> Result<Value, JsonRpcError> {
        let target_id = session_id.as_deref().ok_or_else(|| {
            JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                format!("`{method}` requires non-empty `sessionId`"),
            )
        })?;
        let entry = self
            .pool
            .open_or_get_session(SubscribeMuxSessionRequest::for_id(target_id), &self.trust)
            .await
            .map_err(mux_error_to_jsonrpc)?;
        let cmd_json = serde_json::to_value(&command).map_err(|err| {
            JsonRpcError::new(
                JsonRpcErrorCode::InternalError,
                format!("failed encoding session RPC command: {err}"),
            )
        })?;
        let persist_rule_change = matches!(
            &command,
            pi_rpc::schema::RpcCommand::AddPermissionRule { persist: true, .. }
                | pi_rpc::schema::RpcCommand::RemovePermissionRule { persist: true, .. }
        );
        if persist_rule_change && !self.trust.is_local_trusted() {
            return Err(JsonRpcError::new(
                JsonRpcErrorCode::PermissionDenied,
                "persisted permission rule mutations require a local trusted connection",
            ));
        }
        let resp = entry
            .send_rpc_command(cmd_json, MUX_RPC_COMMAND_TIMEOUT)
            .await
            .map_err(mux_error_to_jsonrpc)?;
        if resp.get("success").and_then(Value::as_bool) == Some(false) {
            let msg = resp
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("interactive RPC command failed");
            return Err(JsonRpcError::new(JsonRpcErrorCode::InternalError, msg));
        }
        if persist_rule_change {
            self.pool.sync_watcher_settings_stamp();
            self.pool
                .notify_catalog_changed(vec![super::CatalogKind::Config], None, Some(target_id))
                .await;
        }
        Ok(resp.get("data").cloned().unwrap_or_else(|| json!({})))
    }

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
                    if let Ok((bytes, _)) =
                        item.into_wire_bytes_with_mode(RpcProtocolMode::JsonRpc)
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
                        let outcome = match disp.dispatch_interactive_request(&method, &params).await
                        {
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
                Ok(ref val) => parse_permission_response_value(val),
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
                if let Some(req_id) = val.get("id").and_then(Value::as_str).filter(|s| !s.is_empty())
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
                let dialog_method = val.get("method").and_then(Value::as_str).unwrap_or("dialog");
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

fn is_sessionless_params(params: &Value) -> bool {
    params
        .get("sessionId")
        .and_then(Value::as_str)
        .map(str::trim)
        .is_none_or(str::is_empty)
}

fn require_session_id<'a>(params: &'a Value, method: &str) -> Result<&'a str, JsonRpcError> {
    params
        .get("sessionId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                format!("`{method}` requires non-empty `sessionId`"),
            )
        })
}

fn parse_path_array(value: Option<&Value>) -> Vec<PathBuf> {
    value
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::trim).filter(|s| !s.is_empty()))
                .map(PathBuf::from)
                .collect()
        })
        .unwrap_or_default()
}

fn parse_ephemeral_mcp_array(value: Option<&Value>) -> Result<Vec<EphemeralMcpServer>, JsonRpcError> {
    let Some(val) = value else {
        return Ok(Vec::new());
    };
    if val.is_null() {
        return Ok(Vec::new());
    }
    let Some(arr) = val.as_array() else {
        return Err(JsonRpcError::new(
            JsonRpcErrorCode::InvalidParams,
            "`ephemeralMcpServers` must be an array",
        ));
    };
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        if let Some(spec) = item.as_str() {
            let parsed = parse_ephemeral_mcp_spec(spec).map_err(|msg| {
                JsonRpcError::new(JsonRpcErrorCode::InvalidParams, msg)
            })?;
            out.push(parsed);
        } else if let Some(obj) = item.as_object() {
            let name = obj
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    JsonRpcError::new(
                        JsonRpcErrorCode::InvalidParams,
                        "each ephemeralMcpServers entry object requires non-empty `name`",
                    )
                })?;
            let config_raw = if let Some(raw_str) = obj.get("rawConfigJson").and_then(Value::as_str) {
                raw_str.to_owned()
            } else if let Some(cfg) = obj.get("config") {
                serde_json::to_string(cfg).map_err(|err| {
                    JsonRpcError::new(JsonRpcErrorCode::InvalidParams, err.to_string())
                })?
            } else {
                let mut rest = obj.clone();
                rest.remove("name");
                serde_json::to_string(&Value::Object(rest)).map_err(|err| {
                    JsonRpcError::new(JsonRpcErrorCode::InvalidParams, err.to_string())
                })?
            };
            out.push(EphemeralMcpServer::new(name, config_raw));
        } else {
            return Err(JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                "each ephemeralMcpServers entry must be a string spec or object",
            ));
        }
    }
    Ok(out)
}
