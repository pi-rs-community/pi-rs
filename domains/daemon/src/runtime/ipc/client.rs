use std::path::{Path, PathBuf};

use pi_channel_sdk::ThreadKey;
use pi_daemon_store::{ApprovalResolution, DaemonError, SignalRuleStatusSnapshot};
#[cfg(unix)]
use pi_rpc::jsonrpc::{
    CONTROL_PLANE_PROTOCOL_VERSION, IncomingJsonRpc, InitializeParams, JsonRpcError, JsonRpcId,
    PeerInfo, decode_jsonrpc_notification_to_event_frame, encode_notification_ndjson,
    encode_request_ndjson, parse_incoming_jsonrpc,
};
use pi_rpc::schema::RpcEventFrame;
#[cfg(unix)]
use serde::de::DeserializeOwned;
#[cfg(unix)]
use serde_json::{Value, json};
#[cfg(unix)]
use tokio::io::BufReader;
#[cfg(unix)]
use tokio::net::UnixStream;

use super::protocol::{
    DaemonDreamActionReport, DaemonDreamReport, DaemonDreamStatusReport, DaemonHandoffReport,
    DaemonPairReport, DaemonReloadReport, DaemonSessionSummary, DaemonStatusReport,
    DaemonSteerReport, DaemonWikiRevisionSummary, DaemonWorktreeInfo, SessionLeaseRelease,
    UnifiedSessionSnapshotV2,
};
#[cfg(unix)]
use super::protocol::{read_bounded_ndjson_line, write_raw_ndjson};

#[cfg(unix)]
fn jsonrpc_error_to_daemon(err: JsonRpcError) -> DaemonError {
    if let Some(ref data) = err.data
        && let Some(ref details) = data.details
        && let Some(kind) = details.get("daemonError").and_then(Value::as_str)
    {
        return match kind {
            "fatal_storage" => DaemonError::FatalStorage(err.message),
            "transient_storage" => DaemonError::TransientStorage(err.message),
            "insecure_path" => DaemonError::InsecurePath(err.message),
            "permission_denied" => DaemonError::PermissionDenied(err.message),
            _ => DaemonError::InvalidInput(err.message),
        };
    }
    match err.code {
        -32003 => DaemonError::PermissionDenied(err.message),
        -32603 => DaemonError::TransientStorage(err.message),
        _ => DaemonError::InvalidInput(err.message),
    }
}

/// Live JSON-RPC 2.0 subscription stream returned by [`DaemonIpcClient::subscribe_session`].
///
/// Dropping this handle closes the underlying Unix socket cleanly without interrupting
/// the daemon session.
pub struct DaemonSessionEventStream {
    #[cfg(unix)]
    pub(crate) reader: BufReader<UnixStream>,
    #[cfg(not(unix))]
    _unsupported: std::marker::PhantomData<()>,
}

impl std::fmt::Debug for DaemonSessionEventStream {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DaemonSessionEventStream")
            .finish_non_exhaustive()
    }
}

impl DaemonSessionEventStream {
    pub async fn next_event(&mut self) -> Result<Option<RpcEventFrame>, DaemonError> {
        #[cfg(unix)]
        {
            loop {
                let Some(line) = read_bounded_ndjson_line(&mut self.reader).await? else {
                    return Ok(None);
                };
                match parse_incoming_jsonrpc(line.as_bytes()) {
                    IncomingJsonRpc::Notification(notif) => {
                        if let Some(frame) = decode_jsonrpc_notification_to_event_frame(&notif)
                            .map_err(DaemonError::InvalidInput)?
                        {
                            return Ok(Some(frame));
                        }
                    }
                    IncomingJsonRpc::Response {
                        result: Err(err), ..
                    }
                    | IncomingJsonRpc::Invalid { error: err, .. }
                    | IncomingJsonRpc::UnmatchedErrorResponse(err) => {
                        return Err(jsonrpc_error_to_daemon(err));
                    }
                    _ => {}
                }
            }
        }
        #[cfg(not(unix))]
        {
            Err(super::unsupported_unix_ipc_error())
        }
    }
}

/// Client for `<agent_dir>/daemon/daemon.sock` JSON-RPC 2.0 control and streaming IPC.
#[derive(Debug, Clone)]
pub struct DaemonIpcClient {
    socket_path: PathBuf,
}

impl DaemonIpcClient {
    pub fn new(socket_path: impl Into<PathBuf>) -> Self {
        Self {
            socket_path: socket_path.into(),
        }
    }

    pub fn for_agent_dir(agent_dir: &Path) -> Self {
        Self::new(agent_dir.join("daemon").join("daemon.sock"))
    }

    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    #[cfg(unix)]
    async fn connect_initialized(&self) -> Result<BufReader<UnixStream>, DaemonError> {
        let stream = UnixStream::connect(&self.socket_path).await?;
        let mut reader = BufReader::new(stream);
        let init_params = serde_json::to_value(InitializeParams {
            protocol_version: CONTROL_PLANE_PROTOCOL_VERSION,
            client_info: Some(PeerInfo {
                name: "pi-daemon-client".to_owned(),
                version: env!("CARGO_PKG_VERSION").to_owned(),
            }),
            capabilities: None,
            auth: None,
        })
        .map_err(|err| DaemonError::InvalidInput(err.to_string()))?;
        let init_bytes = encode_request_ndjson(&JsonRpcId::Number(1), "initialize", &init_params)
            .map_err(|err| DaemonError::InvalidInput(err.to_string()))?;
        write_raw_ndjson(reader.get_mut(), &init_bytes).await?;

        let line = read_bounded_ndjson_line(&mut reader)
            .await?
            .ok_or_else(|| {
                DaemonError::Io(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "daemon closed IPC socket during initialize handshake",
                ))
            })?;
        match parse_incoming_jsonrpc(line.as_bytes()) {
            IncomingJsonRpc::Response { result: Ok(_), .. } => {}
            IncomingJsonRpc::Response {
                result: Err(err), ..
            }
            | IncomingJsonRpc::Invalid { error: err, .. } => {
                return Err(jsonrpc_error_to_daemon(err));
            }
            other => {
                return Err(DaemonError::InvalidInput(format!(
                    "unexpected initialize response frame: {other:?}"
                )));
            }
        }

        let notif_bytes = encode_notification_ndjson("initialized", &json!({}))
            .map_err(|err| DaemonError::InvalidInput(err.to_string()))?;
        write_raw_ndjson(reader.get_mut(), &notif_bytes).await?;
        Ok(reader)
    }

    #[cfg(unix)]
    async fn call_value(&self, method: &str, params: Value) -> Result<Value, DaemonError> {
        let mut reader = self.connect_initialized().await?;
        let req_bytes = encode_request_ndjson(&JsonRpcId::Number(2), method, &params)
            .map_err(|err| DaemonError::InvalidInput(err.to_string()))?;
        write_raw_ndjson(reader.get_mut(), &req_bytes).await?;

        loop {
            let line = read_bounded_ndjson_line(&mut reader)
                .await?
                .ok_or_else(|| {
                    DaemonError::Io(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "daemon closed IPC socket before responding",
                    ))
                })?;
            match parse_incoming_jsonrpc(line.as_bytes()) {
                IncomingJsonRpc::Response {
                    id: JsonRpcId::Number(2),
                    result,
                } => return result.map_err(jsonrpc_error_to_daemon),
                IncomingJsonRpc::Invalid { error, .. }
                | IncomingJsonRpc::UnmatchedErrorResponse(error) => {
                    return Err(jsonrpc_error_to_daemon(error));
                }
                _ => {}
            }
        }
    }

    #[cfg(unix)]
    async fn call_typed<T: DeserializeOwned>(
        &self,
        method: &str,
        params: Value,
    ) -> Result<T, DaemonError> {
        let value = self.call_value(method, params).await?;
        serde_json::from_value(value).map_err(|err| {
            DaemonError::InvalidInput(format!(
                "invalid JSON-RPC response payload for `{method}`: {err}"
            ))
        })
    }

    pub async fn status(&self) -> Result<DaemonStatusReport, DaemonError> {
        #[cfg(unix)]
        {
            self.call_typed("daemon/status", json!({})).await
        }
        #[cfg(not(unix))]
        {
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn reload(&self) -> Result<DaemonReloadReport, DaemonError> {
        #[cfg(unix)]
        {
            self.call_typed("daemon/reload", json!({})).await
        }
        #[cfg(not(unix))]
        {
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn stop(&self) -> Result<(), DaemonError> {
        #[cfg(unix)]
        {
            let _ = self.call_value("daemon/stop", json!({})).await?;
            Ok(())
        }
        #[cfg(not(unix))]
        {
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn pair(
        &self,
        channel_id: Option<String>,
        list: bool,
    ) -> Result<DaemonPairReport, DaemonError> {
        #[cfg(unix)]
        {
            self.call_typed(
                "daemon/pair",
                json!({
                    "channelId": channel_id,
                    "list": list,
                }),
            )
            .await
        }
        #[cfg(not(unix))]
        {
            let _ = (channel_id, list);
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn approve(
        &self,
        approval_id: impl Into<String>,
        actor_id: Option<String>,
    ) -> Result<(ApprovalResolution, Option<String>), DaemonError> {
        self.approve_with_scope(approval_id, actor_id, false).await
    }

    pub async fn approve_for_session(
        &self,
        approval_id: impl Into<String>,
        actor_id: Option<String>,
    ) -> Result<(ApprovalResolution, Option<String>), DaemonError> {
        self.approve_with_scope(approval_id, actor_id, true).await
    }

    pub async fn approve_with_scope(
        &self,
        approval_id: impl Into<String>,
        actor_id: Option<String>,
        session_wide: bool,
    ) -> Result<(ApprovalResolution, Option<String>), DaemonError> {
        #[cfg(unix)]
        {
            #[derive(serde::Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct Out {
                resolution: ApprovalResolution,
                #[serde(default)]
                wake_receipt_id: Option<String>,
            }
            let out: Out = self
                .call_typed(
                    "daemon/approve",
                    json!({
                        "approvalId": approval_id.into(),
                        "actorId": actor_id,
                        "sessionWide": session_wide,
                    }),
                )
                .await?;
            Ok((out.resolution, out.wake_receipt_id))
        }
        #[cfg(not(unix))]
        {
            let _ = (approval_id.into(), actor_id, session_wide);
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn reject(
        &self,
        approval_id: impl Into<String>,
        reason: Option<String>,
        actor_id: Option<String>,
    ) -> Result<(ApprovalResolution, Option<String>), DaemonError> {
        self.reject_with_wake(approval_id, reason, actor_id, true)
            .await
    }

    pub async fn dismiss_approval(
        &self,
        approval_id: impl Into<String>,
        reason: Option<String>,
        actor_id: Option<String>,
    ) -> Result<ApprovalResolution, DaemonError> {
        let (resolution, _wake) = self
            .reject_with_wake(approval_id, reason, actor_id, false)
            .await?;
        Ok(resolution)
    }

    pub async fn reject_with_wake(
        &self,
        approval_id: impl Into<String>,
        reason: Option<String>,
        actor_id: Option<String>,
        wake: bool,
    ) -> Result<(ApprovalResolution, Option<String>), DaemonError> {
        #[cfg(unix)]
        {
            #[derive(serde::Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct Out {
                resolution: ApprovalResolution,
                #[serde(default)]
                wake_receipt_id: Option<String>,
            }
            let out: Out = self
                .call_typed(
                    "daemon/reject",
                    json!({
                        "approvalId": approval_id.into(),
                        "reason": reason,
                        "actorId": actor_id,
                        "wake": wake,
                    }),
                )
                .await?;
            Ok((out.resolution, out.wake_receipt_id))
        }
        #[cfg(not(unix))]
        {
            let _ = (approval_id.into(), reason, actor_id, wake);
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn revise(
        &self,
        approval_id: impl Into<String>,
        instruction: impl Into<String>,
        actor_id: Option<String>,
    ) -> Result<(ApprovalResolution, Option<String>), DaemonError> {
        #[cfg(unix)]
        {
            #[derive(serde::Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct Out {
                resolution: ApprovalResolution,
                #[serde(default)]
                wake_receipt_id: Option<String>,
            }
            let out: Out = self
                .call_typed(
                    "daemon/revise",
                    json!({
                        "approvalId": approval_id.into(),
                        "instruction": instruction.into(),
                        "actorId": actor_id,
                    }),
                )
                .await?;
            Ok((out.resolution, out.wake_receipt_id))
        }
        #[cfg(not(unix))]
        {
            let _ = (approval_id.into(), instruction.into(), actor_id);
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn handoff(
        &self,
        session_id_or_path: impl Into<String>,
        thread: ThreadKey,
    ) -> Result<DaemonHandoffReport, DaemonError> {
        #[cfg(unix)]
        {
            self.call_typed(
                "daemon/handoff",
                json!({
                    "sessionIdOrPath": session_id_or_path.into(),
                    "thread": thread,
                }),
            )
            .await
        }
        #[cfg(not(unix))]
        {
            let _ = (session_id_or_path.into(), thread);
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn worktree_list(&self) -> Result<Vec<DaemonWorktreeInfo>, DaemonError> {
        #[cfg(unix)]
        {
            #[derive(serde::Deserialize)]
            struct Out {
                worktrees: Vec<DaemonWorktreeInfo>,
            }
            Ok(self
                .call_typed::<Out>("daemon/listWorktrees", json!({}))
                .await?
                .worktrees)
        }
        #[cfg(not(unix))]
        {
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn worktree_prune(
        &self,
        max_idle_ms: i64,
    ) -> Result<Vec<DaemonWorktreeInfo>, DaemonError> {
        #[cfg(unix)]
        {
            #[derive(serde::Deserialize)]
            struct Out {
                pruned: Vec<DaemonWorktreeInfo>,
            }
            Ok(self
                .call_typed::<Out>("daemon/pruneWorktrees", json!({ "maxIdleMs": max_idle_ms }))
                .await?
                .pruned)
        }
        #[cfg(not(unix))]
        {
            let _ = max_idle_ms;
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn list_sessions(&self) -> Result<Vec<DaemonSessionSummary>, DaemonError> {
        #[cfg(unix)]
        {
            #[derive(serde::Deserialize)]
            struct Out {
                sessions: Vec<DaemonSessionSummary>,
            }
            Ok(self
                .call_typed::<Out>("session/list", json!({ "profile": "background" }))
                .await?
                .sessions)
        }
        #[cfg(not(unix))]
        {
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn subscribe_session(
        &self,
        target: impl Into<String>,
    ) -> Result<(UnifiedSessionSnapshotV2, DaemonSessionEventStream), DaemonError> {
        #[cfg(unix)]
        {
            let mut reader = self.connect_initialized().await?;
            let sub_bytes = encode_request_ndjson(
                &JsonRpcId::Number(2),
                "session/subscribe",
                &json!({ "sessionId": target.into() }),
            )
            .map_err(|err| DaemonError::InvalidInput(err.to_string()))?;
            write_raw_ndjson(reader.get_mut(), &sub_bytes).await?;

            loop {
                let line = read_bounded_ndjson_line(&mut reader)
                    .await?
                    .ok_or_else(|| {
                        DaemonError::Io(std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            "daemon closed session/subscribe socket before initial Snapshot",
                        ))
                    })?;
                match parse_incoming_jsonrpc(line.as_bytes()) {
                    IncomingJsonRpc::Response {
                        id: JsonRpcId::Number(2),
                        result: Ok(val),
                    } => {
                        let snap_val = val.get("snapshot").cloned().unwrap_or(val);
                        let snapshot: UnifiedSessionSnapshotV2 = serde_json::from_value(snap_val)
                            .map_err(|err| {
                            DaemonError::InvalidInput(format!(
                                "invalid snapshot payload in session/subscribe: {err}"
                            ))
                        })?;
                        return Ok((snapshot, DaemonSessionEventStream { reader }));
                    }
                    IncomingJsonRpc::Response {
                        result: Err(err), ..
                    }
                    | IncomingJsonRpc::Invalid { error: err, .. }
                    | IncomingJsonRpc::UnmatchedErrorResponse(err) => {
                        return Err(jsonrpc_error_to_daemon(err));
                    }
                    _ => {}
                }
            }
        }
        #[cfg(not(unix))]
        {
            let _ = target.into();
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn steer_session(
        &self,
        target: impl Into<String>,
        text: impl Into<String>,
    ) -> Result<DaemonSteerReport, DaemonError> {
        #[cfg(unix)]
        {
            self.call_typed(
                "turn/steer",
                json!({
                    "sessionId": target.into(),
                    "message": text.into(),
                }),
            )
            .await
        }
        #[cfg(not(unix))]
        {
            let _ = (target.into(), text.into());
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn interrupt_session(
        &self,
        target: impl Into<String>,
    ) -> Result<(String, bool), DaemonError> {
        #[cfg(unix)]
        {
            #[derive(serde::Deserialize)]
            #[serde(rename_all = "camelCase")]
            struct Out {
                session_id: String,
                #[serde(default)]
                was_running: bool,
            }
            let out: Out = self
                .call_typed("turn/abort", json!({ "sessionId": target.into() }))
                .await?;
            Ok((out.session_id, out.was_running))
        }
        #[cfg(not(unix))]
        {
            let _ = target.into();
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn release_session_lease(
        &self,
        target: impl Into<String>,
    ) -> Result<SessionLeaseRelease, DaemonError> {
        #[cfg(unix)]
        {
            self.call_typed(
                "session/releaseLease",
                json!({ "sessionId": target.into() }),
            )
            .await
        }
        #[cfg(not(unix))]
        {
            let _ = target.into();
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn trigger_dream(&self, force: bool) -> Result<DaemonDreamReport, DaemonError> {
        self.trigger_dream_with_options(force, None, false).await
    }

    pub async fn trigger_dream_with_options(
        &self,
        force: bool,
        focus: Option<String>,
        dry_run: bool,
    ) -> Result<DaemonDreamReport, DaemonError> {
        #[cfg(unix)]
        {
            self.call_typed(
                "daemon/dreamTrigger",
                json!({
                    "force": force,
                    "focus": focus,
                    "dryRun": dry_run,
                }),
            )
            .await
        }
        #[cfg(not(unix))]
        {
            let _ = (force, focus, dry_run);
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn dream_status(&self) -> Result<DaemonDreamStatusReport, DaemonError> {
        #[cfg(unix)]
        {
            self.call_typed("daemon/dreamStatus", json!({})).await
        }
        #[cfg(not(unix))]
        {
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn dream_apply(
        &self,
        run_id: impl Into<String>,
    ) -> Result<DaemonDreamActionReport, DaemonError> {
        #[cfg(unix)]
        {
            self.call_typed("daemon/dreamApply", json!({ "runId": run_id.into() }))
                .await
        }
        #[cfg(not(unix))]
        {
            let _ = run_id.into();
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn dream_discard(
        &self,
        run_id: impl Into<String>,
    ) -> Result<DaemonDreamActionReport, DaemonError> {
        #[cfg(unix)]
        {
            self.call_typed("daemon/dreamDiscard", json!({ "runId": run_id.into() }))
                .await
        }
        #[cfg(not(unix))]
        {
            let _ = run_id.into();
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn dream_history(&self) -> Result<Vec<DaemonWikiRevisionSummary>, DaemonError> {
        #[cfg(unix)]
        {
            #[derive(serde::Deserialize)]
            struct Out {
                revisions: Vec<DaemonWikiRevisionSummary>,
            }
            Ok(self
                .call_typed::<Out>("daemon/dreamHistory", json!({}))
                .await?
                .revisions)
        }
        #[cfg(not(unix))]
        {
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn dream_rollback(
        &self,
        target_revision: Option<u64>,
    ) -> Result<DaemonDreamActionReport, DaemonError> {
        #[cfg(unix)]
        {
            self.call_typed(
                "daemon/dreamRollback",
                json!({ "targetRevision": target_revision }),
            )
            .await
        }
        #[cfg(not(unix))]
        {
            let _ = target_revision;
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn list_signals(&self) -> Result<Vec<SignalRuleStatusSnapshot>, DaemonError> {
        #[cfg(unix)]
        {
            #[derive(serde::Deserialize)]
            struct Out {
                signals: Vec<SignalRuleStatusSnapshot>,
            }
            Ok(self
                .call_typed::<Out>("daemon/listSignals", json!({}))
                .await?
                .signals)
        }
        #[cfg(not(unix))]
        {
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn set_signal_paused(
        &self,
        rule_id: impl Into<String>,
        paused: bool,
    ) -> Result<SignalRuleStatusSnapshot, DaemonError> {
        #[cfg(unix)]
        {
            #[derive(serde::Deserialize)]
            struct Out {
                signal: SignalRuleStatusSnapshot,
            }
            Ok(self
                .call_typed::<Out>(
                    "daemon/setSignalPaused",
                    json!({
                        "ruleId": rule_id.into(),
                        "paused": paused,
                    }),
                )
                .await?
                .signal)
        }
        #[cfg(not(unix))]
        {
            let _ = (rule_id.into(), paused);
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn remote_pair(
        &self,
        role: crate::RemoteDeviceRole,
    ) -> Result<crate::RemotePairReport, DaemonError> {
        self.remote_pair_with_options(role, false).await
    }

    pub async fn remote_pair_with_options(
        &self,
        role: crate::RemoteDeviceRole,
        allow_admin_pair: bool,
    ) -> Result<crate::RemotePairReport, DaemonError> {
        #[cfg(unix)]
        {
            self.call_typed(
                "daemon/pair",
                json!({
                    "remote": true,
                    "role": role,
                    "allowAdminPair": allow_admin_pair,
                }),
            )
            .await
        }
        #[cfg(not(unix))]
        {
            let _ = (role, allow_admin_pair);
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn remote_devices_list(
        &self,
        include_revoked: bool,
    ) -> Result<Vec<crate::RemoteDeviceRecord>, DaemonError> {
        #[cfg(unix)]
        {
            #[derive(serde::Deserialize)]
            struct Out {
                devices: Vec<crate::RemoteDeviceRecord>,
            }
            Ok(self
                .call_typed::<Out>(
                    "daemon/listDevices",
                    json!({ "includeRevoked": include_revoked }),
                )
                .await?
                .devices)
        }
        #[cfg(not(unix))]
        {
            let _ = include_revoked;
            Err(super::unsupported_unix_ipc_error())
        }
    }

    pub async fn remote_device_revoke(
        &self,
        device_id: impl Into<String>,
    ) -> Result<bool, DaemonError> {
        #[cfg(unix)]
        {
            #[derive(serde::Deserialize)]
            struct Out {
                revoked: bool,
            }
            Ok(self
                .call_typed::<Out>(
                    "daemon/revokeDevice",
                    json!({ "deviceId": device_id.into() }),
                )
                .await?
                .revoked)
        }
        #[cfg(not(unix))]
        {
            let _ = device_id.into();
            Err(super::unsupported_unix_ipc_error())
        }
    }
}
