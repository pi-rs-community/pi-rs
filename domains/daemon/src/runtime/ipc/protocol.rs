use std::net::SocketAddr;
use std::path::PathBuf;

use pi_channel_sdk::{ChannelDiagnostic, ThreadKey};
use pi_core::Message;
use pi_daemon_store::{
    ApprovalResolution, DaemonError, DreamOutcomeStatus, DreamingState, InboxQueueCounts,
    OutboxStatusCounts, OwnerPairingEntry, OwnerPermissionMode, PendingApproval,
    PermissionRuleCounts, RemoteDeviceRecord, RemoteDeviceRole, RemoteGatewayRuntimeInfo,
    RemotePairReport, SignalRuleStatusSnapshot,
};
use pi_rpc::schema::RpcEventFrame;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};

/// Maximum single NDJSON IPC frame size accepted over `daemon.sock` (16 MiB).
pub const MAX_IPC_FRAME_BYTES: usize = 16 * 1024 * 1024;

fn default_true() -> bool {
    true
}

/// Point-in-time health and queue summary returned by [`IpcRequest::Status`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonStatusReport {
    pub pid: u32,
    pub started_at_ms: i64,
    pub uptime_ms: u64,
    pub socket_path: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub webhook_listen_addr: Option<SocketAddr>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_gateway: Option<RemoteGatewayRuntimeInfo>,
    pub channel_generation: u64,
    pub active_channels: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub channel_diagnostics: Vec<ChannelDiagnostic>,
    pub inbox: InboxQueueCounts,
    pub pending_approvals: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_approval_ids: Vec<String>,
    pub active_in_memory_sessions: usize,
    pub outbox: OutboxStatusCounts,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_owner_route: Option<ThreadKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_mode: Option<OwnerPermissionMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_rules: Option<PermissionRuleCounts>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dreaming: Option<DreamingState>,
}

/// Generation swap summary returned by [`IpcRequest::Reload`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonReloadReport {
    pub channel_generation: u64,
    pub active_channels: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diagnostics: Vec<String>,
}

/// Pairing code / registry report returned by [`IpcRequest::Pair`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonPairReport {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub issued_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_owner_route: Option<ThreadKey>,
    #[serde(default)]
    pub owner_pairings: Vec<OwnerPairingEntry>,
}

/// Worktree inventory record returned by [`IpcRequest::WorktreeList`] and [`IpcRequest::WorktreePrune`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonWorktreeInfo {
    pub workspace_name: String,
    pub session_id: String,
    pub short_session_id: String,
    pub repo_root: PathBuf,
    pub worktree_path: PathBuf,
    pub branch: String,
    pub base_ref: String,
    pub base_commit: String,
    pub created_at_ms: i64,
    pub last_accessed_at_ms: i64,
}

/// Known daemon session entry returned by [`IpcRequest::ListSessions`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonSessionSummary {
    pub session_id: String,
    pub thread: ThreadKey,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<String>,
    pub cwd: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_path: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    pub session_jsonl_path: PathBuf,
    pub is_running: bool,
    pub in_memory: bool,
    pub pending_approvals: usize,
    pub updated_at_ms: i64,
}

/// Linearizable `(epoch, seq, snapshot)` initial frame streamed upon [`IpcRequest::SubscribeSession`],
/// followed by standard `pi-rpc` v2 [`RpcEventFrame`]s.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UnifiedSessionSnapshotV2 {
    pub session_id: String,
    #[serde(default)]
    pub epoch: u64,
    #[serde(default)]
    pub seq: u64,
    pub thread: ThreadKey,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<String>,
    pub cwd: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_path: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    pub session_jsonl_path: PathBuf,
    pub is_running: bool,
    pub in_memory: bool,
    #[serde(default)]
    pub messages: Vec<Message>,
    #[serde(default)]
    pub pending_approvals: Vec<PendingApproval>,
}

/// Takeover lease handoff payload returned by [`IpcRequest::ReleaseSessionLease`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionLeaseRelease {
    pub session_id: String,
    pub thread: ThreadKey,
    pub session_jsonl_path: PathBuf,
    pub cwd: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_path: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
}

/// Session adoption confirmation returned by [`IpcRequest::Handoff`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonHandoffReport {
    pub session_id: String,
    pub thread: ThreadKey,
    pub session_jsonl_path: PathBuf,
}

/// Steering/prompt confirmation returned by [`IpcRequest::SteerSession`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonSteerReport {
    pub session_id: String,
    pub thread: ThreadKey,
    pub steered_live_run: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queued_inbox_receipt_id: Option<String>,
}

/// Execution summary returned by [`IpcRequest::TriggerDream`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonDreamReport {
    pub status: DreamOutcomeStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    pub reviewed_sessions: usize,
    pub pruned_checkpoints: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    pub state: DreamingState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_revision: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff_preview: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub added_pages: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub modified_pages: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed_pages: Vec<String>,
}

/// Read-only Wiki memory and Dreaming queue snapshot returned by [`IpcRequest::DreamStatus`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonDreamStatusReport {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_revision: Option<u64>,
    pub page_count: usize,
    pub pending_inbox_notes: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_review_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_review_summary: Option<String>,
    pub unanalyzed_sessions: usize,
    pub analyzed_pending_reduce_sessions: usize,
    pub publish_mode: String,
    pub dreaming: DreamingState,
}

/// Action confirmation returned by [`IpcRequest::DreamApply`], [`IpcRequest::DreamDiscard`],
/// and [`IpcRequest::DreamRollback`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonDreamActionReport {
    pub action: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<u64>,
    pub message: String,
}

/// Published immutable Wiki revision entry returned by [`IpcRequest::DreamHistory`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonWikiRevisionSummary {
    pub revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_revision: Option<u64>,
    pub run_id: String,
    pub page_count: usize,
    pub published_at_ms: i64,
    pub sha256: String,
}

/// NDJSON request sent by local CLI/TUI clients over `<agent_dir>/daemon/daemon.sock`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum IpcRequest {
    Status,
    Reload,
    Stop,
    Pair {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        channel_id: Option<String>,
        #[serde(default)]
        list: bool,
    },
    Approve {
        approval_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        actor_id: Option<String>,
        #[serde(default)]
        session_wide: bool,
    },
    Reject {
        approval_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        actor_id: Option<String>,
        #[serde(default = "default_true")]
        wake: bool,
    },
    Revise {
        approval_id: String,
        instruction: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        actor_id: Option<String>,
    },
    Handoff {
        session_id_or_path: String,
        thread: ThreadKey,
    },
    WorktreeList,
    WorktreePrune {
        max_idle_ms: i64,
    },
    ListSessions,
    SubscribeSession {
        target: String,
    },
    SteerSession {
        target: String,
        text: String,
    },
    InterruptSession {
        target: String,
    },
    ReleaseSessionLease {
        target: String,
    },
    TriggerDream {
        #[serde(default)]
        force: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        focus: Option<String>,
        #[serde(default)]
        dry_run: bool,
    },
    DreamStatus,
    DreamApply {
        run_id: String,
    },
    DreamDiscard {
        run_id: String,
    },
    DreamHistory,
    DreamRollback {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target_revision: Option<u64>,
    },
    ListSignals,
    SetSignalPaused {
        rule_id: String,
        paused: bool,
    },
    RemotePair {
        #[serde(default = "default_remote_owner_role")]
        role: RemoteDeviceRole,
    },
    RemoteDevicesList {
        #[serde(default)]
        include_revoked: bool,
    },
    RemoteDeviceRevoke {
        device_id: String,
    },
}

fn default_remote_owner_role() -> RemoteDeviceRole {
    RemoteDeviceRole::Owner
}

/// NDJSON response or `pi-rpc` v2 stream frame emitted over `<agent_dir>/daemon/daemon.sock`.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum IpcResponse {
    Error {
        code: String,
        message: String,
    },
    Status {
        status: Box<DaemonStatusReport>,
    },
    Reloaded {
        report: DaemonReloadReport,
    },
    Stopping,
    Paired {
        report: Box<DaemonPairReport>,
    },
    ApprovalResolved {
        resolution: Box<ApprovalResolution>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        wake_receipt_id: Option<String>,
    },
    HandedOff {
        report: DaemonHandoffReport,
    },
    Worktrees {
        worktrees: Vec<DaemonWorktreeInfo>,
    },
    WorktreesPruned {
        pruned: Vec<DaemonWorktreeInfo>,
    },
    Sessions {
        sessions: Vec<DaemonSessionSummary>,
    },
    Snapshot {
        snapshot: Box<UnifiedSessionSnapshotV2>,
    },
    RpcEvent {
        event: Box<RpcEventFrame>,
    },
    SessionSteered {
        report: DaemonSteerReport,
    },
    SessionInterrupted {
        session_id: String,
        was_running: bool,
    },
    LeaseReleased {
        release: SessionLeaseRelease,
    },
    DreamReport(DaemonDreamReport),
    DreamStatus(DaemonDreamStatusReport),
    DreamAction(DaemonDreamActionReport),
    DreamHistory {
        revisions: Vec<DaemonWikiRevisionSummary>,
    },
    Signals {
        signals: Vec<SignalRuleStatusSnapshot>,
    },
    SignalUpdated {
        signal: SignalRuleStatusSnapshot,
    },
    RemotePaired {
        report: Box<RemotePairReport>,
    },
    RemoteDevices {
        devices: Vec<RemoteDeviceRecord>,
    },
    RemoteDeviceRevoked {
        device_id: String,
        revoked: bool,
    },
}

impl<'de> Deserialize<'de> for IpcResponse {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Head {
            #[serde(rename = "type")]
            kind: String,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct SnapshotPayload {
            snapshot: Box<UnifiedSessionSnapshotV2>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct RpcEventPayload {
            event: Box<RpcEventFrame>,
        }
        #[derive(Deserialize)]
        #[serde(
            tag = "type",
            rename_all = "camelCase",
            rename_all_fields = "camelCase"
        )]
        enum NonStreamResponse {
            Error {
                code: String,
                message: String,
            },
            Status {
                status: Box<DaemonStatusReport>,
            },
            Reloaded {
                report: DaemonReloadReport,
            },
            Stopping,
            Paired {
                report: Box<DaemonPairReport>,
            },
            ApprovalResolved {
                resolution: Box<ApprovalResolution>,
                #[serde(default)]
                wake_receipt_id: Option<String>,
            },
            HandedOff {
                report: DaemonHandoffReport,
            },
            Worktrees {
                worktrees: Vec<DaemonWorktreeInfo>,
            },
            WorktreesPruned {
                pruned: Vec<DaemonWorktreeInfo>,
            },
            Sessions {
                sessions: Vec<DaemonSessionSummary>,
            },
            SessionSteered {
                report: DaemonSteerReport,
            },
            SessionInterrupted {
                session_id: String,
                was_running: bool,
            },
            LeaseReleased {
                release: SessionLeaseRelease,
            },
            DreamReport(DaemonDreamReport),
            DreamStatus(DaemonDreamStatusReport),
            DreamAction(DaemonDreamActionReport),
            DreamHistory {
                revisions: Vec<DaemonWikiRevisionSummary>,
            },
            Signals {
                signals: Vec<SignalRuleStatusSnapshot>,
            },
            SignalUpdated {
                signal: SignalRuleStatusSnapshot,
            },
            RemotePaired {
                report: Box<RemotePairReport>,
            },
            RemoteDevices {
                devices: Vec<RemoteDeviceRecord>,
            },
            RemoteDeviceRevoked {
                device_id: String,
                revoked: bool,
            },
        }

        let raw = Box::<serde_json::value::RawValue>::deserialize(deserializer)?;
        let Head { kind } = serde_json::from_str(raw.get()).map_err(serde::de::Error::custom)?;
        match kind.as_str() {
            "snapshot" => {
                let payload: SnapshotPayload =
                    serde_json::from_str(raw.get()).map_err(serde::de::Error::custom)?;
                Ok(Self::Snapshot {
                    snapshot: payload.snapshot,
                })
            }
            "rpcEvent" => {
                let payload: RpcEventPayload =
                    serde_json::from_str(raw.get()).map_err(serde::de::Error::custom)?;
                Ok(Self::RpcEvent {
                    event: payload.event,
                })
            }
            _ => {
                let other: NonStreamResponse =
                    serde_json::from_str(raw.get()).map_err(serde::de::Error::custom)?;
                Ok(match other {
                    NonStreamResponse::Error { code, message } => Self::Error { code, message },
                    NonStreamResponse::Status { status } => Self::Status { status },
                    NonStreamResponse::Reloaded { report } => Self::Reloaded { report },
                    NonStreamResponse::Stopping => Self::Stopping,
                    NonStreamResponse::Paired { report } => Self::Paired { report },
                    NonStreamResponse::ApprovalResolved {
                        resolution,
                        wake_receipt_id,
                    } => Self::ApprovalResolved {
                        resolution,
                        wake_receipt_id,
                    },
                    NonStreamResponse::HandedOff { report } => Self::HandedOff { report },
                    NonStreamResponse::Worktrees { worktrees } => Self::Worktrees { worktrees },
                    NonStreamResponse::WorktreesPruned { pruned } => {
                        Self::WorktreesPruned { pruned }
                    }
                    NonStreamResponse::Sessions { sessions } => Self::Sessions { sessions },
                    NonStreamResponse::SessionSteered { report } => Self::SessionSteered { report },
                    NonStreamResponse::SessionInterrupted {
                        session_id,
                        was_running,
                    } => Self::SessionInterrupted {
                        session_id,
                        was_running,
                    },
                    NonStreamResponse::LeaseReleased { release } => Self::LeaseReleased { release },
                    NonStreamResponse::DreamReport(report) => Self::DreamReport(report),
                    NonStreamResponse::DreamStatus(status) => Self::DreamStatus(status),
                    NonStreamResponse::DreamAction(action) => Self::DreamAction(action),
                    NonStreamResponse::DreamHistory { revisions } => {
                        Self::DreamHistory { revisions }
                    }
                    NonStreamResponse::Signals { signals } => Self::Signals { signals },
                    NonStreamResponse::SignalUpdated { signal } => Self::SignalUpdated { signal },
                    NonStreamResponse::RemotePaired { report } => Self::RemotePaired { report },
                    NonStreamResponse::RemoteDevices { devices } => Self::RemoteDevices { devices },
                    NonStreamResponse::RemoteDeviceRevoked { device_id, revoked } => {
                        Self::RemoteDeviceRevoked { device_id, revoked }
                    }
                })
            }
        }
    }
}

#[cfg_attr(not(unix), allow(dead_code))]
pub(crate) async fn write_ndjson_frame<W, T>(writer: &mut W, frame: &T) -> Result<(), DaemonError>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    let mut bytes = serde_json::to_vec(frame)
        .map_err(|err| DaemonError::InvalidInput(format!("failed encoding IPC JSON: {err}")))?;
    bytes.push(b'\n');
    writer.write_all(&bytes).await?;
    writer.flush().await?;
    Ok(())
}

#[cfg_attr(not(unix), allow(dead_code))]
pub(crate) async fn read_bounded_ndjson_line<R>(
    reader: &mut R,
) -> Result<Option<String>, DaemonError>
where
    R: AsyncBufRead + Unpin,
{
    let mut buf = Vec::new();
    loop {
        buf.clear();
        loop {
            let available = reader.fill_buf().await?;
            if available.is_empty() {
                if buf.is_empty() {
                    return Ok(None);
                }
                break;
            }
            if let Some(newline_pos) = available.iter().position(|&b| b == b'\n') {
                let take_len = newline_pos + 1;
                if buf.len().saturating_add(take_len) > MAX_IPC_FRAME_BYTES {
                    return Err(DaemonError::InvalidInput(format!(
                        "IPC frame exceeds maximum size ({MAX_IPC_FRAME_BYTES} bytes)"
                    )));
                }
                buf.extend_from_slice(&available[..newline_pos]);
                reader.consume(take_len);
                break;
            }
            let chunk_len = available.len();
            if buf.len().saturating_add(chunk_len) > MAX_IPC_FRAME_BYTES {
                return Err(DaemonError::InvalidInput(format!(
                    "IPC frame exceeds maximum size ({MAX_IPC_FRAME_BYTES} bytes)"
                )));
            }
            buf.extend_from_slice(available);
            reader.consume(chunk_len);
        }

        if buf.last() == Some(&b'\r') {
            buf.pop();
        }
        if buf.is_empty() {
            continue;
        }
        let line = String::from_utf8(buf).map_err(|err| {
            DaemonError::InvalidInput(format!("IPC frame is not valid UTF-8: {err}"))
        })?;
        return Ok(Some(line));
    }
}

#[cfg_attr(not(unix), allow(dead_code))]
pub(crate) async fn read_ndjson_frame<R, T>(reader: &mut R) -> Result<Option<T>, DaemonError>
where
    R: AsyncBufRead + Unpin,
    T: DeserializeOwned,
{
    let Some(line) = read_bounded_ndjson_line(reader).await? else {
        return Ok(None);
    };
    let decoded = serde_json::from_str::<T>(&line)
        .map_err(|err| DaemonError::InvalidInput(format!("malformed IPC JSON frame: {err}")))?;
    Ok(Some(decoded))
}

pub(super) fn map_ipc_error(code: &str, message: String) -> DaemonError {
    match code {
        "fatal_storage" => DaemonError::FatalStorage(message),
        "transient_storage" => DaemonError::TransientStorage(message),
        "insecure_path" => DaemonError::InsecurePath(message),
        "permission_denied" => DaemonError::PermissionDenied(message),
        _ => DaemonError::InvalidInput(message),
    }
}
