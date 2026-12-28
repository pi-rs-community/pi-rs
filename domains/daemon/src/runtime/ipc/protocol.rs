use std::net::SocketAddr;
use std::path::PathBuf;

use pi_channel_sdk::{ChannelDiagnostic, ThreadKey};
use pi_core::Message;
use pi_daemon_store::{
    DaemonError, DreamOutcomeStatus, DreamingState, InboxQueueCounts, OutboxStatusCounts,
    OwnerPairingEntry, OwnerPermissionMode, PendingApproval, PermissionRuleCounts,
    RemoteGatewayRuntimeInfo,
};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};

/// Maximum single NDJSON JSON-RPC 2.0 frame size accepted over `daemon.sock` (16 MiB).
pub const MAX_IPC_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// Point-in-time health and queue summary returned by `daemon/status`.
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

/// Generation swap summary returned by `daemon/reload`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonReloadReport {
    pub channel_generation: u64,
    pub active_channels: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diagnostics: Vec<String>,
}

/// Pairing code / registry report returned by `daemon/pair`.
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

/// Worktree inventory record returned by `daemon/listWorktrees` and `daemon/pruneWorktrees`.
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

/// Known background daemon session entry returned by `session/list` (`profile: "background"`).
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

/// Linearizable `(epoch, seq, snapshot)` initial state returned by `session/subscribe`,
/// followed by JSON-RPC 2.0 Notifications.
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

/// Takeover lease handoff payload returned by `session/releaseLease`.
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

/// Session adoption confirmation returned by `daemon/handoff`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonHandoffReport {
    pub session_id: String,
    pub thread: ThreadKey,
    pub session_jsonl_path: PathBuf,
}

/// Steering/prompt confirmation returned by `turn/steer` on background sessions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonSteerReport {
    pub session_id: String,
    pub thread: ThreadKey,
    pub steered_live_run: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queued_inbox_receipt_id: Option<String>,
}

/// Execution summary returned by `daemon/dreamTrigger`.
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

/// Read-only Wiki memory and Dreaming queue snapshot returned by `daemon/dreamStatus`.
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

/// Action confirmation returned by `daemon/dreamApply`, `daemon/dreamDiscard`,
/// and `daemon/dreamRollback`.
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

/// Published immutable Wiki revision entry returned by `daemon/dreamHistory`.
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

#[cfg_attr(not(unix), allow(dead_code))]
pub(crate) async fn write_raw_ndjson<W>(writer: &mut W, bytes: &[u8]) -> Result<(), DaemonError>
where
    W: AsyncWrite + Unpin,
{
    writer.write_all(bytes).await?;
    if !bytes.ends_with(b"\n") {
        writer.write_all(b"\n").await?;
    }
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
