//! Wire protocol DTOs for `pi-daemon` Remote Gateway v1 (HTTP REST + WebSocket multiplex).

use std::path::PathBuf;

use pi_daemon_kernel::{
    RemoteDevicePlatform, RemoteDeviceRecord, RemoteDeviceRole, RemoteScope,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::interactive::{
    InteractiveSessionSnapshot, SessionKind, SessionProfile, UnifiedSessionSummary,
};

/// Uniform JSON error envelope returned by all Remote Gateway HTTP endpoints.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiErrorBody {
    pub error: ApiErrorDetail,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiErrorDetail {
    pub code: String,
    pub message: String,
}

impl ApiErrorBody {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            error: ApiErrorDetail {
                code: code.into(),
                message: message.into(),
            },
        }
    }
}

/// Host identity and advertised capability flags returned by `GET /v1/host/info`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostInfoResponse {
    pub host_id: String,
    pub hostname: String,
    pub os: String,
    pub arch: String,
    pub server_version: String,
    pub protocol_version: u32,
    pub capabilities: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cert_spki_fingerprint: Option<String>,
    #[serde(default)]
    pub routes: Vec<String>,
}

/// Request body for `POST /v1/auth/pair/redeem`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RedeemPairRequest {
    pub code: String,
    pub device_name: String,
    pub platform: RemoteDevicePlatform,
}

/// Response returned once on successful device pairing redemption.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RedeemPairResponse {
    pub host_id: String,
    pub device: RemoteDeviceRecord,
    pub device_token: String,
    pub host_info: HostInfoResponse,
}

/// Request body for `POST /v1/auth/pair/issue` (requires `admin:pair` scope).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IssuePairRequest {
    #[serde(default = "default_owner_role")]
    pub role: RemoteDeviceRole,
}

fn default_owner_role() -> RemoteDeviceRole {
    RemoteDeviceRole::Owner
}

/// Response body for `POST /v1/auth/ws-ticket`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WsTicketResponse {
    pub ticket: String,
    pub expires_at_ms: i64,
    pub device_id: String,
    pub scopes: Vec<RemoteScope>,
}

/// Response body for `GET /v1/auth/devices`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DevicesListResponse {
    pub devices: Vec<RemoteDeviceRecord>,
}

/// One registered project or named workspace exposed to remote clients.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectSummary {
    pub id: String,
    pub name: String,
    pub root_path: PathBuf,
    pub is_workspace_preset: bool,
    #[serde(default)]
    pub roots: Vec<PathBuf>,
    pub session_count: usize,
    pub updated_at_ms: i64,
}

/// Response body for `GET /v1/projects`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectsResponse {
    pub projects: Vec<ProjectSummary>,
}

/// Response body for `GET /v1/sessions`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionsResponse {
    pub sessions: Vec<UnifiedSessionSummary>,
}

/// Response body for `POST /v1/sessions` and `POST /v1/sessions/:id/takeover`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenSessionResponse {
    pub session_id: String,
    pub epoch: u64,
    pub seq: u64,
    pub snapshot: InteractiveSessionSnapshot,
}

/// Response body for `DELETE /v1/sessions/:id`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeleteSessionResponse {
    pub session_id: String,
    pub deleted: bool,
}

/// Response body for `POST /v1/sessions/:id/promote`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromoteSessionResponse {
    pub session_id: String,
    pub session_kind: SessionKind,
    pub jsonl_path: PathBuf,
}

/// One changed file entry reported by `GET /v1/workspaces/:id/git/status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitFileStatus {
    pub path: String,
    pub index_status: String,
    pub worktree_status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original_path: Option<String>,
}

/// Response body for `GET /v1/workspaces/:id/git/status`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitStatusResponse {
    pub workspace_id: String,
    pub is_git_repo: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default)]
    pub files: Vec<GitFileStatus>,
}

/// Response body for `GET /v1/workspaces/:id/git/branches`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitBranchesResponse {
    pub workspace_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_branch: Option<String>,
    pub default_base_ref: String,
    #[serde(default)]
    pub branches: Vec<String>,
}

/// Query params for `GET /v1/workspaces/:id/git/branch-changes`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitBranchChangesQuery {
    #[serde(default)]
    pub base: Option<String>,
}

/// One changed file entry reported by `GET /v1/workspaces/:id/git/branch-changes`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitBranchFileChange {
    pub path: String,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub original_path: Option<String>,
    pub additions: usize,
    pub deletions: usize,
}

/// Response body for `GET /v1/workspaces/:id/git/branch-changes`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitBranchChangesResponse {
    pub workspace_id: String,
    pub base_ref: String,
    #[serde(default)]
    pub files: Vec<GitBranchFileChange>,
}

/// Query params for `GET /v1/workspaces/:id/git/diff`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitDiffQuery {
    #[serde(default)]
    pub scope: Option<String>,
    #[serde(default)]
    pub file: Option<String>,
    #[serde(default)]
    pub base: Option<String>,
    #[serde(default)]
    pub max_bytes: Option<usize>,
}

/// Response body for `GET /v1/workspaces/:id/git/diff`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitDiffResponse {
    pub workspace_id: String,
    pub scope: String,
    pub diff: String,
    pub truncated: bool,
    pub total_bytes: usize,
}

/// Request body for `POST /v1/workspaces/:id/git/hunk`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitHunkRequest {
    pub action: String, // "stage" | "unstage" | "revert"
    pub patch: String,
}

/// Request body for `POST /v1/workspaces/:id/git/commit`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitCommitRequest {
    pub message: String,
    #[serde(default)]
    pub stage_all: bool,
}

/// Response body for `POST /v1/workspaces/:id/git/commit`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitCommitResponse {
    pub committed: bool,
    pub summary: String,
}

/// One Git worktree entry returned by `GET /v1/workspaces/:id/git/worktrees`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitWorktreeItem {
    pub path: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    pub is_bare: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GitWorktreesResponse {
    pub worktrees: Vec<GitWorktreeItem>,
}

/// One entry in `GET /v1/workspaces/:id/files/tree`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RemoteFileEntry {
    pub path: String,
    pub name: String,
    pub is_dir: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileTreeQuery {
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub max_depth: Option<usize>,
    #[serde(default)]
    pub max_entries: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileTreeResponse {
    pub workspace_id: String,
    pub base_path: String,
    pub entries: Vec<RemoteFileEntry>,
    pub truncated: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileContentQuery {
    pub path: String,
    #[serde(default)]
    pub start_line: Option<usize>,
    #[serde(default)]
    pub end_line: Option<usize>,
    #[serde(default)]
    pub max_bytes: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileContentResponse {
    pub workspace_id: String,
    pub path: String,
    pub content: String,
    pub total_lines: usize,
    pub start_line: usize,
    pub end_line: usize,
    pub truncated: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileSearchQuery {
    pub q: String,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileSearchResponse {
    pub workspace_id: String,
    pub query: String,
    pub matches: Vec<String>,
}

/// Request body for JSON base64 blob uploads (`POST /v1/blobs`).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BlobUploadJsonRequest {
    pub mime_type: String,
    pub data_base64: String,
}

/// Metadata returned after uploading an attachment blob.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BlobUploadResponse {
    pub blob_id: String,
    pub mime_type: String,
    pub size_bytes: usize,
    pub sha256: String,
}

/// Unified pending approval / interactive request item returned by `GET /v1/approvals`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UnifiedApprovalItem {
    pub id: String,
    pub session_id: String,
    pub profile: SessionProfile,
    pub kind: String, // "permission_request" | "extension_ui_request" | "daemon_approval"
    pub payload: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalsListResponse {
    pub approvals: Vec<UnifiedApprovalItem>,
}

/// Response body for `GET /v1/models`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelsResponse {
    pub models: Value,
}

/// Client → Server WebSocket frames on `WSS /v1/ws`.
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WsClientFrame {
    Auth {
        ticket: String,
    },
    Subscribe {
        #[serde(default, rename = "reqId")]
        req_id: Option<String>,
        #[serde(rename = "sessionId")]
        session_id: String,
        #[serde(default)]
        epoch: Option<u64>,
        #[serde(default, rename = "fromSeqExclusive")]
        from_seq_exclusive: Option<u64>,
    },
    Unsubscribe {
        #[serde(default, rename = "reqId")]
        req_id: Option<String>,
        #[serde(rename = "sessionId")]
        session_id: String,
    },
    RpcCommand {
        #[serde(rename = "reqId")]
        req_id: String,
        #[serde(rename = "sessionId")]
        session_id: String,
        command: Value,
    },
    RpcRaw {
        #[serde(rename = "sessionId")]
        session_id: String,
        payload: Value,
    },
    DaemonApproval {
        #[serde(default, rename = "reqId")]
        req_id: Option<String>,
        #[serde(rename = "approvalId")]
        approval_id: String,
        action: String,
        #[serde(default)]
        note: Option<String>,
    },
    Ping {
        #[serde(default)]
        ts: Option<i64>,
    },
}

/// Server → Client WebSocket frames on `WSS /v1/ws`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WsServerFrame {
    AuthOk {
        #[serde(rename = "hostId")]
        host_id: String,
        #[serde(rename = "deviceId")]
        device_id: String,
        #[serde(rename = "serverVersion")]
        server_version: String,
        #[serde(rename = "grantedScopes")]
        granted_scopes: Vec<RemoteScope>,
    },
    SubscribedReplay {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "reqId")]
        req_id: Option<String>,
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        #[serde(rename = "replayedCount")]
        replayed_count: usize,
        #[serde(rename = "currentSeq")]
        current_seq: u64,
    },
    SubscribedSnapshot {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "reqId")]
        req_id: Option<String>,
        #[serde(rename = "sessionId")]
        session_id: String,
        profile: SessionProfile,
        epoch: u64,
        seq: u64,
        snapshot: Value,
    },
    Unsubscribed {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "reqId")]
        req_id: Option<String>,
        #[serde(rename = "sessionId")]
        session_id: String,
    },
    RpcEvent {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        payload: Value,
    },
    RpcResponse {
        #[serde(rename = "reqId")]
        req_id: String,
        #[serde(rename = "sessionId")]
        session_id: String,
        response: Value,
    },
    DaemonEvent {
        #[serde(rename = "sessionId")]
        session_id: String,
        event: Value,
    },
    DaemonApprovalResolved {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "reqId")]
        req_id: Option<String>,
        #[serde(rename = "approvalId")]
        approval_id: String,
        status: String,
    },
    InteractionResolved {
        #[serde(rename = "sessionId")]
        session_id: String,
        #[serde(rename = "interactionId")]
        interaction_id: String,
        #[serde(rename = "resolvedByDevice")]
        resolved_by_device: String,
    },
    SessionClosed {
        #[serde(rename = "sessionId")]
        session_id: String,
        reason: String,
    },
    Pong {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ts: Option<i64>,
        #[serde(rename = "serverTs")]
        server_ts: i64,
    },
    Error {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "reqId")]
        req_id: Option<String>,
        code: String,
        message: String,
    },
}
