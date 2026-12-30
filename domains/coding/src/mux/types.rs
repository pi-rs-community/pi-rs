//! Public request, response, error, and bridge types for [`super::CodingSessionPool`].

use std::path::PathBuf;
use std::time::Duration;

use async_trait::async_trait;
use pi::session::SessionGenerationOverlay;
use pi_agent::permissions::OwnerPermissionMode;
use pi_core::ThinkingLevel;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{Config, EphemeralMcpServer};

use super::SessionHubEvent;
use super::entry::SubscriberGuard;

/// Default idle eviction TTL for daemon-hosted interactive sessions (30 minutes).
pub const DEFAULT_INTERACTIVE_IDLE_TTL: Duration = Duration::from_secs(30 * 60);

/// Idle lease auto-park policy for multi-process SQLite sessions.
///
/// Defaults for `pi --mode jsonrpc-mux`:
/// - `focused_idle`: `15s` — an idle open tab releases its SQLite lease and emits `session/parked`
///   so external `pi -c` or another IDE can run turns without hitting `SESSION_LEASED_ELSEWHERE`.
/// - `unfocused_idle`: `2s` — an unsubscribed idle session releases its lease after 2 seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdleParkPolicy {
    pub focused_idle: Duration,
    pub unfocused_idle: Duration,
}

impl Default for IdleParkPolicy {
    fn default() -> Self {
        Self {
            focused_idle: Duration::from_secs(15),
            unfocused_idle: Duration::from_secs(2),
        }
    }
}

impl IdleParkPolicy {
    /// Policy that disables focused-tab auto-parking and retains daemon's 30-minute unfocused TTL.
    pub const fn disabled_focused(unfocused_idle: Duration) -> Self {
        Self {
            focused_idle: Duration::MAX,
            unfocused_idle,
        }
    }
}

/// Notification emitted when an idle focused session releases its SQLite lease cleanly.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParkedSessionEvent {
    pub session_id: String,
    pub updated_at_ms: i64,
}

/// Active subscription handle returned by [`CodingSessionPool::subscribe_session`].
pub struct MuxSubscription {
    pub session_id: String,
    pub epoch: u64,
    pub seq: u64,
    pub snapshot: InteractiveSessionSnapshot,
    pub rx: tokio::sync::broadcast::Receiver<SessionHubEvent>,
    pub(crate) _guard: SubscriberGuard,
}

impl MuxSubscription {
    /// Waits up to `timeout` for a [`SessionHubEvent::SessionParked`] notification on this subscription.
    pub async fn next_parked_event(&mut self, timeout: Duration) -> Option<ParkedSessionEvent> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return None;
            }
            match tokio::time::timeout(remaining, self.rx.recv()).await {
                Ok(Ok(SessionHubEvent::SessionParked {
                    session_id,
                    updated_at_ms,
                })) => {
                    return Some(ParkedSessionEvent {
                        session_id: session_id.to_string(),
                        updated_at_ms,
                    });
                }
                Ok(Ok(_)) => continue,
                Ok(Err(tokio::sync::broadcast::error::RecvError::Lagged(_))) => continue,
                Ok(Err(tokio::sync::broadcast::error::RecvError::Closed)) | Err(_) => return None,
            }
        }
    }
}

/// Default timeout for internal snapshot / RPC queries executed against an interactive session.
pub(crate) const INTERNAL_RPC_TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) const INTERACTIVE_SQLITE_LEASE_TTL_MS: i64 = 60_000;

/// Errors surfaced by [`CodingSessionPool`].
#[derive(Debug, thiserror::Error)]
pub enum MuxError {
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("permission denied: {0}")]
    PermissionDenied(String),
    #[error("session not found: {0}")]
    NotFound(String),
    #[error(
        "session {session_id} is currently leased by {holder_kind}:{holder_id} (pid {pid}) until {expires_at_ms}"
    )]
    LeasedElsewhere {
        session_id: String,
        holder_kind: String,
        holder_id: String,
        pid: u32,
        expires_at_ms: i64,
    },
    #[error("storage error: {0}")]
    Storage(String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

/// Distinguishes interactive coding sessions from background Always-On channel sessions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SessionProfile {
    Interactive,
    Background,
}

/// Distinguishes standard top-level coding sessions from isolated Sidecar threads.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionKind {
    #[default]
    Main,
    Sidecar,
}

/// Metadata summary for a background Always-On session supplied by [`BackgroundSessionBridge`].
#[derive(Debug, Clone)]
pub struct BackgroundSessionSummary {
    pub session_id: String,
    pub cwd: PathBuf,
    pub worktree_path: Option<PathBuf>,
    pub workspace: Option<String>,
    pub branch: Option<String>,
    pub session_jsonl_path: PathBuf,
    pub is_running: bool,
    pub in_memory: bool,
    pub pending_approvals: usize,
    pub updated_at_ms: i64,
}

/// Release outcome when taking over or deleting a session leased by a background daemon runner.
#[derive(Debug, Clone)]
pub struct BackgroundLeaseRelease {
    pub session_id: String,
    pub session_jsonl_path: PathBuf,
}

/// Optional integration bridge implemented by `pi-daemon` to surface Always-On background
/// channel sessions and daemon-only plugins (such as `SchedulePlugin`) alongside `CodingSessionPool`.
#[async_trait]
pub trait BackgroundSessionBridge: Send + Sync {
    async fn list_background_sessions(
        &self,
        now_ms: i64,
    ) -> Result<Vec<BackgroundSessionSummary>, MuxError>;

    fn is_session_leased_in_background(&self, session_id: &str) -> bool;

    async fn release_background_lease(
        &self,
        session_id: &str,
    ) -> Result<BackgroundLeaseRelease, MuxError>;

    fn extra_jsonl_roots(&self) -> Vec<PathBuf> {
        Vec::new()
    }

    fn generation_overlay(&self, _config: &Config) -> SessionGenerationOverlay {
        SessionGenerationOverlay::default()
    }
}

/// Result returned when an isolated Sidecar session is promoted to a main session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromoteSidecarResult {
    pub session_id: String,
    pub session_kind: SessionKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jsonl_path: Option<PathBuf>,
}

/// Request payload to create a new interactive coding session in [`CodingSessionPool`].
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateMuxSessionRequest {
    pub cwd: PathBuf,
    #[serde(default)]
    pub workspace_preset: Option<String>,
    #[serde(default)]
    pub additional_directories: Vec<PathBuf>,
    #[serde(default)]
    pub working_directory_override: Option<PathBuf>,
    #[serde(default)]
    pub permission_mode: Option<OwnerPermissionMode>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub thinking_level: Option<String>,
    #[serde(default)]
    pub system_prompt: Option<String>,
    #[serde(default)]
    pub trust_override: Option<bool>,
    #[serde(default)]
    pub session_kind: SessionKind,
    #[serde(default, alias = "parentSessionId")]
    pub isolated_parent_session_id: Option<String>,
    /// Ephemeral in-memory session (never written to `sessions.db` or disk).
    #[serde(default)]
    pub ephemeral: bool,
    /// Local-only ephemeral MCP servers (rejected on `TransportTrust::RemoteConfined`).
    #[serde(skip)]
    pub ephemeral_mcp_servers: Vec<EphemeralMcpServer>,
    /// Local-only extra JS extension paths (rejected on `TransportTrust::RemoteConfined`).
    #[serde(skip)]
    pub extensions: Vec<PathBuf>,
}

impl CreateMuxSessionRequest {
    pub fn new(cwd: PathBuf) -> Self {
        Self {
            cwd,
            ..Self::default()
        }
    }
}

/// Request payload to subscribe to (and lazily hydrate) a session in [`CodingSessionPool`].
#[derive(Debug, Clone, Default)]
pub struct SubscribeMuxSessionRequest {
    pub session_id: String,
    pub epoch: Option<u64>,
    pub from_seq_exclusive: Option<u64>,
    pub ephemeral_mcp_servers: Vec<EphemeralMcpServer>,
    pub system_prompt: Option<String>,
    pub trust_override: Option<bool>,
    pub extensions: Vec<PathBuf>,
}

impl SubscribeMuxSessionRequest {
    pub fn for_id(session_id: impl Into<String>) -> Self {
        Self {
            session_id: session_id.into(),
            ..Self::default()
        }
    }
}

/// Request payload for server-side session search across `sessions.db` and legacy `.jsonl` files.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InteractiveSessionSearchRequest {
    pub query: String,
    #[serde(default)]
    pub regex: bool,
    #[serde(default)]
    pub case_sensitive: bool,
    #[serde(default)]
    pub role: Option<String>,
    #[serde(default)]
    pub workspaces: Vec<PathBuf>,
    #[serde(default = "default_search_limit")]
    pub limit: usize,
    #[serde(default = "default_max_lines_per_session")]
    pub max_lines_per_session: usize,
}

fn default_search_limit() -> usize {
    50
}

fn default_max_lines_per_session() -> usize {
    5
}

/// Single matched excerpt within a session search result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InteractiveSessionSearchHit {
    pub role: String,
    pub text: String,
    pub match_start: usize,
    pub match_end: usize,
}

/// Per-session hits returned by [`CodingSessionPool::search_sessions`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InteractiveSessionSearchSessionHits {
    pub session_id: String,
    pub cwd: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub updated_at_ms: i64,
    pub hits: Vec<InteractiveSessionSearchHit>,
}

/// Aggregated response returned by [`CodingSessionPool::search_sessions`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InteractiveSessionSearchResponse {
    pub sessions: Vec<InteractiveSessionSearchSessionHits>,
    pub matches: usize,
    pub truncated: bool,
}

/// Result returned by multi-client-safe [`CodingSessionPool::fork_or_clone_session`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ForkOrCloneResult {
    pub session_id: String,
    pub epoch: u64,
    pub seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    pub cancelled: bool,
}

/// Full point-in-time state returned when a subscriber needs a snapshot sync.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InteractiveSessionSnapshot {
    pub session_id: String,
    pub profile: SessionProfile,
    #[serde(default)]
    pub session_kind: SessionKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    pub cwd: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_preset: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jsonl_path: Option<PathBuf>,
    pub state: Value,
    pub messages: Value,
    #[serde(default)]
    pub pending_permissions: Vec<Value>,
    #[serde(default)]
    pub pending_extension_ui: Vec<Value>,
}

/// Unified session summary merging live interactive sessions, optional background daemon sessions,
/// SQLite `sessions.db` rows, and un-imported v4 JSONL files.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UnifiedSessionSummary {
    pub session_id: String,
    pub profile: SessionProfile,
    pub cwd: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_user_message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_preset: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jsonl_path: Option<PathBuf>,
    pub is_running: bool,
    pub in_memory: bool,
    pub active_subscribers: usize,
    pub pending_approvals: usize,
    pub updated_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_count: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub is_worktree: Option<bool>,
}

pub(super) fn apply_model_override(config: &mut Config, raw: &str) -> Result<(), MuxError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    if let Some((provider, model)) = trimmed.split_once('/') {
        let provider = provider.trim();
        let model = model.trim();
        if provider.is_empty() || model.is_empty() {
            return Err(MuxError::InvalidInput(format!(
                "invalid model spec `{raw}` (expected `provider/model`)"
            )));
        }
        config.provider = provider.to_owned();
        config.model = Some(model.to_owned());
    } else {
        config.model = Some(trimmed.to_owned());
    }
    Ok(())
}

pub(super) fn parse_thinking_level(raw: &str) -> Option<ThinkingLevel> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "off" | "none" => Some(ThinkingLevel::Off),
        "minimal" => Some(ThinkingLevel::Minimal),
        "low" => Some(ThinkingLevel::Low),
        "medium" => Some(ThinkingLevel::Medium),
        "high" => Some(ThinkingLevel::High),
        "xhigh" | "max" => Some(ThinkingLevel::XHigh),
        _ => None,
    }
}
