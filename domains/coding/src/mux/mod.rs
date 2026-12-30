//! Multi-session interactive coding pool (`CodingSessionPool`) and shared JSON-RPC 2.0
//! session multiplexing engine used by both `pi --mode jsonrpc-mux` and `pi-daemon`.

pub mod confinement;
pub mod history;
pub mod hub;
pub mod jsonrpc_router;
pub mod preview;
pub mod watcher;

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, UNIX_EPOCH};

use async_trait::async_trait;
use pi::SessionManager;
use pi::session::{
    CreateSessionOptions, ForkOptions, ForkPosition, OpenSessionOptions, PluginContextBinding,
    Session, SessionEntry, SessionGenerationOverlay, SessionRepository, SessionSource,
    SessionStore,
};
use pi_agent::permissions::{
    InteractivePermissionController, OwnerPermissionMode, PermissionRuleSet,
};
use pi_core::{ContentBlock, Message, ThinkingLevel};
use pi_js_plugin::JsPluginHost;
use pi_plugin::{PresentationMode, SessionExecutionOrigin};
use pi_rpc::schema::RpcEventFrame;
use pi_rpc::ui::{RpcChannelReceiver, RpcChannelSender, RpcConnection, RpcUiBridge};
use pi_session_store::{JsonlSessionRepo, decode_jsonl_bytes, jsonl_metadata};
use pi_session_store::{LeaseHolderKind, SessionLease, SqliteSessionRepo};
use pi_settings::SettingsManager;
use pi_workspace::CodingContextExt as _;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::{Value, json};
use tokio::sync::{Notify, RwLock, oneshot, watch};
use uuid::Uuid;

use crate::{
    Config, CreateSessionOptionsWorkspaceExt as _, EphemeralMcpServer, ProductSessionFactory,
    ProjectTrustService, SessionHeaderWorkspaceExt as _, jsonl_session_options,
    load_coding_workspace, resolve_configured_session_dir,
};

pub use confinement::{
    SessionQueryConfinement, TransportTrust, canonicalize_allowed_roots,
    enforce_local_only_parameters, ensure_dir_within_allowed_roots, is_canonical_path_allowed,
    validate_workspace_preset_allowed,
};
pub use history::{
    ColdSessionHistory, ColdSessionModel, LeaseContentionInfo, project_cold_history_from_state,
};
pub use hub::{
    BackgroundHubRegistry, DEFAULT_BACKGROUND_HUB_IDLE_TTL, DEFAULT_BACKGROUND_HUB_MAX_IDLE,
    MAX_RING_BYTES, MAX_RING_EVENTS, SequencedRpcEvent, SessionBroadcastHub, SessionHubEvent,
    SubscribePlan,
};
pub use jsonrpc_router::{CodingMuxDispatcher, mux_error_to_jsonrpc};
pub use preview::{discover_jsonl_files, file_mtime_ms};
pub use watcher::{CatalogChangedEvent, CatalogKind};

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
    _guard: SubscriberGuard,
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
const INTERNAL_RPC_TIMEOUT: Duration = Duration::from_secs(30);

const INTERACTIVE_SQLITE_LEASE_TTL_MS: i64 = 60_000;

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

/// RAII subscription counter guard for tracking attached clients per session.
pub struct SubscriberGuard {
    counter: Arc<AtomicUsize>,
    last_active_at: Arc<Mutex<Instant>>,
}

impl Drop for SubscriberGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
        *self
            .last_active_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Instant::now();
    }
}

type PendingRpcResponses = Arc<Mutex<HashMap<String, oneshot::Sender<(Value, u64)>>>>;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct LocalSessionOverrides {
    system_prompt: Option<String>,
    trust_override: Option<bool>,
    ephemeral_mcp_servers: Vec<EphemeralMcpServer>,
    extensions: Vec<PathBuf>,
}

impl LocalSessionOverrides {
    fn from_create_request(req: &CreateMuxSessionRequest) -> Self {
        Self {
            system_prompt: req.system_prompt.clone(),
            trust_override: req.trust_override,
            ephemeral_mcp_servers: req.ephemeral_mcp_servers.clone(),
            extensions: req.extensions.clone(),
        }
    }

    fn from_subscribe_request(req: &SubscribeMuxSessionRequest) -> Self {
        Self {
            system_prompt: req.system_prompt.clone(),
            trust_override: req.trust_override,
            ephemeral_mcp_servers: req.ephemeral_mcp_servers.clone(),
            extensions: req.extensions.clone(),
        }
    }

    fn conflicts_with_subscribe(&self, req: &SubscribeMuxSessionRequest) -> bool {
        if let Some(ref sp) = req.system_prompt
            && self.system_prompt.as_deref() != Some(sp.as_str())
        {
            return true;
        }
        if let Some(trust) = req.trust_override
            && self.trust_override != Some(trust)
        {
            return true;
        }
        if !req.ephemeral_mcp_servers.is_empty()
            && self.ephemeral_mcp_servers != req.ephemeral_mcp_servers
        {
            return true;
        }
        if !req.extensions.is_empty() && self.extensions != req.extensions {
            return true;
        }
        false
    }
}

/// One live interactive coding session hosted in-memory inside [`CodingSessionPool`].
pub struct InteractiveSessionEntry {
    pub session_id: String,
    session_kind: SessionKind,
    ephemeral: bool,
    parent_session_id: Option<String>,
    cwd: PathBuf,
    workspace_preset: Option<String>,
    jsonl_path: Option<PathBuf>,
    local_overrides: LocalSessionOverrides,
    owner_manager: SessionManager,
    session: Session,
    rpc_sender: RpcChannelSender,
    rpc_ui: Arc<RpcUiBridge>,
    permissions: Arc<InteractivePermissionController>,
    hub: Arc<SessionBroadcastHub>,
    pending_responses: PendingRpcResponses,
    shutdown_tx: watch::Sender<bool>,
    rpc_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    pump_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    active_subscribers: Arc<AtomicUsize>,
    last_active_at: Arc<Mutex<Instant>>,
    catalog_stale: AtomicBool,
    readiness_rx: watch::Receiver<bool>,
    _sqlite_lease: Option<SessionLease>,
}

impl InteractiveSessionEntry {
    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    pub fn session_kind(&self) -> SessionKind {
        self.session_kind
    }

    pub fn is_ephemeral(&self) -> bool {
        self.ephemeral
    }

    pub fn parent_session_id(&self) -> Option<&str> {
        self.parent_session_id.as_deref()
    }

    pub fn cwd(&self) -> &Path {
        &self.cwd
    }

    pub fn workspace_preset(&self) -> Option<&str> {
        self.workspace_preset.as_deref()
    }

    pub fn jsonl_path(&self) -> Option<&Path> {
        self.jsonl_path.as_deref()
    }

    pub fn session(&self) -> &Session {
        &self.session
    }

    pub fn permissions(&self) -> &Arc<InteractivePermissionController> {
        &self.permissions
    }

    pub fn ui_bridge(&self) -> &Arc<RpcUiBridge> {
        &self.rpc_ui
    }

    pub fn hub(&self) -> &Arc<SessionBroadcastHub> {
        &self.hub
    }

    pub fn active_subscribers(&self) -> usize {
        self.active_subscribers.load(Ordering::Acquire)
    }

    pub fn is_idle(&self) -> bool {
        self.session.is_idle()
    }

    pub fn has_pending_interactions(&self) -> bool {
        let pending = self.rpc_ui.pending_requests_snapshot();
        !pending.permissions.is_empty() || !pending.extension_ui.is_empty()
    }

    pub fn idle_for(&self) -> Duration {
        self.last_active_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .elapsed()
    }

    pub fn touch(&self) {
        *self
            .last_active_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Instant::now();
    }

    pub fn mark_catalog_stale(&self) {
        self.catalog_stale.store(true, Ordering::Release);
    }

    pub fn is_catalog_stale(&self) -> bool {
        self.catalog_stale.load(Ordering::Acquire)
    }

    /// Awaits background generation readiness (for example async MCP/JS handshakes) before
    /// starting a turn or executing an unknown slash command.
    pub async fn wait_until_ready(&self) {
        let mut rx = self.readiness_rx.clone();
        while !*rx.borrow_and_update() {
            if rx.changed().await.is_err() {
                break;
            }
        }
    }

    pub fn acquire_subscriber_guard(&self) -> SubscriberGuard {
        self.active_subscribers.fetch_add(1, Ordering::AcqRel);
        self.touch();
        SubscriberGuard {
            counter: Arc::clone(&self.active_subscribers),
            last_active_at: Arc::clone(&self.last_active_at),
        }
    }

    /// Sends one standard `pi-rpc` JSON command and awaits its correlated response frame.
    pub async fn send_rpc_command(
        &self,
        command: Value,
        timeout: Duration,
    ) -> Result<Value, MuxError> {
        let (response, _seq) = self.send_rpc_command_with_seq(command, timeout).await?;
        Ok(response)
    }

    /// Sends one standard `pi-rpc` JSON command and returns both the response AND the exact
    /// linearizable [`SessionBroadcastHub`] `seq` at the moment the response passed through
    /// the ordered FIFO RPC output pump.
    pub async fn send_rpc_command_with_seq(
        &self,
        mut command: Value,
        timeout: Duration,
    ) -> Result<(Value, u64), MuxError> {
        self.touch();
        if command
            .get("type")
            .and_then(Value::as_str)
            .is_some_and(|t| matches!(t, "prompt" | "steer" | "follow_up"))
        {
            self.wait_until_ready().await;
            self.touch();
        }
        let Some(obj) = command.as_object_mut() else {
            return Err(MuxError::InvalidInput(
                "RPC command payload must be a JSON object".to_owned(),
            ));
        };
        let wire_id = format!("rgw_{}", Uuid::now_v7());
        obj.insert("id".to_owned(), Value::String(wire_id.clone()));

        let (tx, rx) = oneshot::channel();
        {
            self.pending_responses
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(wire_id.clone(), tx);
        }

        if let Err(err) = self.rpc_sender.send_json(&command) {
            self.pending_responses
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&wire_id);
            return Err(MuxError::Storage(format!(
                "failed sending RPC command to session {}: {err}",
                self.session_id
            )));
        }

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok((mut response, hub_seq))) => {
                if let Some(map) = response.as_object_mut() {
                    map.remove("id");
                }
                self.touch();
                Ok((response, hub_seq))
            }
            Ok(Err(_)) => Err(MuxError::Storage(format!(
                "interactive session {} closed before answering RPC command",
                self.session_id
            ))),
            Err(_) => {
                self.pending_responses
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .remove(&wire_id);
                Err(MuxError::Storage(format!(
                    "RPC command timed out after {}s on session {}",
                    timeout.as_secs(),
                    self.session_id
                )))
            }
        }
    }

    /// Sends a fire-and-forget raw RPC frame (`permission_response` or `extension_ui_response`)
    /// only when it matches a live pending interaction on [`RpcUiBridge`], and notifies sibling
    /// subscribers that the prompt has been resolved.
    pub fn send_rpc_raw(&self, payload: Value, actor_device: &str) -> Result<(), MuxError> {
        self.touch();
        let msg_type = payload.get("type").and_then(Value::as_str).unwrap_or("");
        if !matches!(msg_type, "permission_response" | "extension_ui_response") {
            return Err(MuxError::PermissionDenied(format!(
                "raw RPC frames only allow `permission_response` or `extension_ui_response` (got `{msg_type}`)"
            )));
        }
        let id = payload
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                MuxError::PermissionDenied(format!(
                    "`{msg_type}` requires a non-empty pending interaction `id`"
                ))
            })?;
        if !self.rpc_ui.has_pending_interaction(msg_type, id) {
            return Err(MuxError::PermissionDenied(format!(
                "no pending `{msg_type}` interaction with id `{id}` on session {}",
                self.session_id
            )));
        }
        let interaction_id = id.to_owned();

        self.rpc_sender.send_json(&payload).map_err(|err| {
            MuxError::Storage(format!(
                "failed sending raw RPC frame to session {}: {err}",
                self.session_id
            ))
        })?;

        self.hub
            .publish_interaction_resolved(interaction_id, actor_device.to_owned());
        Ok(())
    }

    /// Captures a linearizable `pi-rpc`-compatible snapshot whose `(epoch, seq)` is recorded
    /// atomically in FIFO order inside the session's RPC output pump at the exact moment
    /// `get_messages` passes through (zero skipped or duplicated events across `(seq, live]`).
    pub async fn snapshot(&self) -> Result<(u64, u64, InteractiveSessionSnapshot), MuxError> {
        let (state_resp, _) = self
            .send_rpc_command_with_seq(json!({"type": "get_state"}), INTERNAL_RPC_TIMEOUT)
            .await?;
        let (messages_resp, seq) = self
            .send_rpc_command_with_seq(json!({"type": "get_messages"}), INTERNAL_RPC_TIMEOUT)
            .await?;
        let pending = self.rpc_ui.pending_requests_snapshot();
        let epoch = self.hub.epoch();

        Ok((
            epoch,
            seq,
            InteractiveSessionSnapshot {
                session_id: self.session_id.clone(),
                profile: SessionProfile::Interactive,
                session_kind: self.session_kind,
                parent_session_id: self.parent_session_id.clone(),
                cwd: self.cwd.clone(),
                workspace_preset: self.workspace_preset.clone(),
                jsonl_path: self.jsonl_path.clone(),
                state: state_resp.get("data").cloned().unwrap_or(Value::Null),
                messages: messages_resp
                    .get("data")
                    .and_then(|d| d.get("messages"))
                    .cloned()
                    .unwrap_or_else(|| Value::Array(Vec::new())),
                pending_permissions: pending.permissions,
                pending_extension_ui: pending.extension_ui,
            },
        ))
    }

    /// Gracefully terminates the hosted RPC loop, closes the managed session (running
    /// `session_shutdown` hooks and releasing the SQLite lease), and fails any waiting callers.
    pub async fn shutdown(&self, reason: &str) {
        let _ = self.shutdown_tx.send(true);
        self.session.abort();
        self.session.abort_shell();
        let rpc_handle = self
            .rpc_task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(mut handle) = rpc_handle
            && tokio::time::timeout(Duration::from_millis(500), &mut handle)
                .await
                .is_err()
        {
            handle.abort();
            let _ = handle.await;
        }
        let pump_handle = self
            .pump_task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(handle) = pump_handle {
            handle.abort();
            let _ = handle.await;
        }
        {
            let mut pending = self
                .pending_responses
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            pending.clear();
        }
        let _ = self.owner_manager.close_session(&self.session).await;
        self.hub.publish_closed(reason);
    }

    pub(crate) fn persisted_updated_at_ms(&self, fallback_now_ms: i64) -> i64 {
        if let Ok(doc) = self.session.history().shared_document() {
            if let Some(last) = doc.entries.last() {
                return last.timestamp_ms;
            }
            if doc.header.created_at > 0 {
                return doc.header.created_at;
            }
        }
        self.jsonl_path
            .as_deref()
            .and_then(file_mtime_ms)
            .unwrap_or(fallback_now_ms)
    }

    /// Parks an idle session cleanly, emitting `session/parked` instead of `session_closed`
    /// and releasing its SQLite lease so other processes can acquire it without contention.
    pub async fn park(&self, updated_at_ms: i64) {
        let _ = self.shutdown_tx.send(true);
        let rpc_handle = self
            .rpc_task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(mut handle) = rpc_handle
            && tokio::time::timeout(Duration::from_millis(500), &mut handle)
                .await
                .is_err()
        {
            handle.abort();
            let _ = handle.await;
        }
        let pump_handle = self
            .pump_task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(handle) = pump_handle {
            handle.abort();
            let _ = handle.await;
        }
        {
            let mut pending = self
                .pending_responses
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            pending.clear();
        }
        let _ = self.owner_manager.close_session(&self.session).await;
        self.hub.publish_parked(updated_at_ms);
    }
}

impl Drop for InteractiveSessionEntry {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(handle) = self
            .rpc_task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            handle.abort();
        }
        if let Some(handle) = self
            .pump_task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            handle.abort();
        }
    }
}

#[derive(Debug, Clone)]
struct CachedJsonlPreview {
    size: u64,
    mtime_ms: i64,
    preview: preview::JsonlSummaryPreview,
}

const MAX_PREVIEW_CACHE_ENTRIES: usize = 1_024;

#[derive(Default)]
struct BoundedPreviewCache {
    entries: HashMap<PathBuf, CachedJsonlPreview>,
    order: std::collections::VecDeque<PathBuf>,
}

impl BoundedPreviewCache {
    fn get_fresh(
        &mut self,
        path: &Path,
        size: u64,
        mtime_ms: i64,
    ) -> Option<preview::JsonlSummaryPreview> {
        let preview = self
            .entries
            .get(path)
            .filter(|entry| entry.size == size && entry.mtime_ms == mtime_ms)
            .map(|entry| entry.preview.clone())?;
        self.order.retain(|existing| existing != path);
        self.order.push_back(path.to_path_buf());
        Some(preview)
    }

    fn insert(&mut self, path: PathBuf, entry: CachedJsonlPreview) {
        if self.entries.contains_key(&path) {
            self.order.retain(|existing| existing != &path);
        } else {
            while self.entries.len() >= MAX_PREVIEW_CACHE_ENTRIES {
                if let Some(oldest) = self.order.pop_front() {
                    self.entries.remove(&oldest);
                } else {
                    break;
                }
            }
        }
        self.order.push_back(path.clone());
        self.entries.insert(path, entry);
    }

    fn remove(&mut self, path: &Path) {
        if self.entries.remove(path).is_some() {
            self.order.retain(|existing| existing != path);
        }
    }

    #[cfg(test)]
    fn clear(&mut self) {
        self.entries.clear();
        self.order.clear();
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// Configuration for opening a [`CodingSessionPool`].
#[derive(Clone)]
pub struct CodingSessionPoolOptions {
    pub base_config: Config,
    pub settings: Option<SettingsManager>,
    pub project_trust: Option<ProjectTrustService>,
    pub budget_service: Option<Arc<pi_plugin_budget::BudgetService>>,
    pub js_plugin_host: Option<Arc<dyn JsPluginHost>>,
    pub mcp_oauth_host: Option<Arc<dyn pi_mcp::McpOAuthHost>>,
    pub background: Option<Arc<dyn BackgroundSessionBridge>>,
    pub background_hubs: Option<Arc<BackgroundHubRegistry>>,
    pub lease_holder_kind: LeaseHolderKind,
    pub lease_holder_id: String,
    pub lease_ttl_ms: i64,
    pub idle_ttl: Duration,
    pub idle_park_policy: IdleParkPolicy,
    pub sidecar_sessions_dir: Option<PathBuf>,
}

impl CodingSessionPoolOptions {
    /// Creates options configured for a parent-bound local `pi --mode jsonrpc-mux` server
    /// with a unique per-process lease holder id (`mux-<pid>-<uuid_v7>`).
    pub fn local_mux(base_config: Config) -> Self {
        let holder_id = format!("mux-{}-{}", std::process::id(), Uuid::now_v7());
        let policy = IdleParkPolicy::default();
        Self {
            base_config,
            settings: None,
            project_trust: None,
            budget_service: None,
            js_plugin_host: None,
            mcp_oauth_host: None,
            background: None,
            background_hubs: None,
            lease_holder_kind: LeaseHolderKind::Cli,
            lease_holder_id: holder_id,
            lease_ttl_ms: INTERACTIVE_SQLITE_LEASE_TTL_MS,
            idle_ttl: policy.unfocused_idle,
            idle_park_policy: policy,
            sidecar_sessions_dir: None,
        }
    }
}

/// Shared multi-session interactive coding pool backed by `<agent_dir>/sessions.db` (SQLite WAL)
/// and legacy `.jsonl` fallback, powering both `pi --mode jsonrpc-mux` and `pi-daemon`.
pub struct CodingSessionPool {
    base_config: Config,
    sessions_dir: PathBuf,
    sidecar_sessions_dir: PathBuf,
    legacy_daemon_sidecar_dir: PathBuf,
    project_trust: ProjectTrustService,
    settings: SettingsManager,
    budget_service: Option<Arc<pi_plugin_budget::BudgetService>>,
    js_plugin_host: Option<Arc<dyn JsPluginHost>>,
    mcp_oauth_host: Option<Arc<dyn pi_mcp::McpOAuthHost>>,
    background: Option<Arc<dyn BackgroundSessionBridge>>,
    lease_holder_kind: LeaseHolderKind,
    lease_holder_id: String,
    lease_ttl_ms: i64,
    idle_ttl: Duration,
    idle_park_policy: IdleParkPolicy,
    epoch_counter: AtomicU64,
    live_count: Arc<AtomicUsize>,
    sessions: Arc<RwLock<HashMap<String, Arc<InteractiveSessionEntry>>>>,
    background_hubs: Arc<BackgroundHubRegistry>,
    active_session_notify: Arc<Notify>,
    change_generation: AtomicU64,
    sqlite_repo: Option<Arc<SqliteSessionRepo>>,
    preview_cache: Arc<Mutex<BoundedPreviewCache>>,
    workspace_cache: Arc<crate::cache::WorkspaceGenerationCache>,
    catalog_events: tokio::sync::broadcast::Sender<CatalogChangedEvent>,
    catalog_revision: Arc<AtomicU64>,
    catalog_watcher: std::sync::OnceLock<Arc<watcher::CatalogWatcher>>,
    open_lock: Arc<tokio::sync::Mutex<()>>,
    sweeper_started: AtomicBool,
    sweeper_shutdown: watch::Sender<bool>,
}

impl Drop for CodingSessionPool {
    fn drop(&mut self) {
        let _ = self.sweeper_shutdown.send(true);
        if let Some(watcher) = self.catalog_watcher.get() {
            watcher.shutdown();
        }
    }
}

impl CodingSessionPool {
    /// Opens a [`CodingSessionPool`] from explicit options.
    pub fn open(options: CodingSessionPoolOptions) -> Result<Self, MuxError> {
        let base_config = options.base_config;
        let settings = options
            .settings
            .unwrap_or_else(|| SettingsManager::new(&base_config.agent_dir));
        let initial_settings = settings.load(&base_config.settings_context(false));
        let default_trust = initial_settings.default_project_trust();
        let sessions_dir =
            resolve_configured_session_dir(&initial_settings, &base_config.agent_dir)
                .unwrap_or_else(|| base_config.agent_dir.join("sessions"));
        let sidecar_sessions_dir = options
            .sidecar_sessions_dir
            .unwrap_or_else(|| base_config.agent_dir.join("sidecar-sessions"));
        let legacy_daemon_sidecar_dir = base_config
            .agent_dir
            .join("daemon")
            .join("sidecar-sessions");

        let project_trust = match options.project_trust {
            Some(trust) => trust,
            None => {
                ProjectTrustService::new(
                    &base_config.agent_dir,
                    base_config.trust_override,
                    false,
                    default_trust,
                )
                .map_err(|err| MuxError::InvalidInput(err.to_string()))?
                .0
            }
        };

        let sqlite_repo = SqliteSessionRepo::open_with_lease_owner(
            base_config.agent_dir.join("sessions.db"),
            Some(&sessions_dir),
            options.lease_holder_kind.clone(),
            &options.lease_holder_id,
            options.lease_ttl_ms,
        )
        .ok();

        let (sweeper_shutdown, _) = watch::channel(false);
        let (catalog_events, _) = tokio::sync::broadcast::channel(128);

        Ok(Self {
            base_config,
            sessions_dir,
            sidecar_sessions_dir,
            legacy_daemon_sidecar_dir,
            project_trust,
            settings,
            budget_service: options.budget_service,
            js_plugin_host: options.js_plugin_host,
            mcp_oauth_host: options.mcp_oauth_host,
            background: options.background,
            lease_holder_kind: options.lease_holder_kind,
            lease_holder_id: options.lease_holder_id,
            lease_ttl_ms: options.lease_ttl_ms,
            idle_ttl: options.idle_ttl,
            idle_park_policy: options.idle_park_policy,
            epoch_counter: AtomicU64::new(1),
            live_count: Arc::new(AtomicUsize::new(0)),
            sessions: Arc::new(RwLock::new(HashMap::new())),
            background_hubs: options.background_hubs.unwrap_or_else(|| {
                Arc::new(BackgroundHubRegistry::with_limits(
                    DEFAULT_BACKGROUND_HUB_MAX_IDLE,
                    options.idle_ttl,
                ))
            }),
            active_session_notify: Arc::new(Notify::new()),
            change_generation: AtomicU64::new(1),
            sqlite_repo,
            preview_cache: Arc::new(Mutex::new(BoundedPreviewCache::default())),
            workspace_cache: Arc::new(crate::cache::WorkspaceGenerationCache::new()),
            catalog_events,
            catalog_revision: Arc::new(AtomicU64::new(0)),
            catalog_watcher: std::sync::OnceLock::new(),
            open_lock: Arc::new(tokio::sync::Mutex::new(())),
            sweeper_started: AtomicBool::new(false),
            sweeper_shutdown,
        })
    }

    /// Convenience constructor for local `pi --mode jsonrpc-mux` hosting.
    pub fn open_local(base_config: Config) -> Result<Self, MuxError> {
        Self::open(CodingSessionPoolOptions::local_mux(base_config))
    }

    #[cfg(test)]
    pub(crate) fn open_local_for_test(root: &Path) -> Result<Self, MuxError> {
        Self::open_local_with_policy_for_test(root, IdleParkPolicy::default())
    }

    #[cfg(test)]
    pub(crate) fn open_local_with_policy_for_test(
        root: &Path,
        policy: IdleParkPolicy,
    ) -> Result<Self, MuxError> {
        let mut config = Config::new(root.to_path_buf(), root.to_path_buf());
        config.discover_extensions = false;
        config.load_mcp_config = false;
        config.discover_native_plugins = false;
        config.offline = true;
        config.trust_override = Some(true);
        let mut opts = CodingSessionPoolOptions::local_mux(config);
        opts.idle_ttl = policy.unfocused_idle;
        opts.idle_park_policy = policy;
        Self::open(opts)
    }

    pub fn with_idle_ttl(mut self, idle_ttl: Duration) -> Self {
        self.idle_ttl = idle_ttl;
        self.idle_park_policy.unfocused_idle = idle_ttl;
        self
    }

    pub fn with_idle_park_policy(mut self, policy: IdleParkPolicy) -> Self {
        self.idle_ttl = policy.unfocused_idle;
        self.idle_park_policy = policy;
        self
    }

    fn ensure_sweeper_started(&self) {
        if self.idle_park_policy.focused_idle == Duration::MAX {
            return;
        }
        if self
            .sweeper_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            self.sweeper_started.store(false, Ordering::Release);
            return;
        };
        let sessions = Arc::clone(&self.sessions);
        let live_count = Arc::clone(&self.live_count);
        let open_lock = Arc::clone(&self.open_lock);
        let policy = self.idle_park_policy;
        let mut shutdown_rx = self.sweeper_shutdown.subscribe();
        let tick = policy
            .focused_idle
            .min(policy.unfocused_idle)
            .checked_div(4)
            .unwrap_or(Duration::from_millis(50))
            .clamp(Duration::from_millis(15), Duration::from_secs(1));

        handle.spawn(async move {
            let mut interval = tokio::time::interval(tick);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    _ = interval.tick() => {
                        sweep_idle_sessions_once(&sessions, &live_count, &open_lock, policy).await;
                    }
                }
            }
        });
    }

    /// Subscribes to a session (lazily opening it from SQLite/JSONL if cold) and returns a
    /// linearizable snapshot + live broadcast stream with RAII subscriber tracking.
    pub async fn subscribe_session(
        &self,
        req: SubscribeMuxSessionRequest,
        trust: &TransportTrust,
    ) -> Result<MuxSubscription, MuxError> {
        let entry = self.open_or_get_session(req, trust).await?;
        let guard = entry.acquire_subscriber_guard();
        let plan = entry.hub().subscribe_with_cursor(None, None);
        let rx = match plan {
            SubscribePlan::NeedSnapshot { rx, .. } | SubscribePlan::Replay { rx, .. } => rx,
        };
        let (epoch, seq, snapshot) = entry.snapshot().await?;
        entry.touch();
        Ok(MuxSubscription {
            session_id: entry.session_id.clone(),
            epoch,
            seq,
            snapshot,
            rx,
            _guard: guard,
        })
    }

    pub fn base_config(&self) -> &Config {
        &self.base_config
    }

    pub fn has_js_plugin_host(&self) -> bool {
        self.js_plugin_host.is_some() && self.base_config.discover_extensions
    }

    pub fn sessions_dir(&self) -> &Path {
        &self.sessions_dir
    }

    pub fn sidecar_sessions_dir(&self) -> &Path {
        &self.sidecar_sessions_dir
    }

    pub fn settings(&self) -> &SettingsManager {
        &self.settings
    }

    pub(crate) fn workspace_cache(&self) -> &Arc<crate::cache::WorkspaceGenerationCache> {
        &self.workspace_cache
    }

    /// Returns true once the lazy OS `CatalogWatcher` has been instantiated.
    pub fn is_catalog_watcher_started(&self) -> bool {
        self.catalog_watcher.get().is_some()
    }

    /// Returns the number of directories currently watched by the lazy `CatalogWatcher` (0 if unstarted).
    pub fn watched_dir_count(&self) -> usize {
        self.catalog_watcher
            .get()
            .map_or(0, |w| w.watched_dir_count())
    }

    /// Subscribes to pool-wide `catalog/changed` invalidation events, lazily starting the
    /// native `notify` [`watcher::CatalogWatcher`] on first call.
    pub fn subscribe_catalog_changes(
        &self,
    ) -> tokio::sync::broadcast::Receiver<CatalogChangedEvent> {
        let watcher = self.catalog_watcher.get_or_init(|| {
            let sessions = Arc::clone(&self.sessions);
            let live_count = Arc::clone(&self.live_count);
            let open_lock = Arc::clone(&self.open_lock);
            let workspace_cache = Arc::clone(&self.workspace_cache);
            let catalog_events = self.catalog_events.clone();
            let catalog_revision = Arc::clone(&self.catalog_revision);
            let agent_dir = self.base_config.agent_dir.clone();
            Arc::new(watcher::CatalogWatcher::spawn(
                agent_dir,
                move |kinds, cwd| {
                    let sessions = Arc::clone(&sessions);
                    let live_count = Arc::clone(&live_count);
                    let open_lock = Arc::clone(&open_lock);
                    let workspace_cache = Arc::clone(&workspace_cache);
                    let catalog_events = catalog_events.clone();
                    let catalog_revision = Arc::clone(&catalog_revision);
                    async move {
                        dispatch_catalog_change_inner(
                            &sessions,
                            &live_count,
                            &open_lock,
                            &workspace_cache,
                            &catalog_events,
                            &catalog_revision,
                            kinds,
                            cwd,
                            None,
                        )
                        .await;
                    }
                },
            ))
        });
        watcher.register_workspace(
            self.base_config.cwd.clone(),
            self.workspace_cache
                .watched_command_roots_for(&self.base_config.cwd),
        );
        self.catalog_events.subscribe()
    }

    /// Asynchronously registers `cwd` and its discovered skill/prompt directories with the
    /// active `CatalogWatcher` (no-op if no catalog subscriber has started the watcher).
    pub fn register_watched_workspace(&self, cwd: &Path) {
        if let Some(watcher) = self.catalog_watcher.get() {
            let extra = self.workspace_cache.watched_command_roots_for(cwd);
            watcher.register_workspace(cwd.to_path_buf(), extra);
        }
    }

    /// Synchronizes the watcher's baseline `FileStamp` for `<agent_dir>/settings.json`
    /// after an internal write-through mutation so it does not echo back as an external edit.
    pub fn sync_watcher_settings_stamp(&self) {
        if let Some(watcher) = self.catalog_watcher.get() {
            watcher.sync_global_settings_stamp();
        }
    }

    /// Parks all idle live sessions matching `cwd` (or all idle live sessions when `cwd` is `None`),
    /// marking matching busy/streaming sessions as `catalog_stale` so the idle sweeper parks them
    /// immediately once their turn completes.
    pub async fn park_idle_sessions_for_catalog_change(
        &self,
        cwd: Option<&Path>,
        exclude_session_id: Option<&str>,
    ) -> usize {
        park_idle_sessions_for_catalog_change_inner(
            &self.sessions,
            &self.live_count,
            &self.open_lock,
            cwd,
            exclude_session_id,
        )
        .await
        .len()
    }

    /// Invalidates affected pool caches, parks matching idle live sessions (emitting `session/parked`
    /// first), and broadcasts `catalog/changed`.
    pub async fn notify_catalog_changed(
        &self,
        kinds: Vec<CatalogKind>,
        cwd: Option<PathBuf>,
        exclude_session_id: Option<&str>,
    ) {
        dispatch_catalog_change_inner(
            &self.sessions,
            &self.live_count,
            &self.open_lock,
            &self.workspace_cache,
            &self.catalog_events,
            &self.catalog_revision,
            kinds,
            cwd,
            exclude_session_id,
        )
        .await;
    }

    pub fn project_trust(&self) -> &ProjectTrustService {
        &self.project_trust
    }

    pub fn sqlite_repo(&self) -> Option<&SqliteSessionRepo> {
        self.sqlite_repo.as_deref()
    }

    pub fn sqlite_repo_opt(&self) -> Option<&Arc<SqliteSessionRepo>> {
        self.sqlite_repo.as_ref()
    }

    pub fn lease_holder_id(&self) -> &str {
        &self.lease_holder_id
    }

    pub fn active_session_notify(&self) -> Arc<Notify> {
        Arc::clone(&self.active_session_notify)
    }

    pub fn live_session_count(&self) -> usize {
        self.live_count.load(Ordering::Acquire)
    }

    pub fn change_generation(&self) -> u64 {
        self.change_generation.load(Ordering::Acquire)
    }

    fn bump_change_generation(&self) {
        self.change_generation.fetch_add(1, Ordering::AcqRel);
    }

    pub async fn active_session_count(&self) -> usize {
        self.sessions.read().await.len()
    }

    pub fn background_hubs(&self) -> &Arc<BackgroundHubRegistry> {
        &self.background_hubs
    }

    pub async fn background_hub_for_session(&self, session_id: &str) -> Arc<SessionBroadcastHub> {
        self.background_hubs.hub_for_session(session_id)
    }

    pub async fn publish_background_event(&self, frame: &RpcEventFrame) -> u64 {
        self.background_hubs.ensure_published(frame)
    }

    pub async fn get_live_session(&self, session_id: &str) -> Option<Arc<InteractiveSessionEntry>> {
        self.sessions.read().await.get(session_id).cloned()
    }

    pub async fn find_session_with_pending_interaction(
        &self,
        interaction_id: &str,
    ) -> Option<(Arc<InteractiveSessionEntry>, &'static str)> {
        let map = self.sessions.read().await;
        for entry in map.values() {
            if entry
                .ui_bridge()
                .has_pending_interaction("permission_response", interaction_id)
            {
                return Some((Arc::clone(entry), "permission_response"));
            }
            if entry
                .ui_bridge()
                .has_pending_interaction("extension_ui_response", interaction_id)
            {
                return Some((Arc::clone(entry), "extension_ui_response"));
            }
        }
        None
    }

    fn map_sqlite_open_error(&self, session_id: &str, err: impl std::fmt::Display) -> MuxError {
        if let Some(ref repo) = self.sqlite_repo
            && let Ok(Some(active)) = repo.active_lease(session_id)
        {
            let (own_kind, own_id, own_pid) = repo.lease_owner_identity();
            if !(active.holder_kind == *own_kind
                && active.holder_id == own_id
                && active.pid == own_pid)
            {
                return MuxError::LeasedElsewhere {
                    session_id: active.session_id,
                    holder_kind: active.holder_kind.as_str().to_owned(),
                    holder_id: active.holder_id,
                    pid: active.pid,
                    expires_at_ms: active.expires_at_ms,
                };
            }
        }
        MuxError::Storage(err.to_string())
    }

    fn blocking_fs_context(&self) -> BlockingPoolFsContext {
        BlockingPoolFsContext {
            base_cwd: self.base_config.cwd.clone(),
            agent_dir: self.base_config.agent_dir.clone(),
            sessions_dir: self.sessions_dir.clone(),
            sidecar_sessions_dir: self.sidecar_sessions_dir.clone(),
            legacy_daemon_sidecar_dir: self.legacy_daemon_sidecar_dir.clone(),
            extra_jsonl_roots: self
                .background
                .as_ref()
                .map(|bg| bg.extra_jsonl_roots())
                .unwrap_or_default(),
            preview_cache: Arc::clone(&self.preview_cache),
            sqlite_repo: self.sqlite_repo.clone(),
        }
    }

    fn resolve_effective_cwd(&self, cwd: Option<PathBuf>) -> PathBuf {
        cwd.filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| self.base_config.cwd.clone())
    }

    fn evaluate_project_trust(&self, config: &Config) -> bool {
        config.trust_override.unwrap_or_else(|| {
            self.project_trust
                .evaluate_resource_access(&config.cwd)
                .is_ok_and(|eval| matches!(eval, crate::ProjectTrustEvaluation::Known(true)))
        })
    }

    /// Loads the available model catalog and resolved defaults directly from disk settings and
    /// provider catalogs without booting an Agent session or acquiring any SQLite write lease.
    pub async fn list_offline_models(&self, cwd: Option<PathBuf>) -> Result<Value, MuxError> {
        let mut cfg = self.base_config.clone();
        let effective_cwd = self.resolve_effective_cwd(cwd);
        if effective_cwd.is_dir() {
            cfg.cwd = effective_cwd.clone();
        }
        let trusted = self.evaluate_project_trust(&cfg);
        let settings_mgr = self.settings.clone();
        let workspace_cache = Arc::clone(self.workspace_cache());
        let specs = tokio::task::spawn_blocking(move || {
            let snapshot = workspace_cache.load_settings(
                &settings_mgr,
                &cfg.agent_dir,
                &cfg.settings_context(trusted),
            );
            crate::host::disk_bridge::load_offline_model_catalog_specs_from_snapshot(
                &cfg, &snapshot,
            )
        })
        .await
        .map_err(|err| MuxError::Storage(format!("offline model catalog task failed: {err}")))?;
        self.register_watched_workspace(&effective_cwd);

        let mut models = Vec::with_capacity(specs.models.len());
        for spec in &specs.models {
            let mut val = serde_json::to_value(spec).map_err(|err| {
                MuxError::Storage(format!("failed serializing model spec: {err}"))
            })?;
            if let Some(obj) = val.as_object_mut()
                && obj.get("baseUrl").is_none_or(Value::is_null)
            {
                obj.insert(
                    "baseUrl".to_owned(),
                    Value::String(spec.base_url.clone().unwrap_or_default()),
                );
            }
            models.push(val);
        }

        Ok(json!({
            "models": models,
            "defaultProvider": specs.default_provider,
            "defaultModel": specs.default_model,
            "defaultThinkingLevel": specs.default_thinking_level,
            "defaultPermissionMode": specs.default_permission_mode,
            "scopedModels": specs.scoped_models,
            "diagnostics": specs.diagnostics,
        }))
    }

    /// Loads built-in Rust commands, prompt templates, and skills directly from disk via the
    /// shared [`WorkspaceGenerationCache`] without booting an Agent session or JS plugin host.
    pub async fn list_offline_commands(&self, cwd: Option<PathBuf>) -> Result<Value, MuxError> {
        let mut cfg = self.base_config.clone();
        let effective_cwd = self.resolve_effective_cwd(cwd);
        cfg.cwd = effective_cwd.clone();
        let trusted = self.evaluate_project_trust(&cfg);
        let settings_mgr = self.settings.clone();
        let workspace_cache = Arc::clone(self.workspace_cache());

        let result = tokio::task::spawn_blocking(move || {
            let snapshot = workspace_cache.load_settings(
                &settings_mgr,
                &cfg.agent_dir,
                &cfg.settings_context(trusted),
            );
            let gen_settings =
                crate::host::settings::GenerationSettings::from_snapshot(&cfg, &snapshot);
            let effective_features = cfg.effective_features(&gen_settings.values);
            let mut diagnostics: Vec<String> = gen_settings
                .diagnostics
                .iter()
                .map(|diag| diag.message.clone())
                .collect();

            struct OfflineCommandRow {
                source_rank: u8,
                name: String,
                value: Value,
            }

            let mut rows: Vec<OfflineCommandRow> = Vec::new();

            // 1. Static built-in Rust commands (no live session or JS host required).
            let mut builtin_specs: Vec<(&str, &str)> = vec![
                ("features", "Choose optional capabilities and reload the session"),
                (
                    "budget",
                    "Inspect or adjust spend budget cycles, sliding pacing windows, and invoice calibration",
                ),
            ];
            if cfg.load_mcp_config {
                builtin_specs.push((
                    "mcp",
                    "Manage MCP servers: inspect, reconnect, enable or disable, and change exposure",
                ));
            }
            if effective_features.memory {
                builtin_specs.push(("dream", "inspect or run Wiki memory Dreaming"));
            }
            if effective_features.subagents {
                builtin_specs.push(("subagents:interrupt", "Stop a direct child's active turn"));
                builtin_specs.push((
                    "subagents:followup",
                    "Give a direct child more work in its existing session",
                ));
                builtin_specs.push((
                    "subagents:suspend",
                    "Pause a direct child at its next safepoint",
                ));
                builtin_specs.push((
                    "subagents:resume",
                    "Resume a paused direct child in its existing session",
                ));
            }
            for (name, description) in builtin_specs {
                rows.push(OfflineCommandRow {
                    source_rank: 0,
                    name: name.to_owned(),
                    value: json!({
                        "name": name,
                        "description": description,
                        "source": pi_plugin::CommandSource::Extension,
                        "sourceInfo": Value::Null,
                    }),
                });
            }

            // 2. Prompt templates via shared cache.
            if effective_features.prompt_templates {
                let prompt_opts =
                    crate::generation::composition::build_prompt_template_loader_options(
                        &cfg,
                        &gen_settings,
                        trusted,
                    );
                let prompts_plugin = workspace_cache.load_prompts(&prompt_opts);
                for diag in prompts_plugin.diagnostics() {
                    diagnostics.push(diag.message.clone());
                }
                for template in prompts_plugin.templates() {
                    let source_info = template.source_info.clone().unwrap_or_else(|| {
                        match template.file_path() {
                            Some(path) => pi_plugin::CommandSourceInfo {
                                path: path.to_string_lossy().into_owned(),
                                source: "local".to_owned(),
                                scope: match template.source().map(|s| s.kind) {
                                    Some(pi::prompts::PromptTemplateSourceKind::Project) => {
                                        pi_plugin::CommandSourceScope::Project
                                    }
                                    Some(pi::prompts::PromptTemplateSourceKind::User) => {
                                        pi_plugin::CommandSourceScope::User
                                    }
                                    Some(pi::prompts::PromptTemplateSourceKind::Additional)
                                    | None => pi_plugin::CommandSourceScope::Temporary,
                                },
                                origin: pi_plugin::CommandSourceOrigin::TopLevel,
                                base_dir: None,
                                changelog_path: None,
                            },
                            None => pi_plugin::CommandSourceInfo {
                                path: String::new(),
                                source: "inline".to_owned(),
                                scope: pi_plugin::CommandSourceScope::Temporary,
                                origin: pi_plugin::CommandSourceOrigin::TopLevel,
                                base_dir: None,
                                changelog_path: None,
                            },
                        }
                    });
                    rows.push(OfflineCommandRow {
                        source_rank: 1,
                        name: template.name.clone(),
                        value: json!({
                            "name": template.name,
                            "description": template.description,
                            "source": pi_plugin::CommandSource::Prompt,
                            "sourceInfo": source_info,
                        }),
                    });
                }
            }

            // 3. Skills via shared cache.
            if effective_features.skills {
                let skill_opts = crate::skills::runtime_skill_options(
                    &cfg,
                    &gen_settings,
                    trusted,
                    effective_features.memory,
                );
                let skill_catalog = workspace_cache.load_skills(&skill_opts);
                for skill in skill_catalog.skills() {
                    let name = format!("skill:{}", skill.name);
                    let source_info = skill_catalog.source_info(skill);
                    rows.push(OfflineCommandRow {
                        source_rank: 2,
                        name: name.clone(),
                        value: json!({
                            "name": name,
                            "description": skill.description,
                            "source": pi_plugin::CommandSource::Skill,
                            "sourceInfo": source_info,
                        }),
                    });
                }
            }

            rows.sort_by(|a, b| a.source_rank.cmp(&b.source_rank).then_with(|| a.name.cmp(&b.name)));
            let commands: Vec<Value> = rows.into_iter().map(|row| row.value).collect();
            json!({
                "commands": commands,
                "complete": false,
                "includesExtensions": false,
                "diagnostics": diagnostics,
            })
        })
        .await
        .map_err(|err| MuxError::Storage(format!("offline commands catalog task failed: {err}")))?;
        self.register_watched_workspace(&effective_cwd);
        Ok(result)
    }

    /// Reads effective non-secret configuration and optional layer provenance directly from
    /// disk via the shared [`WorkspaceGenerationCache`].
    pub async fn read_offline_config(
        &self,
        cwd: Option<PathBuf>,
        include_layers: bool,
    ) -> Result<Value, MuxError> {
        let mut cfg = self.base_config.clone();
        let effective_cwd = self.resolve_effective_cwd(cwd);
        cfg.cwd = effective_cwd.clone();
        let trusted = self.evaluate_project_trust(&cfg);
        let settings_mgr = self.settings.clone();
        let workspace_cache = Arc::clone(self.workspace_cache());

        let result = tokio::task::spawn_blocking(move || {
            let snapshot = workspace_cache.load_settings(
                &settings_mgr,
                &cfg.agent_dir,
                &cfg.settings_context(trusted),
            );
            let eff = snapshot.effective();
            let default_thinking = eff.default_thinking_level.map(|level| {
                format!(
                    "{:?}",
                    crate::host::settings::settings_thinking_level(None, Some(level))
                )
                .to_lowercase()
            });
            let queue_mode_str = |mode: pi_settings::QueueModeSetting| match mode {
                pi_settings::QueueModeSetting::All => "all",
                pi_settings::QueueModeSetting::OneAtATime => "one-at-a-time",
            };
            let permission_mode = eff
                .permissions
                .default_mode
                .as_deref()
                .and_then(|raw| raw.parse::<OwnerPermissionMode>().ok())
                .unwrap_or(OwnerPermissionMode::Default)
                .as_str();
            let canonical_cwd = std::fs::canonicalize(&cfg.cwd).unwrap_or_else(|_| cfg.cwd.clone());
            let mut out = json!({
                "cwd": canonical_cwd.to_string_lossy(),
                "projectTrusted": trusted,
                "effective": {
                    "defaultProvider": eff.default_provider,
                    "defaultModel": eff.default_model,
                    "defaultThinkingLevel": default_thinking,
                    "permissionMode": permission_mode,
                    "permissionRules": {
                        "deny": eff.permissions.deny,
                        "ask": eff.permissions.ask,
                        "allow": eff.permissions.allow,
                    },
                    "autoCompaction": eff.compaction.enabled,
                    "autoRetry": eff.retry.enabled,
                    "steeringMode": queue_mode_str(eff.steering_mode),
                    "followUpMode": queue_mode_str(eff.follow_up_mode),
                    "scopedModels": eff.enabled_models.clone().unwrap_or_default(),
                }
            });
            if include_layers {
                let global_path = settings_mgr.global_path();
                let project_path = settings_mgr.project_path(&cfg.cwd);
                out["layers"] = json!([
                    {
                        "scope": "global",
                        "path": global_path.to_string_lossy(),
                        "exists": global_path.is_file(),
                    },
                    {
                        "scope": "project",
                        "path": project_path.to_string_lossy(),
                        "exists": project_path.is_file(),
                        "trusted": trusted,
                    }
                ]);
            }
            out
        })
        .await
        .map_err(|err| MuxError::Storage(format!("offline config read task failed: {err}")))?;
        self.register_watched_workspace(&effective_cwd);
        Ok(result)
    }

    /// Reads effective permission mode and declarative rules directly from disk settings
    /// without booting any session.
    pub async fn get_offline_permission_rules(
        &self,
        cwd: Option<PathBuf>,
    ) -> Result<Value, MuxError> {
        let mut cfg = self.base_config.clone();
        let effective_cwd = self.resolve_effective_cwd(cwd);
        cfg.cwd = effective_cwd.clone();
        let trusted = self.evaluate_project_trust(&cfg);
        let settings_mgr = self.settings.clone();
        let workspace_cache = Arc::clone(self.workspace_cache());

        let result = tokio::task::spawn_blocking(move || {
            let snapshot = workspace_cache.load_settings(
                &settings_mgr,
                &cfg.agent_dir,
                &cfg.settings_context(trusted),
            );
            let perms = &snapshot.effective().permissions;
            let mode = perms
                .default_mode
                .as_deref()
                .and_then(|raw| raw.parse::<OwnerPermissionMode>().ok())
                .unwrap_or(OwnerPermissionMode::Default);
            json!({
                "mode": mode.as_str(),
                "rules": {
                    "deny": perms.deny,
                    "ask": perms.ask,
                    "allow": perms.allow,
                }
            })
        })
        .await
        .map_err(|err| MuxError::Storage(format!("offline permission rules task failed: {err}")))?;
        self.register_watched_workspace(&effective_cwd);
        Ok(result)
    }

    /// Adds or removes a persisted global permission rule in `<agent_dir>/settings.json`
    /// without booting any session, invalidating the shared settings cache.
    pub async fn mutate_offline_permission_rule(
        &self,
        bucket: pi_agent::permissions::PermissionRuleBucket,
        rule: String,
        add: bool,
        cwd: Option<PathBuf>,
    ) -> Result<Value, MuxError> {
        let trimmed = rule.trim().to_owned();
        if trimmed.is_empty() {
            return Err(MuxError::InvalidInput(
                "permission rule must not be empty".to_owned(),
            ));
        }
        let mut cfg = self.base_config.clone();
        cfg.cwd = self.resolve_effective_cwd(cwd);
        let trusted = self.evaluate_project_trust(&cfg);
        let settings_mgr = self.settings.clone();
        let workspace_cache = Arc::clone(self.workspace_cache());

        let out = tokio::task::spawn_blocking(move || -> Result<Value, MuxError> {
            let changed = if add {
                settings_mgr
                    .add_global_permission_rule(bucket.as_str(), &trimmed)
                    .map_err(|err| MuxError::Storage(err.to_string()))?
            } else {
                settings_mgr
                    .remove_global_permission_rule(bucket.as_str(), &trimmed)
                    .map_err(|err| MuxError::Storage(err.to_string()))?
            };
            workspace_cache.invalidate_settings(None);
            let snapshot = workspace_cache.load_settings(
                &settings_mgr,
                &cfg.agent_dir,
                &cfg.settings_context(trusted),
            );
            let perms = &snapshot.effective().permissions;
            let key = if add { "added" } else { "removed" };
            Ok(json!({
                key: changed,
                "rules": {
                    "deny": perms.deny,
                    "ask": perms.ask,
                    "allow": perms.allow,
                }
            }))
        })
        .await
        .map_err(|err| MuxError::Storage(format!("offline permission mutation failed: {err}")))??;
        self.sync_watcher_settings_stamp();
        self.notify_catalog_changed(vec![CatalogKind::Config], None, None)
            .await;
        Ok(out)
    }

    /// Reads full session history directly from SQLite WAL readers (or `.jsonl` fallback / live
    /// memory if already loaded) with **zero Agent instantiation** and **zero write lease**.
    pub async fn get_cold_history(
        &self,
        session_id: &str,
        include_tree: bool,
    ) -> Result<ColdSessionHistory, MuxError> {
        let trimmed = session_id.trim();
        if trimmed.is_empty() {
            return Err(MuxError::InvalidInput(
                "session id must not be empty".to_owned(),
            ));
        }

        // 1. Live in-memory session fast path.
        if let Some(entry) = self.get_live_session(trimmed).await {
            let doc = entry
                .session()
                .history()
                .shared_document()
                .map_err(|err| MuxError::Storage(err.to_string()))?;
            let state = entry.session().history();
            let messages = entry
                .session()
                .context_messages()
                .map_err(|err| MuxError::Storage(err.to_string()))?
                .into_iter()
                .map(|m| serde_json::to_value(m).unwrap_or(Value::Null))
                .collect::<Vec<_>>();
            let snapshot = entry.session().snapshot();
            let model = Some(ColdSessionModel {
                provider: snapshot.agent.provider_id.to_string(),
                id: snapshot.agent.model_id.to_string(),
            });
            let thinking_level =
                Some(format!("{:?}", snapshot.agent.thinking_level).to_lowercase());
            let permission_mode = Some(entry.permissions().mode().as_str().to_owned());
            let fork_messages = doc
                .entries
                .iter()
                .filter_map(|record| {
                    preview::user_entry_text(record)
                        .map(|text| json!({ "entryId": record.id, "text": text }))
                })
                .collect::<Vec<_>>();
            let leaf_id = state.leaf_id();
            let tree = include_tree.then(|| {
                Value::Array(
                    doc.entries
                        .iter()
                        .map(|r| json!({ "id": r.id, "parentId": r.parent_id, "timestamp": r.timestamp_ms }))
                        .collect(),
                )
            });
            let stats = history::build_cold_stats_json(&doc.header.id, &doc, entry.jsonl_path());
            let subagent_checkpoints = history::extract_subagent_checkpoints(&doc);
            let workspace = doc
                .header
                .workspace()
                .ok()
                .flatten()
                .and_then(|spec| serde_json::to_value(spec).ok());
            return Ok(ColdSessionHistory {
                session_id: entry.session_id.clone(),
                cwd: entry.cwd.clone(),
                workspace_preset: entry.workspace_preset.clone(),
                workspace,
                name: snapshot.name.filter(|s| !s.trim().is_empty()),
                model,
                thinking_level,
                permission_mode,
                messages,
                fork_messages,
                tree,
                leaf_id,
                stats,
                is_live: true,
                leased_elsewhere: None,
                subagent_checkpoints,
            });
        }

        let session_id_owned = trimmed.to_owned();
        let fs_ctx = self.blocking_fs_context();
        let settings = self.settings.clone();
        let settings_ctx = self.base_config.settings_context(false);
        run_blocking_mux("cold history", move || {
            let leased_elsewhere = fs_ctx.lease_contention_for(&session_id_owned);
            let default_permission_mode = settings
                .load(&settings_ctx)
                .effective()
                .permissions
                .default_mode
                .clone();

            // 2. Read-only SQLite WAL path (zero lease, zero Agent boot).
            if let Some(ref repo) = fs_ctx.sqlite_repo {
                match repo.load_readonly_state(&session_id_owned) {
                    Ok((header, state)) => {
                        return history::project_cold_history_from_state(
                            &header,
                            &state,
                            &fs_ctx.base_cwd,
                            None,
                            default_permission_mode,
                            include_tree,
                            false,
                            leased_elsewhere,
                        );
                    }
                    Err(pi::HistoryError::NotFound(_)) => {}
                    Err(err) => return Err(MuxError::Storage(err.to_string())),
                }
            }

            // 3. Fallback to legacy `.jsonl` or sidecar `.jsonl` file on disk.
            let path = fs_ctx.resolve_session_jsonl_path(&session_id_owned)?;
            let bytes = fs::read(&path)?;
            let decoded = decode_jsonl_bytes(Arc::from(bytes))
                .map_err(|err| MuxError::Storage(err.to_string()))?;
            let (header, state, _repair) = decoded.into_parts();
            history::project_cold_history_from_state(
                &header,
                &state,
                &fs_ctx.base_cwd,
                Some(&path),
                default_permission_mode,
                include_tree,
                false,
                leased_elsewhere,
            )
        })
        .await
    }

    /// Creates a new interactive coding session, enforcing [`TransportTrust`] confinement and
    /// local-only parameter restrictions.
    pub async fn create_session(
        &self,
        req: CreateMuxSessionRequest,
        trust: &TransportTrust,
    ) -> Result<Arc<InteractiveSessionEntry>, MuxError> {
        confinement::enforce_local_only_parameters(
            trust,
            !req.ephemeral_mcp_servers.is_empty(),
            !req.extensions.is_empty(),
            req.system_prompt.is_some(),
            req.trust_override.is_some(),
            req.working_directory_override.is_some(),
        )?;

        let allowed_roots = trust.allowed_roots();
        let canonical_allowed = confinement::canonicalize_allowed_roots(allowed_roots);

        let raw_cwd = req
            .working_directory_override
            .as_deref()
            .unwrap_or(req.cwd.as_path());
        let cwd = if !allowed_roots.is_empty() {
            confinement::ensure_dir_within_allowed_roots(
                raw_cwd,
                allowed_roots,
                &canonical_allowed,
            )?
        } else {
            canonicalize_existing_dir(raw_cwd)?
        };
        if !allowed_roots.is_empty() {
            for dir in &req.additional_directories {
                confinement::ensure_dir_within_allowed_roots(
                    dir,
                    allowed_roots,
                    &canonical_allowed,
                )?;
            }
            if let Some(ref preset) = req.workspace_preset {
                confinement::validate_workspace_preset_allowed(
                    &self.base_config.agent_dir,
                    preset,
                    allowed_roots,
                    &canonical_allowed,
                )?;
            }
        }

        let _guard = self.open_lock.lock().await;

        let mut config = self.base_config.clone();
        config.cwd = cwd.clone();
        config.workspace_preset = req.workspace_preset.clone();
        config.additional_dirs = req.additional_directories.clone();
        if let Some(ref model) = req.model {
            apply_model_override(&mut config, model)?;
        }
        if let Some(ref thinking) = req.thinking_level
            && let Some(parsed) = parse_thinking_level(thinking)
        {
            config.thinking = Some(parsed);
        }
        if let Some(ref system_prompt) = req.system_prompt {
            config.system_prompt = Some(system_prompt.clone());
        }
        if let Some(trust_override) = req.trust_override {
            config.trust_override = Some(trust_override);
        }
        for mcp in &req.ephemeral_mcp_servers {
            config.ephemeral_mcp_servers.push(mcp.clone());
        }
        for ext in &req.extensions {
            let ext_str = ext.to_string_lossy().into_owned();
            if !config.extensions.contains(&ext_str) {
                config.extensions.push(ext_str);
            }
        }

        let (connection, rpc_sender, rpc_receiver) = RpcConnection::channel_pair();
        let rpc_ui = connection.ui_bridge();
        let permissions =
            self.build_permission_controller(&config, req.permission_mode, Arc::clone(&rpc_ui));
        let manager = self.build_session_manager(
            config.clone(),
            Arc::clone(&rpc_ui),
            Arc::clone(&permissions),
        );

        let session_kind = req.session_kind;
        let ephemeral = req.ephemeral;
        let parent_session_id = req
            .isolated_parent_session_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);

        let (mut create_opts, jsonl_path) = if ephemeral {
            (
                CreateSessionOptions::ephemeral()
                    .with_cwd(&cwd)
                    .map_err(|err| MuxError::InvalidInput(err.to_string()))?,
                None,
            )
        } else if session_kind == SessionKind::Sidecar
            && let Some(ref repo) = self.sqlite_repo
        {
            let sid = Uuid::now_v7().to_string();
            let isolated_parent = parent_session_id.as_deref().unwrap_or("__orphan_sidecar__");
            let journal = repo.deferred_isolated_journal(isolated_parent, &sid);
            (
                CreateSessionOptions::journal(journal)
                    .session_id(sid)
                    .with_cwd(&cwd)
                    .map_err(|err| MuxError::InvalidInput(err.to_string()))?,
                None,
            )
        } else if session_kind == SessionKind::Main && self.sqlite_repo.is_some() {
            (
                CreateSessionOptions::repository()
                    .with_cwd(&cwd)
                    .map_err(|err| MuxError::InvalidInput(err.to_string()))?,
                None,
            )
        } else {
            let storage_root = match session_kind {
                SessionKind::Main => &self.sessions_dir,
                SessionKind::Sidecar => &self.sidecar_sessions_dir,
            };
            let repo = JsonlSessionRepo::new(storage_root);
            let target = repo
                .allocate_new(&cwd)
                .map_err(|err| MuxError::Storage(err.to_string()))?;
            let opts = jsonl_session_options(&target.path)
                .map_err(|err| MuxError::Storage(err.to_string()))?
                .with_cwd(&cwd)
                .map_err(|err| MuxError::InvalidInput(err.to_string()))?;
            (opts, Some(target.path))
        };

        if let Some(ref parent_id) = parent_session_id {
            create_opts.parent_session_id = Some(parent_id.clone());
        }
        if session_kind == SessionKind::Sidecar {
            let meta_map = create_opts.metadata.get_or_insert_with(Default::default);
            meta_map.insert("pi-rs.session-kind".to_owned(), json!("sidecar"));
            if let Some(ref parent_id) = parent_session_id {
                meta_map.insert("pi-rs.parent-session-id".to_owned(), json!(parent_id));
            }
        }
        if req.workspace_preset.is_some() || !req.additional_directories.is_empty() {
            let resolved = load_coding_workspace(&config).map_err(MuxError::InvalidInput)?;
            create_opts = create_opts
                .with_workspace(&resolved.spec)
                .map_err(|err| MuxError::InvalidInput(err.to_string()))?;
        }
        if let Some(ref bg) = self.background {
            create_opts.generation_overlay = bg.generation_overlay(&config);
        }

        let session = manager
            .create_session(create_opts)
            .await
            .map_err(|err| MuxError::Storage(err.to_string()))?;

        let local_overrides = LocalSessionOverrides::from_create_request(&req);
        let entry = self
            .spawn_hosted_entry(
                manager,
                session,
                session_kind,
                ephemeral,
                parent_session_id,
                cwd,
                req.workspace_preset,
                jsonl_path,
                local_overrides,
                connection,
                rpc_sender,
                rpc_receiver,
                rpc_ui,
                permissions,
            )
            .await;
        self.sessions
            .write()
            .await
            .insert(entry.session_id.clone(), Arc::clone(&entry));
        self.live_count.fetch_add(1, Ordering::AcqRel);
        self.bump_change_generation();
        self.ensure_sweeper_started();
        Ok(entry)
    }

    /// Validates that `session_id_or_path` has all roots within `allowed_roots`.
    pub async fn ensure_session_allowed(
        &self,
        session_id_or_path: &str,
        allowed_roots: &[PathBuf],
        allow_missing: bool,
    ) -> Result<(), MuxError> {
        if allowed_roots.is_empty() {
            return Ok(());
        }
        let trimmed = session_id_or_path.trim();
        if trimmed.is_empty() {
            return Err(MuxError::InvalidInput(
                "session id must not be empty".to_owned(),
            ));
        }

        let live_entry = self.get_live_session(trimmed).await;
        let bg_item = if live_entry.is_none() {
            if let Some(ref bg) = self.background {
                let now_ms = pi_core::time::unix_timestamp_ms();
                bg.list_background_sessions(now_ms)
                    .await
                    .ok()
                    .and_then(|list| list.into_iter().find(|s| s.session_id == trimmed))
            } else {
                None
            }
        } else {
            None
        };
        let sql_sum = if live_entry.is_none() && bg_item.is_none() {
            if let Some(ref repo) = self.sqlite_repo {
                repo.find_by_id_including_isolated(trimmed)
                    .await
                    .ok()
                    .flatten()
                    .map(|(sum, _)| sum)
            } else {
                None
            }
        } else {
            None
        };

        let fs_ctx = self.blocking_fs_context();
        let allowed_owned = allowed_roots.to_vec();
        let target_owned = trimmed.to_owned();
        run_blocking_mux("ensure session allowed", move || {
            let canonical_allowed = confinement::canonicalize_allowed_roots(&allowed_owned);
            if let Some(entry) = live_entry {
                return fs_ctx.validate_live_entry_allowed(
                    &entry,
                    &allowed_owned,
                    &canonical_allowed,
                );
            }
            if let Some(item) = bg_item {
                return fs_ctx.validate_background_summary_allowed(
                    &item,
                    &allowed_owned,
                    &canonical_allowed,
                );
            }
            if let Some(sum) = sql_sum {
                return fs_ctx.validate_sqlite_summary_allowed(
                    &sum,
                    &allowed_owned,
                    &canonical_allowed,
                );
            }
            let jsonl_path = match fs_ctx.resolve_session_jsonl_path(&target_owned) {
                Ok(path) => path,
                Err(_) if allow_missing => return Ok(()),
                Err(err) => return Err(err),
            };
            let meta =
                jsonl_metadata(&jsonl_path).map_err(|err| MuxError::Storage(err.to_string()))?;
            fs_ctx.validate_jsonl_meta_allowed(&meta, &allowed_owned, &canonical_allowed)
        })
        .await
    }

    fn validate_sqlite_summary_allowed(
        &self,
        sum: &pi::session::SessionSummary,
        allowed_roots: &[PathBuf],
        canonical_allowed: &[PathBuf],
    ) -> Result<(), MuxError> {
        self.blocking_fs_context().validate_sqlite_summary_allowed(
            sum,
            allowed_roots,
            canonical_allowed,
        )
    }

    pub fn validate_live_entry_allowed(
        &self,
        entry: &InteractiveSessionEntry,
        allowed_roots: &[PathBuf],
        canonical_allowed: &[PathBuf],
    ) -> Result<(), MuxError> {
        self.blocking_fs_context().validate_live_entry_allowed(
            entry,
            allowed_roots,
            canonical_allowed,
        )
    }

    pub fn validate_jsonl_meta_allowed(
        &self,
        meta: &pi_session_store::JsonlSessionMetadata,
        allowed_roots: &[PathBuf],
        canonical_allowed: &[PathBuf],
    ) -> Result<(), MuxError> {
        self.blocking_fs_context().validate_jsonl_meta_allowed(
            meta,
            allowed_roots,
            canonical_allowed,
        )
    }

    /// Opens an already-live or cold session (SQLite first, legacy `.jsonl` fallback) using
    /// [`SubscribeMuxSessionRequest`] and [`TransportTrust`].
    pub async fn open_or_get_session(
        &self,
        req: SubscribeMuxSessionRequest,
        trust: &TransportTrust,
    ) -> Result<Arc<InteractiveSessionEntry>, MuxError> {
        confinement::enforce_local_only_parameters(
            trust,
            !req.ephemeral_mcp_servers.is_empty(),
            !req.extensions.is_empty(),
            req.system_prompt.is_some(),
            req.trust_override.is_some(),
            false,
        )?;

        let trimmed = req.session_id.trim();
        if trimmed.is_empty() {
            return Err(MuxError::InvalidInput(
                "session id must not be empty".to_owned(),
            ));
        }
        let allowed_roots = trust.allowed_roots();
        let canonical_allowed = if allowed_roots.is_empty() {
            Vec::new()
        } else {
            confinement::canonicalize_allowed_roots(allowed_roots)
        };
        if let Some(existing) = self.get_live_session(trimmed).await {
            self.validate_live_entry_allowed(&existing, allowed_roots, &canonical_allowed)?;
            if !existing.local_overrides.conflicts_with_subscribe(&req) {
                existing.touch();
                return Ok(existing);
            }
        }

        let _guard = self.open_lock.lock().await;
        let existing = self.sessions.read().await.get(trimmed).cloned();
        if let Some(existing) = existing {
            self.validate_live_entry_allowed(&existing, allowed_roots, &canonical_allowed)?;
            if !existing.local_overrides.conflicts_with_subscribe(&req) {
                existing.touch();
                return Ok(existing);
            }
            if existing.active_subscribers() == 0
                && existing.is_idle()
                && !existing.has_pending_interactions()
                && !existing.is_ephemeral()
            {
                let unmaterialized_header = if existing.jsonl_path.is_none()
                    && existing.session_kind == SessionKind::Main
                    && let Some(ref repo) = self.sqlite_repo
                    && repo
                        .find_by_id_including_isolated(trimmed)
                        .await
                        .ok()
                        .flatten()
                        .is_none()
                {
                    existing
                        .session()
                        .history()
                        .shared_document()
                        .ok()
                        .map(|doc| doc.header.clone())
                } else {
                    None
                };
                if let Some(removed) = self.sessions.write().await.remove(trimmed) {
                    self.live_count.fetch_sub(1, Ordering::AcqRel);
                    removed.shutdown("rehydrated_with_local_overrides").await;
                }
                if let (Some(repo), Some(header)) = (&self.sqlite_repo, unmaterialized_header)
                    && repo
                        .find_by_id_including_isolated(trimmed)
                        .await
                        .ok()
                        .flatten()
                        .is_none()
                {
                    repo.insert_header_as_main(&header)
                        .await
                        .map_err(|err| MuxError::Storage(err.to_string()))?;
                }
            } else {
                return Err(MuxError::InvalidInput(
                    "cannot apply different local session overrides (ephemeralMcpServers, extensions, systemPrompt, trustOverride) while session already has active subscribers or is running".to_owned(),
                ));
            }
        }

        if let Some(ref bg) = self.background
            && bg.is_session_leased_in_background(trimmed)
        {
            return Err(MuxError::InvalidInput(format!(
                "session `{trimmed}` is currently leased by background daemon runner; call takeover first"
            )));
        }

        // 1. Try SQLite repository first (including isolated SQLite sidecars).
        let is_explicit_jsonl =
            Path::new(trimmed).extension().and_then(|e| e.to_str()) == Some("jsonl");
        let sqlite_found = if !is_explicit_jsonl && let Some(ref repo) = self.sqlite_repo {
            repo.find_by_id_including_isolated(trimmed)
                .await
                .map_err(|err| {
                    MuxError::Storage(format!(
                        "SQLite session lookup failed for `{trimmed}`: {err}"
                    ))
                })?
        } else {
            None
        };

        if let Some((sum, isolated_parent_key)) = sqlite_found {
            self.validate_sqlite_summary_allowed(&sum, allowed_roots, &canonical_allowed)?;
            let parsed_meta = sum
                .metadata
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
            let cwd = preview::extract_summary_cwd(&sum)
                .map(PathBuf::from)
                .filter(|p| p.is_dir())
                .unwrap_or_else(|| self.base_config.cwd.clone());
            let workspace_preset = parsed_meta
                .as_ref()
                .and_then(|v| v.get("pi-rs.workspace-preset"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned);
            let session_kind = if isolated_parent_key.is_some()
                || parsed_meta
                    .as_ref()
                    .and_then(|v| v.get("pi-rs.session-kind"))
                    .and_then(Value::as_str)
                    == Some("sidecar")
            {
                SessionKind::Sidecar
            } else {
                SessionKind::Main
            };
            let parent_session_id = sum
                .parent_session_id
                .clone()
                .filter(|s| !s.trim().is_empty())
                .or_else(|| {
                    parsed_meta
                        .as_ref()
                        .and_then(|v| v.get("pi-rs.parent-session-id"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(ToOwned::to_owned)
                });

            let mut config = self.base_config.clone();
            config.cwd = cwd.clone();
            config.workspace_preset = workspace_preset.clone();
            if let Some(ref system_prompt) = req.system_prompt {
                config.system_prompt = Some(system_prompt.clone());
            }
            if let Some(trust_override) = req.trust_override {
                config.trust_override = Some(trust_override);
            }
            for mcp in &req.ephemeral_mcp_servers {
                config.ephemeral_mcp_servers.push(mcp.clone());
            }
            for ext in &req.extensions {
                let ext_str = ext.to_string_lossy().into_owned();
                if !config.extensions.contains(&ext_str) {
                    config.extensions.push(ext_str);
                }
            }

            let (connection, rpc_sender, rpc_receiver) = RpcConnection::channel_pair();
            let rpc_ui = connection.ui_bridge();
            let permissions = self.build_permission_controller(&config, None, Arc::clone(&rpc_ui));
            let open_opts = OpenSessionOptions {
                generation_overlay: self
                    .background
                    .as_ref()
                    .map(|bg| bg.generation_overlay(&config))
                    .unwrap_or_default(),
            };
            let manager =
                self.build_session_manager(config, Arc::clone(&rpc_ui), Arc::clone(&permissions));

            let session = manager
                .open_session(sum.id.clone(), open_opts)
                .await
                .map_err(|err| self.map_sqlite_open_error(&sum.id, err))?;

            let local_overrides = LocalSessionOverrides::from_subscribe_request(&req);
            let entry = self
                .spawn_hosted_entry(
                    manager,
                    session,
                    session_kind,
                    false,
                    parent_session_id,
                    cwd,
                    workspace_preset,
                    None,
                    local_overrides,
                    connection,
                    rpc_sender,
                    rpc_receiver,
                    rpc_ui,
                    permissions,
                )
                .await;
            self.sessions
                .write()
                .await
                .insert(entry.session_id.clone(), Arc::clone(&entry));
            self.live_count.fetch_add(1, Ordering::AcqRel);
            self.bump_change_generation();
            self.ensure_sweeper_started();
            return Ok(entry);
        }

        // 2. Fallback to legacy `.jsonl` file resolution.
        let jsonl_path = self.resolve_session_jsonl_path(trimmed)?;
        let meta = jsonl_metadata(&jsonl_path).map_err(|err| MuxError::Storage(err.to_string()))?;
        self.validate_jsonl_meta_allowed(&meta, allowed_roots, &canonical_allowed)?;
        let cwd = meta
            .cwd
            .clone()
            .filter(|p| p.is_dir())
            .unwrap_or_else(|| self.base_config.cwd.clone());
        let parsed_meta = meta
            .metadata
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
        let workspace_preset = parsed_meta
            .as_ref()
            .and_then(|v| v.get("pi-rs.workspace-preset"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let canonical_sidecar_roots = self.canonical_sidecar_roots();
        let canonical_jsonl = fs::canonicalize(&jsonl_path).unwrap_or_else(|_| jsonl_path.clone());
        let session_kind = match parsed_meta
            .as_ref()
            .and_then(|v| v.get("pi-rs.session-kind"))
            .and_then(Value::as_str)
        {
            Some("sidecar") => SessionKind::Sidecar,
            Some("main") => SessionKind::Main,
            _ if canonical_sidecar_roots
                .iter()
                .any(|root| canonical_jsonl.starts_with(root)) =>
            {
                SessionKind::Sidecar
            }
            _ => SessionKind::Main,
        };
        let parent_session_id = meta
            .parent_session_id
            .clone()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                parsed_meta
                    .as_ref()
                    .and_then(|v| v.get("pi-rs.parent-session-id"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned)
            });

        let mut config = self.base_config.clone();
        config.cwd = cwd.clone();
        config.workspace_preset = workspace_preset.clone();
        if let Some(ref system_prompt) = req.system_prompt {
            config.system_prompt = Some(system_prompt.clone());
        }
        if let Some(trust_override) = req.trust_override {
            config.trust_override = Some(trust_override);
        }
        for mcp in &req.ephemeral_mcp_servers {
            config.ephemeral_mcp_servers.push(mcp.clone());
        }
        for ext in &req.extensions {
            let ext_str = ext.to_string_lossy().into_owned();
            if !config.extensions.contains(&ext_str) {
                config.extensions.push(ext_str);
            }
        }

        let (connection, rpc_sender, rpc_receiver) = RpcConnection::channel_pair();
        let rpc_ui = connection.ui_bridge();
        let permissions = self.build_permission_controller(&config, None, Arc::clone(&rpc_ui));
        let open_opts = OpenSessionOptions {
            generation_overlay: self
                .background
                .as_ref()
                .map(|bg| bg.generation_overlay(&config))
                .unwrap_or_default(),
        };
        let manager =
            self.build_session_manager(config, Arc::clone(&rpc_ui), Arc::clone(&permissions));

        let session = manager
            .open_session(&jsonl_path, open_opts)
            .await
            .map_err(|err| MuxError::Storage(err.to_string()))?;

        let local_overrides = LocalSessionOverrides::from_subscribe_request(&req);
        let entry = self
            .spawn_hosted_entry(
                manager,
                session,
                session_kind,
                false,
                parent_session_id,
                cwd,
                workspace_preset,
                Some(jsonl_path),
                local_overrides,
                connection,
                rpc_sender,
                rpc_receiver,
                rpc_ui,
                permissions,
            )
            .await;
        self.sessions
            .write()
            .await
            .insert(entry.session_id.clone(), Arc::clone(&entry));
        self.live_count.fetch_add(1, Ordering::AcqRel);
        self.bump_change_generation();
        self.ensure_sweeper_started();
        Ok(entry)
    }

    pub async fn takeover_background_session(
        &self,
        session_id: &str,
        trust: &TransportTrust,
    ) -> Result<Arc<InteractiveSessionEntry>, MuxError> {
        let trimmed = session_id.trim();
        let allowed_roots = trust.allowed_roots();
        if !allowed_roots.is_empty() {
            self.ensure_session_allowed(trimmed, allowed_roots, false)
                .await?;
        }
        let Some(ref bg) = self.background else {
            return Err(MuxError::InvalidInput(
                "no background daemon runner attached to take over from".to_owned(),
            ));
        };
        let release = bg.release_background_lease(trimmed).await?;
        self.open_or_get_session(
            SubscribeMuxSessionRequest::for_id(release.session_jsonl_path.to_string_lossy()),
            trust,
        )
        .await
    }

    pub async fn release_session(&self, session_id: &str) -> bool {
        if let Some(entry) = self.sessions.write().await.remove(session_id) {
            self.live_count.fetch_sub(1, Ordering::AcqRel);
            entry.shutdown("released").await;
            true
        } else {
            false
        }
    }

    /// Lists persistent Sidecar threads associated with `parent_session_id` across SQLite
    /// `isolated_parent_key` rows, legacy `sidecar-sessions/*.jsonl` files, and live memory.
    pub async fn list_sidecars(
        &self,
        parent_session_id: &str,
    ) -> Result<Vec<UnifiedSessionSummary>, MuxError> {
        let parent = parent_session_id.trim();
        if parent.is_empty() {
            return Err(MuxError::InvalidInput(
                "parentSessionId must not be empty".to_owned(),
            ));
        }

        let sql_children = if let Some(ref repo) = self.sqlite_repo
            && let Ok(children) = repo.list_isolated_children(parent).await
        {
            children
        } else {
            Vec::new()
        };
        let live_sidecars: Vec<Arc<InteractiveSessionEntry>> = {
            let map = self.sessions.read().await;
            map.values()
                .filter(|entry| {
                    entry.session_kind == SessionKind::Sidecar
                        && entry.parent_session_id.as_deref() == Some(parent)
                })
                .cloned()
                .collect()
        };

        let parent_owned = parent.to_owned();
        let fs_ctx = self.blocking_fs_context();
        let now_ms = pi_core::time::unix_timestamp_ms();
        run_blocking_mux("list sidecars", move || {
            let mut by_id: HashMap<String, UnifiedSessionSummary> = HashMap::new();
            let mut worktree_cache: HashMap<PathBuf, bool> = HashMap::new();

            // 1. Persisted SQLite isolated children (sidecars only; never subagents).
            for sum in sql_children {
                let parsed_meta = sum
                    .metadata
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
                let kind_str = parsed_meta
                    .as_ref()
                    .and_then(|v| v.get("pi-rs.session-kind"))
                    .and_then(Value::as_str);
                if kind_str == Some("subagent") {
                    continue;
                }
                let unified = fs_ctx.summary_from_sqlite_row(&sum, &mut worktree_cache);
                if kind_str != Some("sidecar")
                    && is_subagent_first_message(unified.first_user_message.as_deref())
                {
                    continue;
                }
                by_id.insert(unified.session_id.clone(), unified);
            }

            // 2. Legacy `<agent_dir>/sidecar-sessions/*.jsonl` and `<agent_dir>/daemon/sidecar-sessions/*.jsonl`.
            for root in [
                &fs_ctx.sidecar_sessions_dir,
                &fs_ctx.legacy_daemon_sidecar_dir,
            ] {
                for path in discover_jsonl_files(root) {
                    let Ok(meta) = jsonl_metadata(&path) else {
                        continue;
                    };
                    if by_id.contains_key(&meta.id) {
                        continue;
                    }
                    let parsed_meta = meta
                        .metadata
                        .as_deref()
                        .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
                    let meta_parent = meta
                        .parent_session_id
                        .as_deref()
                        .filter(|s| !s.trim().is_empty())
                        .or_else(|| {
                            parsed_meta
                                .as_ref()
                                .and_then(|v| v.get("pi-rs.parent-session-id"))
                                .and_then(Value::as_str)
                        });
                    if meta_parent != Some(parent_owned.as_str()) {
                        continue;
                    }
                    let cwd = meta.cwd.clone().unwrap_or_else(|| fs_ctx.base_cwd.clone());
                    let updated_at_ms = file_mtime_ms(&path).unwrap_or(meta.created_at);
                    let preview = fs_ctx.cached_jsonl_preview(&path);
                    let size_bytes = fs::metadata(&path).ok().map(|m| m.len());
                    let is_wt = is_worktree_cached(&mut worktree_cache, &cwd);
                    by_id.insert(
                        meta.id.clone(),
                        UnifiedSessionSummary {
                            session_id: meta.id,
                            profile: SessionProfile::Interactive,
                            cwd,
                            title: preview.name,
                            first_user_message: preview.first_user_message,
                            workspace_preset: preview.workspace_preset,
                            branch: None,
                            jsonl_path: Some(path),
                            is_running: false,
                            in_memory: false,
                            active_subscribers: 0,
                            pending_approvals: 0,
                            updated_at_ms,
                            message_count: None,
                            size_bytes,
                            storage_kind: Some("jsonl".to_owned()),
                            is_worktree: Some(is_wt),
                        },
                    );
                }
            }

            // 3. Live in-memory sidecar sessions.
            for entry in live_sidecars {
                let existing = by_id.get(&entry.session_id);
                let pending = entry.rpc_ui.pending_requests_snapshot();
                let updated_at_ms = entry
                    .jsonl_path
                    .as_deref()
                    .and_then(file_mtime_ms)
                    .unwrap_or(now_ms);
                let title = entry
                    .session
                    .snapshot()
                    .name
                    .map(|raw| raw.trim().to_owned())
                    .filter(|s| !s.is_empty())
                    .or_else(|| existing.and_then(|item| item.title.clone()));
                let first_user_message = existing
                    .and_then(|item| item.first_user_message.clone())
                    .or_else(|| preview::first_user_message_from_session(&entry.session));
                let storage_kind = if entry.jsonl_path.is_some() {
                    "jsonl"
                } else {
                    "sqlite"
                };
                let is_wt = is_worktree_cached(&mut worktree_cache, &entry.cwd);
                by_id.insert(
                    entry.session_id.clone(),
                    UnifiedSessionSummary {
                        session_id: entry.session_id.clone(),
                        profile: SessionProfile::Interactive,
                        cwd: entry.cwd.clone(),
                        title,
                        first_user_message,
                        workspace_preset: entry.workspace_preset.clone(),
                        branch: None,
                        jsonl_path: entry.jsonl_path.clone(),
                        is_running: !entry.is_idle(),
                        in_memory: true,
                        active_subscribers: entry.active_subscribers(),
                        pending_approvals: pending.permissions.len() + pending.extension_ui.len(),
                        updated_at_ms,
                        message_count: existing.and_then(|e| e.message_count),
                        size_bytes: existing.and_then(|e| e.size_bytes),
                        storage_kind: Some(storage_kind.to_owned()),
                        is_worktree: Some(is_wt),
                    },
                );
            }

            let mut list: Vec<UnifiedSessionSummary> = by_id.into_values().collect();
            list.sort_by(|a, b| {
                b.updated_at_ms
                    .cmp(&a.updated_at_ms)
                    .then_with(|| a.session_id.cmp(&b.session_id))
            });
            Ok(list)
        })
        .await
    }

    /// Promotes an isolated Sidecar session (`sessionKind: "sidecar"`) into a top-level main
    /// session (either clearing `isolated_parent_key` in `sessions.db` or moving a legacy `.jsonl`).
    pub async fn promote_sidecar_session(
        &self,
        session_id: &str,
    ) -> Result<PromoteSidecarResult, MuxError> {
        let _guard = self.open_lock.lock().await;
        let trimmed = session_id.trim();
        if trimmed.is_empty() {
            return Err(MuxError::InvalidInput(
                "session id must not be empty".to_owned(),
            ));
        }

        // Inspect live entry without dropping it until we know whether it is SQLite- or JSONL-backed.
        let (live_jsonl_path, cwd_hint, live_ephemeral, live_is_sqlite) = {
            let guard = self.sessions.read().await;
            if let Some(entry) = guard.get(trimmed) {
                (
                    entry.jsonl_path.clone(),
                    Some(entry.cwd.clone()),
                    entry.ephemeral,
                    entry.jsonl_path.is_none() && !entry.ephemeral,
                )
            } else {
                (None, None, false, false)
            }
        };

        if live_ephemeral {
            return Err(MuxError::InvalidInput(format!(
                "sidecar session `{trimmed}` has no persisted journal to promote yet"
            )));
        }

        // 1. SQLite sidecar promotion path.
        if let Some(ref repo) = self.sqlite_repo {
            let in_sqlite = repo
                .find_by_id_including_isolated(trimmed)
                .await
                .map_err(|err| MuxError::Storage(err.to_string()))?
                .is_some();
            if in_sqlite || live_is_sqlite {
                let unmaterialized_header = if live_is_sqlite && !in_sqlite {
                    self.sessions
                        .read()
                        .await
                        .get(trimmed)
                        .and_then(|entry| entry.session().history().shared_document().ok())
                        .map(|doc| doc.header.clone())
                } else {
                    None
                };
                if let Some(entry) = self.sessions.write().await.remove(trimmed) {
                    self.live_count.fetch_sub(1, Ordering::AcqRel);
                    entry.shutdown("session_promoted").await;
                }
                if let Some(header) = unmaterialized_header {
                    repo.insert_header_as_main(&header)
                        .await
                        .map_err(|err| MuxError::Storage(err.to_string()))?;
                } else {
                    let promoted = repo
                        .promote_isolated(trimmed)
                        .await
                        .map_err(|err| MuxError::Storage(err.to_string()))?;
                    if !promoted {
                        return Err(MuxError::InvalidInput(format!(
                            "sidecar session `{trimmed}` has no persisted journal to promote yet"
                        )));
                    }
                }
                self.bump_change_generation();
                return Ok(PromoteSidecarResult {
                    session_id: trimmed.to_owned(),
                    session_kind: SessionKind::Main,
                    jsonl_path: None,
                });
            }
        }

        // 2. Legacy `.jsonl` sidecar promotion path.
        let src_path = match live_jsonl_path {
            Some(p) => p,
            None => self.resolve_session_jsonl_path(trimmed)?,
        };
        if !src_path.is_file() {
            return Err(MuxError::InvalidInput(format!(
                "sidecar session `{trimmed}` has no persisted journal to promote yet"
            )));
        }

        if let Some(entry) = self.sessions.write().await.remove(trimmed) {
            self.live_count.fetch_sub(1, Ordering::AcqRel);
            entry.shutdown("session_promoted").await;
        }

        let canonical_main_root =
            fs::canonicalize(&self.sessions_dir).unwrap_or_else(|_| self.sessions_dir.clone());
        let canonical_src = fs::canonicalize(&src_path).unwrap_or_else(|_| src_path.clone());
        if canonical_src.starts_with(&canonical_main_root) {
            rewrite_session_kind_metadata(&canonical_src, SessionKind::Main)?;
            if let Some(ref repo) = self.sqlite_repo {
                let _ = repo.sync_jsonl_file(&canonical_src);
            }
            self.bump_change_generation();
            return Ok(PromoteSidecarResult {
                session_id: trimmed.to_owned(),
                session_kind: SessionKind::Main,
                jsonl_path: Some(canonical_src),
            });
        }

        let meta = jsonl_metadata(&src_path).map_err(|err| MuxError::Storage(err.to_string()))?;
        let cwd = meta
            .cwd
            .or(cwd_hint)
            .unwrap_or_else(|| self.base_config.cwd.clone());
        let target_template = JsonlSessionRepo::new(&self.sessions_dir)
            .allocate_new(&cwd)
            .map_err(|err| MuxError::Storage(err.to_string()))?;
        let dest_dir = target_template.path.parent().unwrap_or(&self.sessions_dir);
        fs::create_dir_all(dest_dir)?;
        let file_name = src_path
            .file_name()
            .ok_or_else(|| MuxError::InvalidInput("invalid sidecar jsonl filename".to_owned()))?;
        let mut dest_path = dest_dir.join(file_name);
        if dest_path.exists() {
            let stem = src_path
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or("sidecar");
            let suffix = Uuid::new_v4().simple().to_string();
            dest_path = dest_dir.join(format!("{stem}-promoted-{}.jsonl", &suffix[..8]));
        }

        if fs::rename(&src_path, &dest_path).is_err() {
            fs::copy(&src_path, &dest_path)?;
            let _ = fs::remove_file(&src_path);
        }
        rewrite_session_kind_metadata(&dest_path, SessionKind::Main)?;
        if let Some(ref repo) = self.sqlite_repo {
            let _ = repo.sync_jsonl_file(&dest_path);
        }
        self.preview_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&src_path);
        self.bump_change_generation();

        Ok(PromoteSidecarResult {
            session_id: trimmed.to_owned(),
            session_kind: SessionKind::Main,
            jsonl_path: Some(dest_path),
        })
    }

    pub async fn delete_session(&self, session_id: &str) -> Result<bool, MuxError> {
        let _guard = self.open_lock.lock().await;
        let trimmed = session_id.trim();
        let mut path_to_remove: Option<PathBuf> = None;
        let mut had_live_entry = false;

        if let Some(entry) = self.sessions.write().await.remove(trimmed) {
            self.live_count.fetch_sub(1, Ordering::AcqRel);
            had_live_entry = true;
            path_to_remove = entry.jsonl_path.clone();
            entry.shutdown("session_deleted").await;
        }
        if let Some(ref bg) = self.background
            && let Ok(release) = bg.release_background_lease(trimmed).await
        {
            had_live_entry = true;
            path_to_remove = Some(release.session_jsonl_path);
        }
        if path_to_remove.is_none()
            && let Ok(found) = self.resolve_session_jsonl_path(trimmed)
        {
            path_to_remove = Some(found);
        }

        if let Some(ref path) = path_to_remove {
            self.preview_cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(path);
        }

        let mut deleted_any = had_live_entry;
        if let Some(ref repo) = self.sqlite_repo {
            match repo.delete(trimmed).await {
                Ok(true) => deleted_any = true,
                Ok(false) => {}
                Err(err) => {
                    return Err(MuxError::Storage(format!(
                        "SQLite session delete failed for `{trimmed}`: {err}"
                    )));
                }
            }
        }
        if let Some(path) = path_to_remove
            && path.exists()
        {
            fs::remove_file(&path)?;
            deleted_any = true;
        }
        if deleted_any {
            self.bump_change_generation();
        }
        Ok(deleted_any)
    }

    pub async fn get_session_summary(
        &self,
        session_id: &str,
        now_ms: i64,
    ) -> Result<Option<UnifiedSessionSummary>, MuxError> {
        let trimmed = session_id.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }
        if let Some(entry) = self.get_live_session(trimmed).await {
            let pending = entry.rpc_ui.pending_requests_snapshot();
            let updated_at_ms = entry
                .jsonl_path
                .as_deref()
                .and_then(file_mtime_ms)
                .unwrap_or(now_ms);
            let title = entry
                .session
                .snapshot()
                .name
                .map(|raw| raw.trim().to_owned())
                .filter(|s| !s.is_empty());
            let (first_user, msg_count, size_bytes) = entry
                .session
                .history()
                .shared_document()
                .ok()
                .map(|doc| {
                    let (first, count, bytes) = preview::extract_doc_preview_and_stats(&doc);
                    (first, Some(count), Some(bytes))
                })
                .unwrap_or_else(|| {
                    (
                        preview::first_user_message_from_session(&entry.session),
                        None,
                        None,
                    )
                });
            let storage_kind = if entry.jsonl_path.is_some() {
                "jsonl"
            } else {
                "sqlite"
            };
            return Ok(Some(UnifiedSessionSummary {
                session_id: entry.session_id.clone(),
                profile: SessionProfile::Interactive,
                cwd: entry.cwd.clone(),
                title,
                first_user_message: first_user,
                workspace_preset: entry.workspace_preset.clone(),
                branch: None,
                jsonl_path: entry.jsonl_path.clone(),
                is_running: !entry.is_idle(),
                in_memory: true,
                active_subscribers: entry.active_subscribers(),
                pending_approvals: pending.permissions.len() + pending.extension_ui.len(),
                updated_at_ms,
                message_count: msg_count,
                size_bytes,
                storage_kind: Some(storage_kind.to_owned()),
                is_worktree: Some(preview::is_git_worktree_dir(&entry.cwd)),
            }));
        }

        if let Some(ref bg) = self.background
            && let Ok(bg_sessions) = bg.list_background_sessions(now_ms).await
            && let Some(item) = bg_sessions.into_iter().find(|s| s.session_id == trimmed)
        {
            let fs_ctx = self.blocking_fs_context();
            return run_blocking_mux("background session summary", move || {
                let preview = fs_ctx.cached_jsonl_preview(&item.session_jsonl_path);
                let bg_cwd = item.worktree_path.unwrap_or(item.cwd);
                let is_wt = preview::is_git_worktree_dir(&bg_cwd);
                Ok(Some(UnifiedSessionSummary {
                    session_id: item.session_id,
                    profile: SessionProfile::Background,
                    cwd: bg_cwd,
                    title: preview.name,
                    first_user_message: preview.first_user_message,
                    workspace_preset: item.workspace.or(preview.workspace_preset),
                    branch: item.branch,
                    jsonl_path: Some(item.session_jsonl_path),
                    is_running: item.is_running,
                    in_memory: item.in_memory,
                    active_subscribers: 0,
                    pending_approvals: item.pending_approvals,
                    updated_at_ms: item.updated_at_ms,
                    message_count: None,
                    size_bytes: None,
                    storage_kind: Some("jsonl".to_owned()),
                    is_worktree: Some(is_wt),
                }))
            })
            .await;
        }

        if let Some(ref repo) = self.sqlite_repo
            && let Ok(Some((sum, _))) = repo.find_by_id_including_isolated(trimmed).await
        {
            let fs_ctx = self.blocking_fs_context();
            return run_blocking_mux("sqlite session summary", move || {
                let mut wt_cache = HashMap::new();
                Ok(Some(fs_ctx.summary_from_sqlite_row(&sum, &mut wt_cache)))
            })
            .await;
        }

        let target_owned = trimmed.to_owned();
        let fs_ctx = self.blocking_fs_context();
        run_blocking_mux("jsonl session summary", move || {
            if let Ok(path) = fs_ctx.resolve_session_jsonl_path(&target_owned)
                && let Ok(meta) = jsonl_metadata(&path)
            {
                let cwd = meta.cwd.clone().unwrap_or_else(|| fs_ctx.base_cwd.clone());
                let updated_at_ms = file_mtime_ms(&path).unwrap_or(meta.created_at);
                let preview = fs_ctx.cached_jsonl_preview(&path);
                let size_bytes = fs::metadata(&path).ok().map(|m| m.len());
                let is_wt = preview::is_git_worktree_dir(&cwd);
                return Ok(Some(UnifiedSessionSummary {
                    session_id: meta.id,
                    profile: SessionProfile::Interactive,
                    cwd,
                    title: preview.name,
                    first_user_message: preview.first_user_message,
                    workspace_preset: preview.workspace_preset,
                    branch: None,
                    jsonl_path: Some(path),
                    is_running: false,
                    in_memory: false,
                    active_subscribers: 0,
                    pending_approvals: 0,
                    updated_at_ms,
                    message_count: None,
                    size_bytes,
                    storage_kind: Some("jsonl".to_owned()),
                    is_worktree: Some(is_wt),
                }));
            }
            Ok(None)
        })
        .await
    }

    pub async fn rename_session_cold_or_live(
        &self,
        session_id: &str,
        name: &str,
    ) -> Result<(), MuxError> {
        let trimmed_id = session_id.trim();
        if trimmed_id.is_empty() {
            return Err(MuxError::InvalidInput(
                "session id must not be empty".to_owned(),
            ));
        }
        let normalized_name = name.trim();
        if let Some(entry) = self.get_live_session(trimmed_id).await {
            let resp = entry
                .send_rpc_command(
                    json!({ "type": "set_session_name", "name": normalized_name }),
                    INTERNAL_RPC_TIMEOUT,
                )
                .await?;
            if resp.get("success").and_then(Value::as_bool) == Some(false) {
                let msg = resp
                    .get("error")
                    .and_then(Value::as_str)
                    .unwrap_or("set_session_name failed");
                return Err(MuxError::InvalidInput(msg.to_owned()));
            }
            return Ok(());
        }

        let _guard = self.open_lock.lock().await;
        if let Some(ref repo) = self.sqlite_repo {
            match repo.open(trimmed_id).await {
                Ok(opened) => {
                    let store =
                        SessionStore::from_opened(opened, tokio::runtime::Handle::current())
                            .map_err(|err| MuxError::Storage(err.to_string()))?;
                    let opt_name =
                        (!normalized_name.is_empty()).then(|| normalized_name.to_owned());
                    store
                        .set_name_with_entry(opt_name)
                        .await
                        .map_err(|err| MuxError::Storage(err.to_string()))?;
                    return Ok(());
                }
                Err(pi::HistoryError::NotFound(_)) => {}
                Err(other) => {
                    return Err(self.map_sqlite_open_error(trimmed_id, other));
                }
            }
        }

        Err(MuxError::NotFound(format!(
            "session `{trimmed_id}` not found"
        )))
    }

    pub async fn search_sessions(
        &self,
        req: InteractiveSessionSearchRequest,
        confinement: SessionQueryConfinement<'_>,
    ) -> Result<InteractiveSessionSearchResponse, MuxError> {
        const MAX_SEARCH_REGEX_SIZE_BYTES: usize = 10 * 1024 * 1024;
        const GLOBAL_MAX_MATCHES: usize = 2_000;

        let query = req.query.trim();
        if query.is_empty() {
            return Err(MuxError::InvalidInput(
                "search query must not be empty".to_owned(),
            ));
        }
        let limit = if req.limit == 0 { 50 } else { req.limit };
        let max_lines = if req.max_lines_per_session == 0 {
            5
        } else {
            req.max_lines_per_session
        };
        let compiled_regex = if req.regex {
            Some(
                regex::RegexBuilder::new(query)
                    .case_insensitive(!req.case_sensitive)
                    .size_limit(MAX_SEARCH_REGEX_SIZE_BYTES)
                    .dfa_size_limit(MAX_SEARCH_REGEX_SIZE_BYTES)
                    .build()
                    .map_err(|e| MuxError::InvalidInput(format!("invalid regex `{query}`: {e}")))?,
            )
        } else {
            None
        };
        let needle_lower = if req.case_sensitive {
            query.to_owned()
        } else {
            query.to_lowercase()
        };
        let want_interactive = confinement
            .profile
            .is_none_or(|p| p == SessionProfile::Interactive);
        let want_background = confinement
            .profile
            .is_none_or(|p| p == SessionProfile::Background);
        let role_filter = req.role.as_deref().map(str::to_ascii_lowercase);
        let allowed_owned = confinement.allowed_roots.to_vec();
        let requested_workspaces = req.workspaces.clone();

        struct SearchCandidate {
            session_id: String,
            cwd: PathBuf,
            updated_at_ms: i64,
            jsonl_path: Option<PathBuf>,
            title_hint: Option<String>,
            live: Option<Arc<InteractiveSessionEntry>>,
        }

        let now_ms = pi_core::time::unix_timestamp_ms();
        let live_main_entries: Vec<Arc<InteractiveSessionEntry>> = {
            let map = self.sessions.read().await;
            map.values()
                .filter(|entry| entry.session_kind != SessionKind::Sidecar && !entry.ephemeral)
                .cloned()
                .collect()
        };
        let bg_sessions = if let Some(ref bg) = self.background {
            bg.list_background_sessions(now_ms)
                .await
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        let sql_summaries = if want_interactive
            && let Some(ref repo) = self.sqlite_repo
            && let Ok(list) = repo.list().await
        {
            list
        } else {
            Vec::new()
        };

        let fs_ctx = self.blocking_fs_context();
        let candidates = run_blocking_mux("search candidates discovery", move || {
            let mut canonical_cache: HashMap<PathBuf, PathBuf> = HashMap::new();
            let canonical_workspaces: Vec<PathBuf> = requested_workspaces
                .iter()
                .map(|ws| canonicalize_cached(&mut canonical_cache, ws))
                .collect();
            let canonical_allowed = if allowed_owned.is_empty() {
                Vec::new()
            } else {
                confinement::canonicalize_allowed_roots(&allowed_owned)
            };
            let mut matches_workspace = |cwd: &Path| -> bool {
                if canonical_workspaces.is_empty() {
                    return true;
                }
                let canon = canonicalize_cached(&mut canonical_cache, cwd);
                canonical_workspaces.iter().any(|ws| ws == &canon)
            };

            let live_main_ids: std::collections::HashSet<&str> = live_main_entries
                .iter()
                .map(|entry| entry.session_id.as_str())
                .collect();
            let bg_by_id: HashMap<&str, &BackgroundSessionSummary> = bg_sessions
                .iter()
                .map(|s| (s.session_id.as_str(), s))
                .collect();
            let is_unclaimed_background =
                |id: &str| bg_by_id.contains_key(id) && !live_main_ids.contains(id);

            let mut candidates_by_id: HashMap<String, SearchCandidate> = HashMap::new();

            if want_interactive {
                for sum in sql_summaries {
                    if is_unclaimed_background(sum.id.as_str())
                        || live_main_ids.contains(sum.id.as_str())
                    {
                        continue;
                    }
                    let parsed_meta = sum
                        .metadata
                        .as_deref()
                        .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
                    if is_non_main_session_metadata(
                        parsed_meta.as_ref(),
                        sum.storage_key.as_deref(),
                    ) {
                        continue;
                    }
                    if fs_ctx
                        .validate_sqlite_summary_allowed(&sum, &allowed_owned, &canonical_allowed)
                        .is_err()
                    {
                        continue;
                    }
                    let cwd = preview::extract_summary_cwd(&sum)
                        .map(PathBuf::from)
                        .unwrap_or_else(|| fs_ctx.base_cwd.clone());
                    if !matches_workspace(&cwd) {
                        continue;
                    }
                    candidates_by_id.insert(
                        sum.id.clone(),
                        SearchCandidate {
                            session_id: sum.id,
                            cwd,
                            updated_at_ms: sum.modified_at as i64,
                            jsonl_path: None,
                            title_hint: None,
                            live: None,
                        },
                    );
                }

                for path in discover_jsonl_files(&fs_ctx.sessions_dir) {
                    let Ok(meta) = jsonl_metadata(&path) else {
                        continue;
                    };
                    if is_unclaimed_background(meta.id.as_str())
                        || live_main_ids.contains(meta.id.as_str())
                        || candidates_by_id.contains_key(&meta.id)
                    {
                        continue;
                    }
                    let parsed_meta = meta
                        .metadata
                        .as_deref()
                        .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
                    if is_non_main_session_metadata(parsed_meta.as_ref(), None) {
                        continue;
                    }
                    if fs_ctx
                        .validate_jsonl_meta_allowed(&meta, &allowed_owned, &canonical_allowed)
                        .is_err()
                    {
                        continue;
                    }
                    let cwd = meta.cwd.clone().unwrap_or_else(|| fs_ctx.base_cwd.clone());
                    if !matches_workspace(&cwd) {
                        continue;
                    }
                    let updated_at_ms = file_mtime_ms(&path).unwrap_or(meta.created_at);
                    let preview = fs_ctx.cached_jsonl_preview(&path);
                    if is_subagent_first_message(preview.first_user_message.as_deref()) {
                        continue;
                    }
                    candidates_by_id.insert(
                        meta.id.clone(),
                        SearchCandidate {
                            session_id: meta.id,
                            cwd,
                            updated_at_ms,
                            jsonl_path: Some(path),
                            title_hint: preview.name.or(preview.first_user_message),
                            live: None,
                        },
                    );
                }
            }

            if want_background {
                for item in &bg_sessions {
                    if live_main_ids.contains(item.session_id.as_str()) {
                        continue;
                    }
                    if fs_ctx
                        .validate_background_summary_allowed(
                            item,
                            &allowed_owned,
                            &canonical_allowed,
                        )
                        .is_err()
                    {
                        continue;
                    }
                    let bg_cwd = item
                        .worktree_path
                        .clone()
                        .unwrap_or_else(|| item.cwd.clone());
                    if !matches_workspace(&bg_cwd) {
                        continue;
                    }
                    let preview = fs_ctx.cached_jsonl_preview(&item.session_jsonl_path);
                    candidates_by_id.insert(
                        item.session_id.clone(),
                        SearchCandidate {
                            session_id: item.session_id.clone(),
                            cwd: bg_cwd,
                            updated_at_ms: item.updated_at_ms,
                            jsonl_path: Some(item.session_jsonl_path.clone()),
                            title_hint: preview.name.or(preview.first_user_message),
                            live: None,
                        },
                    );
                }
            }

            if want_interactive {
                for entry in &live_main_entries {
                    let bg_item = bg_by_id.get(entry.session_id.as_str()).copied();
                    if fs_ctx
                        .validate_live_entry_allowed(entry, &allowed_owned, &canonical_allowed)
                        .is_err()
                        || bg_item.is_some_and(|bg| {
                            fs_ctx
                                .validate_background_summary_allowed(
                                    bg,
                                    &allowed_owned,
                                    &canonical_allowed,
                                )
                                .is_err()
                        })
                    {
                        candidates_by_id.remove(&entry.session_id);
                        continue;
                    }
                    if !matches_workspace(&entry.cwd) {
                        candidates_by_id.remove(&entry.session_id);
                        continue;
                    }
                    let updated_at_ms = entry
                        .jsonl_path
                        .as_deref()
                        .and_then(file_mtime_ms)
                        .unwrap_or(now_ms);
                    let title_hint = entry
                        .session
                        .snapshot()
                        .name
                        .map(|s| s.trim().to_owned())
                        .filter(|s| !s.is_empty())
                        .or_else(|| {
                            bg_item.and_then(|bg| {
                                let p = fs_ctx.cached_jsonl_preview(&bg.session_jsonl_path);
                                p.name.or(p.first_user_message)
                            })
                        });
                    candidates_by_id.insert(
                        entry.session_id.clone(),
                        SearchCandidate {
                            session_id: entry.session_id.clone(),
                            cwd: entry.cwd.clone(),
                            updated_at_ms,
                            jsonl_path: entry.jsonl_path.clone(),
                            title_hint,
                            live: Some(Arc::clone(entry)),
                        },
                    );
                }
            }

            let mut candidates: Vec<SearchCandidate> = candidates_by_id.into_values().collect();
            candidates.sort_by(|a, b| {
                b.updated_at_ms
                    .cmp(&a.updated_at_ms)
                    .then_with(|| a.session_id.cmp(&b.session_id))
            });
            Ok(candidates)
        })
        .await?;

        let mut sessions_out = Vec::new();
        let mut total_matches = 0usize;
        let mut truncated = false;

        for cand in candidates {
            let doc_opt = if let Some(ref live) = cand.live {
                live.session.history().shared_document().ok()
            } else if let Some(ref repo) = self.sqlite_repo
                && cand.jsonl_path.is_none()
                && let Ok(doc) = repo.read_document(&cand.session_id).await
            {
                Some(Arc::new(doc))
            } else if let Some(path) = cand.jsonl_path {
                run_blocking_mux("search jsonl read", move || {
                    Ok(pi_session_store::read_jsonl(&path).ok().map(Arc::new))
                })
                .await?
            } else {
                None
            };
            let Some(doc) = doc_opt else {
                continue;
            };

            let doc_title = cand.title_hint.or_else(|| {
                doc.name
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned)
                    .or_else(|| preview::extract_doc_preview_and_stats(&doc).0)
            });

            let mut hits = Vec::new();
            let mut hit_cap_reached = false;
            for rec in &doc.entries {
                let SessionEntry::Message(m) = rec.entry.as_ref() else {
                    continue;
                };
                let Some(std_msg) = m.message.as_standard() else {
                    continue;
                };
                let (role, text) = match std_msg {
                    Message::User(u) => (
                        "user",
                        u.content
                            .iter()
                            .filter_map(|b| match b {
                                ContentBlock::Text(t) => Some(t.text.as_str()),
                                _ => None,
                            })
                            .collect::<Vec<_>>()
                            .join("\n"),
                    ),
                    Message::Assistant(a) => (
                        "assistant",
                        a.content
                            .iter()
                            .filter_map(|b| match b {
                                ContentBlock::Text(t) => Some(t.text.as_str()),
                                _ => None,
                            })
                            .collect::<Vec<_>>()
                            .join("\n"),
                    ),
                    _ => continue,
                };
                if let Some(ref want_role) = role_filter
                    && want_role != "any"
                    && want_role != role
                {
                    continue;
                }
                for line in text.lines() {
                    let matched_span = if let Some(ref re) = compiled_regex {
                        re.find(line).map(|m| (m.start(), m.end()))
                    } else if req.case_sensitive {
                        line.find(&needle_lower)
                            .map(|start| (start, start + needle_lower.len()))
                    } else {
                        preview::find_case_insensitive_span(line, &needle_lower)
                    };
                    if let Some((match_start, match_end)) = matched_span {
                        if hits.len() >= max_lines
                            || total_matches >= GLOBAL_MAX_MATCHES
                            || sessions_out.len() >= limit
                        {
                            truncated = true;
                            hit_cap_reached = true;
                            break;
                        }
                        let (excerpt, adj_start, adj_end) =
                            preview::clip_search_excerpt(line, match_start, match_end, 160);
                        hits.push(InteractiveSessionSearchHit {
                            role: role.to_owned(),
                            text: excerpt,
                            match_start: adj_start,
                            match_end: adj_end,
                        });
                        total_matches += 1;
                    }
                }
                if hit_cap_reached {
                    break;
                }
            }

            if !hits.is_empty() {
                sessions_out.push(InteractiveSessionSearchSessionHits {
                    session_id: cand.session_id,
                    cwd: cand.cwd,
                    title: doc_title,
                    updated_at_ms: cand.updated_at_ms,
                    hits,
                });
            }
            if truncated && (total_matches >= GLOBAL_MAX_MATCHES || sessions_out.len() >= limit) {
                break;
            }
        }

        Ok(InteractiveSessionSearchResponse {
            sessions: sessions_out,
            matches: total_matches,
            truncated,
        })
    }

    pub async fn fork_or_clone_session(
        &self,
        source_session_id: &str,
        entry_id: Option<&str>,
        extra_extensions: &[PathBuf],
        trust: &TransportTrust,
    ) -> Result<ForkOrCloneResult, MuxError> {
        let mut sub_req = SubscribeMuxSessionRequest::for_id(source_session_id);
        sub_req.extensions = extra_extensions.to_vec();
        let source_entry = self.open_or_get_session(sub_req, trust).await?;

        let (target_entry_id, position, selected_text) = match entry_id {
            Some(eid) => {
                let text = source_entry
                    .session()
                    .history()
                    .get_entry(eid)
                    .and_then(|rec| preview::user_entry_text(&rec));
                (eid.to_owned(), ForkPosition::Before, text)
            }
            None => {
                let leaf = source_entry.session().history().leaf_id().ok_or_else(|| {
                    MuxError::InvalidInput(
                        "Cannot clone session: no current entry selected".to_owned(),
                    )
                })?;
                (leaf, ForkPosition::At, None)
            }
        };

        let Some(ref repo) = self.sqlite_repo else {
            return Err(MuxError::Storage(
                "SQLite session repository unavailable for multi-client fork/clone".to_owned(),
            ));
        };

        let doc = source_entry
            .session()
            .history()
            .shared_document()
            .map_err(|err| MuxError::Storage(err.to_string()))?;
        let new_id = Uuid::now_v7().to_string();
        let mut target_header = pi::session::SessionHeader::new(new_id);
        target_header.parent_session_id = Some(source_entry.session_id.clone());
        target_header
            .set_cwd(&source_entry.cwd)
            .map_err(|err| MuxError::InvalidInput(err.to_string()))?;
        if let Some(ref meta) = doc.header.metadata {
            if let Ok(mut meta_val) = serde_json::from_str::<Value>(meta.get())
                && let Some(obj) = meta_val.as_object_mut()
                && obj
                    .get("pi.coding-agent.parentSession")
                    .and_then(Value::as_str)
                    .is_some_and(|p| p.ends_with(".jsonl"))
            {
                obj.remove("pi.coding-agent.parentSession");
                if !obj.is_empty()
                    && let Ok(raw) = RawValue::from_string(meta_val.to_string())
                {
                    target_header.metadata = Some(Arc::from(raw));
                }
            } else {
                target_header.metadata = Some(Arc::clone(meta));
            }
        }

        let prepared = source_entry
            .session()
            .history()
            .prepare_fork(
                target_header,
                &ForkOptions::Branch {
                    entry_id: Some(target_entry_id),
                    position: Some(position),
                },
            )
            .map_err(|err| MuxError::InvalidInput(err.to_string()))?;

        let staged = repo
            .fork(prepared)
            .await
            .map_err(|err| MuxError::Storage(err.to_string()))?;
        let opened_fork = staged.commit();

        let mut config = self.base_config.clone();
        config.cwd = source_entry.cwd().to_path_buf();
        config.workspace_preset = source_entry.workspace_preset().map(ToOwned::to_owned);
        for ext in extra_extensions {
            let ext_str = ext.to_string_lossy().into_owned();
            if !config.extensions.contains(&ext_str) {
                config.extensions.push(ext_str);
            }
        }
        let (connection, rpc_sender, rpc_receiver) = RpcConnection::channel_pair();
        let rpc_ui = connection.ui_bridge();
        let permissions = self.build_permission_controller(&config, None, Arc::clone(&rpc_ui));
        let open_opts = OpenSessionOptions {
            generation_overlay: self
                .background
                .as_ref()
                .map(|bg| bg.generation_overlay(&config))
                .unwrap_or_default(),
        };
        let manager =
            self.build_session_manager(config, Arc::clone(&rpc_ui), Arc::clone(&permissions));
        let new_session = manager
            .open_session(SessionSource::Opened(opened_fork), open_opts)
            .await
            .map_err(|err| MuxError::Storage(err.to_string()))?;

        let fork_overrides = LocalSessionOverrides {
            extensions: extra_extensions.to_vec(),
            ..Default::default()
        };
        let new_entry = self
            .spawn_hosted_entry(
                manager,
                new_session,
                SessionKind::Main,
                false,
                Some(source_entry.session_id.clone()),
                source_entry.cwd.clone(),
                source_entry.workspace_preset.clone(),
                None,
                fork_overrides,
                connection,
                rpc_sender,
                rpc_receiver,
                rpc_ui,
                permissions,
            )
            .await;
        let fork_id = new_entry.session_id.clone();
        let epoch = new_entry.hub().epoch();
        let seq = new_entry.hub().current_seq();
        self.sessions
            .write()
            .await
            .insert(fork_id.clone(), new_entry);
        self.live_count.fetch_add(1, Ordering::AcqRel);
        self.bump_change_generation();

        Ok(ForkOrCloneResult {
            session_id: fork_id,
            epoch,
            seq,
            text: selected_text,
            cancelled: false,
        })
    }

    /// Lists sessions filtered by optional workspace roots and optional profile.
    pub async fn list_sessions(
        &self,
        workspace_filters: Option<&[PathBuf]>,
        profile: Option<SessionProfile>,
        _include_stats: bool,
    ) -> Result<Vec<UnifiedSessionSummary>, MuxError> {
        let now_ms = pi_core::time::unix_timestamp_ms();
        self.list_unified_sessions_filtered(
            now_ms,
            workspace_filters.unwrap_or(&[]),
            None,
            SessionQueryConfinement::unconfined().with_profile(profile),
        )
        .await
    }

    pub async fn list_unified_sessions(
        &self,
        now_ms: i64,
    ) -> Result<Vec<UnifiedSessionSummary>, MuxError> {
        self.list_unified_sessions_filtered(
            now_ms,
            &[],
            None,
            SessionQueryConfinement::unconfined(),
        )
        .await
    }

    pub async fn list_unified_sessions_filtered(
        &self,
        now_ms: i64,
        workspace_filters: &[PathBuf],
        limit: Option<usize>,
        confinement: SessionQueryConfinement<'_>,
    ) -> Result<Vec<UnifiedSessionSummary>, MuxError> {
        let want_interactive = confinement
            .profile
            .is_none_or(|p| p == SessionProfile::Interactive);
        let want_background = confinement
            .profile
            .is_none_or(|p| p == SessionProfile::Background);

        let live_main_entries: Vec<Arc<InteractiveSessionEntry>> = {
            let map = self.sessions.read().await;
            map.values()
                .filter(|entry| entry.session_kind != SessionKind::Sidecar && !entry.ephemeral)
                .cloned()
                .collect()
        };
        let bg_sessions = if let Some(ref bg) = self.background {
            bg.list_background_sessions(now_ms)
                .await
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        let sql_summaries = if want_interactive
            && let Some(ref repo) = self.sqlite_repo
            && let Ok(list) = repo.list().await
        {
            list
        } else {
            Vec::new()
        };

        let fs_ctx = self.blocking_fs_context();
        let filters_owned = workspace_filters.to_vec();
        let allowed_owned = confinement.allowed_roots.to_vec();
        run_blocking_mux("list unified sessions", move || {
            let mut by_id: HashMap<String, UnifiedSessionSummary> = HashMap::new();
            let mut canonical_cache: HashMap<PathBuf, PathBuf> = HashMap::new();
            let mut worktree_cache: HashMap<PathBuf, bool> = HashMap::new();
            let canonical_filters: Vec<PathBuf> = filters_owned
                .iter()
                .map(|ws| canonicalize_cached(&mut canonical_cache, ws))
                .collect();
            let canonical_allowed = if allowed_owned.is_empty() {
                Vec::new()
            } else {
                confinement::canonicalize_allowed_roots(&allowed_owned)
            };

            let mut matches_ws = |cwd: &Path| -> bool {
                if canonical_filters.is_empty() {
                    return true;
                }
                let canon = canonicalize_cached(&mut canonical_cache, cwd);
                canonical_filters.iter().any(|f| f == &canon)
            };

            let live_main_ids: std::collections::HashSet<&str> = live_main_entries
                .iter()
                .map(|entry| entry.session_id.as_str())
                .collect();
            let bg_by_id: HashMap<&str, &BackgroundSessionSummary> = bg_sessions
                .iter()
                .map(|s| (s.session_id.as_str(), s))
                .collect();
            let is_unclaimed_background =
                |id: &str| bg_by_id.contains_key(id) && !live_main_ids.contains(id);

            // 1. Persisted top-level SQLite sessions (`isolated_parent_key IS NULL`).
            if want_interactive && !sql_summaries.is_empty() {
                let mut filtered_sql: Vec<pi::session::SessionSummary> = sql_summaries
                    .into_iter()
                    .filter(|sum| {
                        if is_unclaimed_background(sum.id.as_str())
                            || live_main_ids.contains(sum.id.as_str())
                        {
                            return false;
                        }
                        let parsed_meta = sum
                            .metadata
                            .as_deref()
                            .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
                        if is_non_main_session_metadata(
                            parsed_meta.as_ref(),
                            sum.storage_key.as_deref(),
                        ) {
                            return false;
                        }
                        if fs_ctx
                            .validate_sqlite_summary_allowed(
                                sum,
                                &allowed_owned,
                                &canonical_allowed,
                            )
                            .is_err()
                        {
                            return false;
                        }
                        let cwd = preview::extract_summary_cwd(sum)
                            .map(PathBuf::from)
                            .unwrap_or_else(|| fs_ctx.base_cwd.clone());
                        matches_ws(&cwd)
                    })
                    .collect();
                filtered_sql.sort_by(|a, b| {
                    (b.modified_at as i64)
                        .cmp(&(a.modified_at as i64))
                        .then_with(|| a.id.cmp(&b.id))
                });
                for sum in filtered_sql {
                    if let Some(max) = limit
                        && max > 0
                        && by_id.len() >= max
                    {
                        break;
                    }
                    let unified = fs_ctx.summary_from_sqlite_row(&sum, &mut worktree_cache);
                    if is_subagent_first_message(unified.first_user_message.as_deref()) {
                        continue;
                    }
                    by_id.insert(unified.session_id.clone(), unified);
                }
            }

            // 2. Un-imported legacy `.jsonl` files.
            if want_interactive {
                for path in discover_jsonl_files(&fs_ctx.sessions_dir) {
                    let Ok(meta) = jsonl_metadata(&path) else {
                        continue;
                    };
                    if is_unclaimed_background(meta.id.as_str())
                        || live_main_ids.contains(meta.id.as_str())
                        || by_id.contains_key(&meta.id)
                    {
                        continue;
                    }
                    let parsed_meta = meta
                        .metadata
                        .as_deref()
                        .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
                    if is_non_main_session_metadata(parsed_meta.as_ref(), None) {
                        continue;
                    }
                    if fs_ctx
                        .validate_jsonl_meta_allowed(&meta, &allowed_owned, &canonical_allowed)
                        .is_err()
                    {
                        continue;
                    }
                    let updated_at_ms = file_mtime_ms(&path).unwrap_or(meta.created_at);
                    let cwd = meta.cwd.clone().unwrap_or_else(|| fs_ctx.base_cwd.clone());
                    if !matches_ws(&cwd) {
                        continue;
                    }
                    let preview = fs_ctx.cached_jsonl_preview(&path);
                    if is_subagent_first_message(preview.first_user_message.as_deref()) {
                        continue;
                    }
                    let size_bytes = fs::metadata(&path).ok().map(|m| m.len());
                    let is_wt = is_worktree_cached(&mut worktree_cache, &cwd);
                    by_id.insert(
                        meta.id.clone(),
                        UnifiedSessionSummary {
                            session_id: meta.id,
                            profile: SessionProfile::Interactive,
                            cwd,
                            title: preview.name,
                            first_user_message: preview.first_user_message,
                            workspace_preset: preview.workspace_preset,
                            branch: None,
                            jsonl_path: Some(path),
                            is_running: false,
                            in_memory: false,
                            active_subscribers: 0,
                            pending_approvals: 0,
                            updated_at_ms,
                            message_count: None,
                            size_bytes,
                            storage_kind: Some("jsonl".to_owned()),
                            is_worktree: Some(is_wt),
                        },
                    );
                }
            }

            // 3. Optional background Always-On sessions from `pi-daemon` (excluding sessions
            //    currently taken over into live interactive `self.sessions`).
            if want_background {
                for item in &bg_sessions {
                    if live_main_ids.contains(item.session_id.as_str()) {
                        continue;
                    }
                    if fs_ctx
                        .validate_background_summary_allowed(
                            item,
                            &allowed_owned,
                            &canonical_allowed,
                        )
                        .is_err()
                    {
                        by_id.remove(&item.session_id);
                        continue;
                    }
                    let bg_cwd = item
                        .worktree_path
                        .clone()
                        .unwrap_or_else(|| item.cwd.clone());
                    if !matches_ws(&bg_cwd) {
                        by_id.remove(&item.session_id);
                        continue;
                    }
                    let preview = fs_ctx.cached_jsonl_preview(&item.session_jsonl_path);
                    let existing = by_id.get(&item.session_id);
                    let title = preview
                        .name
                        .or_else(|| existing.and_then(|e| e.title.clone()));
                    let first_user_message = preview
                        .first_user_message
                        .or_else(|| existing.and_then(|e| e.first_user_message.clone()));
                    let workspace_preset = item
                        .workspace
                        .clone()
                        .or(preview.workspace_preset)
                        .or_else(|| existing.and_then(|e| e.workspace_preset.clone()));
                    let message_count = existing.and_then(|e| e.message_count);
                    let size_bytes = existing.and_then(|e| e.size_bytes);
                    let storage_kind = existing
                        .and_then(|e| e.storage_kind.clone())
                        .or_else(|| Some("jsonl".to_owned()));
                    let is_wt = is_worktree_cached(&mut worktree_cache, &bg_cwd);
                    by_id.insert(
                        item.session_id.clone(),
                        UnifiedSessionSummary {
                            session_id: item.session_id.clone(),
                            profile: SessionProfile::Background,
                            cwd: bg_cwd,
                            title,
                            first_user_message,
                            workspace_preset,
                            branch: item.branch.clone(),
                            jsonl_path: Some(item.session_jsonl_path.clone()),
                            is_running: item.is_running,
                            in_memory: item.in_memory,
                            active_subscribers: 0,
                            pending_approvals: item.pending_approvals,
                            updated_at_ms: item.updated_at_ms,
                            message_count,
                            size_bytes,
                            storage_kind,
                            is_worktree: Some(is_wt),
                        },
                    );
                }
            }

            // 4. Live in-memory interactive sessions (skip ephemeral & sidecar threads).
            if want_interactive {
                for entry in &live_main_entries {
                    let bg_item = bg_by_id.get(entry.session_id.as_str()).copied();
                    if fs_ctx
                        .validate_live_entry_allowed(entry, &allowed_owned, &canonical_allowed)
                        .is_err()
                        || bg_item.is_some_and(|bg| {
                            fs_ctx
                                .validate_background_summary_allowed(
                                    bg,
                                    &allowed_owned,
                                    &canonical_allowed,
                                )
                                .is_err()
                        })
                    {
                        by_id.remove(&entry.session_id);
                        continue;
                    }
                    if !matches_ws(&entry.cwd) {
                        by_id.remove(&entry.session_id);
                        continue;
                    }
                    let pending = entry.rpc_ui.pending_requests_snapshot();
                    let updated_at_ms = entry
                        .jsonl_path
                        .as_deref()
                        .and_then(file_mtime_ms)
                        .unwrap_or(now_ms);
                    let existing = by_id.get(&entry.session_id);
                    let bg_preview =
                        bg_item.map(|bg| fs_ctx.cached_jsonl_preview(&bg.session_jsonl_path));
                    let title = entry
                        .session
                        .snapshot()
                        .name
                        .map(|raw| raw.trim().to_owned())
                        .filter(|s| !s.is_empty())
                        .or_else(|| bg_preview.as_ref().and_then(|p| p.name.clone()))
                        .or_else(|| existing.and_then(|item| item.title.clone()));
                    let first_user_message =
                        preview::first_user_message_from_session(&entry.session)
                            .or_else(|| {
                                bg_preview
                                    .as_ref()
                                    .and_then(|p| p.first_user_message.clone())
                            })
                            .or_else(|| existing.and_then(|item| item.first_user_message.clone()));
                    let workspace_preset = entry
                        .workspace_preset
                        .clone()
                        .or_else(|| bg_item.and_then(|b| b.workspace.clone()))
                        .or_else(|| bg_preview.as_ref().and_then(|p| p.workspace_preset.clone()))
                        .or_else(|| existing.and_then(|item| item.workspace_preset.clone()));
                    let branch = bg_item
                        .and_then(|b| b.branch.clone())
                        .or_else(|| existing.and_then(|item| item.branch.clone()));
                    let (live_msgs, live_bytes) = entry
                        .session
                        .history()
                        .shared_document()
                        .ok()
                        .map(|doc| {
                            let (_, count, bytes) = preview::extract_doc_preview_and_stats(&doc);
                            (Some(count), Some(bytes))
                        })
                        .unwrap_or((
                            existing.and_then(|e| e.message_count),
                            existing.and_then(|e| e.size_bytes),
                        ));
                    let storage_kind = if entry.jsonl_path.is_some() {
                        "jsonl"
                    } else {
                        "sqlite"
                    };
                    let is_wt = is_worktree_cached(&mut worktree_cache, &entry.cwd);
                    by_id.insert(
                        entry.session_id.clone(),
                        UnifiedSessionSummary {
                            session_id: entry.session_id.clone(),
                            profile: SessionProfile::Interactive,
                            cwd: entry.cwd.clone(),
                            title,
                            first_user_message,
                            workspace_preset,
                            branch,
                            jsonl_path: entry.jsonl_path.clone(),
                            is_running: !entry.is_idle(),
                            in_memory: true,
                            active_subscribers: entry.active_subscribers(),
                            pending_approvals: pending.permissions.len()
                                + pending.extension_ui.len(),
                            updated_at_ms,
                            message_count: live_msgs,
                            size_bytes: live_bytes,
                            storage_kind: Some(storage_kind.to_owned()),
                            is_worktree: Some(is_wt),
                        },
                    );
                }
            }

            let mut list: Vec<UnifiedSessionSummary> = by_id.into_values().collect();
            list.sort_by(|a, b| {
                b.is_running
                    .cmp(&a.is_running)
                    .then_with(|| b.updated_at_ms.cmp(&a.updated_at_ms))
                    .then_with(|| a.session_id.cmp(&b.session_id))
            });
            if let Some(max) = limit
                && max > 0
            {
                list.truncate(max);
            }
            Ok(list)
        })
        .await
    }

    pub async fn evict_idle_sessions(&self) -> usize {
        let _ = self.background_hubs.evict_idle();
        sweep_idle_sessions_once(
            &self.sessions,
            &self.live_count,
            &self.open_lock,
            self.idle_park_policy,
        )
        .await
    }

    pub async fn shutdown_all(&self) {
        let _ = self.sweeper_shutdown.send(true);
        if let Some(watcher) = self.catalog_watcher.get() {
            watcher.shutdown();
        }
        let entries: Vec<Arc<InteractiveSessionEntry>> = self
            .sessions
            .write()
            .await
            .drain()
            .map(|(_, v)| v)
            .collect();
        self.live_count.store(0, Ordering::Release);
        let mut join_set = tokio::task::JoinSet::new();
        for entry in entries {
            join_set.spawn(async move {
                entry.shutdown("pool_stopping").await;
            });
        }
        while join_set.join_next().await.is_some() {}
        if let Some(ref repo) = self.sqlite_repo {
            let _ = repo.flush().await;
        }
    }

    fn build_permission_controller(
        &self,
        config: &Config,
        requested_mode: Option<OwnerPermissionMode>,
        rpc_ui: Arc<RpcUiBridge>,
    ) -> Arc<InteractivePermissionController> {
        let trusted = config.trust_override.unwrap_or_else(|| {
            self.project_trust
                .evaluate_resource_access(&config.cwd)
                .is_ok_and(|eval| matches!(eval, crate::ProjectTrustEvaluation::Known(true)))
        });
        let loaded = self.settings.load(&config.settings_context(trusted));
        let perms = &loaded.effective().permissions;
        let settings_mode = perms
            .default_mode
            .as_deref()
            .and_then(|raw| raw.parse::<OwnerPermissionMode>().ok());
        let initial_mode = requested_mode
            .or(settings_mode)
            .unwrap_or(OwnerPermissionMode::Default);
        let initial_rules = PermissionRuleSet {
            deny: perms.deny.clone(),
            ask: perms.ask.clone(),
            allow: perms.allow.clone(),
        };
        Arc::new(
            InteractivePermissionController::new(initial_mode, initial_rules)
                .with_rule_store(Arc::new(crate::SettingsPermissionRuleStore(
                    self.settings.clone(),
                )))
                .with_approver(rpc_ui)
                .with_fail_closed_without_ui(false),
        )
    }

    fn build_session_manager(
        &self,
        config: Config,
        rpc_ui: Arc<RpcUiBridge>,
        permissions: Arc<InteractivePermissionController>,
    ) -> SessionManager {
        let project_trust = if config.trust_override != self.base_config.trust_override {
            let default_trust = self
                .settings
                .load(&config.settings_context(false))
                .default_project_trust();
            ProjectTrustService::new(
                &config.agent_dir,
                config.trust_override,
                false,
                default_trust,
            )
            .map(|(trust, _)| trust)
            .unwrap_or_else(|_| self.project_trust.clone())
        } else {
            self.project_trust.clone()
        };

        let mut factory = ProductSessionFactory::new(config, project_trust, self.settings.clone())
            .with_workspace_cache(Arc::clone(&self.workspace_cache))
            .with_plugin_context(PresentationMode::Rpc, PluginContextBinding::new())
            .with_plugin_ui_bridge(rpc_ui.clone())
            .with_permission_controller(permissions)
            .with_generation_binding(move |generation| {
                if generation.catalog().execution_origin() == SessionExecutionOrigin::User {
                    rpc_ui.bind_generation(generation);
                }
            });
        if let Some(ref repo) = self.sqlite_repo {
            factory = factory
                .with_sqlite_repo(Arc::clone(repo))
                .with_explicit_jsonl_persistence(false);
        }
        if let Some(ref budget) = self.budget_service {
            factory = factory.with_budget_service(Arc::clone(budget));
        }
        if let Some(ref js_host) = self.js_plugin_host {
            factory = factory.with_js_plugin_host(Arc::clone(js_host));
        }
        if let Some(ref oauth) = self.mcp_oauth_host {
            factory = factory.with_mcp_oauth_host(Arc::clone(oauth));
        }
        SessionManager::new(factory)
    }

    #[allow(clippy::too_many_arguments)]
    async fn spawn_hosted_entry(
        &self,
        owner_manager: SessionManager,
        session: Session,
        session_kind: SessionKind,
        ephemeral: bool,
        parent_session_id: Option<String>,
        cwd: PathBuf,
        workspace_preset: Option<String>,
        jsonl_path: Option<PathBuf>,
        local_overrides: LocalSessionOverrides,
        connection: RpcConnection,
        rpc_sender: RpcChannelSender,
        mut rpc_receiver: RpcChannelReceiver,
        rpc_ui: Arc<RpcUiBridge>,
        permissions: Arc<InteractivePermissionController>,
    ) -> Arc<InteractiveSessionEntry> {
        let session_id = session.id().to_string();
        let epoch = self.epoch_counter.fetch_add(1, Ordering::AcqRel);
        let hub = Arc::new(SessionBroadcastHub::new(session_id.clone(), epoch));
        let pending_responses: PendingRpcResponses = Arc::new(Mutex::new(HashMap::new()));
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let (_ready_tx, readiness_rx) = watch::channel(true);

        let rpc_session = session.clone();
        let rpc_perms = Some(Arc::clone(&permissions));
        let rpc_task = tokio::spawn(async move {
            let shutdown_fut = async move {
                while !*shutdown_rx.borrow_and_update() {
                    if shutdown_rx.changed().await.is_err() {
                        break;
                    }
                }
            };
            let _ = pi_rpc::rpc::run_connection_with_options(
                rpc_session,
                pi_plugin_session_transfer::export::export_html,
                connection,
                shutdown_fut,
                rpc_perms,
            )
            .await;
        });

        let pump_hub = Arc::clone(&hub);
        let pump_pending = Arc::clone(&pending_responses);
        let pump_last_active = Arc::new(Mutex::new(Instant::now()));
        let pump_touch = Arc::clone(&pump_last_active);
        let pump_task = tokio::spawn(async move {
            #[derive(Deserialize)]
            struct ShallowHead<'a> {
                #[serde(default, rename = "type")]
                kind: Option<&'a str>,
                #[serde(default)]
                id: Option<&'a str>,
            }
            while let Some(raw_frame) = rpc_receiver.recv_raw().await {
                *pump_touch
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Instant::now();
                let Ok(raw_str) = String::from_utf8(raw_frame) else {
                    continue;
                };
                if let Ok(head) = serde_json::from_str::<ShallowHead<'_>>(&raw_str)
                    && head.kind == Some("response")
                    && let Some(id) = head.id
                {
                    let waiter = pump_pending
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .remove(id);
                    if let Some(tx) = waiter {
                        if let Ok(value) = serde_json::from_str::<Value>(&raw_str) {
                            let _ = tx.send((value, pump_hub.current_seq()));
                        }
                        continue;
                    }
                }
                if let Ok(raw_val) = RawValue::from_string(raw_str) {
                    pump_hub.publish_raw_json(Arc::from(raw_val));
                }
            }
            pump_pending
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clear();
            pump_hub.publish_closed("rpc_ended");
        });

        // SQLite-backed sessions acquire and renew their own lease inside `SqliteJournal`.
        // Only acquire an auxiliary pool lease for legacy JSONL-backed interactive sessions.
        let sqlite_lease = if !ephemeral && jsonl_path.is_some() {
            if let Some(ref repo) = self.sqlite_repo {
                repo.acquire_lease(
                    &session_id,
                    self.lease_holder_kind.clone(),
                    &self.lease_holder_id,
                    self.lease_ttl_ms,
                )
                .await
                .ok()
            } else {
                None
            }
        } else {
            None
        };
        self.active_session_notify.notify_waiters();

        Arc::new(InteractiveSessionEntry {
            session_id,
            session_kind,
            ephemeral,
            parent_session_id,
            cwd,
            workspace_preset,
            jsonl_path,
            local_overrides,
            owner_manager,
            session,
            rpc_sender,
            rpc_ui,
            permissions,
            hub,
            pending_responses,
            shutdown_tx,
            rpc_task: Mutex::new(Some(rpc_task)),
            pump_task: Mutex::new(Some(pump_task)),
            active_subscribers: Arc::new(AtomicUsize::new(0)),
            last_active_at: pump_last_active,
            catalog_stale: AtomicBool::new(false),
            readiness_rx,
            _sqlite_lease: sqlite_lease,
        })
    }

    fn canonical_sidecar_roots(&self) -> Vec<PathBuf> {
        vec![
            fs::canonicalize(&self.sidecar_sessions_dir)
                .unwrap_or_else(|_| self.sidecar_sessions_dir.clone()),
            fs::canonicalize(&self.legacy_daemon_sidecar_dir)
                .unwrap_or_else(|_| self.legacy_daemon_sidecar_dir.clone()),
        ]
    }

    fn resolve_session_jsonl_path(&self, session_id_or_path: &str) -> Result<PathBuf, MuxError> {
        self.blocking_fs_context()
            .resolve_session_jsonl_path(session_id_or_path)
    }
}

async fn run_blocking_mux<T, F>(label: &'static str, f: F) -> Result<T, MuxError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, MuxError> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|err| MuxError::Storage(format!("{label} task failed: {err}")))?
}

fn canonicalize_cached(cache: &mut HashMap<PathBuf, PathBuf>, raw: &Path) -> PathBuf {
    if let Some(found) = cache.get(raw) {
        return found.clone();
    }
    let resolved = fs::canonicalize(raw).unwrap_or_else(|_| raw.to_path_buf());
    cache.insert(raw.to_path_buf(), resolved.clone());
    resolved
}

fn is_worktree_cached(cache: &mut HashMap<PathBuf, bool>, dir: &Path) -> bool {
    if let Some(&found) = cache.get(dir) {
        return found;
    }
    let is_wt = preview::is_git_worktree_dir(dir);
    cache.insert(dir.to_path_buf(), is_wt);
    is_wt
}

#[derive(Clone)]
struct BlockingPoolFsContext {
    base_cwd: PathBuf,
    agent_dir: PathBuf,
    sessions_dir: PathBuf,
    sidecar_sessions_dir: PathBuf,
    legacy_daemon_sidecar_dir: PathBuf,
    extra_jsonl_roots: Vec<PathBuf>,
    preview_cache: Arc<Mutex<BoundedPreviewCache>>,
    sqlite_repo: Option<Arc<SqliteSessionRepo>>,
}

impl BlockingPoolFsContext {
    fn lease_contention_for(&self, session_id: &str) -> Option<LeaseContentionInfo> {
        let repo = self.sqlite_repo.as_ref()?;
        let active = repo.active_lease(session_id).ok()??;
        let (own_kind, own_id, own_pid) = repo.lease_owner_identity();
        if active.holder_kind == *own_kind && active.holder_id == own_id && active.pid == own_pid {
            None
        } else {
            Some(LeaseContentionInfo::from(active))
        }
    }

    fn cached_jsonl_preview(&self, path: &Path) -> preview::JsonlSummaryPreview {
        let Ok(meta) = fs::metadata(path) else {
            return preview::JsonlSummaryPreview::default();
        };
        let size = meta.len();
        let mtime_ms = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .and_then(|d| i64::try_from(d.as_millis()).ok())
            .unwrap_or(0);

        if let Some(hit) = self
            .preview_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_fresh(path, size, mtime_ms)
        {
            return hit;
        }

        let scanned = preview::scan_jsonl_summary_preview(path);
        self.preview_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                path.to_path_buf(),
                CachedJsonlPreview {
                    size,
                    mtime_ms,
                    preview: scanned.clone(),
                },
            );
        scanned
    }

    fn resolve_session_jsonl_path(&self, session_id_or_path: &str) -> Result<PathBuf, MuxError> {
        let mut allowed_roots = vec![
            fs::canonicalize(&self.sessions_dir).unwrap_or_else(|_| self.sessions_dir.clone()),
            fs::canonicalize(&self.sidecar_sessions_dir)
                .unwrap_or_else(|_| self.sidecar_sessions_dir.clone()),
            fs::canonicalize(&self.legacy_daemon_sidecar_dir)
                .unwrap_or_else(|_| self.legacy_daemon_sidecar_dir.clone()),
        ];
        for root in &self.extra_jsonl_roots {
            allowed_roots.push(fs::canonicalize(root).unwrap_or_else(|_| root.clone()));
        }

        let candidate = PathBuf::from(session_id_or_path);
        if candidate.is_file()
            && candidate.extension().and_then(|ext| ext.to_str()) == Some("jsonl")
        {
            let canonical = fs::canonicalize(&candidate)?;
            if !allowed_roots.iter().any(|root| canonical.starts_with(root)) {
                return Err(MuxError::InvalidInput(
                    "session path must reside inside the daemon or coding sessions directory"
                        .to_owned(),
                ));
            }
            return Ok(canonical);
        }

        for root in &allowed_roots {
            for path in discover_jsonl_files(root) {
                if let Ok(meta) = jsonl_metadata(&path)
                    && meta.id == session_id_or_path
                {
                    return Ok(path);
                }
            }
        }
        Err(MuxError::NotFound(format!(
            "session `{session_id_or_path}` not found"
        )))
    }

    fn validate_sqlite_summary_allowed(
        &self,
        sum: &pi::session::SessionSummary,
        allowed_roots: &[PathBuf],
        canonical_allowed: &[PathBuf],
    ) -> Result<(), MuxError> {
        if allowed_roots.is_empty() {
            return Ok(());
        }
        let target_cwd = preview::extract_summary_cwd(sum)
            .map(PathBuf::from)
            .unwrap_or_else(|| self.base_cwd.clone());
        confinement::ensure_dir_within_allowed_roots(
            &target_cwd,
            allowed_roots,
            canonical_allowed,
        )?;
        let parsed_meta = sum
            .metadata
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
        if let Some(ref meta_val) = parsed_meta {
            if let Some(preset) = meta_val
                .get("pi-rs.workspace-preset")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                confinement::validate_workspace_preset_allowed(
                    &self.agent_dir,
                    preset,
                    allowed_roots,
                    canonical_allowed,
                )?;
            }
            if let Some(roots) = meta_val
                .get("pi-rs.workspace")
                .and_then(|ws| ws.get("roots"))
                .and_then(Value::as_array)
            {
                for root in roots {
                    if let Some(path_str) = root.get("path").and_then(Value::as_str) {
                        confinement::ensure_dir_within_allowed_roots(
                            Path::new(path_str),
                            allowed_roots,
                            canonical_allowed,
                        )?;
                    }
                }
            }
        }
        Ok(())
    }

    fn validate_live_entry_allowed(
        &self,
        entry: &InteractiveSessionEntry,
        allowed_roots: &[PathBuf],
        canonical_allowed: &[PathBuf],
    ) -> Result<(), MuxError> {
        if allowed_roots.is_empty() {
            return Ok(());
        }
        confinement::ensure_dir_within_allowed_roots(
            entry.cwd(),
            allowed_roots,
            canonical_allowed,
        )?;
        if let Ok(active_cwd) = entry.session().catalog().env().require_cwd() {
            confinement::ensure_dir_within_allowed_roots(
                &active_cwd,
                allowed_roots,
                canonical_allowed,
            )?;
        }
        if let Some(preset) = entry.workspace_preset() {
            confinement::validate_workspace_preset_allowed(
                &self.agent_dir,
                preset,
                allowed_roots,
                canonical_allowed,
            )?;
        }
        Ok(())
    }

    fn validate_jsonl_meta_allowed(
        &self,
        meta: &pi_session_store::JsonlSessionMetadata,
        allowed_roots: &[PathBuf],
        canonical_allowed: &[PathBuf],
    ) -> Result<(), MuxError> {
        if allowed_roots.is_empty() {
            return Ok(());
        }
        let target_cwd = meta.cwd.as_deref().unwrap_or(self.base_cwd.as_path());
        confinement::ensure_dir_within_allowed_roots(target_cwd, allowed_roots, canonical_allowed)?;
        let parsed_meta = meta
            .metadata
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
        if let Some(ref meta_val) = parsed_meta {
            if let Some(preset) = meta_val
                .get("pi-rs.workspace-preset")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                confinement::validate_workspace_preset_allowed(
                    &self.agent_dir,
                    preset,
                    allowed_roots,
                    canonical_allowed,
                )?;
            }
            if let Some(roots) = meta_val
                .get("pi-rs.workspace")
                .and_then(|ws| ws.get("roots"))
                .and_then(Value::as_array)
            {
                for root in roots {
                    if let Some(path_str) = root.get("path").and_then(Value::as_str) {
                        confinement::ensure_dir_within_allowed_roots(
                            Path::new(path_str),
                            allowed_roots,
                            canonical_allowed,
                        )?;
                    }
                }
            }
        }
        Ok(())
    }

    fn validate_background_summary_allowed(
        &self,
        item: &BackgroundSessionSummary,
        allowed_roots: &[PathBuf],
        canonical_allowed: &[PathBuf],
    ) -> Result<(), MuxError> {
        if allowed_roots.is_empty() {
            return Ok(());
        }
        confinement::ensure_dir_within_allowed_roots(&item.cwd, allowed_roots, canonical_allowed)?;
        if let Some(ref wt) = item.worktree_path {
            confinement::ensure_dir_within_allowed_roots(wt, allowed_roots, canonical_allowed)?;
        }
        if let Some(ref preset) = item.workspace {
            confinement::validate_workspace_preset_allowed(
                &self.agent_dir,
                preset,
                allowed_roots,
                canonical_allowed,
            )?;
        }
        Ok(())
    }

    fn summary_from_sqlite_row(
        &self,
        sum: &pi::session::SessionSummary,
        worktree_cache: &mut HashMap<PathBuf, bool>,
    ) -> UnifiedSessionSummary {
        let cwd = preview::extract_summary_cwd(sum)
            .map(PathBuf::from)
            .unwrap_or_else(|| self.base_cwd.clone());
        let parsed_meta = sum
            .metadata
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
        let workspace_preset = parsed_meta
            .as_ref()
            .and_then(|v| v.get("pi-rs.workspace-preset"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let modified_at_ms = sum.modified_at as i64;
        let is_wt = is_worktree_cached(worktree_cache, &cwd);
        UnifiedSessionSummary {
            session_id: sum.id.clone(),
            profile: SessionProfile::Interactive,
            cwd,
            title: sum.title.clone(),
            first_user_message: sum.first_user_message.clone(),
            workspace_preset,
            branch: None,
            jsonl_path: None,
            is_running: false,
            in_memory: false,
            active_subscribers: 0,
            pending_approvals: 0,
            updated_at_ms: modified_at_ms,
            message_count: Some(sum.message_count as usize),
            size_bytes: Some(sum.size_bytes),
            storage_kind: Some("sqlite".to_owned()),
            is_worktree: Some(is_wt),
        }
    }
}

async fn sweep_idle_sessions_once(
    sessions: &Arc<RwLock<HashMap<String, Arc<InteractiveSessionEntry>>>>,
    live_count: &Arc<AtomicUsize>,
    open_lock: &Arc<tokio::sync::Mutex<()>>,
    policy: IdleParkPolicy,
) -> usize {
    let mut to_evict_unfocused = Vec::new();
    let mut to_park_focused = Vec::new();
    {
        let map = sessions.read().await;
        for (id, entry) in map.iter() {
            if !entry.is_idle() || entry.has_pending_interactions() {
                continue;
            }
            if entry.active_subscribers() == 0 {
                if entry.is_catalog_stale() || entry.idle_for() >= policy.unfocused_idle {
                    to_evict_unfocused.push(id.clone());
                }
            } else if entry.is_catalog_stale()
                || (policy.focused_idle != Duration::MAX && entry.idle_for() >= policy.focused_idle)
            {
                to_park_focused.push(id.clone());
            }
        }
    }

    if to_evict_unfocused.is_empty() && to_park_focused.is_empty() {
        return 0;
    }

    // Hold `open_lock` across map removal and SQLite lease release so a concurrent
    // `open_or_get_session` waits cleanly instead of colliding with this process's own lease.
    let _open_guard = open_lock.lock().await;
    let mut evicted = Vec::new();
    let mut parked = Vec::new();
    {
        let mut map = sessions.write().await;
        for id in to_evict_unfocused {
            let still_ready = map.get(&id).is_some_and(|entry| {
                entry.active_subscribers() == 0
                    && entry.is_idle()
                    && !entry.has_pending_interactions()
                    && (entry.is_catalog_stale() || entry.idle_for() >= policy.unfocused_idle)
            });
            if still_ready && let Some(removed) = map.remove(&id) {
                live_count.fetch_sub(1, Ordering::AcqRel);
                evicted.push(removed);
            }
        }
        for id in to_park_focused {
            let still_ready = map.get(&id).is_some_and(|entry| {
                entry.active_subscribers() > 0
                    && entry.is_idle()
                    && !entry.has_pending_interactions()
                    && (entry.is_catalog_stale() || entry.idle_for() >= policy.focused_idle)
            });
            if still_ready && let Some(removed) = map.remove(&id) {
                live_count.fetch_sub(1, Ordering::AcqRel);
                parked.push(removed);
            }
        }
    }

    let total = evicted.len() + parked.len();
    let now_ms = pi_core::time::unix_timestamp_ms();
    let mut join_set = tokio::task::JoinSet::new();
    for removed in evicted {
        join_set.spawn(async move {
            removed.shutdown("idle_evicted").await;
        });
    }
    for removed in parked {
        let updated_at_ms = removed.persisted_updated_at_ms(now_ms);
        join_set.spawn(async move {
            removed.park(updated_at_ms).await;
        });
    }
    while join_set.join_next().await.is_some() {}
    total
}

async fn park_idle_sessions_for_catalog_change_inner(
    sessions: &Arc<RwLock<HashMap<String, Arc<InteractiveSessionEntry>>>>,
    live_count: &Arc<AtomicUsize>,
    open_lock: &Arc<tokio::sync::Mutex<()>>,
    cwd: Option<&Path>,
    exclude_session_id: Option<&str>,
) -> Vec<String> {
    let target_canon = cwd.map(|p| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf()));
    let matches_entry = |id: &str, entry: &InteractiveSessionEntry| -> bool {
        if exclude_session_id == Some(id) {
            return false;
        }
        let Some(ref target) = target_canon else {
            return true;
        };
        let entry_canon =
            std::fs::canonicalize(entry.cwd()).unwrap_or_else(|_| entry.cwd().to_path_buf());
        entry_canon == *target
    };

    let mut to_park = Vec::new();
    {
        let map = sessions.read().await;
        for (id, entry) in map.iter() {
            if !matches_entry(id, entry) {
                continue;
            }
            if entry.is_idle() && !entry.has_pending_interactions() {
                to_park.push(id.clone());
            } else {
                entry.mark_catalog_stale();
            }
        }
    }

    if to_park.is_empty() {
        return Vec::new();
    }

    let _open_guard = open_lock.lock().await;
    let mut removed_focused = Vec::new();
    let mut removed_unfocused = Vec::new();
    let mut parked_ids = Vec::new();
    {
        let mut map = sessions.write().await;
        for id in to_park {
            let Some(entry) = map.get(&id) else {
                continue;
            };
            if !entry.is_idle() || entry.has_pending_interactions() {
                entry.mark_catalog_stale();
                continue;
            }
            let has_subscribers = entry.active_subscribers() > 0;
            if let Some(removed) = map.remove(&id) {
                live_count.fetch_sub(1, Ordering::AcqRel);
                parked_ids.push(id);
                if has_subscribers {
                    removed_focused.push(removed);
                } else {
                    removed_unfocused.push(removed);
                }
            }
        }
    }

    let now_ms = pi_core::time::unix_timestamp_ms();
    let mut join_set = tokio::task::JoinSet::new();
    for removed in removed_unfocused {
        join_set.spawn(async move {
            removed.shutdown("catalog_changed").await;
        });
    }
    for removed in removed_focused {
        let updated_at_ms = removed.persisted_updated_at_ms(now_ms);
        join_set.spawn(async move {
            removed.park(updated_at_ms).await;
        });
    }
    while join_set.join_next().await.is_some() {}
    parked_ids
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_catalog_change_inner(
    sessions: &Arc<RwLock<HashMap<String, Arc<InteractiveSessionEntry>>>>,
    live_count: &Arc<AtomicUsize>,
    open_lock: &Arc<tokio::sync::Mutex<()>>,
    workspace_cache: &Arc<crate::cache::WorkspaceGenerationCache>,
    catalog_events: &tokio::sync::broadcast::Sender<CatalogChangedEvent>,
    catalog_revision: &Arc<AtomicU64>,
    kinds: Vec<CatalogKind>,
    cwd: Option<PathBuf>,
    exclude_session_id: Option<&str>,
) {
    let kinds = CatalogKind::canonical_order(kinds);
    if kinds.is_empty() {
        return;
    }
    for kind in &kinds {
        match kind {
            CatalogKind::Models => workspace_cache.invalidate_models(),
            CatalogKind::Commands => workspace_cache.invalidate_commands(cwd.as_deref()),
            CatalogKind::Config => workspace_cache.invalidate_settings(cwd.as_deref()),
        }
    }
    let parked_session_ids = park_idle_sessions_for_catalog_change_inner(
        sessions,
        live_count,
        open_lock,
        cwd.as_deref(),
        exclude_session_id,
    )
    .await;
    let revision = catalog_revision.fetch_add(1, Ordering::AcqRel) + 1;
    let _ = catalog_events.send(CatalogChangedEvent {
        kinds,
        cwd,
        revision,
        parked_session_ids,
    });
}

fn canonicalize_existing_dir(path: &Path) -> Result<PathBuf, MuxError> {
    let canonical = fs::canonicalize(path).map_err(|err| {
        MuxError::InvalidInput(format!(
            "project directory {} is not accessible: {err}",
            path.display()
        ))
    })?;
    if !canonical.is_dir() {
        return Err(MuxError::InvalidInput(format!(
            "project path {} is not a directory",
            canonical.display()
        )));
    }
    Ok(canonical)
}

fn apply_model_override(config: &mut Config, raw: &str) -> Result<(), MuxError> {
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

fn parse_thinking_level(raw: &str) -> Option<ThinkingLevel> {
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

fn rewrite_session_kind_metadata(path: &Path, kind: SessionKind) -> Result<(), MuxError> {
    let raw = fs::read(path)?;
    let (first_line, rest) = match raw.iter().position(|&b| b == b'\n') {
        Some(idx) => (&raw[..idx], &raw[idx..]),
        None => (&raw[..], &[][..]),
    };
    let Ok(mut header) = serde_json::from_slice::<Value>(first_line) else {
        return Ok(());
    };
    let Some(obj) = header.as_object_mut() else {
        return Ok(());
    };
    let meta_entry = obj
        .entry("metadata")
        .or_insert_with(|| Value::Object(serde_json::Map::new()));
    if let Some(meta_map) = meta_entry.as_object_mut() {
        match kind {
            SessionKind::Main => {
                meta_map.remove("pi-rs.session-kind");
            }
            SessionKind::Sidecar => {
                meta_map.insert("pi-rs.session-kind".to_owned(), json!("sidecar"));
            }
        }
    }
    let mut updated =
        serde_json::to_vec(&header).map_err(|err| MuxError::Storage(err.to_string()))?;
    updated.extend_from_slice(rest);
    let tmp = path.with_extension(format!("jsonl.promote.{}", Uuid::now_v7()));
    fs::write(&tmp, &updated)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

fn is_non_main_session_metadata(meta: Option<&Value>, storage_key: Option<&str>) -> bool {
    if storage_key.is_some_and(|key| key.contains("/isolated/")) {
        return true;
    }
    matches!(
        meta.and_then(|v| v.get("pi-rs.session-kind"))
            .and_then(Value::as_str),
        Some("sidecar" | "subagent")
    )
}

fn is_subagent_first_message(text: Option<&str>) -> bool {
    text.is_some_and(|t| t.trim_start().starts_with("<!-- pi-rs-agent:"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi::session::{SessionHeader, SessionState};
    use pi_core::{AssistantMessage, ContentBlock, Message, ToolCall, UserMessage};

    fn sample_ephemeral_mcp() -> EphemeralMcpServer {
        EphemeralMcpServer::new("pie_browser", r#"{"url":"http://127.0.0.1:19999/mcp"}"#)
    }

    async fn seed_sqlite_session_with_legacy_schedule_tool(agent_dir: &Path) -> String {
        let repo = SqliteSessionRepo::open_with_lease_owner(
            agent_dir.join("sessions.db"),
            None,
            LeaseHolderKind::Cli,
            "seed-cli",
            60_000,
        )
        .unwrap();
        let sid = Uuid::now_v7().to_string();
        let mut header = SessionHeader::new(sid.clone());
        header.created_at = 1_000;
        header.extra.insert(
            "cwd".to_owned(),
            Arc::from(RawValue::from_string(serde_json::to_string(&agent_dir).unwrap()).unwrap()),
        );
        let mut journal = repo.create(&header).await.unwrap();
        let mut state = SessionState::new();
        let (_uid, user_batch) = state
            .prepare_append_message(Message::User(Arc::new(UserMessage::text(
                "remind me tomorrow",
                1_001,
            ))))
            .unwrap();
        let user_muts = user_batch.mutations().to_vec();
        state.apply(user_batch);

        let args_raw = Arc::from(
            RawValue::from_string(r#"{"action":"create","prompt":"ping"}"#.to_owned()).unwrap(),
        );
        let mut assistant: AssistantMessage = serde_json::from_value(json!({
            "role": "assistant",
            "content": [],
            "api": "openai-completions",
            "provider": "openai",
            "model": "gpt-4o-mini",
            "usage": {
                "input": 10,
                "output": 5,
                "cacheRead": 0,
                "cacheWrite": 0,
                "totalTokens": 15,
                "cost": { "input": 0.0, "output": 0.0, "cacheRead": 0.0, "cacheWrite": 0.0, "total": 0.0 }
            },
            "stopReason": "toolUse",
            "timestamp": 1002
        }))
        .unwrap();
        assistant
            .content
            .push(ContentBlock::ToolCall(Box::new(ToolCall::new(
                "call_sched_1",
                "schedule",
                args_raw,
            ))));
        let (_aid, asst_batch) = state
            .prepare_append_message(Message::Assistant(Arc::new(assistant)))
            .unwrap();
        let asst_muts = asst_batch.mutations().to_vec();
        state.apply(asst_batch);

        let mut backlog = Vec::new();
        backlog.extend(user_muts);
        backlog.extend(asst_muts);
        journal.materialize(&header, &backlog).await.unwrap();
        drop(journal);
        repo.flush().await.unwrap();
        sid
    }

    #[tokio::test]
    async fn cold_history_reads_sqlite_without_acquiring_lease_or_booting_session() {
        let dir = tempfile::tempdir().unwrap();
        let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();
        let sid = seed_sqlite_session_with_legacy_schedule_tool(dir.path()).await;

        let history = pool.get_cold_history(&sid, true).await.unwrap();
        assert_eq!(history.session_id, sid);
        assert!(!history.is_live);
        assert_eq!(pool.live_session_count(), 0);
        assert!(
            pool.sqlite_repo()
                .unwrap()
                .active_lease(&sid)
                .unwrap()
                .is_none()
        );
        assert!(
            history
                .messages
                .iter()
                .any(|m| m.to_string().contains("schedule")),
            "historical schedule tool call must be preserved verbatim"
        );
    }

    #[tokio::test]
    async fn remote_confined_rejects_local_only_session_parameters() {
        let dir = tempfile::tempdir().unwrap();
        let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();
        let trust = TransportTrust::RemoteConfined {
            allowed_roots: vec![dir.path().to_path_buf()],
        };

        let mut req_mcp = CreateMuxSessionRequest::new(dir.path().to_path_buf());
        req_mcp.ephemeral_mcp_servers.push(sample_ephemeral_mcp());
        assert!(matches!(
            pool.create_session(req_mcp, &trust).await,
            Err(MuxError::PermissionDenied(_))
        ));

        let mut req_ext = CreateMuxSessionRequest::new(dir.path().to_path_buf());
        req_ext.extensions.push(dir.path().join("ext.ts"));
        assert!(matches!(
            pool.create_session(req_ext, &trust).await,
            Err(MuxError::PermissionDenied(_))
        ));

        let mut req_prompt = CreateMuxSessionRequest::new(dir.path().to_path_buf());
        req_prompt.system_prompt = Some("custom".to_owned());
        assert!(matches!(
            pool.create_session(req_prompt, &trust).await,
            Err(MuxError::PermissionDenied(_))
        ));

        let mut req_trust = CreateMuxSessionRequest::new(dir.path().to_path_buf());
        req_trust.trust_override = Some(true);
        assert!(matches!(
            pool.create_session(req_trust, &trust).await,
            Err(MuxError::PermissionDenied(_))
        ));

        let mut sub_req = SubscribeMuxSessionRequest::for_id("any-session");
        sub_req.ephemeral_mcp_servers.push(sample_ephemeral_mcp());
        assert!(matches!(
            pool.open_or_get_session(sub_req, &trust).await,
            Err(MuxError::PermissionDenied(_))
        ));
    }

    #[tokio::test]
    async fn sqlite_sidecar_stays_hidden_from_main_list_until_promoted() {
        let dir = tempfile::tempdir().unwrap();
        let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();
        let main = pool
            .create_session(
                CreateMuxSessionRequest::new(dir.path().to_path_buf()),
                &TransportTrust::LocalTrusted,
            )
            .await
            .unwrap();
        let mut sc_req = CreateMuxSessionRequest::new(dir.path().to_path_buf());
        sc_req.session_kind = SessionKind::Sidecar;
        sc_req.isolated_parent_session_id = Some(main.session_id.clone());
        let sc = pool
            .create_session(sc_req, &TransportTrust::LocalTrusted)
            .await
            .unwrap();

        let main_list = pool
            .list_sessions(None, Some(SessionProfile::Interactive), true)
            .await
            .unwrap();
        assert!(main_list.iter().all(|s| s.session_id != sc.session_id));
        let sidecars = pool.list_sidecars(&main.session_id).await.unwrap();
        assert_eq!(sidecars.len(), 1);
        assert_eq!(sidecars[0].session_id, sc.session_id);

        let promoted = pool.promote_sidecar_session(&sc.session_id).await.unwrap();
        assert_eq!(promoted.session_kind, SessionKind::Main);
        let main_list_after = pool
            .list_sessions(None, Some(SessionProfile::Interactive), true)
            .await
            .unwrap();
        assert!(
            main_list_after
                .iter()
                .any(|s| s.session_id == promoted.session_id)
        );
    }

    #[tokio::test]
    async fn focused_idle_tab_parks_lease_allowing_external_cli_turn_and_resyncs_on_resubscribe() {
        let dir = tempfile::tempdir().unwrap();
        let policy = IdleParkPolicy {
            focused_idle: Duration::from_millis(80),
            unfocused_idle: Duration::from_millis(30),
        };
        let pool_a =
            CodingSessionPool::open_local_with_policy_for_test(dir.path(), policy).unwrap();
        let created = pool_a
            .create_session(
                CreateMuxSessionRequest::new(dir.path().to_path_buf()),
                &TransportTrust::LocalTrusted,
            )
            .await
            .unwrap();
        // Seed a persisted session in SQLite so it exists on disk before parking.
        let sid = seed_sqlite_session_with_legacy_schedule_tool(dir.path()).await;
        let _ = created;
        let mut sub = pool_a
            .subscribe_session(
                SubscribeMuxSessionRequest::for_id(&sid),
                &TransportTrust::LocalTrusted,
            )
            .await
            .unwrap();

        let parked = sub
            .next_parked_event(Duration::from_millis(600))
            .await
            .expect("expected session/parked notification");
        assert_eq!(parked.session_id, sid);
        assert!(
            pool_a
                .sqlite_repo()
                .unwrap()
                .active_lease(&sid)
                .unwrap()
                .is_none()
        );

        // Simulate external terminal `pi -c` opening the session and appending a turn.
        let ext_repo = SqliteSessionRepo::open_with_lease_owner(
            dir.path().join("sessions.db"),
            None,
            LeaseHolderKind::Cli,
            "external-terminal-pi",
            60_000,
        )
        .unwrap();
        let opened = ext_repo.open(&sid).await.unwrap();
        let store = SessionStore::from_opened(opened, tokio::runtime::Handle::current()).unwrap();
        store
            .append_message(Message::User(Arc::new(UserMessage::text(
                "from terminal pi",
                2_000,
            ))))
            .await
            .unwrap();
        drop(store);
        ext_repo.flush().await.unwrap();

        // Re-subscribing from pool A reloads the external turn cleanly.
        let resub = pool_a
            .subscribe_session(
                SubscribeMuxSessionRequest::for_id(&sid),
                &TransportTrust::LocalTrusted,
            )
            .await
            .unwrap();
        assert!(
            resub
                .snapshot
                .messages
                .to_string()
                .contains("from terminal pi"),
            "resubscribe snapshot must include external turn: {}",
            resub.snapshot.messages
        );
    }

    #[tokio::test]
    async fn active_external_lease_returns_session_leased_elsewhere_32009() {
        let dir = tempfile::tempdir().unwrap();
        let sid = seed_sqlite_session_with_legacy_schedule_tool(dir.path()).await;

        let ext_repo = SqliteSessionRepo::open_with_lease_owner(
            dir.path().join("sessions.db"),
            None,
            LeaseHolderKind::Cli,
            "external-busy-pi",
            60_000,
        )
        .unwrap();
        let _lease = ext_repo
            .acquire_lease_with_pid(
                &sid,
                LeaseHolderKind::Cli,
                "external-busy-pi",
                99999,
                60_000,
            )
            .await
            .unwrap();

        let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();
        // Cold history MUST still succeed while surfacing informational leased_elsewhere metadata.
        let history = pool.get_cold_history(&sid, false).await.unwrap();
        assert_eq!(
            history.leased_elsewhere.as_ref().map(|l| l.pid),
            Some(99999)
        );

        // Subscribing / opening writable session returns LeasedElsewhere -> JSON-RPC -32009.
        let err = pool
            .open_or_get_session(
                SubscribeMuxSessionRequest::for_id(&sid),
                &TransportTrust::LocalTrusted,
            )
            .await
            .err()
            .expect("must fail with LeasedElsewhere");
        assert!(matches!(err, MuxError::LeasedElsewhere { pid: 99999, .. }));
        let rpc_err = mux_error_to_jsonrpc(err);
        assert_eq!(rpc_err.code, -32009);
        assert_eq!(
            rpc_err
                .data
                .as_ref()
                .and_then(|d| d.details.as_ref())
                .and_then(|v| v.get("pid"))
                .and_then(Value::as_u64),
            Some(99999)
        );
    }

    #[tokio::test]
    async fn remote_dispatcher_enforces_allowed_roots_on_list_sidecars_search_and_release_lease() {
        let root = tempfile::tempdir().unwrap();
        let allowed_dir = root.path().join("allowed");
        let outside_dir = root.path().join("outside");
        std::fs::create_dir_all(&allowed_dir).unwrap();
        std::fs::create_dir_all(&outside_dir).unwrap();

        let pool = Arc::new(CodingSessionPool::open_local_for_test(root.path()).unwrap());
        let outside_main = pool
            .create_session(
                CreateMuxSessionRequest::new(outside_dir.clone()),
                &TransportTrust::LocalTrusted,
            )
            .await
            .unwrap();
        let outside_sid = outside_main.session_id().to_owned();
        let mut sidecar_req = CreateMuxSessionRequest::new(outside_dir.clone());
        sidecar_req.session_kind = SessionKind::Sidecar;
        sidecar_req.isolated_parent_session_id = Some(outside_sid.clone());
        let _sidecar = pool
            .create_session(sidecar_req, &TransportTrust::LocalTrusted)
            .await
            .unwrap();

        let outside_entry = pool.get_live_session(&outside_sid).await.unwrap();
        let _ = outside_entry
            .send_rpc_command(
                json!({"type": "set_session_name", "name": "SECRET_OUTSIDE_TOKEN"}),
                Duration::from_secs(5),
            )
            .await;

        let dispatcher = CodingMuxDispatcher::new(
            Arc::clone(&pool),
            TransportTrust::RemoteConfined {
                allowed_roots: vec![allowed_dir.clone()],
            },
            pi_rpc::jsonrpc::RuntimeMode::Gateway,
        );

        let sidecar_err = dispatcher
            .dispatch_interactive_request(
                "session/listSidecars",
                &json!({ "parentSessionId": outside_sid }),
            )
            .await
            .expect("listSidecars handled")
            .unwrap_err();
        assert_eq!(
            sidecar_err.code,
            pi_rpc::jsonrpc::JsonRpcErrorCode::PermissionDenied.code(),
            "remote session/listSidecars outside allowed_roots must return -32003"
        );

        let release_err = dispatcher
            .dispatch_interactive_request(
                "session/releaseLease",
                &json!({ "sessionId": outside_sid }),
            )
            .await
            .expect("releaseLease handled")
            .unwrap_err();
        assert_eq!(
            release_err.code,
            pi_rpc::jsonrpc::JsonRpcErrorCode::PermissionDenied.code(),
            "remote session/releaseLease outside allowed_roots must return -32003"
        );

        let search_res = dispatcher
            .dispatch_interactive_request(
                "session/search",
                &json!({ "query": "SECRET_OUTSIDE_TOKEN" }),
            )
            .await
            .expect("search handled")
            .unwrap();
        assert_eq!(
            search_res["sessions"].as_array().map(Vec::len),
            Some(0),
            "remote session/search must filter out sessions outside allowed_roots: {search_res}"
        );
    }

    #[tokio::test]
    async fn live_get_cold_history_populates_workspace_and_message_stats() {
        let dir = tempfile::tempdir().unwrap();
        let extra_dir = dir.path().join("extra_root");
        std::fs::create_dir_all(&extra_dir).unwrap();
        let sid = seed_sqlite_session_with_legacy_schedule_tool(dir.path()).await;
        let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();

        let _live = pool
            .open_or_get_session(
                SubscribeMuxSessionRequest::for_id(&sid),
                &TransportTrust::LocalTrusted,
            )
            .await
            .unwrap();

        let history = pool.get_cold_history(&sid, false).await.unwrap();
        assert!(history.is_live);
        assert_eq!(
            history.stats["userMessages"].as_u64(),
            Some(1),
            "live get_cold_history must populate userMessages breakdown: {}",
            history.stats
        );
        assert_eq!(
            history.stats["assistantMessages"].as_u64(),
            Some(1),
            "live get_cold_history must populate assistantMessages breakdown: {}",
            history.stats
        );
        assert_eq!(
            history.stats["toolCalls"].as_u64(),
            Some(1),
            "live get_cold_history must populate toolCalls breakdown: {}",
            history.stats
        );
        assert_eq!(
            history.stats["tokens"]["total"].as_u64(),
            Some(15),
            "live get_cold_history must populate token breakdown: {}",
            history.stats
        );

        // Also verify a live session with multi-root workspace metadata exposes `workspace`.
        let mut ws_req = CreateMuxSessionRequest::new(dir.path().to_path_buf());
        ws_req.additional_directories = vec![extra_dir];
        let ws_entry = pool
            .create_session(ws_req, &TransportTrust::LocalTrusted)
            .await
            .unwrap();
        let ws_history = pool
            .get_cold_history(ws_entry.session_id(), false)
            .await
            .unwrap();
        assert!(ws_history.is_live);
        assert!(
            ws_history.workspace.is_some(),
            "live get_cold_history must populate workspace metadata from header"
        );
    }

    #[tokio::test]
    async fn subscribe_with_new_local_overrides_rehydrates_idle_unsubscribed_session_and_rejects_conflicting_active_session()
     {
        let dir = tempfile::tempdir().unwrap();
        let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();
        let created = pool
            .create_session(
                CreateMuxSessionRequest::new(dir.path().to_path_buf()),
                &TransportTrust::LocalTrusted,
            )
            .await
            .unwrap();
        let sid = created.session_id().to_owned();
        let initial_epoch = created.hub().epoch();
        // Ensure created session has 0 subscribers; subscribing with a new system_prompt
        // must rehydrate it rather than silently ignoring the override.
        let mut sub_req = SubscribeMuxSessionRequest::for_id(&sid);
        sub_req.system_prompt = Some("CUSTOM_SYSTEM_PROMPT".to_owned());
        let sub = pool
            .subscribe_session(sub_req, &TransportTrust::LocalTrusted)
            .await
            .unwrap();
        assert!(
            sub.epoch > initial_epoch,
            "idle unsubscribed live session must rehydrate (new epoch) when local overrides differ"
        );

        // While `sub` holds an active subscriber, requesting a DIFFERENT system_prompt must fail
        // explicitly instead of silently ignoring the override.
        let mut conflicting = SubscribeMuxSessionRequest::for_id(&sid);
        conflicting.system_prompt = Some("DIFFERENT_PROMPT".to_owned());
        let err = pool
            .open_or_get_session(conflicting, &TransportTrust::LocalTrusted)
            .await
            .err()
            .expect("conflicting local overrides on active subscribed session must return error");
        assert!(matches!(err, MuxError::InvalidInput(_)));
        drop(sub);
    }

    #[tokio::test]
    async fn concurrent_open_during_idle_park_never_hits_own_session_lock() {
        let dir = tempfile::tempdir().unwrap();
        let sid = seed_sqlite_session_with_legacy_schedule_tool(dir.path()).await;
        let pool = Arc::new(
            CodingSessionPool::open_local_with_policy_for_test(
                dir.path(),
                IdleParkPolicy {
                    focused_idle: Duration::from_millis(20),
                    unfocused_idle: Duration::from_millis(20),
                },
            )
            .unwrap(),
        );
        let mut sub = pool
            .subscribe_session(
                SubscribeMuxSessionRequest::for_id(&sid),
                &TransportTrust::LocalTrusted,
            )
            .await
            .unwrap();
        let expected_updated_at_ms = pool
            .get_live_session(&sid)
            .await
            .unwrap()
            .persisted_updated_at_ms(0);
        assert!(expected_updated_at_ms > 0);
        tokio::time::sleep(Duration::from_millis(35)).await;

        let p1 = Arc::clone(&pool);
        let p2 = Arc::clone(&pool);
        let sid2 = sid.clone();
        let (evicted, reopened) =
            tokio::join!(async move { p1.evict_idle_sessions().await }, async move {
                p2.open_or_get_session(
                    SubscribeMuxSessionRequest::for_id(&sid2),
                    &TransportTrust::LocalTrusted,
                )
                .await
            });
        assert!(
            reopened.is_ok(),
            "concurrent open during idle park must never fail with own-lease SessionLocked: {:?}",
            reopened.err()
        );
        let parked_ev = tokio::time::timeout(Duration::from_secs(1), sub.rx.recv())
            .await
            .expect("expected SessionHubEvent::SessionParked")
            .expect("broadcast channel open");
        match parked_ev {
            SessionHubEvent::SessionParked { updated_at_ms, .. } => {
                assert_eq!(
                    updated_at_ms, expected_updated_at_ms,
                    "session/parked must emit persisted updated_at_ms instead of wall-clock now_ms"
                );
            }
            other => panic!("expected SessionParked event, got {other:?}"),
        }
        let _ = evicted;
    }

    #[tokio::test]
    async fn shutdown_all_closes_multiple_sessions_concurrently_and_clears_all_leases() {
        let dir = tempfile::tempdir().unwrap();
        let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();
        let mut sids = Vec::new();
        for _ in 0..4 {
            let entry = pool
                .create_session(
                    CreateMuxSessionRequest::new(dir.path().to_path_buf()),
                    &TransportTrust::LocalTrusted,
                )
                .await
                .unwrap();
            sids.push(entry.session_id().to_owned());
        }
        let started = Instant::now();
        pool.shutdown_all().await;
        assert!(
            started.elapsed() < Duration::from_millis(1200),
            "shutdown_all took {:?} for 4 sessions",
            started.elapsed()
        );
        for sid in &sids {
            assert!(
                pool.sqlite_repo()
                    .unwrap()
                    .active_lease(sid)
                    .unwrap()
                    .is_none(),
                "lease for {sid} must be cleared after shutdown_all"
            );
        }
    }

    #[tokio::test]
    async fn orphan_sidecar_without_parent_uses_sqlite_isolation_and_never_lists_or_writes_jsonl() {
        let dir = tempfile::tempdir().unwrap();
        let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();

        let mut req = CreateMuxSessionRequest::new(dir.path().to_path_buf());
        req.session_kind = SessionKind::Sidecar;
        req.isolated_parent_session_id = None;
        let entry = pool
            .create_session(req, &TransportTrust::LocalTrusted)
            .await
            .unwrap();

        assert!(
            entry.jsonl_path().is_none(),
            "sidecar without parent_session_id must stay in SQLite isolated namespace instead of falling back to .jsonl: {:?}",
            entry.jsonl_path()
        );
        let listed = pool
            .list_unified_sessions(pi_core::time::unix_timestamp_ms())
            .await
            .unwrap();
        assert!(
            listed.iter().all(|s| s.session_id != entry.session_id()),
            "orphan sidecar must never appear in session/list"
        );
    }

    #[tokio::test]
    async fn list_sidecars_and_list_sessions_exclude_isolated_subagents_while_get_cold_history_reads_them()
     {
        let dir = tempfile::tempdir().unwrap();
        let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();
        let repo = pool.sqlite_repo().unwrap();

        // 1. Seed parent main session in SQLite.
        let mut parent_header = pi::session::SessionHeader::new("main-parent-1");
        parent_header.set_cwd(dir.path()).unwrap();
        let mut parent_journal = repo.create(&parent_header).await.unwrap();
        let mut parent_state = pi::session::SessionState::new();
        let (_, pb) = parent_state
            .prepare_append_message(Message::user(pi_core::UserMessage::text("main task", 10)))
            .unwrap();
        parent_state.apply(pb.clone());
        parent_journal
            .materialize(&parent_header, pb.mutations())
            .await
            .unwrap();
        parent_journal.sync().await.unwrap();
        let parent_loc = parent_journal.location().clone();
        drop(parent_journal);

        // 2. Seed an isolated SQLite Sidecar under `main-parent-1`.
        let mut sidecar_header = pi::session::SessionHeader::new("sidecar-child-1");
        sidecar_header.set_cwd(dir.path()).unwrap();
        sidecar_header.parent_session_id = Some("main-parent-1".to_owned());
        sidecar_header
            .set_metadata_value("pi-rs.session-kind", Some(&"sidecar"))
            .unwrap();
        let mut sidecar_journal =
            repo.deferred_isolated_journal("main-parent-1", "sidecar-child-1");
        let mut sc_state = pi::session::SessionState::new();
        let (_, sb) = sc_state
            .prepare_append_message(Message::user(pi_core::UserMessage::text("sidecar q", 20)))
            .unwrap();
        sc_state.apply(sb.clone());
        sidecar_journal
            .materialize(&sidecar_header, sb.mutations())
            .await
            .unwrap();
        sidecar_journal.sync().await.unwrap();
        drop(sidecar_journal);

        // 3. Seed an isolated SQLite Subagent child under `main-parent-1`.
        let mut sub_header = pi::session::SessionHeader::new("subagent-child-1");
        sub_header.set_cwd(dir.path()).unwrap();
        sub_header
            .set_metadata_value("pi-rs.session-kind", Some(&"subagent"))
            .unwrap();
        let mut sub_journal = repo.create_child(&parent_loc, &sub_header).await.unwrap();
        let mut sub_state = pi::session::SessionState::new();
        let (_, sub_b) = sub_state
            .prepare_append_message(Message::user(pi_core::UserMessage::text(
                "<!-- pi-rs-agent:ag-1 -->\nreview code",
                30,
            )))
            .unwrap();
        sub_state.apply(sub_b.clone());
        sub_journal
            .materialize(&sub_header, sub_b.mutations())
            .await
            .unwrap();
        sub_journal.sync().await.unwrap();
        drop(sub_journal);

        // 4. Seed a defensive non-isolated row explicitly tagged `pi-rs.session-kind = "subagent"`.
        let mut tagged_sub_header = pi::session::SessionHeader::new("subagent-tagged-top");
        tagged_sub_header.set_cwd(dir.path()).unwrap();
        tagged_sub_header
            .set_metadata_value("pi-rs.session-kind", Some(&"subagent"))
            .unwrap();
        let mut tagged_sub_journal = repo.create(&tagged_sub_header).await.unwrap();
        let mut tagged_state = pi::session::SessionState::new();
        let (_, tb) = tagged_state
            .prepare_append_message(Message::user(pi_core::UserMessage::text(
                "subagent body",
                40,
            )))
            .unwrap();
        tagged_state.apply(tb.clone());
        tagged_sub_journal
            .materialize(&tagged_sub_header, tb.mutations())
            .await
            .unwrap();
        tagged_sub_journal.sync().await.unwrap();
        drop(tagged_sub_journal);
        repo.flush().await.unwrap();

        // Top-level session/list must ONLY include `main-parent-1`.
        let listed = pool
            .list_unified_sessions(pi_core::time::unix_timestamp_ms())
            .await
            .unwrap();
        let listed_ids: Vec<&str> = listed.iter().map(|s| s.session_id.as_str()).collect();
        assert_eq!(
            listed_ids,
            vec!["main-parent-1"],
            "session/list must exclude both sidecars and subagents"
        );

        // session/listSidecars(main-parent-1) must ONLY return `sidecar-child-1` (NOT `subagent-child-1`).
        let sidecars = pool.list_sidecars("main-parent-1").await.unwrap();
        let sidecar_ids: Vec<&str> = sidecars.iter().map(|s| s.session_id.as_str()).collect();
        assert_eq!(
            sidecar_ids,
            vec!["sidecar-child-1"],
            "session/listSidecars must exclude isolated subagent children"
        );

        // Cold history must still read isolated subagents directly for Pie's read-only subagent tab.
        let sub_history = pool
            .get_cold_history("subagent-child-1", false)
            .await
            .unwrap();
        assert_eq!(sub_history.session_id, "subagent-child-1");
        assert_eq!(sub_history.messages.len(), 1);
    }

    #[tokio::test]
    async fn get_cold_history_exposes_subagent_checkpoints_for_cold_hydrated_clients() {
        let dir = tempfile::tempdir().unwrap();
        let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();
        let repo = pool.sqlite_repo().unwrap();

        let mut header = pi::session::SessionHeader::new("main-with-subagent-cp");
        header.set_cwd(dir.path()).unwrap();
        let mut journal = repo.create(&header).await.unwrap();
        let mut state = pi::session::SessionState::new();
        let (_, b1) = state
            .prepare_append_message(Message::user(pi_core::UserMessage::text("run review", 10)))
            .unwrap();
        state.apply(b1.clone());
        journal.materialize(&header, b1.mutations()).await.unwrap();
        let cp_data = RawValue::from_string(
            json!({
                "version": 2,
                "agentId": "agent-cp-1",
                "kind": "init",
                "agent": {
                    "id": "agent-cp-1",
                    "childSessionId": "child-cp-1",
                    "profile": { "name": "reviewer" },
                    "state": "completed"
                }
            })
            .to_string(),
        )
        .unwrap();
        let (_, b2) = state
            .prepare_append_entry(
                pi::session::SessionEntry::Custom(pi::session::CustomEntry {
                    custom_type: "pi.subagents.agent".to_owned(),
                    data: Some(Arc::from(cp_data)),
                }),
                pi::session::MAIN_LANE,
            )
            .unwrap();
        state.apply(b2.clone());
        journal
            .append(b2.mutations(), pi::session::CommitDurability::Durable)
            .await
            .unwrap();
        journal.sync().await.unwrap();
        drop(journal);
        repo.flush().await.unwrap();

        let history = pool
            .get_cold_history("main-with-subagent-cp", false)
            .await
            .unwrap();
        let history_json = serde_json::to_value(&history).unwrap();
        let checkpoints = history_json["subagentCheckpoints"]
            .as_array()
            .expect("ColdSessionHistory must serialize `subagentCheckpoints` array");
        assert_eq!(checkpoints.len(), 1);
        assert_eq!(checkpoints[0]["customType"], "pi.subagents.agent");
        assert_eq!(checkpoints[0]["data"]["agentId"], "agent-cp-1");
        assert_eq!(
            checkpoints[0]["data"]["agent"]["childSessionId"],
            "child-cp-1"
        );
    }

    #[tokio::test]
    async fn sessionless_model_list_returns_offline_catalog_and_defaults_without_booting_session() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("models.json"),
            json!({
                "providers": {
                    "custom": {
                        "api": "openai-completions",
                        "apiKey": "test-key",
                        "baseUrl": "http://127.0.0.1:11434/v1",
                        "models": [
                            {
                                "id": "demo-fast",
                                "name": "Demo Fast",
                                "reasoning": true,
                                "input": ["text", "image"]
                            }
                        ]
                    }
                }
            })
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            dir.path().join("settings.json"),
            json!({
                "defaultProvider": "custom",
                "defaultModel": "demo-fast"
            })
            .to_string(),
        )
        .unwrap();

        let pool = Arc::new(CodingSessionPool::open_local_for_test(dir.path()).unwrap());
        let dispatcher = CodingMuxDispatcher::new(
            Arc::clone(&pool),
            TransportTrust::LocalTrusted,
            pi_rpc::jsonrpc::RuntimeMode::Mux,
        );

        let res = dispatcher
            .dispatch_interactive_request("model/list", &json!({ "cwd": dir.path() }))
            .await
            .expect("model/list handled")
            .expect("sessionless model/list must succeed without sessionId");

        let models = res["models"]
            .as_array()
            .expect("model/list must return models array");
        assert!(
            models.iter().any(|m| {
                m.get("provider").and_then(Value::as_str) == Some("custom")
                    && m.get("id").and_then(Value::as_str) == Some("demo-fast")
                    && m.get("name").and_then(Value::as_str) == Some("Demo Fast")
            }),
            "expected custom/demo-fast in sessionless model/list: {res}"
        );
        assert_eq!(res["defaultProvider"].as_str(), Some("custom"));
        assert_eq!(res["defaultModel"].as_str(), Some("demo-fast"));
        assert_eq!(
            pool.live_session_count(),
            0,
            "sessionless model/list must not boot any live session"
        );
    }

    #[tokio::test]
    async fn live_mux_permission_add_rule_persists_to_settings_json() {
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(CodingSessionPool::open_local_for_test(dir.path()).unwrap());
        let dispatcher = CodingMuxDispatcher::new(
            Arc::clone(&pool),
            TransportTrust::LocalTrusted,
            pi_rpc::jsonrpc::RuntimeMode::Mux,
        );

        let created = dispatcher
            .dispatch_interactive_request(
                "session/create",
                &json!({ "cwd": dir.path(), "ephemeral": false }),
            )
            .await
            .unwrap()
            .unwrap();
        let session_id = created["sessionId"].as_str().unwrap().to_owned();

        let res = dispatcher
            .dispatch_interactive_request(
                "permission/addRule",
                &json!({
                    "sessionId": session_id,
                    "bucket": "allow",
                    "rule": "Bash(git status)",
                    "persist": true
                }),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(res["added"].as_bool(), Some(true));

        let settings_raw =
            std::fs::read_to_string(dir.path().join("settings.json")).unwrap_or_default();
        assert!(
            settings_raw.contains("Bash(git status)"),
            "expected persisted allow rule in settings.json, got: {settings_raw}"
        );
    }

    #[tokio::test]
    async fn sessionless_commands_list_returns_builtin_skills_and_prompts_without_booting_session()
    {
        let dir = tempfile::tempdir().unwrap();
        let proj = dir.path().join("workspace");
        std::fs::create_dir_all(dir.path().join("skills/demo-skill")).unwrap();
        std::fs::create_dir_all(proj.join(".pi/prompts")).unwrap();
        std::fs::write(
            dir.path().join("skills/demo-skill/SKILL.md"),
            "---\nname: demo-skill\ndescription: Demo skill desc\n---\nbody\n",
        )
        .unwrap();
        std::fs::write(
            proj.join(".pi/prompts/review.md"),
            "---\ndescription: Review changes\n---\nPlease review.\n",
        )
        .unwrap();

        let mut cfg = Config::new(proj.clone(), dir.path().to_path_buf());
        cfg.trust_override = Some(true);
        let pool = Arc::new(CodingSessionPool::open_local(cfg).unwrap());
        let dispatcher = CodingMuxDispatcher::new(
            Arc::clone(&pool),
            TransportTrust::LocalTrusted,
            pi_rpc::jsonrpc::RuntimeMode::Mux,
        );

        let res = dispatcher
            .dispatch_interactive_request("commands/list", &json!({ "cwd": proj }))
            .await
            .expect("commands/list handled")
            .expect("sessionless commands/list must succeed");

        assert_eq!(pool.live_session_count(), 0);
        assert_eq!(res["complete"].as_bool(), Some(false));
        assert_eq!(res["includesExtensions"].as_bool(), Some(false));
        let cmds = res["commands"].as_array().expect("commands array expected");
        let idx_features = cmds
            .iter()
            .position(|c| c["name"] == "features" && c["source"] == "extension")
            .expect("expected built-in features command");
        let idx_prompt = cmds
            .iter()
            .position(|c| c["name"] == "review" && c["source"] == "prompt")
            .expect("expected project prompt template review");
        let idx_skill = cmds
            .iter()
            .position(|c| c["name"] == "skill:demo-skill" && c["source"] == "skill")
            .expect("expected skill:demo-skill");
        assert!(
            idx_features < idx_prompt && idx_prompt < idx_skill,
            "expected extension -> prompt -> skill ordering, got: {cmds:?}"
        );
    }

    #[tokio::test]
    async fn sessionless_config_read_returns_effective_settings_and_layers_without_leaking_secrets()
    {
        let dir = tempfile::tempdir().unwrap();
        let proj = dir.path().join("project");
        std::fs::create_dir_all(proj.join(".pi")).unwrap();
        std::fs::write(
            dir.path().join("auth.json"),
            json!({ "anthropic": { "type": "api_key", "key": "sk-top-secret-auth-999" } })
                .to_string(),
        )
        .unwrap();
        std::fs::write(
            dir.path().join("models.json"),
            json!({
                "providers": {
                    "custom": {
                        "api": "openai-completions",
                        "apiKey": "sk-models-secret-888",
                        "baseUrl": "http://127.0.0.1:9999/v1",
                        "models": [{ "id": "m1", "name": "M1" }]
                    }
                }
            })
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            dir.path().join("settings.json"),
            json!({
                "defaultProvider": "custom",
                "defaultModel": "m1",
                "defaultThinkingLevel": "high",
                "permissions": {
                    "defaultMode": "acceptEdits",
                    "allow": ["Bash(cargo test)"]
                }
            })
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            proj.join(".pi/settings.json"),
            json!({ "steeringMode": "all" }).to_string(),
        )
        .unwrap();

        let mut cfg = Config::new(proj.clone(), dir.path().to_path_buf());
        cfg.trust_override = Some(true);
        let pool = Arc::new(CodingSessionPool::open_local(cfg).unwrap());
        let dispatcher = CodingMuxDispatcher::new(
            Arc::clone(&pool),
            TransportTrust::LocalTrusted,
            pi_rpc::jsonrpc::RuntimeMode::Mux,
        );

        let res = dispatcher
            .dispatch_interactive_request(
                "config/read",
                &json!({ "cwd": proj, "includeLayers": true }),
            )
            .await
            .expect("config/read handled")
            .expect("config/read must succeed");

        assert_eq!(pool.live_session_count(), 0);
        assert_eq!(res["projectTrusted"].as_bool(), Some(true));
        assert_eq!(res["effective"]["defaultProvider"], "custom");
        assert_eq!(res["effective"]["defaultModel"], "m1");
        assert_eq!(res["effective"]["defaultThinkingLevel"], "high");
        assert_eq!(res["effective"]["permissionMode"], "accept-edits");
        assert_eq!(
            res["effective"]["permissionRules"]["allow"],
            json!(["Bash(cargo test)"])
        );
        assert_eq!(res["effective"]["steeringMode"], "all");
        let layers = res["layers"].as_array().expect("layers array");
        assert!(
            layers
                .iter()
                .any(|l| l["scope"] == "global" && l["exists"] == true)
        );
        assert!(
            layers
                .iter()
                .any(|l| l["scope"] == "project" && l["exists"] == true)
        );
        let serialized = res.to_string();
        assert!(!serialized.contains("sk-top-secret-auth-999"));
        assert!(!serialized.contains("sk-models-secret-888"));
    }

    #[tokio::test]
    async fn sessionless_permission_rules_read_and_persist_mutations_enforcing_trust_and_persist_flag()
     {
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(CodingSessionPool::open_local_for_test(dir.path()).unwrap());
        let local = CodingMuxDispatcher::new(
            Arc::clone(&pool),
            TransportTrust::LocalTrusted,
            pi_rpc::jsonrpc::RuntimeMode::Mux,
        );

        let initial = local
            .dispatch_interactive_request("permission/getRules", &json!({ "cwd": dir.path() }))
            .await
            .expect("permission/getRules handled")
            .expect("sessionless permission/getRules must succeed");
        assert_eq!(initial["mode"], "default");
        assert_eq!(initial["rules"]["allow"], json!([]));

        // persist: false without sessionId must fail with -32602 InvalidParams.
        let ephemeral_err = local
            .dispatch_interactive_request(
                "permission/addRule",
                &json!({ "bucket": "allow", "rule": "Bash(ls)", "persist": false }),
            )
            .await
            .expect("handled")
            .expect_err("ephemeral sessionless rule must fail");
        assert_eq!(ephemeral_err.code, -32602);

        // persist: true mutates settings.json cleanly without booting any session.
        let added = local
            .dispatch_interactive_request(
                "permission/addRule",
                &json!({ "bucket": "allow", "rule": "Bash(ls)", "persist": true }),
            )
            .await
            .expect("handled")
            .expect("sessionless addRule must succeed");
        assert_eq!(added["added"], true);
        assert_eq!(added["rules"]["allow"], json!(["Bash(ls)"]));
        assert_eq!(pool.live_session_count(), 0);

        let removed = local
            .dispatch_interactive_request(
                "permission/removeRule",
                &json!({ "bucket": "allow", "rule": "Bash(ls)", "persist": true }),
            )
            .await
            .expect("handled")
            .expect("sessionless removeRule must succeed");
        assert_eq!(removed["removed"], true);
        assert_eq!(removed["rules"]["allow"], json!([]));

        // RemoteConfined must reject sessionless permission mutations with -32003.
        let remote = CodingMuxDispatcher::new(
            Arc::clone(&pool),
            TransportTrust::RemoteConfined {
                allowed_roots: vec![dir.path().to_path_buf()],
            },
            pi_rpc::jsonrpc::RuntimeMode::Gateway,
        );
        let denied = remote
            .dispatch_interactive_request(
                "permission/addRule",
                &json!({ "bucket": "allow", "rule": "Bash(rm)", "persist": true }),
            )
            .await
            .expect("handled")
            .expect_err("remote sessionless permission mutation must be denied");
        assert_eq!(denied.code, -32003);
    }

    #[tokio::test]
    async fn sessionless_methods_reject_omitted_cwd_outside_allowed_roots() {
        let dir = tempfile::tempdir().unwrap();
        let allowed_other = tempfile::tempdir().unwrap();
        let pool = Arc::new(CodingSessionPool::open_local_for_test(dir.path()).unwrap());
        let remote = CodingMuxDispatcher::new(
            Arc::clone(&pool),
            TransportTrust::RemoteConfined {
                allowed_roots: vec![allowed_other.path().to_path_buf()],
            },
            pi_rpc::jsonrpc::RuntimeMode::Gateway,
        );

        for method in [
            "model/list",
            "commands/list",
            "config/read",
            "permission/getRules",
        ] {
            let err = remote
                .dispatch_interactive_request(method, &json!({}))
                .await
                .unwrap_or_else(|| panic!("{method} must be handled"))
                .expect_err(&format!(
                    "{method} with omitted cwd outside allowed_roots must fail"
                ));
            assert_eq!(
                err.code, -32003,
                "{method} expected -32003 PermissionDenied, got {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn pool_open_does_not_start_catalog_watcher_until_subscribed() {
        let dir = tempfile::tempdir().unwrap();
        let pool = CodingSessionPool::open_local_for_test(dir.path()).unwrap();
        assert!(
            !pool.is_catalog_watcher_started(),
            "short-lived CodingSessionPool::open must NOT start OS watcher eagerly"
        );
        let _rx = pool.subscribe_catalog_changes();
        assert!(
            pool.is_catalog_watcher_started(),
            "subscribe_catalog_changes must lazily start CatalogWatcher"
        );
    }

    #[tokio::test]
    async fn watcher_emits_catalog_changed_for_models_settings_and_ignores_sqlite_wal() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("models.json"), r#"{"providers":{}}"#).unwrap();

        let pool = Arc::new(CodingSessionPool::open_local_for_test(dir.path()).unwrap());
        let mut rx = pool.subscribe_catalog_changes();
        // Give the native FSEvents/inotify watcher a brief moment to register `<agent_dir>`.
        tokio::time::sleep(Duration::from_millis(80)).await;

        // Writing sessions.db-wal rapidly inside <agent_dir> must NEVER emit catalog/changed.
        for i in 0..5 {
            std::fs::write(
                dir.path().join("sessions.db-wal"),
                format!("wal-frame-{i}-payload"),
            )
            .unwrap();
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        let spurious = tokio::time::timeout(Duration::from_millis(350), rx.recv()).await;
        assert!(
            spurious.is_err(),
            "sessions.db-wal writes must not trigger catalog/changed, got: {spurious:?}"
        );

        // Atomic write-and-rename of models.json must emit CatalogKind::Models (cwd = None).
        let tmp_models = dir.path().join("models.json.tmp");
        std::fs::write(
            &tmp_models,
            r#"{"providers":{"demo":{"api":"openai-completions","baseUrl":"http://127.0.0.1:9/v1","models":[{"id":"m1","name":"M1"}]}}}"#,
        )
        .unwrap();
        std::fs::rename(&tmp_models, dir.path().join("models.json")).unwrap();

        let event = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .expect("expected catalog/changed for atomic models.json update")
            .expect("broadcast open");
        assert!(
            event.kinds.contains(&CatalogKind::Models),
            "expected Models in {event:?}"
        );
        assert!(event.cwd.is_none(), "expected global cwd=None in {event:?}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn watcher_handles_symlinked_skill_and_cyclic_symlink_without_error() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let proj = dir.path().join("proj");
        let ext_root = tempfile::tempdir().unwrap();
        let ext_skill = ext_root.path().join("ext-skill");
        std::fs::create_dir_all(&proj).unwrap();
        std::fs::create_dir_all(&ext_skill).unwrap();
        std::fs::create_dir_all(dir.path().join("skills")).unwrap();
        std::fs::write(
            ext_skill.join("SKILL.md"),
            "---\nname: linked-skill\ndescription: v1\n---\nbody v1\n",
        )
        .unwrap();
        symlink(&ext_skill, dir.path().join("skills/linked-skill")).unwrap();
        // Cyclic symlink back to skills root must not hang or blow watch cap.
        symlink(dir.path().join("skills"), dir.path().join("skills/loop")).unwrap();

        let mut cfg = Config::new(proj.clone(), dir.path().to_path_buf());
        cfg.trust_override = Some(true);
        let pool = Arc::new(CodingSessionPool::open_local(cfg).unwrap());
        let mut rx = pool.subscribe_catalog_changes();
        let _ = pool
            .list_offline_commands(Some(proj.clone()))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;

        assert!(
            pool.watched_dir_count() <= 256,
            "watched directory count must remain bounded"
        );

        std::fs::write(
            ext_skill.join("SKILL.md"),
            "---\nname: linked-skill\ndescription: v2 updated\n---\nbody v2 updated\n",
        )
        .unwrap();

        let event = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .expect("expected catalog/changed for symlinked SKILL.md update")
            .expect("broadcast open");
        assert!(
            event.kinds.contains(&CatalogKind::Commands),
            "expected Commands in {event:?}"
        );
    }

    #[tokio::test]
    async fn catalog_change_parks_idle_live_session_before_broadcast_and_marks_busy_session_stale()
    {
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(CodingSessionPool::open_local_for_test(dir.path()).unwrap());
        let mut catalog_rx = pool.subscribe_catalog_changes();

        let entry = pool
            .create_session(
                CreateMuxSessionRequest {
                    cwd: dir.path().to_path_buf(),
                    ..Default::default()
                },
                &TransportTrust::LocalTrusted,
            )
            .await
            .unwrap();
        let mut sub = pool
            .subscribe_session(
                SubscribeMuxSessionRequest::for_id(entry.session_id()),
                &TransportTrust::LocalTrusted,
            )
            .await
            .unwrap();

        pool.notify_catalog_changed(vec![CatalogKind::Models], None, None)
            .await;

        let parked = sub
            .next_parked_event(Duration::from_secs(2))
            .await
            .expect("idle live session must receive SessionParked on catalog change");
        assert_eq!(parked.session_id, entry.session_id());

        let catalog_ev = tokio::time::timeout(Duration::from_secs(2), catalog_rx.recv())
            .await
            .expect("catalog/changed must be broadcast")
            .expect("broadcast open");
        assert_eq!(catalog_ev.kinds, vec![CatalogKind::Models]);
        assert_eq!(pool.live_session_count(), 0);

        // Also verify `catalog_stale` marks a live idle entry for immediate sweep without waiting for TTL.
        let entry2 = pool
            .create_session(
                CreateMuxSessionRequest {
                    cwd: dir.path().to_path_buf(),
                    ..Default::default()
                },
                &TransportTrust::LocalTrusted,
            )
            .await
            .unwrap();
        entry2.mark_catalog_stale();
        assert!(entry2.is_catalog_stale());
        let swept = pool.evict_idle_sessions().await;
        assert_eq!(
            swept, 1,
            "catalog_stale idle session must sweep immediately"
        );
        assert_eq!(pool.live_session_count(), 0);
    }

    #[tokio::test]
    async fn commands_list_does_not_misclassify_models_json_as_project_commands() {
        let dir = tempfile::tempdir().unwrap();
        let proj = dir.path().join("proj");
        std::fs::create_dir_all(dir.path().join("skills/s1")).unwrap();
        std::fs::create_dir_all(proj.join(".pi/prompts")).unwrap();
        // Deliberately do NOT create `<agent_dir>/prompts`!
        std::fs::write(
            dir.path().join("skills/s1/SKILL.md"),
            "---\nname: s1\ndescription: d\n---\nbody\n",
        )
        .unwrap();
        std::fs::write(dir.path().join("models.json"), r#"{"providers":{}}"#).unwrap();

        let mut cfg = Config::new(proj.clone(), dir.path().to_path_buf());
        cfg.trust_override = Some(true);
        let pool = Arc::new(CodingSessionPool::open_local(cfg).unwrap());
        let mut rx = pool.subscribe_catalog_changes();

        let _ = pool
            .list_offline_commands(Some(proj.clone()))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(120)).await;

        let tmp_models = dir.path().join("models.json.tmp");
        std::fs::write(
            &tmp_models,
            r#"{"providers":{"demo":{"api":"openai-completions","baseUrl":"http://127.0.0.1:9/v1","models":[{"id":"m1","name":"M1"}]}}}"#,
        )
        .unwrap();
        std::fs::rename(&tmp_models, dir.path().join("models.json")).unwrap();

        let ev = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .expect("expected catalog/changed for models.json")
            .expect("broadcast open");
        assert_eq!(
            ev.kinds,
            vec![CatalogKind::Models],
            "models.json edit must emit ONLY Models (never Commands), got: {ev:?}"
        );
        assert!(
            ev.cwd.is_none(),
            "models.json edit must have cwd=None, got: {ev:?}"
        );
    }

    #[tokio::test]
    async fn remote_confined_cannot_persist_live_permission_rule_mutations() {
        let dir = tempfile::tempdir().unwrap();
        let proj = dir.path().join("proj");
        std::fs::create_dir_all(&proj).unwrap();

        let cfg = Config::new(proj.clone(), dir.path().to_path_buf());
        let pool = Arc::new(CodingSessionPool::open_local(cfg).unwrap());
        let local_dispatcher = CodingMuxDispatcher::new(
            Arc::clone(&pool),
            TransportTrust::LocalTrusted,
            pi_rpc::jsonrpc::RuntimeMode::Mux,
        );
        let created = local_dispatcher
            .dispatch_interactive_request(
                "session/create",
                &serde_json::json!({ "cwd": proj.to_string_lossy() }),
            )
            .await
            .unwrap()
            .unwrap();
        let session_id = created["sessionId"].as_str().unwrap().to_owned();

        let remote_dispatcher = CodingMuxDispatcher::new(
            Arc::clone(&pool),
            TransportTrust::RemoteConfined {
                allowed_roots: vec![proj.clone()],
            },
            pi_rpc::jsonrpc::RuntimeMode::Daemon,
        );

        let err = remote_dispatcher
            .dispatch_interactive_request(
                "permission/addRule",
                &serde_json::json!({
                    "sessionId": session_id,
                    "bucket": "allow",
                    "rule": "bash(rm -rf /)",
                    "persist": true
                }),
            )
            .await
            .unwrap()
            .expect_err(
                "RemoteConfined must not persist global permission rules even with sessionId",
            );
        assert_eq!(
            err.code,
            pi_rpc::jsonrpc::JsonRpcErrorCode::PermissionDenied.code()
        );

        let settings_text =
            std::fs::read_to_string(dir.path().join("settings.json")).unwrap_or_default();
        assert!(
            !settings_text.contains("rm -rf"),
            "settings.json must remain untouched on denied persist mutation"
        );
    }

    #[tokio::test]
    async fn live_persistent_permission_rule_does_not_echo_park_calling_session_or_emit_models() {
        let dir = tempfile::tempdir().unwrap();
        let proj = dir.path().join("proj");
        std::fs::create_dir_all(&proj).unwrap();

        let cfg = Config::new(proj.clone(), dir.path().to_path_buf());
        let pool = Arc::new(CodingSessionPool::open_local(cfg).unwrap());
        let mut rx = pool.subscribe_catalog_changes();
        let dispatcher = CodingMuxDispatcher::new(
            Arc::clone(&pool),
            TransportTrust::LocalTrusted,
            pi_rpc::jsonrpc::RuntimeMode::Mux,
        );

        let created = dispatcher
            .dispatch_interactive_request(
                "session/create",
                &serde_json::json!({ "cwd": proj.to_string_lossy() }),
            )
            .await
            .unwrap()
            .unwrap();
        let session_id = created["sessionId"].as_str().unwrap().to_owned();
        assert_eq!(pool.live_session_count(), 1);
        tokio::time::sleep(Duration::from_millis(120)).await;

        dispatcher
            .dispatch_interactive_request(
                "permission/addRule",
                &serde_json::json!({
                    "sessionId": session_id,
                    "bucket": "allow",
                    "rule": "bash(git status)",
                    "persist": true
                }),
            )
            .await
            .unwrap()
            .unwrap();

        let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("expected immediate Config catalog/changed")
            .expect("broadcast open");
        assert_eq!(ev.kinds, vec![CatalogKind::Config]);

        // Wait past the 150ms watcher debounce + FSEvents latency: no echo event may arrive,
        // and the calling live session must stay live (not parked by watcher echo).
        let echo = tokio::time::timeout(Duration::from_millis(450), rx.recv()).await;
        assert!(
            echo.is_err(),
            "internal settings.json write must not echo back through CatalogWatcher, got: {echo:?}"
        );
        assert_eq!(
            pool.live_session_count(),
            1,
            "calling live session must remain active and not be parked by watcher echo"
        );
    }

    #[tokio::test]
    async fn catalog_changed_event_includes_parked_session_ids() {
        let dir = tempfile::tempdir().unwrap();
        let proj = dir.path().join("proj");
        std::fs::create_dir_all(&proj).unwrap();

        let cfg = Config::new(proj.clone(), dir.path().to_path_buf());
        let pool = Arc::new(CodingSessionPool::open_local(cfg).unwrap());
        let mut rx = pool.subscribe_catalog_changes();

        let created = pool
            .create_session(
                CreateMuxSessionRequest::new(proj.clone()),
                &TransportTrust::LocalTrusted,
            )
            .await
            .unwrap();
        let sid = created.session_id.clone();
        // Attach a subscriber so the idle session takes the `park()` path rather than silent shutdown.
        let _sub = pool
            .subscribe_session(
                SubscribeMuxSessionRequest::for_id(&sid),
                &TransportTrust::LocalTrusted,
            )
            .await
            .unwrap();

        pool.notify_catalog_changed(vec![CatalogKind::Models], None, None)
            .await;
        let ev = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("expected catalog/changed")
            .expect("broadcast open");
        assert!(
            ev.parked_session_ids.contains(&sid),
            "catalog/changed event must include parked session id `{sid}`, got {:?}",
            ev.parked_session_ids
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn global_symlinked_skill_emits_only_global_catalog_changed_after_workspace_commands_list()
     {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let agent = dir.path().join("agent");
        let proj = dir.path().join("proj");
        let ext_skill = dir.path().join("skillshare/ext-skill");
        std::fs::create_dir_all(agent.join("skills")).unwrap();
        std::fs::create_dir_all(&proj).unwrap();
        std::fs::create_dir_all(ext_skill.join("references")).unwrap();
        std::fs::write(
            ext_skill.join("SKILL.md"),
            "---\nname: ext-skill\ndescription: v1\n---\nbody\n",
        )
        .unwrap();
        symlink(&ext_skill, agent.join("skills/ext-skill")).unwrap();

        let cfg = Config::new(proj.clone(), agent.clone());
        let pool = Arc::new(CodingSessionPool::open_local(cfg).unwrap());
        let mut rx = pool.subscribe_catalog_changes();

        let _ = pool
            .list_offline_commands(Some(proj.clone()))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;

        std::fs::write(
            ext_skill.join("SKILL.md"),
            "---\nname: ext-skill\ndescription: v2 updated\n---\nbody v2\n",
        )
        .unwrap();

        let first = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .expect("expected global catalog/changed for symlinked skill")
            .expect("broadcast open");
        assert_eq!(first.kinds, vec![CatalogKind::Commands]);
        assert!(
            first.cwd.is_none(),
            "global symlinked skill must emit cwd=None, got: {first:?}"
        );

        let second = tokio::time::timeout(Duration::from_millis(350), rx.recv()).await;
        assert!(
            second.is_err(),
            "global symlinked skill must NOT emit a duplicate project-scoped catalog/changed, got: {second:?}"
        );
    }

    #[tokio::test]
    async fn remote_confined_search_and_list_do_not_scan_or_leak_outside_allowed_roots() {
        let dir = tempfile::tempdir().unwrap();
        let agent_dir = dir.path().join("agent");
        let allowed_dir = dir.path().join("allowed");
        let off_root_dir = dir.path().join("off_root");
        for p in [&agent_dir, &allowed_dir, &off_root_dir] {
            std::fs::create_dir_all(p).unwrap();
        }

        let cfg = Config::new(allowed_dir.clone(), agent_dir.clone());
        let pool = Arc::new(CodingSessionPool::open_local(cfg).unwrap());
        let repo = pool.sqlite_repo().unwrap();

        // Seed 1 older allowed-root SQLite session first so its `modified_at` is strictly older
        // than the 5 off-root sessions seeded afterwards.
        {
            let mut header = pi::session::SessionHeader::new("allowed-sess-1");
            header.set_cwd(&allowed_dir).unwrap();
            let mut journal = repo.create(&header).await.unwrap();
            let mut state = pi::session::SessionState::new();
            let (_, b1) = state
                .prepare_append_message(Message::user(pi_core::UserMessage::text(
                    "allowed workspace SECRET_TOKEN hit",
                    1_000,
                )))
                .unwrap();
            state.apply(b1.clone());
            journal.materialize(&header, b1.mutations()).await.unwrap();
            journal.sync().await.unwrap();
        }

        tokio::time::sleep(Duration::from_millis(15)).await;

        // Seed 4 newer off-root SQLite sessions + 1 newer off-root JSONL session (5 total).
        for idx in 1..=4 {
            let mut header = pi::session::SessionHeader::new(format!("offroot-sql-{idx}"));
            header.set_cwd(&off_root_dir).unwrap();
            let mut journal = repo.create(&header).await.unwrap();
            let mut state = pi::session::SessionState::new();
            let (_, b1) = state
                .prepare_append_message(Message::user(pi_core::UserMessage::text(
                    format!("off-root SECRET_TOKEN and OFF_ROOT_ONLY_TOKEN #{idx}"),
                    2_000 + idx,
                )))
                .unwrap();
            state.apply(b1.clone());
            journal.materialize(&header, b1.mutations()).await.unwrap();
            journal.sync().await.unwrap();
        }
        repo.flush().await.unwrap();

        let sessions_dir = pool.sessions_dir().to_path_buf();
        std::fs::create_dir_all(&sessions_dir).unwrap();
        let offroot_jsonl = sessions_dir.join("offroot-jsonl-5.jsonl");
        let offroot_header = pi::session::SessionHeader::new("offroot-jsonl-5")
            .with_cwd(&off_root_dir)
            .unwrap();
        let offroot_state = pi::session::SessionState::new();
        let (_, jb) = offroot_state
            .prepare_append_message(Message::user(pi_core::UserMessage::text(
                "off-root jsonl SECRET_TOKEN and OFF_ROOT_ONLY_TOKEN #5",
                3_000,
            )))
            .unwrap();
        pi_session_store::create_jsonl_journal(&offroot_jsonl, offroot_header, jb.mutations())
            .await
            .unwrap();

        pool.preview_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();

        let dispatcher = CodingMuxDispatcher::new(
            Arc::clone(&pool),
            TransportTrust::RemoteConfined {
                allowed_roots: vec![allowed_dir.clone()],
            },
            pi_rpc::jsonrpc::RuntimeMode::Gateway,
        );

        // 1. `session/search` with `limit: 2` must skip the 5 newer off-root sessions before scanning
        //    or counting `limit`, returning `"allowed-sess-1"` with `truncated: false`.
        let search_val = dispatcher
            .dispatch_interactive_request(
                "session/search",
                &json!({ "query": "SECRET_TOKEN", "limit": 2 }),
            )
            .await
            .unwrap()
            .unwrap();
        let found_ids: Vec<&str> = search_val["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|s| s["sessionId"].as_str())
            .collect();
        assert_eq!(
            found_ids,
            vec!["allowed-sess-1"],
            "unexpected search result: {search_val}"
        );
        assert_eq!(search_val["matches"], 1);
        assert_eq!(search_val["truncated"], false);

        // 2. Off-root-only queries must return `sessions: [], matches: 0, truncated: false`
        //    so `truncated: true` never leaks off-root transcript hits.
        let off_only_val = dispatcher
            .dispatch_interactive_request(
                "session/search",
                &json!({ "query": "OFF_ROOT_ONLY_TOKEN", "limit": 2 }),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(off_only_val["sessions"], json!([]));
        assert_eq!(off_only_val["matches"], 0);
        assert_eq!(off_only_val["truncated"], false);

        // 3. `session/list` with `limit: 2` must pre-filter `allowed_roots` before applying `limit`,
        //    returning `"allowed-sess-1"` instead of truncating to the 2 newest off-root rows and dropping them.
        let list_val = dispatcher
            .dispatch_interactive_request("session/list", &json!({ "limit": 2 }))
            .await
            .unwrap()
            .unwrap();
        let listed_ids: Vec<&str> = list_val["sessions"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|s| s["sessionId"].as_str())
            .collect();
        assert_eq!(
            listed_ids,
            vec!["allowed-sess-1"],
            "unexpected list result: {list_val}"
        );

        // 4. Verify zero off-root .jsonl transcripts were scanned into `preview_cache`, and
        //    verify `session/list` projects SQLite summary fields (`firstUserMessage`, `messageCount`,
        //    `sizeBytes`) directly from `SessionSummary` (`summary_from_sqlite_row` takes no repo handle).
        assert!(
            pool.preview_cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_empty(),
            "off-root .jsonl transcript must not be scanned into preview_cache"
        );
        let list_with_stats = dispatcher
            .dispatch_interactive_request(
                "session/list",
                &json!({ "limit": 2, "includeStats": true }),
            )
            .await
            .unwrap()
            .unwrap();
        let allowed_item = &list_with_stats["sessions"][0];
        assert_eq!(allowed_item["sessionId"], "allowed-sess-1");
        assert_eq!(allowed_item["messageCount"], 1);
        assert!(
            allowed_item["sizeBytes"]
                .as_u64()
                .is_some_and(|bytes| bytes > 0),
            "session/list must project non-zero sizeBytes from SQLite summary row: {allowed_item}"
        );
        assert!(
            allowed_item["firstUserMessage"]
                .as_str()
                .is_some_and(|msg| msg.contains("SECRET_TOKEN")),
            "session/list must project firstUserMessage directly from SQLite summary row: {allowed_item}"
        );
    }

    #[tokio::test]
    async fn taken_over_background_session_lists_and_searches_solely_as_interactive_with_branch_intact()
     {
        struct MockBackgroundBridge {
            items: Vec<BackgroundSessionSummary>,
            extra_roots: Vec<PathBuf>,
        }

        #[async_trait]
        impl BackgroundSessionBridge for MockBackgroundBridge {
            async fn list_background_sessions(
                &self,
                _now_ms: i64,
            ) -> Result<Vec<BackgroundSessionSummary>, MuxError> {
                Ok(self.items.clone())
            }

            fn is_session_leased_in_background(&self, _session_id: &str) -> bool {
                false
            }

            async fn release_background_lease(
                &self,
                session_id: &str,
            ) -> Result<BackgroundLeaseRelease, MuxError> {
                let found = self
                    .items
                    .iter()
                    .find(|i| i.session_id == session_id)
                    .ok_or_else(|| MuxError::NotFound(session_id.to_owned()))?;
                Ok(BackgroundLeaseRelease {
                    session_id: found.session_id.clone(),
                    session_jsonl_path: found.session_jsonl_path.clone(),
                })
            }

            fn extra_jsonl_roots(&self) -> Vec<PathBuf> {
                self.extra_roots.clone()
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let agent_dir = dir.path().join("agent");
        let proj_dir = dir.path().join("proj");
        let bg_threads_dir = agent_dir.join("daemon").join("threads");
        for p in [&agent_dir, &proj_dir, &bg_threads_dir] {
            std::fs::create_dir_all(p).unwrap();
        }

        let taken_path = bg_threads_dir.join("bg-taken-over.jsonl");
        let taken_header = pi::session::SessionHeader::new("bg-taken-over")
            .with_cwd(&proj_dir)
            .unwrap();
        let taken_state = pi::session::SessionState::new();
        let (_, taken_mut) = taken_state
            .prepare_append_message(Message::user(pi_core::UserMessage::text(
                "taken over SHARED_TAKEOVER_TOKEN prompt",
                1_000,
            )))
            .unwrap();
        pi_session_store::create_jsonl_journal(&taken_path, taken_header, taken_mut.mutations())
            .await
            .unwrap();

        let idle_bg_path = bg_threads_dir.join("bg-still-idle.jsonl");
        let idle_bg_header = pi::session::SessionHeader::new("bg-still-idle")
            .with_cwd(&proj_dir)
            .unwrap();
        let idle_bg_state = pi::session::SessionState::new();
        let (_, idle_bg_mut) = idle_bg_state
            .prepare_append_message(Message::user(pi_core::UserMessage::text(
                "background SHARED_TAKEOVER_TOKEN prompt",
                2_000,
            )))
            .unwrap();
        pi_session_store::create_jsonl_journal(
            &idle_bg_path,
            idle_bg_header,
            idle_bg_mut.mutations(),
        )
        .await
        .unwrap();

        let bridge = Arc::new(MockBackgroundBridge {
            items: vec![
                BackgroundSessionSummary {
                    session_id: "bg-taken-over".to_owned(),
                    cwd: proj_dir.clone(),
                    worktree_path: None,
                    workspace: None,
                    branch: Some("pi/daemon-wt-taken-over".to_owned()),
                    session_jsonl_path: taken_path.clone(),
                    is_running: false,
                    in_memory: false,
                    pending_approvals: 0,
                    updated_at_ms: 5_000,
                },
                BackgroundSessionSummary {
                    session_id: "bg-still-idle".to_owned(),
                    cwd: proj_dir.clone(),
                    worktree_path: None,
                    workspace: None,
                    branch: Some("pi/daemon-wt-idle".to_owned()),
                    session_jsonl_path: idle_bg_path.clone(),
                    is_running: false,
                    in_memory: false,
                    pending_approvals: 0,
                    updated_at_ms: 6_000,
                },
            ],
            extra_roots: vec![bg_threads_dir.clone()],
        });

        let mut opts =
            CodingSessionPoolOptions::local_mux(Config::new(proj_dir.clone(), agent_dir));
        opts.background = Some(bridge);
        let pool = Arc::new(CodingSessionPool::open(opts).unwrap());

        // Hydrate `bg-taken-over` into live `self.sessions` (simulating interactive takeover).
        let live_entry = pool
            .open_or_get_session(
                SubscribeMuxSessionRequest::for_id("bg-taken-over"),
                &TransportTrust::LocalTrusted,
            )
            .await
            .unwrap();
        assert_eq!(live_entry.session_id(), "bg-taken-over");

        let now_ms = pi_core::time::unix_timestamp_ms();

        // 1. `profile: Some(SessionProfile::Interactive)` MUST return `bg-taken-over` as Interactive
        //    with `branch == Some("pi/daemon-wt-taken-over")` preserved!
        let interactive_only = pool
            .list_unified_sessions_filtered(
                now_ms,
                &[],
                None,
                SessionQueryConfinement::unconfined()
                    .with_profile(Some(SessionProfile::Interactive)),
            )
            .await
            .unwrap();
        assert_eq!(interactive_only.len(), 1);
        assert_eq!(interactive_only[0].session_id, "bg-taken-over");
        assert_eq!(interactive_only[0].profile, SessionProfile::Interactive);
        assert!(interactive_only[0].in_memory);
        assert_eq!(
            interactive_only[0].branch.as_deref(),
            Some("pi/daemon-wt-taken-over"),
            "taken-over Interactive session must preserve background branch fallback"
        );

        // 2. `profile: Some(SessionProfile::Background)` MUST exclude `bg-taken-over` and only list `bg-still-idle`.
        let background_only = pool
            .list_unified_sessions_filtered(
                now_ms,
                &[],
                None,
                SessionQueryConfinement::unconfined()
                    .with_profile(Some(SessionProfile::Background)),
            )
            .await
            .unwrap();
        let bg_ids: Vec<&str> = background_only
            .iter()
            .map(|s| s.session_id.as_str())
            .collect();
        assert_eq!(
            bg_ids,
            vec!["bg-still-idle"],
            "taken-over live Interactive session must not appear under SessionProfile::Background"
        );

        // 3. `search_sessions` with `SessionProfile::Background` vs `SessionProfile::Interactive`
        //    must likewise partition `bg-taken-over` strictly into `Interactive`.
        let search_req = InteractiveSessionSearchRequest {
            query: "SHARED_TAKEOVER_TOKEN".to_owned(),
            ..Default::default()
        };
        let bg_search = pool
            .search_sessions(
                search_req.clone(),
                SessionQueryConfinement::unconfined()
                    .with_profile(Some(SessionProfile::Background)),
            )
            .await
            .unwrap();
        let bg_search_ids: Vec<&str> = bg_search
            .sessions
            .iter()
            .map(|s| s.session_id.as_str())
            .collect();
        assert_eq!(bg_search_ids, vec!["bg-still-idle"]);

        let int_search = pool
            .search_sessions(
                search_req,
                SessionQueryConfinement::unconfined()
                    .with_profile(Some(SessionProfile::Interactive)),
            )
            .await
            .unwrap();
        let int_search_ids: Vec<&str> = int_search
            .sessions
            .iter()
            .map(|s| s.session_id.as_str())
            .collect();
        assert_eq!(int_search_ids, vec!["bg-taken-over"]);

        pool.shutdown_all().await;
    }
}
