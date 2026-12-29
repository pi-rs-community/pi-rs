//! Interactive coding session pool hosted inside `pi-daemon` alongside background channel runs.
//!
//! Each live interactive session wraps a standard [`pi_coding::ProductSessionFactory`] session
//! driven in-process via [`pi_rpc::ui::RpcConnection::channel_pair`] and fans out sequenced
//! events through a [`SessionBroadcastHub`] so remote mobile/desktop clients can freely detach
//! and reconnect without terminating the running agent.

pub mod hub;

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, UNIX_EPOCH};

use pi::SessionManager;
use pi::session::{
    CreateSessionOptions, ForkOptions, ForkPosition, OpenSessionOptions, PluginContextBinding,
    Session, SessionDocument, SessionEntry, SessionHeader, SessionRepository, SessionSource,
    SessionStore,
};
use pi_agent::permissions::{InteractivePermissionController, PermissionRuleSet};
use pi_coding::CreateSessionOptionsWorkspaceExt;
use pi_coding::SessionHeaderWorkspaceExt;
use pi_coding::{
    Config, ProjectTrustService, jsonl_session_options, load_coding_workspace,
    resolve_configured_session_dir,
};
use pi_contract::{PresentationMode, SessionExecutionOrigin};
use pi_core::{ContentBlock, Message};
use pi_daemon_store::{DaemonError, OwnerPermissionMode};
use pi_js_plugin::JsPluginHost;
use pi_rpc::schema::RpcEventFrame;
use pi_rpc::ui::{RpcChannelReceiver, RpcChannelSender, RpcConnection, RpcUiBridge};
use pi_session_jsonl::{JsonlSessionRepo, jsonl_metadata};
use pi_session_sqlite::{LeaseHolderKind, SessionLease, SqliteSessionRepo};
use pi_settings::SettingsManager;
use pi_workspace::CodingContextExt as _;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::{Value, json};
use tokio::sync::{Notify, RwLock, oneshot, watch};
use uuid::Uuid;

use crate::DaemonSessionHost;

use crate::host::DaemonSessionRunner;
pub use hub::{
    MAX_RING_BYTES, MAX_RING_EVENTS, SequencedRpcEvent, SessionBroadcastHub, SessionHubEvent,
    SubscribePlan,
};

/// Default idle eviction TTL for daemon-hosted interactive sessions (30 minutes).
pub const DEFAULT_INTERACTIVE_IDLE_TTL: Duration = Duration::from_secs(30 * 60);

/// Default timeout for internal snapshot / RPC queries executed against an interactive session.
const INTERNAL_RPC_TIMEOUT: Duration = Duration::from_secs(30);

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

/// Result returned when an isolated Sidecar session is promoted to a main session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromoteSessionResult {
    pub session_id: String,
    pub session_kind: SessionKind,
    pub jsonl_path: PathBuf,
}

/// Request payload to create a new daemon-hosted interactive coding session.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateInteractiveSessionRequest {
    pub cwd: PathBuf,
    #[serde(default)]
    pub workspace_preset: Option<String>,
    #[serde(default)]
    pub additional_directories: Vec<PathBuf>,
    #[serde(default)]
    pub permission_mode: Option<OwnerPermissionMode>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub session_kind: SessionKind,
    #[serde(default)]
    pub parent_session_id: Option<String>,
    /// Ephemeral in-memory session (never written to `sessions.db` or disk).
    #[serde(default)]
    pub ephemeral: bool,
    /// Local-only extra JS extension paths (e.g. `pi-gpui-bridge.ts`, app plugin extensions).
    /// Intentionally skipped during serde deserialization so remote `/v1/sessions` or `/v1/ws`
    /// callers can never inject arbitrary extension paths; only trusted local `daemon.sock`
    /// populates this field explicitly.
    #[serde(skip)]
    pub extensions: Vec<PathBuf>,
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

/// Per-session hits returned by [`InteractiveSessionManager::search_sessions`].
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

/// Aggregated response returned by [`InteractiveSessionManager::search_sessions`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InteractiveSessionSearchResponse {
    pub sessions: Vec<InteractiveSessionSearchSessionHits>,
    pub matches: usize,
    pub truncated: bool,
}

/// Result returned by multi-client-safe [`InteractiveSessionManager::fork_or_clone_session`].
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

/// Unified session summary merging live interactive sessions, background daemon sessions,
/// and persisted on-disk v4 JSONL files.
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

/// RAII subscription counter guard for tracking attached remote clients per session.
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

/// One live interactive coding session hosted in-memory inside `pi-daemon`.
pub struct InteractiveSessionEntry {
    session_id: String,
    session_kind: SessionKind,
    ephemeral: bool,
    parent_session_id: Option<String>,
    cwd: PathBuf,
    workspace_preset: Option<String>,
    jsonl_path: Option<PathBuf>,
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
    _sqlite_lease: Option<SessionLease>,
}

impl InteractiveSessionEntry {
    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    pub fn session_kind(&self) -> SessionKind {
        self.session_kind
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
    ) -> Result<Value, DaemonError> {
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
    ) -> Result<(Value, u64), DaemonError> {
        self.touch();
        let Some(obj) = command.as_object_mut() else {
            return Err(DaemonError::InvalidInput(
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
            return Err(DaemonError::TransientStorage(format!(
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
            Ok(Err(_)) => Err(DaemonError::TransientStorage(format!(
                "interactive session {} closed before answering RPC command",
                self.session_id
            ))),
            Err(_) => {
                self.pending_responses
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .remove(&wire_id);
                Err(DaemonError::TransientStorage(format!(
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
    pub fn send_rpc_raw(&self, payload: Value, actor_device: &str) -> Result<(), DaemonError> {
        self.touch();
        let msg_type = payload.get("type").and_then(Value::as_str).unwrap_or("");
        if !matches!(msg_type, "permission_response" | "extension_ui_response") {
            return Err(DaemonError::PermissionDenied(format!(
                "raw RPC frames only allow `permission_response` or `extension_ui_response` (got `{msg_type}`)"
            )));
        }
        let id = payload
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                DaemonError::PermissionDenied(format!(
                    "`{msg_type}` requires a non-empty pending interaction `id`"
                ))
            })?;
        if !self.rpc_ui.has_pending_interaction(msg_type, id) {
            return Err(DaemonError::PermissionDenied(format!(
                "no pending `{msg_type}` interaction with id `{id}` on session {}",
                self.session_id
            )));
        }
        let interaction_id = id.to_owned();

        self.rpc_sender.send_json(&payload).map_err(|err| {
            DaemonError::TransientStorage(format!(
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
    pub async fn snapshot(&self) -> Result<(u64, u64, InteractiveSessionSnapshot), DaemonError> {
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
    /// `session_shutdown` hooks and releasing the manager slot), and fails any waiting callers.
    pub async fn shutdown(&self, reason: &str) {
        let _ = self.shutdown_tx.send(true);
        self.session.abort();
        self.session.abort_shell();
        let rpc_handle = self
            .rpc_task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(mut handle) = rpc_handle {
            // Prefer graceful exit via `shutdown_tx` so `run_connection_with_options`
            // joins any internal tasks and releases its SQLite `SessionLease` deterministically.
            if tokio::time::timeout(Duration::from_millis(500), &mut handle)
                .await
                .is_err()
            {
                handle.abort();
                let _ = handle.await;
            }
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

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct JsonlSummaryPreview {
    name: Option<String>,
    first_user_message: Option<String>,
    workspace_preset: Option<String>,
}

#[derive(Debug, Clone)]
struct CachedJsonlPreview {
    size: u64,
    mtime_ms: i64,
    preview: JsonlSummaryPreview,
}

#[derive(Debug, Clone)]
struct CachedSqlitePreview {
    modified_at_ms: i64,
    title: Option<String>,
    first_user_message: Option<String>,
    message_count: usize,
    size_bytes: u64,
}

#[derive(Debug, Clone)]
pub(crate) struct CachedDiscoveredProjects {
    pub(crate) generation: u64,
    pub(crate) captured_at: Instant,
    pub(crate) workspaces_mtime_ms: Option<i64>,
    pub(crate) projects: Vec<crate::remote::protocol::ProjectSummary>,
}

/// Manages daemon-hosted interactive coding sessions and coordinates leases with [`DaemonSessionRunner`].
pub struct InteractiveSessionManager {
    base_config: Config,
    sessions_dir: PathBuf,
    sidecar_sessions_dir: PathBuf,
    project_trust: ProjectTrustService,
    settings: SettingsManager,
    budget_service: Option<Arc<pi_plugin_budget::BudgetService>>,
    js_plugin_host: Option<Arc<dyn JsPluginHost>>,
    mcp_oauth_host: Option<Arc<dyn pi_mcp::McpOAuthHost>>,
    daemon_runner: Option<Arc<DaemonSessionRunner>>,
    idle_ttl: Duration,
    epoch_counter: AtomicU64,
    sessions: RwLock<HashMap<String, Arc<InteractiveSessionEntry>>>,
    background_hubs: RwLock<HashMap<String, Arc<SessionBroadcastHub>>>,
    active_session_notify: Arc<Notify>,
    lease_repo: Option<Arc<SqliteSessionRepo>>,
    preview_cache: Mutex<HashMap<PathBuf, CachedJsonlPreview>>,
    sqlite_preview_cache: Mutex<HashMap<String, CachedSqlitePreview>>,
    projects_cache_gen: AtomicU64,
    projects_cache: RwLock<HashMap<Vec<PathBuf>, CachedDiscoveredProjects>>,
    open_lock: tokio::sync::Mutex<()>,
}

const INTERACTIVE_SQLITE_LEASE_TTL_MS: i64 = 30 * 60 * 1_000;

fn open_pool_lease_repo(agent_dir: &Path, sessions_dir: &Path) -> Option<Arc<SqliteSessionRepo>> {
    SqliteSessionRepo::open_with_lease_owner(
        agent_dir.join("sessions.db"),
        Some(sessions_dir),
        pi_coding::LeaseHolderKind::Daemon,
        "daemon",
        60_000,
    )
    .ok()
}

impl InteractiveSessionManager {
    /// Constructs an interactive session manager wired to the live [`DaemonSessionRunner`].
    pub fn from_daemon_runner(runner: Arc<DaemonSessionRunner>) -> Self {
        let base_config = runner.base_config().clone();
        let settings = runner.settings().clone();
        let initial_settings = settings.load(&base_config.settings_context(false));
        let sessions_dir =
            resolve_configured_session_dir(&initial_settings, &base_config.agent_dir)
                .unwrap_or_else(|| base_config.agent_dir.join("sessions"));
        let sidecar_sessions_dir = base_config
            .agent_dir
            .join("daemon")
            .join("sidecar-sessions");
        let project_trust = runner.project_trust().clone();
        let budget_service = Some(Arc::clone(runner.budget_service()));
        let js_plugin_host = runner.js_plugin_host().cloned();
        let mcp_oauth_host = runner.mcp_oauth_host().cloned();
        let lease_repo = open_pool_lease_repo(&base_config.agent_dir, &sessions_dir);
        Self {
            base_config,
            sessions_dir,
            sidecar_sessions_dir,
            project_trust,
            settings,
            budget_service,
            js_plugin_host,
            mcp_oauth_host,
            daemon_runner: Some(runner),
            idle_ttl: DEFAULT_INTERACTIVE_IDLE_TTL,
            epoch_counter: AtomicU64::new(1),
            sessions: RwLock::new(HashMap::new()),
            background_hubs: RwLock::new(HashMap::new()),
            active_session_notify: Arc::new(Notify::new()),
            lease_repo,
            preview_cache: Mutex::new(HashMap::new()),
            sqlite_preview_cache: Mutex::new(HashMap::new()),
            projects_cache_gen: AtomicU64::new(1),
            projects_cache: RwLock::new(HashMap::new()),
            open_lock: tokio::sync::Mutex::new(()),
        }
    }

    /// Constructs a standalone interactive session manager (useful for tests or headless remote mode).
    pub fn new_standalone(config: Config) -> Result<Self, DaemonError> {
        let settings = SettingsManager::new(&config.agent_dir);
        let initial_settings = settings.load(&config.settings_context(false));
        let default_trust = initial_settings.default_project_trust();
        let sessions_dir = resolve_configured_session_dir(&initial_settings, &config.agent_dir)
            .unwrap_or_else(|| config.agent_dir.join("sessions"));
        let sidecar_sessions_dir = config.agent_dir.join("daemon").join("sidecar-sessions");
        let (project_trust, _trust_rx) = ProjectTrustService::new(
            &config.agent_dir,
            config.trust_override,
            false,
            default_trust,
        )
        .map_err(|err| DaemonError::InvalidInput(err.to_string()))?;
        let lease_repo = open_pool_lease_repo(&config.agent_dir, &sessions_dir);
        Ok(Self {
            base_config: config,
            sessions_dir,
            sidecar_sessions_dir,
            project_trust,
            settings,
            budget_service: None,
            js_plugin_host: None,
            mcp_oauth_host: None,
            daemon_runner: None,
            idle_ttl: DEFAULT_INTERACTIVE_IDLE_TTL,
            epoch_counter: AtomicU64::new(1),
            sessions: RwLock::new(HashMap::new()),
            background_hubs: RwLock::new(HashMap::new()),
            active_session_notify: Arc::new(Notify::new()),
            lease_repo,
            preview_cache: Mutex::new(HashMap::new()),
            sqlite_preview_cache: Mutex::new(HashMap::new()),
            projects_cache_gen: AtomicU64::new(1),
            projects_cache: RwLock::new(HashMap::new()),
            open_lock: tokio::sync::Mutex::new(()),
        })
    }

    pub fn with_idle_ttl(mut self, idle_ttl: Duration) -> Self {
        self.idle_ttl = idle_ttl;
        self
    }

    pub fn base_config(&self) -> &Config {
        &self.base_config
    }

    /// Returns `true` when this interactive session pool has a live JS plugin host
    /// and extension loading is not disabled (`--no-extensions`).
    pub fn has_js_plugin_host(&self) -> bool {
        self.js_plugin_host.is_some() && self.base_config.discover_extensions
    }

    pub fn sessions_dir(&self) -> &Path {
        &self.sessions_dir
    }

    pub fn settings(&self) -> &SettingsManager {
        &self.settings
    }

    pub fn project_trust(&self) -> &ProjectTrustService {
        &self.project_trust
    }

    pub fn daemon_runner(&self) -> Option<&Arc<DaemonSessionRunner>> {
        self.daemon_runner.as_ref()
    }

    pub fn active_session_notify(&self) -> Arc<Notify> {
        Arc::clone(&self.active_session_notify)
    }

    pub async fn active_session_count(&self) -> usize {
        self.sessions.read().await.len()
    }

    /// Returns (or lazily initializes) the unified `pi-rpc` v2 [`SessionBroadcastHub`]
    /// for a background daemon session so `daemon.sock` and `WSS /v1/ws` share one ring buffer.
    pub async fn background_hub_for_session(&self, session_id: &str) -> Arc<SessionBroadcastHub> {
        if let Some(existing) = self.background_hubs.read().await.get(session_id).cloned() {
            return existing;
        }
        let mut hubs = self.background_hubs.write().await;
        Arc::clone(hubs.entry(session_id.to_owned()).or_insert_with(|| {
            let epoch = self.epoch_counter.fetch_add(1, Ordering::AcqRel);
            Arc::new(SessionBroadcastHub::new(session_id, epoch))
        }))
    }

    /// Publishes one background daemon [`RpcEventFrame`] into its unified `SessionBroadcastHub`.
    pub async fn publish_background_event(&self, frame: &RpcEventFrame) -> u64 {
        let hub = self.background_hub_for_session(&frame.session_id).await;
        hub.publish_rpc_v2_event(frame.event.clone())
    }

    pub(crate) fn projects_cache_generation(&self) -> u64 {
        self.projects_cache_gen.load(Ordering::Acquire)
    }

    #[doc(hidden)]
    pub fn projects_cache_generation_for_test(&self) -> u64 {
        self.projects_cache_generation()
    }

    pub(crate) fn projects_cache(
        &self,
    ) -> &RwLock<HashMap<Vec<PathBuf>, CachedDiscoveredProjects>> {
        &self.projects_cache
    }

    /// Invalidates the cached workspace/project discovery snapshot immediately on session changes.
    pub async fn invalidate_discovered_projects_cache(&self) {
        self.projects_cache_gen.fetch_add(1, Ordering::AcqRel);
        self.projects_cache.write().await.clear();
    }

    /// Returns a currently loaded interactive session without triggering disk open.
    pub async fn get_live_session(&self, session_id: &str) -> Option<Arc<InteractiveSessionEntry>> {
        self.sessions.read().await.get(session_id).cloned()
    }

    /// Finds the live interactive session holding a pending `permission_response` or
    /// `extension_ui_response` interaction matching `interaction_id`.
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

    /// Creates a fresh standard `pi-coding` interactive session.
    ///
    /// - `ephemeral == true`: pure in-memory session (never written to `sessions.db` or disk).
    /// - `session_kind == Main`: persisted in `<agent_dir>/sessions.db` via `SqliteSessionRepo`
    ///   (matching `pi` CLI), falling back to `sessions_dir` JSONL only if SQLite is unavailable.
    /// - `session_kind == Sidecar`: isolated sidecar JSONL under `sidecar_sessions_dir` so
    ///   remote `promote_sidecar_session` workflows stay isolated and backwards-compatible.
    pub async fn create_session(
        &self,
        req: CreateInteractiveSessionRequest,
    ) -> Result<Arc<InteractiveSessionEntry>, DaemonError> {
        let _guard = self.open_lock.lock().await;
        let cwd = canonicalize_existing_dir(&req.cwd)?;

        let mut config = self.base_config.clone();
        config.cwd = cwd.clone();
        config.workspace_preset = req.workspace_preset.clone();
        config.additional_dirs = req.additional_directories.clone();
        if let Some(ref model) = req.model {
            apply_model_override(&mut config, model)?;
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
            .parent_session_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);

        let (mut create_opts, jsonl_path) = if ephemeral {
            (
                CreateSessionOptions::ephemeral()
                    .with_cwd(&cwd)
                    .map_err(|err| DaemonError::InvalidInput(err.to_string()))?,
                None,
            )
        } else if session_kind == SessionKind::Main && self.lease_repo.is_some() {
            (
                CreateSessionOptions::repository()
                    .with_cwd(&cwd)
                    .map_err(|err| DaemonError::InvalidInput(err.to_string()))?,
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
                .map_err(|err| DaemonError::TransientStorage(err.to_string()))?;
            let opts = jsonl_session_options(&target.path)
                .map_err(|err| DaemonError::TransientStorage(err.to_string()))?
                .with_cwd(&cwd)
                .map_err(|err| DaemonError::InvalidInput(err.to_string()))?;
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
            let resolved = load_coding_workspace(&config).map_err(DaemonError::InvalidInput)?;
            create_opts = create_opts
                .with_workspace(&resolved.spec)
                .map_err(|err| DaemonError::InvalidInput(err.to_string()))?;
        }
        create_opts.generation_overlay = self.schedule_overlay(&config);

        let session = manager
            .create_session(create_opts)
            .await
            .map_err(|err| DaemonError::TransientStorage(err.to_string()))?;

        let entry = self.spawn_hosted_entry(
            manager,
            session,
            session_kind,
            ephemeral,
            parent_session_id,
            cwd,
            req.workspace_preset,
            jsonl_path,
            connection,
            rpc_sender,
            rpc_receiver,
            rpc_ui,
            permissions,
        );
        self.sessions
            .write()
            .await
            .insert(entry.session_id.clone(), Arc::clone(&entry));
        self.invalidate_discovered_projects_cache().await;
        Ok(entry)
    }

    /// Validates that `session_id_or_path` (whether live in-memory, leased by the background
    /// daemon runner, or persisted as a `.jsonl` on disk) has all of its roots inside
    /// `allowed_roots` *before* activating, taking over, promoting, or deleting it.
    pub async fn ensure_session_allowed(
        &self,
        session_id_or_path: &str,
        allowed_roots: &[PathBuf],
        allow_missing: bool,
    ) -> Result<(), DaemonError> {
        if allowed_roots.is_empty() {
            return Ok(());
        }
        let trimmed = session_id_or_path.trim();
        if trimmed.is_empty() {
            return Err(DaemonError::InvalidInput(
                "session id must not be empty".to_owned(),
            ));
        }
        let canonical_allowed =
            crate::remote::workspace_api::canonicalize_allowed_roots(allowed_roots);

        if let Some(entry) = self.get_live_session(trimmed).await {
            return self.validate_live_entry_allowed(&entry, allowed_roots, &canonical_allowed);
        }

        if let Some(ref runner) = self.daemon_runner {
            let now_ms = pi_core::time::unix_timestamp_ms();
            if let Ok(bg_list) = runner.list_sessions(now_ms).await
                && let Some(bg) = bg_list.into_iter().find(|s| s.session_id == trimmed)
            {
                crate::remote::workspace_api::ensure_dir_within_allowed_roots(
                    &bg.cwd,
                    allowed_roots,
                    &canonical_allowed,
                )?;
                if let Some(ref wt) = bg.worktree_path {
                    crate::remote::workspace_api::ensure_dir_within_allowed_roots(
                        wt,
                        allowed_roots,
                        &canonical_allowed,
                    )?;
                }
                if let Some(ref preset) = bg.workspace {
                    crate::remote::workspace_api::validate_workspace_preset_allowed(
                        &self.base_config.agent_dir,
                        preset,
                        allowed_roots,
                        &canonical_allowed,
                    )?;
                }
                return Ok(());
            }
        }

        if let Some(ref repo) = self.lease_repo
            && let Ok(Some(sum)) = repo.find_by_id(trimmed).await
        {
            return self.validate_sqlite_summary_allowed(&sum, allowed_roots, &canonical_allowed);
        }

        let jsonl_path = match self.resolve_session_jsonl_path(trimmed) {
            Ok(path) => path,
            Err(_) if allow_missing => return Ok(()),
            Err(err) => return Err(err),
        };
        let meta = jsonl_metadata(&jsonl_path)
            .map_err(|err| DaemonError::TransientStorage(err.to_string()))?;
        self.validate_jsonl_meta_allowed(&meta, allowed_roots, &canonical_allowed)
    }

    pub(crate) fn validate_sqlite_summary_allowed(
        &self,
        sum: &pi::session::SessionSummary,
        allowed_roots: &[PathBuf],
        canonical_allowed: &[PathBuf],
    ) -> Result<(), DaemonError> {
        if allowed_roots.is_empty() {
            return Ok(());
        }
        let target_cwd = extract_summary_cwd(sum)
            .map(PathBuf::from)
            .unwrap_or_else(|| self.base_config.cwd.clone());
        crate::remote::workspace_api::ensure_dir_within_allowed_roots(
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
                crate::remote::workspace_api::validate_workspace_preset_allowed(
                    &self.base_config.agent_dir,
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
                        crate::remote::workspace_api::ensure_dir_within_allowed_roots(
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

    pub(crate) fn validate_live_entry_allowed(
        &self,
        entry: &InteractiveSessionEntry,
        allowed_roots: &[PathBuf],
        canonical_allowed: &[PathBuf],
    ) -> Result<(), DaemonError> {
        if allowed_roots.is_empty() {
            return Ok(());
        }
        crate::remote::workspace_api::ensure_dir_within_allowed_roots(
            entry.cwd(),
            allowed_roots,
            canonical_allowed,
        )?;
        if let Ok(active_cwd) = entry.session().catalog().env().require_cwd() {
            crate::remote::workspace_api::ensure_dir_within_allowed_roots(
                &active_cwd,
                allowed_roots,
                canonical_allowed,
            )?;
        }
        if let Some(preset) = entry.workspace_preset() {
            crate::remote::workspace_api::validate_workspace_preset_allowed(
                &self.base_config.agent_dir,
                preset,
                allowed_roots,
                canonical_allowed,
            )?;
        }
        Ok(())
    }

    pub(crate) fn validate_jsonl_meta_allowed(
        &self,
        meta: &pi_session_jsonl::JsonlSessionMetadata,
        allowed_roots: &[PathBuf],
        canonical_allowed: &[PathBuf],
    ) -> Result<(), DaemonError> {
        if allowed_roots.is_empty() {
            return Ok(());
        }
        let target_cwd = meta
            .cwd
            .as_deref()
            .unwrap_or(self.base_config.cwd.as_path());
        crate::remote::workspace_api::ensure_dir_within_allowed_roots(
            target_cwd,
            allowed_roots,
            canonical_allowed,
        )?;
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
                crate::remote::workspace_api::validate_workspace_preset_allowed(
                    &self.base_config.agent_dir,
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
                        crate::remote::workspace_api::ensure_dir_within_allowed_roots(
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

    /// Returns an already-live interactive session or opens its persisted v4 JSONL from disk.
    ///
    /// Rejects opening a session currently leased by the background daemon runner unless
    /// [`Self::takeover_background_session`] is called explicitly.
    /// Returns an already-live interactive session or opens its persisted session from
    /// `<agent_dir>/sessions.db` (or legacy `.jsonl` fallback).
    pub async fn open_or_get_session(
        &self,
        session_id_or_path: &str,
    ) -> Result<Arc<InteractiveSessionEntry>, DaemonError> {
        self.open_or_get_session_with_extensions(session_id_or_path, &[], &[])
            .await
    }

    /// Same as [`Self::open_or_get_session`], enforcing `allowed_roots` containment
    /// *before* loading or instantiating any hosted session runtime in memory.
    pub async fn open_or_get_session_confined(
        &self,
        session_id_or_path: &str,
        allowed_roots: &[PathBuf],
    ) -> Result<Arc<InteractiveSessionEntry>, DaemonError> {
        self.open_or_get_session_with_extensions(session_id_or_path, allowed_roots, &[])
            .await
    }

    /// Opens an already-live or cold session (SQLite `sessions.db` first, legacy `.jsonl` fallback),
    /// attaching `extra_extensions` only when cold-opening from trusted local `daemon.sock`.
    pub async fn open_or_get_session_with_extensions(
        &self,
        session_id_or_path: &str,
        allowed_roots: &[PathBuf],
        extra_extensions: &[PathBuf],
    ) -> Result<Arc<InteractiveSessionEntry>, DaemonError> {
        let trimmed = session_id_or_path.trim();
        if trimmed.is_empty() {
            return Err(DaemonError::InvalidInput(
                "session id must not be empty".to_owned(),
            ));
        }
        let canonical_allowed = if allowed_roots.is_empty() {
            Vec::new()
        } else {
            crate::remote::workspace_api::canonicalize_allowed_roots(allowed_roots)
        };
        if let Some(existing) = self.get_live_session(trimmed).await {
            self.validate_live_entry_allowed(&existing, allowed_roots, &canonical_allowed)?;
            existing.touch();
            return Ok(existing);
        }

        let _guard = self.open_lock.lock().await;
        if let Some(existing) = self.sessions.read().await.get(trimmed).cloned() {
            self.validate_live_entry_allowed(&existing, allowed_roots, &canonical_allowed)?;
            existing.touch();
            return Ok(existing);
        }

        // Reject silent double-open if the background runner currently holds an in-memory lease.
        if let Some(ref runner) = self.daemon_runner
            && runner
                .active_sessions()
                .iter()
                .any(|s| s.session_id == trimmed)
        {
            return Err(DaemonError::InvalidInput(format!(
                "session `{trimmed}` is currently leased by background daemon runner; call takeover first"
            )));
        }

        // 1. Try SQLite repository first (unless caller passed an explicit `.jsonl` file path).
        let is_explicit_jsonl = Path::new(trimmed)
            .extension()
            .and_then(|e| e.to_str())
            == Some("jsonl");
        let sqlite_summary = if !is_explicit_jsonl
            && let Some(ref repo) = self.lease_repo
        {
            match repo.find_by_id(trimmed).await {
                Ok(found) => found,
                Err(err) => {
                    return Err(DaemonError::TransientStorage(format!(
                        "SQLite session lookup failed for `{trimmed}`: {err}"
                    )));
                }
            }
        } else {
            None
        };
        if let Some(sum) = sqlite_summary {
            self.validate_sqlite_summary_allowed(&sum, allowed_roots, &canonical_allowed)?;
            let parsed_meta = sum
                .metadata
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
            let cwd = extract_summary_cwd(&sum)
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
            let session_kind = match parsed_meta
                .as_ref()
                .and_then(|v| v.get("pi-rs.session-kind"))
                .and_then(Value::as_str)
            {
                Some("sidecar") => SessionKind::Sidecar,
                _ => SessionKind::Main,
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
                generation_overlay: self.schedule_overlay(&config),
                ..OpenSessionOptions::default()
            };
            let manager =
                self.build_session_manager(config, Arc::clone(&rpc_ui), Arc::clone(&permissions));

            let session = manager
                .open_session(sum.id.clone(), open_opts)
                .await
                .map_err(|err| DaemonError::TransientStorage(err.to_string()))?;

            let entry = self.spawn_hosted_entry(
                manager,
                session,
                session_kind,
                false,
                parent_session_id,
                cwd,
                workspace_preset,
                None,
                connection,
                rpc_sender,
                rpc_receiver,
                rpc_ui,
                permissions,
            );
            self.sessions
                .write()
                .await
                .insert(entry.session_id.clone(), Arc::clone(&entry));
            self.invalidate_discovered_projects_cache().await;
            return Ok(entry);
        }

        // 2. Fallback to legacy `.jsonl` file resolution.
        let jsonl_path = self.resolve_session_jsonl_path(trimmed)?;
        let meta = jsonl_metadata(&jsonl_path)
            .map_err(|err| DaemonError::TransientStorage(err.to_string()))?;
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
        let canonical_sidecar_root = fs::canonicalize(&self.sidecar_sessions_dir)
            .unwrap_or_else(|_| self.sidecar_sessions_dir.clone());
        let canonical_jsonl = fs::canonicalize(&jsonl_path).unwrap_or_else(|_| jsonl_path.clone());
        let session_kind = match parsed_meta
            .as_ref()
            .and_then(|v| v.get("pi-rs.session-kind"))
            .and_then(Value::as_str)
        {
            Some("sidecar") => SessionKind::Sidecar,
            Some("main") => SessionKind::Main,
            _ if canonical_jsonl.starts_with(&canonical_sidecar_root) => SessionKind::Sidecar,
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
            generation_overlay: self.schedule_overlay(&config),
            ..OpenSessionOptions::default()
        };
        let manager =
            self.build_session_manager(config, Arc::clone(&rpc_ui), Arc::clone(&permissions));

        let session = manager
            .open_session(&jsonl_path, open_opts)
            .await
            .map_err(|err| DaemonError::TransientStorage(err.to_string()))?;

        let entry = self.spawn_hosted_entry(
            manager,
            session,
            session_kind,
            false,
            parent_session_id,
            cwd,
            workspace_preset,
            Some(jsonl_path),
            connection,
            rpc_sender,
            rpc_receiver,
            rpc_ui,
            permissions,
        );
        self.sessions
            .write()
            .await
            .insert(entry.session_id.clone(), Arc::clone(&entry));
        self.invalidate_discovered_projects_cache().await;
        Ok(entry)
    }

    /// Releases a background daemon lease for `session_id` and opens the exact v4 JSONL
    /// as a full-capability interactive session.
    pub async fn takeover_background_session(
        &self,
        session_id: &str,
    ) -> Result<Arc<InteractiveSessionEntry>, DaemonError> {
        self.takeover_background_session_confined(session_id, &[])
            .await
    }

    /// Same as [`Self::takeover_background_session`], enforcing `allowed_roots` containment
    /// *before* releasing any background lease or loading the session into memory.
    pub async fn takeover_background_session_confined(
        &self,
        session_id: &str,
        allowed_roots: &[PathBuf],
    ) -> Result<Arc<InteractiveSessionEntry>, DaemonError> {
        let trimmed = session_id.trim();
        self.ensure_session_allowed(trimmed, allowed_roots, false)
            .await?;
        if let Some(existing) = self.get_live_session(trimmed).await {
            return Ok(existing);
        }
        let Some(ref runner) = self.daemon_runner else {
            return self
                .open_or_get_session_confined(trimmed, allowed_roots)
                .await;
        };
        let release = DaemonSessionHost::release_session_lease(runner.as_ref(), trimmed).await?;
        self.invalidate_discovered_projects_cache().await;
        self.open_or_get_session_confined(
            &release.session_jsonl_path.to_string_lossy(),
            allowed_roots,
        )
        .await
    }

    /// Unloads an interactive session from memory without deleting its JSONL file on disk.
    pub async fn release_session(&self, session_id: &str) -> bool {
        let removed = self.sessions.write().await.remove(session_id);
        if let Some(entry) = removed {
            entry.shutdown("lease_released").await;
            true
        } else {
            false
        }
    }

    /// Promotes an isolated Sidecar session (`sessionKind: "sidecar"`) into a main
    /// session by moving its JSONL into `sessions_dir` and updating its header metadata.
    pub async fn promote_sidecar_session(
        &self,
        session_id: &str,
    ) -> Result<PromoteSessionResult, DaemonError> {
        let _guard = self.open_lock.lock().await;
        let trimmed = session_id.trim();
        if trimmed.is_empty() {
            return Err(DaemonError::InvalidInput(
                "session id must not be empty".to_owned(),
            ));
        }

        // Inspect live session metadata WITHOUT removing or shutting it down until we confirm
        // that a persisted JSONL journal actually exists on disk.
        let (old_path, cwd_hint) = {
            let guard = self.sessions.read().await;
            if let Some(entry) = guard.get(trimmed) {
                (entry.jsonl_path.clone(), Some(entry.cwd.clone()))
            } else {
                (None, None)
            }
        };

        let src_path = match old_path {
            Some(p) if p.is_file() => p,
            _ => self.resolve_session_jsonl_path(trimmed)?,
        };
        if !src_path.is_file() {
            return Err(DaemonError::InvalidInput(format!(
                "sidecar session `{trimmed}` has no persisted journal to promote yet"
            )));
        }

        // Now that the journal is verified on disk, cleanly stop any live sidecar handle
        // before moving/rewriting the file so no concurrent appends race the rename.
        if let Some(entry) = self.sessions.write().await.remove(trimmed) {
            entry.shutdown("session_promoted").await;
        }

        let canonical_main_root =
            fs::canonicalize(&self.sessions_dir).unwrap_or_else(|_| self.sessions_dir.clone());
        let canonical_src = fs::canonicalize(&src_path).unwrap_or_else(|_| src_path.clone());
        if canonical_src.starts_with(&canonical_main_root) {
            rewrite_session_kind_metadata(&canonical_src, SessionKind::Main)?;
            self.invalidate_discovered_projects_cache().await;
            return Ok(PromoteSessionResult {
                session_id: trimmed.to_owned(),
                session_kind: SessionKind::Main,
                jsonl_path: canonical_src,
            });
        }

        let meta = jsonl_metadata(&src_path)
            .map_err(|err| DaemonError::TransientStorage(err.to_string()))?;
        let cwd = meta
            .cwd
            .or(cwd_hint)
            .unwrap_or_else(|| self.base_config.cwd.clone());
        let target_template = JsonlSessionRepo::new(&self.sessions_dir)
            .allocate_new(&cwd)
            .map_err(|err| DaemonError::TransientStorage(err.to_string()))?;
        let dest_dir = target_template.path.parent().unwrap_or(&self.sessions_dir);
        fs::create_dir_all(dest_dir)?;
        let file_name = src_path.file_name().ok_or_else(|| {
            DaemonError::InvalidInput("invalid sidecar jsonl filename".to_owned())
        })?;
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
        self.preview_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&src_path);
        self.invalidate_discovered_projects_cache().await;

        Ok(PromoteSessionResult {
            session_id: trimmed.to_owned(),
            session_kind: SessionKind::Main,
            jsonl_path: dest_path,
        })
    }

    /// Releases any in-memory lease (interactive or background) and removes the JSONL file from disk.
    pub async fn delete_session(&self, session_id: &str) -> Result<bool, DaemonError> {
        let _guard = self.open_lock.lock().await;
        let trimmed = session_id.trim();
        let mut path_to_remove: Option<PathBuf> = None;
        let mut had_live_entry = false;

        if let Some(entry) = self.sessions.write().await.remove(trimmed) {
            had_live_entry = true;
            path_to_remove = entry.jsonl_path.clone();
            entry.shutdown("session_deleted").await;
        }
        if let Some(ref runner) = self.daemon_runner
            && let Ok(release) =
                DaemonSessionHost::release_session_lease(runner.as_ref(), trimmed).await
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

        self.sqlite_preview_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(trimmed);

        let mut deleted_any = had_live_entry;
        if let Some(ref repo) = self.lease_repo {
            match repo.delete(trimmed).await {
                Ok(true) => deleted_any = true,
                Ok(false) => {}
                Err(err) => {
                    return Err(DaemonError::TransientStorage(format!(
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
            self.invalidate_discovered_projects_cache().await;
        }
        Ok(deleted_any)
    }

    /// Returns metadata for a single session (live, background, SQLite, or legacy `.jsonl`)
    /// without instantiating an agent runtime.
    pub async fn get_session_summary(
        &self,
        session_id: &str,
        now_ms: i64,
    ) -> Result<Option<UnifiedSessionSummary>, DaemonError> {
        let trimmed = session_id.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }

        if let Some(entry) = self.get_live_session(trimmed).await {
            if entry.ephemeral {
                return Ok(None);
            }
            let pending = entry.rpc_ui.pending_requests_snapshot();
            let snap = entry.session.snapshot();
            let title = snap
                .name
                .map(|raw| raw.trim().to_owned())
                .filter(|s| !s.is_empty());
            let (doc_msgs, doc_bytes) = entry
                .session
                .history()
                .shared_document()
                .ok()
                .map(|doc| {
                    let (_, count, bytes) = extract_doc_preview_and_stats(&doc);
                    (Some(count), Some(bytes))
                })
                .unwrap_or((Some(snap.agent.messages.len()), None));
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
                first_user_message: first_user_message_from_session(&entry.session),
                workspace_preset: entry.workspace_preset.clone(),
                branch: None,
                jsonl_path: entry.jsonl_path.clone(),
                is_running: !entry.is_idle(),
                in_memory: true,
                active_subscribers: entry.active_subscribers(),
                pending_approvals: pending.permissions.len() + pending.extension_ui.len(),
                updated_at_ms: entry
                    .jsonl_path
                    .as_deref()
                    .and_then(file_mtime_ms)
                    .unwrap_or(now_ms),
                message_count: doc_msgs,
                size_bytes: doc_bytes,
                storage_kind: Some(storage_kind.to_owned()),
                is_worktree: Some(is_git_worktree_dir(&entry.cwd)),
            }));
        }

        if let Some(ref repo) = self.lease_repo
            && let Ok(Some(sum)) = repo.find_by_id(trimmed).await
        {
            return Ok(Some(self.summary_from_sqlite_row(repo, &sum).await));
        }

        if let Ok(path) = self.resolve_session_jsonl_path(trimmed)
            && let Ok(meta) = jsonl_metadata(&path)
        {
            let updated_at_ms = file_mtime_ms(&path).unwrap_or(meta.created_at);
            let cwd = meta
                .cwd
                .clone()
                .unwrap_or_else(|| self.base_config.cwd.clone());
            let preview = self.cached_jsonl_preview(&path);
            let size_bytes = fs::metadata(&path).ok().map(|m| m.len());
            return Ok(Some(UnifiedSessionSummary {
                session_id: meta.id,
                profile: SessionProfile::Interactive,
                cwd: cwd.clone(),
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
                is_worktree: Some(is_git_worktree_dir(&cwd)),
            }));
        }

        Ok(None)
    }

    /// Renames a live session via RPC (emitting `session/infoChanged`) or renames a cold
    /// SQLite/JSONL session directly on disk without booting an agent runtime.
    pub async fn rename_session_cold_or_live(
        &self,
        session_id: &str,
        name: &str,
    ) -> Result<(), DaemonError> {
        let trimmed_id = session_id.trim();
        if trimmed_id.is_empty() {
            return Err(DaemonError::InvalidInput(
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
                return Err(DaemonError::InvalidInput(msg.to_owned()));
            }
            return Ok(());
        }

        let _guard = self.open_lock.lock().await;
        if let Some(ref repo) = self.lease_repo {
            match repo.open(trimmed_id).await {
                Ok(opened) => {
                    let store =
                        SessionStore::from_opened(opened, tokio::runtime::Handle::current())
                            .map_err(|err| DaemonError::TransientStorage(err.to_string()))?;
                    let opt_name =
                        (!normalized_name.is_empty()).then(|| normalized_name.to_owned());
                    store
                        .set_name_with_entry(opt_name)
                        .await
                        .map_err(|err| DaemonError::TransientStorage(err.to_string()))?;
                    self.sqlite_preview_cache
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .remove(trimmed_id);
                    return Ok(());
                }
                Err(pi::HistoryError::NotFound(_)) => {}
                Err(other) => {
                    return Err(DaemonError::TransientStorage(other.to_string()));
                }
            }
        }

        Err(DaemonError::InvalidInput(format!(
            "session `{trimmed_id}` not found"
        )))
    }

    /// Executes server-side regex or substring search across persisted SQLite sessions
    /// and any un-imported legacy `.jsonl` files.
    pub async fn search_sessions(
        &self,
        req: InteractiveSessionSearchRequest,
    ) -> Result<InteractiveSessionSearchResponse, DaemonError> {
        let query = req.query.trim();
        if query.is_empty() {
            return Err(DaemonError::InvalidInput(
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
                    .build()
                    .map_err(|e| DaemonError::InvalidInput(format!("invalid regex `{query}`: {e}")))?,
            )
        } else {
            None
        };
        let needle_lower = if req.case_sensitive {
            query.to_owned()
        } else {
            query.to_lowercase()
        };
        let canonical_workspaces: Vec<PathBuf> = req
            .workspaces
            .iter()
            .map(|ws| fs::canonicalize(ws).unwrap_or_else(|_| ws.clone()))
            .collect();
        let role_filter = req.role.as_deref().map(str::to_ascii_lowercase);

        struct SearchCandidate {
            session_id: String,
            cwd: PathBuf,
            updated_at_ms: i64,
            jsonl_path: Option<PathBuf>,
            title_hint: Option<String>,
            live: Option<Arc<InteractiveSessionEntry>>,
        }

        let mut candidates_by_id: HashMap<String, SearchCandidate> = HashMap::new();
        let matches_workspace = |cwd: &Path| -> bool {
            if canonical_workspaces.is_empty() {
                return true;
            }
            let canon = fs::canonicalize(cwd).unwrap_or_else(|_| cwd.to_path_buf());
            canonical_workspaces.iter().any(|ws| ws == &canon)
        };

        // 1. Lightweight SQLite candidate list (no read_document yet).
        if let Some(ref repo) = self.lease_repo
            && let Ok(sql_summaries) = repo.list().await
        {
            for sum in sql_summaries {
                let parsed_meta = sum
                    .metadata
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
                if parsed_meta
                    .as_ref()
                    .and_then(|v| v.get("pi-rs.session-kind"))
                    .and_then(Value::as_str)
                    == Some("sidecar")
                {
                    continue;
                }
                let cwd = extract_summary_cwd(&sum)
                    .map(PathBuf::from)
                    .unwrap_or_else(|| self.base_config.cwd.clone());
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
        }

        // 2. Any un-imported legacy `.jsonl` candidates matching workspace filter.
        for path in discover_jsonl_files(&self.sessions_dir) {
            let Ok(meta) = jsonl_metadata(&path) else {
                continue;
            };
            if candidates_by_id.contains_key(&meta.id) {
                continue;
            }
            let cwd = meta
                .cwd
                .clone()
                .unwrap_or_else(|| self.base_config.cwd.clone());
            if !matches_workspace(&cwd) {
                continue;
            }
            let updated_at_ms = file_mtime_ms(&path).unwrap_or(meta.created_at);
            let preview = self.cached_jsonl_preview(&path);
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

        // 3. Live in-memory interactive sessions take precedence (skip ephemeral/sidecar).
        let now_ms = pi_core::time::unix_timestamp_ms();
        {
            let map = self.sessions.read().await;
            for entry in map.values() {
                if entry.session_kind == SessionKind::Sidecar || entry.ephemeral {
                    continue;
                }
                if !matches_workspace(&entry.cwd) {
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
                    .filter(|s| !s.is_empty());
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

        let mut sessions_out = Vec::new();
        let mut total_matches = 0usize;
        let mut truncated = false;
        const GLOBAL_MAX_MATCHES: usize = 2_000;

        for cand in candidates {
            let doc_opt = if let Some(ref live) = cand.live {
                live.session
                    .history()
                    .shared_document()
                    .ok()
                    .map(|arc| (*arc).clone())
            } else if let Some(ref repo) = self.lease_repo
                && cand.jsonl_path.is_none()
                && let Ok(doc) = repo.read_document(&cand.session_id).await
            {
                Some(doc)
            } else if let Some(ref path) = cand.jsonl_path {
                pi_session_jsonl::read_jsonl(path).ok()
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
                    .or_else(|| extract_doc_preview_and_stats(&doc).0)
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
                        find_case_insensitive_span(line, &needle_lower)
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
                            clip_search_excerpt(line, match_start, match_end, 160);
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

    /// Multi-client-safe `tree/fork` (`entry_id = Some(id)`, `ForkPosition::Before`) or
    /// `tree/clone` (`entry_id = None`, `ForkPosition::At` active leaf).
    ///
    /// Leaves the source `InteractiveSessionEntry` completely untouched (preserving its
    /// immutable `sessionId` for any co-attached `pi attach` or `/v1/ws` clients), persists
    /// a brand-new SQLite session in `sessions.db`, and spawns a new `InteractiveSessionEntry`
    /// returning the new `(session_id, epoch, seq)`.
    pub async fn fork_or_clone_session(
        &self,
        source_session_id: &str,
        entry_id: Option<&str>,
        extra_extensions: &[PathBuf],
    ) -> Result<ForkOrCloneResult, DaemonError> {
        let source_entry = self
            .open_or_get_session_with_extensions(source_session_id, &[], extra_extensions)
            .await?;

        let selected_text = entry_id.and_then(|eid| {
            source_entry
                .session
                .history()
                .get_entry(eid)
                .and_then(|rec| user_entry_text(&rec))
        });

        let (target_entry_id, position) = match entry_id {
            Some(eid) => (eid.to_owned(), ForkPosition::Before),
            None => {
                let leaf = source_entry.session.history().leaf_id().ok_or_else(|| {
                    DaemonError::InvalidInput(
                        "Cannot clone session: no current entry selected".to_owned(),
                    )
                })?;
                (leaf, ForkPosition::At)
            }
        };

        let Some(ref repo) = self.lease_repo else {
            return Err(DaemonError::TransientStorage(
                "SQLite session repository is unavailable for fork/clone".to_owned(),
            ));
        };

        // Ensure source session journal has been flushed to SQLite before reading/forking.
        let doc = source_entry
            .session
            .history()
            .shared_document()
            .map_err(|err| DaemonError::TransientStorage(err.to_string()))?;
        let new_id = Uuid::now_v7().to_string();
        let mut target_header = SessionHeader::new(new_id.clone());
        target_header.parent_session_id = Some(source_entry.session_id.clone());
        target_header
            .set_cwd(&source_entry.cwd)
            .map_err(|err| DaemonError::InvalidInput(err.to_string()))?;
        if let Some(ref meta) = doc.header.metadata {
            // Strip legacy `.jsonl` `parentSession` hint so `SqliteSessionRepo::fork` always
            // persists the forked session in SQLite rather than falling back to a `.jsonl` file.
            if let Ok(mut meta_val) = serde_json::from_str::<Value>(meta.get())
                && let Some(obj) = meta_val.as_object_mut()
                && obj
                    .get("pi.coding-agent.parentSession")
                    .and_then(Value::as_str)
                    .is_some_and(|p| p.ends_with(".jsonl"))
            {
                obj.remove("pi.coding-agent.parentSession");
                if !obj.is_empty()
                    && let Ok(raw) = serde_json::value::RawValue::from_string(meta_val.to_string())
                {
                    target_header.metadata = Some(Arc::from(raw));
                }
            } else {
                target_header.metadata = Some(Arc::clone(meta));
            }
        }

        // Build `PreparedFork` directly from the live source session's in-memory store so even
        // very recent turns are included without acquiring a conflicting write lease.
        let prepared = source_entry
            .session
            .history()
            .prepare_fork(
                target_header,
                &ForkOptions::Branch {
                    entry_id: Some(target_entry_id),
                    position: Some(position),
                },
            )
            .map_err(|err| DaemonError::InvalidInput(err.to_string()))?;

        let staged = repo
            .fork(prepared)
            .await
            .map_err(|err| DaemonError::TransientStorage(err.to_string()))?;
        let opened_fork = staged.commit();

        let _guard = self.open_lock.lock().await;
        let mut config = self.base_config.clone();
        config.cwd = source_entry.cwd.clone();
        config.workspace_preset = source_entry.workspace_preset.clone();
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
            generation_overlay: self.schedule_overlay(&config),
            ..OpenSessionOptions::default()
        };
        let manager =
            self.build_session_manager(config, Arc::clone(&rpc_ui), Arc::clone(&permissions));
        let new_session = manager
            .open_session(SessionSource::Opened(opened_fork), open_opts)
            .await
            .map_err(|err| DaemonError::TransientStorage(err.to_string()))?;

        let new_entry = self.spawn_hosted_entry(
            manager,
            new_session,
            SessionKind::Main,
            false,
            Some(source_entry.session_id.clone()),
            source_entry.cwd.clone(),
            source_entry.workspace_preset.clone(),
            None,
            connection,
            rpc_sender,
            rpc_receiver,
            rpc_ui,
            permissions,
        );
        let fork_id = new_entry.session_id.clone();
        let epoch = new_entry.hub().epoch();
        let seq = new_entry.hub().current_seq();
        self.sessions
            .write()
            .await
            .insert(fork_id.clone(), new_entry);
        self.invalidate_discovered_projects_cache().await;

        Ok(ForkOrCloneResult {
            session_id: fork_id,
            epoch,
            seq,
            text: selected_text,
            cancelled: false,
        })
    }

    async fn summary_from_sqlite_row(
        &self,
        repo: &SqliteSessionRepo,
        sum: &pi::session::SessionSummary,
    ) -> UnifiedSessionSummary {
        let cwd = extract_summary_cwd(sum)
            .map(PathBuf::from)
            .unwrap_or_else(|| self.base_config.cwd.clone());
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
        let cached = self
            .sqlite_preview_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&sum.id)
            .filter(|c| c.modified_at_ms == modified_at_ms)
            .cloned();
        let (title, first_user_message, message_count, size_bytes) = if let Some(hit) = cached {
            (
                hit.title,
                hit.first_user_message,
                Some(hit.message_count),
                Some(hit.size_bytes),
            )
        } else {
            match repo.read_document(&sum.id).await {
                Ok(doc) => {
                    let (first_user, count, bytes) = extract_doc_preview_and_stats(&doc);
                    let title = doc
                        .name
                        .map(|s| s.trim().to_owned())
                        .filter(|s| !s.is_empty());
                    self.sqlite_preview_cache
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .insert(
                            sum.id.clone(),
                            CachedSqlitePreview {
                                modified_at_ms,
                                title: title.clone(),
                                first_user_message: first_user.clone(),
                                message_count: count,
                                size_bytes: bytes,
                            },
                        );
                    (title, first_user, Some(count), Some(bytes))
                }
                Err(_) => (None, None, None, None),
            }
        };
        UnifiedSessionSummary {
            session_id: sum.id.clone(),
            profile: SessionProfile::Interactive,
            cwd: cwd.clone(),
            title,
            first_user_message,
            workspace_preset,
            branch: None,
            jsonl_path: None,
            is_running: false,
            in_memory: false,
            active_subscribers: 0,
            pending_approvals: 0,
            updated_at_ms: sum.modified_at as i64,
            message_count,
            size_bytes,
            storage_kind: Some("sqlite".to_owned()),
            is_worktree: Some(is_git_worktree_dir(&cwd)),
        }
    }

    /// Evicts idle interactive sessions that have zero attached subscribers and exceeded `idle_ttl`.
    pub async fn evict_idle_sessions(&self) -> usize {
        let mut to_evict = Vec::new();
        {
            let map = self.sessions.read().await;
            for (id, entry) in map.iter() {
                if entry.active_subscribers() == 0
                    && entry.is_idle()
                    && entry.idle_for() >= self.idle_ttl
                {
                    to_evict.push(id.clone());
                }
            }
        }
        let mut evicted = Vec::new();
        if !to_evict.is_empty() {
            let mut map = self.sessions.write().await;
            for id in to_evict {
                let should_evict = map.get(&id).is_some_and(|entry| {
                    entry.active_subscribers() == 0
                        && entry.is_idle()
                        && entry.idle_for() >= self.idle_ttl
                });
                if should_evict && let Some(removed) = map.remove(&id) {
                    evicted.push(removed);
                }
            }
        }
        let count = evicted.len();
        for removed in evicted {
            removed.shutdown("idle_evicted").await;
        }
        count
    }

    /// Shuts down every active interactive session (called when the daemon stops).
    pub async fn shutdown_all(&self) {
        let entries: Vec<Arc<InteractiveSessionEntry>> = self
            .sessions
            .write()
            .await
            .drain()
            .map(|(_, v)| v)
            .collect();
        for entry in entries {
            entry.shutdown("daemon_stopping").await;
        }
    }

    /// Lists all sessions known to this host, merging SQLite `sessions.db` sessions,
    /// un-imported legacy `.jsonl` files under `sessions_dir`, background daemon sessions,
    /// and live in-memory interactive sessions.
    pub async fn list_unified_sessions(
        &self,
        now_ms: i64,
    ) -> Result<Vec<UnifiedSessionSummary>, DaemonError> {
        self.list_unified_sessions_filtered(now_ms, &[], None).await
    }

    /// Lists unified sessions with optional workspace pre-filtering and limit applied
    /// before reading heavy SQLite documents from disk.
    pub async fn list_unified_sessions_filtered(
        &self,
        now_ms: i64,
        workspace_filters: &[PathBuf],
        limit: Option<usize>,
    ) -> Result<Vec<UnifiedSessionSummary>, DaemonError> {
        let mut by_id: HashMap<String, UnifiedSessionSummary> = HashMap::new();
        let canonical_filters: Vec<PathBuf> = workspace_filters
            .iter()
            .map(|ws| fs::canonicalize(ws).unwrap_or_else(|_| ws.clone()))
            .collect();
        let matches_ws = |cwd: &Path| -> bool {
            if canonical_filters.is_empty() {
                return true;
            }
            let canon = fs::canonicalize(cwd).unwrap_or_else(|_| cwd.to_path_buf());
            canonical_filters.iter().any(|f| f == &canon)
        };

        // 1. Persisted SQLite sessions from `<agent_dir>/sessions.db` (pre-filtered before read_document).
        if let Some(ref repo) = self.lease_repo
            && let Ok(sql_summaries) = repo.list().await
        {
            let mut filtered_sql: Vec<pi::session::SessionSummary> = sql_summaries
                .into_iter()
                .filter(|sum| {
                    let parsed_meta = sum
                        .metadata
                        .as_deref()
                        .and_then(|raw| serde_json::from_str::<Value>(raw.get()).ok());
                    if parsed_meta
                        .as_ref()
                        .and_then(|v| v.get("pi-rs.session-kind"))
                        .and_then(Value::as_str)
                        == Some("sidecar")
                    {
                        return false;
                    }
                    let cwd = extract_summary_cwd(sum)
                        .map(PathBuf::from)
                        .unwrap_or_else(|| self.base_config.cwd.clone());
                    matches_ws(&cwd)
                })
                .collect();
            filtered_sql.sort_by(|a, b| {
                (b.modified_at as i64)
                    .cmp(&(a.modified_at as i64))
                    .then_with(|| a.id.cmp(&b.id))
            });
            if let Some(max) = limit
                && max > 0
            {
                filtered_sql.truncate(max);
            }
            for sum in filtered_sql {
                let unified = self.summary_from_sqlite_row(repo, &sum).await;
                by_id.insert(unified.session_id.clone(), unified);
            }
        }

        // 2. Any un-imported v4 JSONL sessions on disk.
        for path in discover_jsonl_files(&self.sessions_dir) {
            let Ok(meta) = jsonl_metadata(&path) else {
                continue;
            };
            if by_id.contains_key(&meta.id) {
                continue;
            }
            let updated_at_ms = file_mtime_ms(&path).unwrap_or(meta.created_at);
            let cwd = meta
                .cwd
                .clone()
                .unwrap_or_else(|| self.base_config.cwd.clone());
            let preview = self.cached_jsonl_preview(&path);
            let size_bytes = fs::metadata(&path).ok().map(|m| m.len());
            by_id.insert(
                meta.id.clone(),
                UnifiedSessionSummary {
                    session_id: meta.id,
                    profile: SessionProfile::Interactive,
                    cwd: cwd.clone(),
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
                    is_worktree: Some(is_git_worktree_dir(&cwd)),
                },
            );
        }

        // 3. Background Always-On daemon sessions.
        if let Some(ref runner) = self.daemon_runner
            && let Ok(bg_sessions) = runner.list_sessions(now_ms).await
        {
            for bg in bg_sessions {
                let preview = self.cached_jsonl_preview(&bg.session_jsonl_path);
                let existing = by_id.get(&bg.session_id);
                let title = preview
                    .name
                    .or_else(|| existing.and_then(|item| item.title.clone()));
                let first_user_message = preview
                    .first_user_message
                    .or_else(|| existing.and_then(|item| item.first_user_message.clone()));
                let workspace_preset = bg
                    .workspace
                    .or(preview.workspace_preset)
                    .or_else(|| existing.and_then(|item| item.workspace_preset.clone()));
                let bg_cwd = bg.worktree_path.unwrap_or(bg.cwd);
                by_id.insert(
                    bg.session_id.clone(),
                    UnifiedSessionSummary {
                        session_id: bg.session_id,
                        profile: SessionProfile::Background,
                        cwd: bg_cwd.clone(),
                        title,
                        first_user_message,
                        workspace_preset,
                        branch: bg.branch,
                        jsonl_path: Some(bg.session_jsonl_path),
                        is_running: bg.is_running,
                        in_memory: bg.in_memory,
                        active_subscribers: 0,
                        pending_approvals: bg.pending_approvals,
                        updated_at_ms: bg.updated_at_ms,
                        message_count: existing.and_then(|e| e.message_count),
                        size_bytes: existing.and_then(|e| e.size_bytes),
                        storage_kind: existing
                            .and_then(|e| e.storage_kind.clone())
                            .or_else(|| Some("jsonl".to_owned())),
                        is_worktree: Some(is_git_worktree_dir(&bg_cwd)),
                    },
                );
            }
        }

        // 4. Live in-memory interactive sessions take precedence (skip ephemeral & sidecar threads).
        {
            let map = self.sessions.read().await;
            for entry in map.values() {
                if entry.session_kind == SessionKind::Sidecar || entry.ephemeral {
                    continue;
                }
                let pending = entry.rpc_ui.pending_requests_snapshot();
                let updated_at_ms = entry
                    .jsonl_path
                    .as_deref()
                    .and_then(file_mtime_ms)
                    .unwrap_or(now_ms);
                let existing = by_id.get(&entry.session_id);
                let title = entry
                    .session
                    .snapshot()
                    .name
                    .map(|raw| raw.trim().to_owned())
                    .filter(|s| !s.is_empty())
                    .or_else(|| existing.and_then(|item| item.title.clone()));
                let first_user_message = existing
                    .and_then(|item| item.first_user_message.clone())
                    .or_else(|| first_user_message_from_session(&entry.session));
                let workspace_preset = entry
                    .workspace_preset
                    .clone()
                    .or_else(|| existing.and_then(|item| item.workspace_preset.clone()));
                let branch = existing.and_then(|item| item.branch.clone());
                let (live_msgs, live_bytes) = entry
                    .session
                    .history()
                    .shared_document()
                    .ok()
                    .map(|doc| {
                        let (_, count, bytes) = extract_doc_preview_and_stats(&doc);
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
                        pending_approvals: pending.permissions.len() + pending.extension_ui.len(),
                        updated_at_ms,
                        message_count: live_msgs,
                        size_bytes: live_bytes,
                        storage_kind: Some(storage_kind.to_owned()),
                        is_worktree: Some(is_git_worktree_dir(&entry.cwd)),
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
        Ok(list)
    }

    fn cached_jsonl_preview(&self, path: &Path) -> JsonlSummaryPreview {
        let Ok(meta) = fs::metadata(path) else {
            return JsonlSummaryPreview::default();
        };
        let size = meta.len();
        let mtime_ms = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .and_then(|d| i64::try_from(d.as_millis()).ok())
            .unwrap_or(0);

        {
            let cache = self
                .preview_cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(cached) = cache.get(path)
                && cached.size == size
                && cached.mtime_ms == mtime_ms
            {
                return cached.preview.clone();
            }
        }

        let preview = scan_jsonl_summary_preview(path);
        let mut cache = self
            .preview_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        cache.insert(
            path.to_path_buf(),
            CachedJsonlPreview {
                size,
                mtime_ms,
                preview: preview.clone(),
            },
        );
        preview
    }

    pub async fn active_interactive_count(&self) -> usize {
        self.sessions.read().await.len()
    }

    fn build_permission_controller(
        &self,
        config: &Config,
        requested_mode: Option<OwnerPermissionMode>,
        rpc_ui: Arc<RpcUiBridge>,
    ) -> Arc<InteractivePermissionController> {
        let trusted = self
            .project_trust
            .evaluate_resource_access(&config.cwd)
            .is_ok_and(|eval| matches!(eval, pi_coding::ProjectTrustEvaluation::Known(true)));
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
                .with_approver(rpc_ui)
                .with_fail_closed_without_ui(false),
        )
    }

    fn schedule_overlay(&self, config: &Config) -> pi::session::SessionGenerationOverlay {
        let trusted = self
            .project_trust
            .evaluate_resource_access(&config.cwd)
            .is_ok_and(|eval| matches!(eval, pi_coding::ProjectTrustEvaluation::Known(true)));
        let loaded = self.settings.load(&config.settings_context(trusted));
        if !loaded.effective().features.schedule {
            return pi::session::SessionGenerationOverlay::default();
        }
        let options = pi_plugin_schedule::ScheduleOptions::new(
            &config.cwd,
            &config.agent_dir,
            trusted,
        )
        .with_daemon_socket_probe(config.agent_dir.join("daemon").join("daemon.sock"));
        pi::session::SessionGenerationOverlay::new().with_plugin(move || {
            Arc::new(pi_plugin_schedule::SchedulePlugin::new(options.clone()))
        })
    }

    fn build_session_manager(
        &self,
        config: Config,
        rpc_ui: Arc<RpcUiBridge>,
        permissions: Arc<InteractivePermissionController>,
    ) -> SessionManager {
        let mut factory = pi_coding::ProductSessionFactory::new(
            config,
            self.project_trust.clone(),
            self.settings.clone(),
        )
        .with_plugin_context(PresentationMode::Rpc, PluginContextBinding::new())
        .with_plugin_ui_bridge(rpc_ui.clone())
        .with_permission_controller(permissions)
        .with_generation_binding(move |generation| {
            if generation.catalog().execution_origin() == SessionExecutionOrigin::User {
                rpc_ui.bind_generation(generation);
            }
        });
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
    fn spawn_hosted_entry(
        &self,
        owner_manager: SessionManager,
        session: Session,
        session_kind: SessionKind,
        ephemeral: bool,
        parent_session_id: Option<String>,
        cwd: PathBuf,
        workspace_preset: Option<String>,
        jsonl_path: Option<PathBuf>,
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

        // SQLite-backed sessions already acquire and renew their own lease inside `SqliteJournal`.
        // Only acquire an auxiliary pool lease for legacy JSONL-backed interactive sessions.
        let holder_id = format!("daemon-pool-{}", std::process::id());
        let sqlite_lease = if !ephemeral && jsonl_path.is_some() {
            self.lease_repo.as_ref().and_then(|repo| {
                repo.acquire_lease(
                    &session_id,
                    LeaseHolderKind::Daemon,
                    &holder_id,
                    INTERACTIVE_SQLITE_LEASE_TTL_MS,
                )
                .ok()
            })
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
            _sqlite_lease: sqlite_lease,
        })
    }

    fn resolve_session_jsonl_path(&self, session_id_or_path: &str) -> Result<PathBuf, DaemonError> {
        let mut allowed_roots = vec![
            fs::canonicalize(&self.sessions_dir).unwrap_or_else(|_| self.sessions_dir.clone()),
            fs::canonicalize(&self.sidecar_sessions_dir)
                .unwrap_or_else(|_| self.sidecar_sessions_dir.clone()),
        ];
        if let Some(ref runner) = self.daemon_runner {
            let daemon_sessions = runner.sessions_dir();
            allowed_roots.push(
                fs::canonicalize(daemon_sessions).unwrap_or_else(|_| daemon_sessions.to_path_buf()),
            );
        }

        let candidate = PathBuf::from(session_id_or_path);
        if candidate.is_file()
            && candidate.extension().and_then(|ext| ext.to_str()) == Some("jsonl")
        {
            let canonical = fs::canonicalize(&candidate)?;
            if !allowed_roots.iter().any(|root| canonical.starts_with(root)) {
                return Err(DaemonError::InvalidInput(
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
        Err(DaemonError::InvalidInput(format!(
            "session `{session_id_or_path}` not found"
        )))
    }
}

fn canonicalize_existing_dir(path: &Path) -> Result<PathBuf, DaemonError> {
    let canonical = fs::canonicalize(path).map_err(|err| {
        DaemonError::InvalidInput(format!(
            "project directory {} is not accessible: {err}",
            path.display()
        ))
    })?;
    if !canonical.is_dir() {
        return Err(DaemonError::InvalidInput(format!(
            "project path {} is not a directory",
            canonical.display()
        )));
    }
    Ok(canonical)
}

fn extract_summary_cwd(sum: &pi::session::SessionSummary) -> Option<String> {
    sum.wire_fields
        .get("cwd")
        .and_then(|raw| serde_json::from_str::<String>(raw.get()).ok())
}

fn extract_doc_preview_and_stats(doc: &SessionDocument) -> (Option<String>, usize, u64) {
    let mut first_user: Option<String> = None;
    let mut msg_count = 0usize;
    let mut approx_bytes = 0u64;
    for rec in &doc.entries {
        if let SessionEntry::Message(m) = rec.entry.as_ref() {
            msg_count += 1;
            if let Some(std_msg) = m.message.as_standard() {
                let text: String = match std_msg {
                    Message::User(u) => u
                        .content
                        .iter()
                        .filter_map(|b| match b {
                            ContentBlock::Text(t) => Some(t.text.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                        .join("\n"),
                    Message::Assistant(a) => a
                        .content
                        .iter()
                        .filter_map(|b| match b {
                            ContentBlock::Text(t) => Some(t.text.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                        .join("\n"),
                    Message::ToolResult(t) => t
                        .content
                        .iter()
                        .filter_map(|b| match b {
                            ContentBlock::Text(txt) => Some(txt.text.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                        .join("\n"),
                    _ => String::new(),
                };
                approx_bytes = approx_bytes.saturating_add(text.len() as u64);
                if first_user.is_none() && matches!(std_msg, Message::User(_)) {
                    let trimmed = text.trim();
                    if !trimmed.is_empty() {
                        first_user = Some(trimmed.chars().take(160).collect());
                    }
                }
            }
        }
    }
    (first_user, msg_count, approx_bytes.max(1))
}

fn user_entry_text(record: &pi::session::SessionRecord) -> Option<String> {
    let SessionEntry::Message(m) = record.entry.as_ref() else {
        return None;
    };
    let Message::User(u) = m.message.as_standard()? else {
        return None;
    };
    let text = u
        .content
        .iter()
        .filter_map(|b| match b {
            ContentBlock::Text(t) => Some(t.text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    (!text.is_empty()).then_some(text)
}

fn is_git_worktree_dir(dir: &Path) -> bool {
    dir.join(".git").is_file()
}

fn find_case_insensitive_span(haystack: &str, lower_needle: &str) -> Option<(usize, usize)> {
    if lower_needle.is_empty() {
        return None;
    }
    let lowered = haystack.to_lowercase();
    let lower_pos = lowered.find(lower_needle)?;
    if lowered.len() == haystack.len() {
        return Some((lower_pos, lower_pos + lower_needle.len()));
    }
    let char_offset = lowered[..lower_pos].chars().count();
    let needle_chars = lower_needle.chars().count();
    let start = haystack
        .char_indices()
        .nth(char_offset)
        .map_or(0, |(idx, _)| idx);
    let end = haystack
        .char_indices()
        .nth(char_offset + needle_chars)
        .map_or(haystack.len(), |(idx, _)| idx);
    Some((start, end))
}

fn clip_search_excerpt(
    line: &str,
    match_start: usize,
    match_end: usize,
    max_chars: usize,
) -> (String, usize, usize) {
    let total_chars = line.chars().count();
    if total_chars <= max_chars {
        return (line.to_owned(), match_start, match_end);
    }
    let start_char = line[..match_start].chars().count();
    let window_start_char = start_char.saturating_sub(max_chars / 3);
    let window_end_char = (window_start_char + max_chars).min(total_chars);
    let byte_start = line
        .char_indices()
        .nth(window_start_char)
        .map_or(0, |(i, _)| i);
    let byte_end = line
        .char_indices()
        .nth(window_end_char)
        .map_or(line.len(), |(i, _)| i);
    let slice = &line[byte_start..byte_end];
    let adj_start = match_start.saturating_sub(byte_start).min(slice.len());
    let adj_end = match_end.saturating_sub(byte_start).min(slice.len());
    (slice.to_owned(), adj_start, adj_end)
}

fn apply_model_override(config: &mut Config, raw: &str) -> Result<(), DaemonError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    if let Some((provider, model)) = trimmed.split_once('/') {
        let provider = provider.trim();
        let model = model.trim();
        if provider.is_empty() || model.is_empty() {
            return Err(DaemonError::InvalidInput(format!(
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

pub(crate) fn discover_jsonl_files(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    let mut visited = HashSet::new();
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_symlink() {
                continue;
            }
            if meta.is_dir() {
                if path.file_name().and_then(|n| n.to_str()) == Some("isolated") {
                    continue;
                }
                if visited.insert(path.clone()) {
                    stack.push(path);
                }
            } else if meta.is_file()
                && path.extension().and_then(|e| e.to_str()) == Some("jsonl")
                && path.file_name().and_then(|n| n.to_str())
                    != Some(pi_daemon_store::DREAM_SESSION_FILENAME)
            {
                out.push(path);
            }
        }
    }
    out
}

pub(crate) fn file_mtime_ms(path: &Path) -> Option<i64> {
    let modified = fs::metadata(path).ok()?.modified().ok()?;
    let dur = modified.duration_since(UNIX_EPOCH).ok()?;
    i64::try_from(dur.as_millis()).ok()
}

const PREVIEW_HEAD_BYTES: usize = 512 * 1024;
const PREVIEW_TAIL_BYTES: usize = 128 * 1024;
const MAX_FIRST_USER_PREVIEW_CHARS: usize = 120;

fn scan_jsonl_summary_preview(path: &Path) -> JsonlSummaryPreview {
    let Ok(mut file) = fs::File::open(path) else {
        return JsonlSummaryPreview::default();
    };
    let Ok(size_u64) = file.metadata().map(|m| m.len()) else {
        return JsonlSummaryPreview::default();
    };
    if size_u64 == 0 {
        return JsonlSummaryPreview::default();
    }

    let (head_bytes, tail_bytes) = if size_u64 <= (PREVIEW_HEAD_BYTES + PREVIEW_TAIL_BYTES) as u64 {
        let mut all = Vec::with_capacity(size_u64 as usize);
        if file.read_to_end(&mut all).is_err() {
            return JsonlSummaryPreview::default();
        }
        (all, Vec::new())
    } else {
        let mut head = vec![0u8; PREVIEW_HEAD_BYTES];
        let n = file.read(&mut head).unwrap_or(0);
        head.truncate(n);
        if head.last() != Some(&b'\n')
            && let Some(pos) = head.iter().rposition(|&b| b == b'\n')
        {
            head.truncate(pos);
        }

        let tail_start = size_u64.saturating_sub(PREVIEW_TAIL_BYTES as u64);
        let read_start = tail_start.saturating_sub(1);
        let mut tail = Vec::new();
        if file.seek(SeekFrom::Start(read_start)).is_ok()
            && file.read_to_end(&mut tail).is_ok()
            && !tail.is_empty()
        {
            let starts_at_boundary = tail_start == 0 || tail[0] == b'\n';
            if tail_start > 0 {
                tail.remove(0);
            }
            if !starts_at_boundary {
                if let Some(pos) = tail.iter().position(|&b| b == b'\n') {
                    tail.drain(..=pos);
                } else {
                    tail.clear();
                }
            }
        }
        (head, tail)
    };

    let mut preview = JsonlSummaryPreview::default();
    for line in head_bytes.split(|&b| b == b'\n') {
        ingest_preview_line(line, false, &mut preview);
    }
    for line in tail_bytes.split(|&b| b == b'\n') {
        ingest_preview_line(line, true, &mut preview);
    }
    preview
}

fn ingest_preview_line(line: &[u8], is_tail: bool, preview: &mut JsonlSummaryPreview) {
    if line.is_empty() || line.iter().all(|b| b.is_ascii_whitespace()) {
        return;
    }
    // Fast-path skip large non-metadata tail lines once the first user message is captured.
    if is_tail
        && preview.first_user_message.is_some()
        && !bytes_contain(line, b"\"fact\"")
        && !bytes_contain(line, b"\"session_info\"")
    {
        return;
    }

    let Ok(value) = serde_json::from_slice::<Value>(line) else {
        return;
    };

    if let Some(kind) = value.get("kind").and_then(Value::as_str) {
        match kind {
            "header" => {
                if preview.workspace_preset.is_none()
                    && let Some(preset) = value
                        .get("metadata")
                        .and_then(|m| m.get("pi-rs.workspace-preset"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                {
                    preview.workspace_preset = Some(preset.to_owned());
                }
            }
            "entry" => {
                if preview.first_user_message.is_none()
                    && value.get("type").and_then(Value::as_str) == Some("message")
                {
                    let is_main_lane = value
                        .get("lane")
                        .and_then(Value::as_str)
                        .is_none_or(|lane| lane == "main");
                    if is_main_lane
                        && let Some(msg) = value.get("message")
                        && msg.get("role").and_then(Value::as_str) == Some("user")
                        && let Some(text) = extract_user_message_preview(msg)
                    {
                        preview.first_user_message = Some(text);
                    }
                }
            }
            "fact" if value.get("fact").and_then(Value::as_str) == Some("name") => {
                preview.name = value
                    .get("name")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned);
            }
            _ => {}
        }
        return;
    }

    // Legacy v3 fallback
    match value.get("type").and_then(Value::as_str) {
        Some("session_info") => {
            if let Some(name) = value
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                preview.name = Some(name.to_owned());
            }
        }
        Some("message") => {
            if preview.first_user_message.is_none()
                && let Some(msg) = value.get("message")
                && msg.get("role").and_then(Value::as_str) == Some("user")
                && let Some(text) = extract_user_message_preview(msg)
            {
                preview.first_user_message = Some(text);
            }
        }
        _ => {}
    }
}

fn first_user_message_from_session(session: &Session) -> Option<String> {
    let messages = session.context_messages().ok()?;
    for msg in &messages {
        if let Some(display) = msg.display_text()
            && let Some(cleaned) = clean_prompt_preview(display)
        {
            return Some(cleaned);
        }
        if let Some(Message::User(user)) = msg.as_standard() {
            let mut parts = Vec::new();
            for block in &user.content {
                if let ContentBlock::Text(text) = block
                    && !text.text.trim().is_empty()
                {
                    parts.push(text.text.as_str());
                }
            }
            if !parts.is_empty()
                && let Some(cleaned) = clean_prompt_preview(&parts.join("\n"))
            {
                return Some(cleaned);
            }
        }
    }
    None
}

fn extract_user_message_preview(message: &Value) -> Option<String> {
    if let Some(display) = message
        .get("piRs")
        .and_then(|v| v.get("displayText"))
        .and_then(Value::as_str)
        && let Some(cleaned) = clean_prompt_preview(display)
    {
        return Some(cleaned);
    }

    let content = message.get("content")?;
    if let Some(raw) = content.as_str() {
        return clean_prompt_preview(raw);
    }
    if let Some(blocks) = content.as_array() {
        let mut parts = Vec::new();
        for block in blocks {
            let kind = block.get("type").and_then(Value::as_str);
            if (kind.is_none() || kind == Some("text"))
                && let Some(text) = block.get("text").and_then(Value::as_str)
                && !text.trim().is_empty()
            {
                parts.push(text);
            }
        }
        if !parts.is_empty() {
            return clean_prompt_preview(&parts.join("\n"));
        }
    }
    None
}

/// Produces a clean single-line session title preview matching desktop Pie's
/// `PromptContextCodec.cleanPromptSummary`, stripping any leading `<pie-context ...>...</pie-context>` blocks.
fn clean_prompt_preview(raw: &str) -> Option<String> {
    let mut rest = raw.trim_start();
    let mut fallback_preview: Option<String> = None;

    while rest.starts_with("<pie-context") {
        let Some(open_end) = rest.find('>') else {
            break;
        };
        let open_tag = &rest[..open_end];
        if let Some(attr) = extract_xml_attr(open_tag, "preview")
            && !attr.is_empty()
        {
            fallback_preview = Some(attr);
        }
        let after_open = &rest[open_end + 1..];
        let Some(close_rel) = after_open.find("</pie-context>") else {
            break;
        };
        rest = after_open[close_rel + "</pie-context>".len()..].trim_start();
    }

    let candidate = if !rest.trim().is_empty() {
        rest
    } else if let Some(ref preview) = fallback_preview {
        preview.as_str()
    } else {
        raw
    };

    single_line_snippet(candidate, MAX_FIRST_USER_PREVIEW_CHARS)
}

fn extract_xml_attr(open_tag: &str, name: &str) -> Option<String> {
    let needle = format!("{name}=\"");
    let start = open_tag.find(&needle)? + needle.len();
    let rest = &open_tag[start..];
    let end = rest.find('"')?;
    let raw = &rest[..end];
    Some(
        raw.replace("&#10;", " ")
            .replace("&#13;", " ")
            .replace("&quot;", "\"")
            .replace("&lt;", "<")
            .replace("&gt;", ">")
            .replace("&amp;", "&"),
    )
}

fn single_line_snippet(raw: &str, max_chars: usize) -> Option<String> {
    let mut out = String::new();
    let mut count = 0usize;
    let mut pending_space = false;

    for ch in raw.chars() {
        if ch.is_whitespace() {
            if !out.is_empty() {
                pending_space = true;
            }
            continue;
        }
        if ch.is_control() {
            continue;
        }
        if pending_space {
            if count + 1 >= max_chars {
                out.push('…');
                return Some(out);
            }
            out.push(' ');
            count += 1;
            pending_space = false;
        }
        if count >= max_chars {
            out.push('…');
            return Some(out);
        }
        out.push(ch);
        count += 1;
    }

    if out.is_empty() { None } else { Some(out) }
}

fn bytes_contain(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty() && haystack.windows(needle.len()).any(|w| w == needle)
}

fn rewrite_session_kind_metadata(path: &Path, kind: SessionKind) -> Result<(), DaemonError> {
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
    let mut updated = serde_json::to_vec(&header)
        .map_err(|err| DaemonError::TransientStorage(err.to_string()))?;
    updated.extend_from_slice(rest);
    let tmp = path.with_extension(format!("jsonl.promote.{}", uuid::Uuid::now_v7()));
    fs::write(&tmp, &updated)?;
    fs::rename(&tmp, path)?;
    Ok(())
}

#[cfg(test)]
mod preview_tests {
    use super::*;

    #[test]
    fn scans_v4_header_preset_first_user_message_and_latest_name_fact() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session.jsonl");
        let lines = [
            r#"{"kind":"header","version":4,"id":"sess-1","createdAt":1000,"cwd":"/repo/app","metadata":{"pi-rs.workspace-preset":"Fullstack"}}"#,
            r#"{"kind":"entry","lane":"main","id":"e1","seq":1,"type":"message","message":{"role":"user","content":[{"type":"text","text":"<pie-context kind=\"quote\" preview=\"line 12\">quoted</pie-context>\nFix the login timeout bug\nwith retries"}]}}"#,
            r#"{"kind":"fact","seq":2,"fact":"name","name":"Initial Title"}"#,
            r#"{"kind":"fact","seq":3,"fact":"name","name":"Final Renamed Title"}"#,
        ]
        .join("\n");
        fs::write(&path, lines).unwrap();

        let preview = scan_jsonl_summary_preview(&path);
        assert_eq!(preview.workspace_preset.as_deref(), Some("Fullstack"));
        assert_eq!(
            preview.first_user_message.as_deref(),
            Some("Fix the login timeout bug with retries")
        );
        assert_eq!(preview.name.as_deref(), Some("Final Renamed Title"));
    }

    #[test]
    fn respects_pirs_display_text_and_null_name_clear() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("session2.jsonl");
        let lines = [
            r#"{"kind":"header","version":4,"id":"sess-2","createdAt":1000,"cwd":"/repo/app"}"#,
            r#"{"kind":"entry","lane":"main","id":"e1","seq":1,"type":"message","message":{"role":"user","piRs":{"displayText":"/review PR #42"},"content":[{"type":"text","text":"Huge expanded skill template body..."}]}}"#,
            r#"{"kind":"fact","seq":2,"fact":"name","name":"Temp Title"}"#,
            r#"{"kind":"fact","seq":3,"fact":"name","name":null}"#,
        ]
        .join("\n");
        fs::write(&path, lines).unwrap();

        let preview = scan_jsonl_summary_preview(&path);
        assert_eq!(
            preview.first_user_message.as_deref(),
            Some("/review PR #42")
        );
        assert_eq!(preview.name, None);
    }

    #[test]
    fn skips_isolated_subagent_dirs_and_strips_control_chars() {
        let dir = tempfile::tempdir().unwrap();
        let top = dir.path().join("bucket").join("main.jsonl");
        let isolated = dir
            .path()
            .join("bucket")
            .join("main")
            .join("isolated")
            .join("subagent.jsonl");
        fs::create_dir_all(top.parent().unwrap()).unwrap();
        fs::create_dir_all(isolated.parent().unwrap()).unwrap();
        fs::write(
            &top,
            r#"{"kind":"entry","lane":"main","id":"e1","seq":1,"type":"message","message":{"role":"user","content":[{"type":"text","text":"\u0008review PR #7"}]}}"#,
        )
        .unwrap();
        fs::write(&isolated, "{}").unwrap();

        let discovered = discover_jsonl_files(dir.path());
        assert_eq!(discovered, vec![top.clone()]);

        let preview = scan_jsonl_summary_preview(&top);
        assert_eq!(preview.first_user_message.as_deref(), Some("review PR #7"));
    }
}
