//! Interactive coding session pool hosted inside `pi-daemon` alongside background channel runs.
//!
//! Each live interactive session wraps a standard [`pi_coding::ProductSessionFactory`] session
//! driven in-process via [`pi_rpc::ui::RpcConnection::channel_pair`] and fans out sequenced
//! events through a [`SessionBroadcastHub`] so remote mobile/desktop clients can freely detach
//! and reconnect without terminating the running agent.

pub mod hub;

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, UNIX_EPOCH};

use pi::SessionManager;
use pi::session::{OpenSessionOptions, PluginContextBinding, Session};
use pi_coding::{
    Config, ProjectTrustService, jsonl_session_options, load_coding_workspace,
    resolve_configured_session_dir,
};
use pi_daemon_kernel::{DaemonError, DaemonSessionHost, OwnerPermissionMode};
use pi_js_plugin::JsPluginHost;
use pi_permissions::{InteractivePermissionController, PermissionRuleSet};
use pi_plugin::{PresentationMode, SessionExecutionOrigin};
use pi_rpc::ui::{RpcChannelReceiver, RpcChannelSender, RpcConnection, RpcUiBridge};
use pi_session_jsonl::{JsonlSessionRepo, jsonl_metadata};
use pi_settings::SettingsManager;
use pi_workspace::CreateSessionOptionsWorkspaceExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{RwLock, oneshot, watch};
use uuid::Uuid;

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
}

/// Full point-in-time state returned when a subscriber needs a snapshot sync.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InteractiveSessionSnapshot {
    pub session_id: String,
    pub profile: SessionProfile,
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

/// One live interactive coding session hosted in-memory inside `pi-daemon`.
pub struct InteractiveSessionEntry {
    session_id: String,
    cwd: PathBuf,
    workspace_preset: Option<String>,
    jsonl_path: Option<PathBuf>,
    session: Session,
    rpc_sender: RpcChannelSender,
    rpc_ui: Arc<RpcUiBridge>,
    permissions: Arc<InteractivePermissionController>,
    hub: Arc<SessionBroadcastHub>,
    pending_responses: Arc<Mutex<HashMap<String, oneshot::Sender<Value>>>>,
    shutdown_tx: watch::Sender<bool>,
    rpc_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    pump_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    active_subscribers: Arc<AtomicUsize>,
    last_active_at: Arc<Mutex<Instant>>,
}

impl InteractiveSessionEntry {
    pub fn session_id(&self) -> &str {
        &self.session_id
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
        mut command: Value,
        timeout: Duration,
    ) -> Result<Value, DaemonError> {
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
            Ok(Ok(mut response)) => {
                if let Some(map) = response.as_object_mut() {
                    map.remove("id");
                }
                self.touch();
                Ok(response)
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

    /// Sends a fire-and-forget raw RPC frame (e.g. `permission_response`, `extension_ui_response`)
    /// and notifies sibling subscribers when an interactive prompt has been resolved.
    pub fn send_rpc_raw(&self, payload: Value, actor_device: &str) -> Result<(), DaemonError> {
        self.touch();
        let msg_type = payload.get("type").and_then(Value::as_str).unwrap_or("");
        let interaction_id = if matches!(msg_type, "permission_response" | "extension_ui_response")
        {
            payload
                .get("id")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned)
        } else {
            None
        };

        self.rpc_sender.send_json(&payload).map_err(|err| {
            DaemonError::TransientStorage(format!(
                "failed sending raw RPC frame to session {}: {err}",
                self.session_id
            ))
        })?;

        if let Some(id) = interaction_id {
            self.hub
                .publish_interaction_resolved(id, actor_device.to_owned());
        }
        Ok(())
    }

    /// Captures a complete `pi-rpc`-compatible snapshot together with any live unanswered prompts.
    pub async fn snapshot(&self) -> Result<(u64, u64, InteractiveSessionSnapshot), DaemonError> {
        let state_resp = self
            .send_rpc_command(json!({"type": "get_state"}), INTERNAL_RPC_TIMEOUT)
            .await?;
        let messages_resp = self
            .send_rpc_command(json!({"type": "get_messages"}), INTERNAL_RPC_TIMEOUT)
            .await?;
        let pending = self.rpc_ui.pending_requests_snapshot();
        let epoch = self.hub.epoch();
        let seq = self.hub.current_seq();

        Ok((
            epoch,
            seq,
            InteractiveSessionSnapshot {
                session_id: self.session_id.clone(),
                profile: SessionProfile::Interactive,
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

    /// Gracefully terminates the hosted RPC loop and fails any waiting callers.
    pub fn shutdown(&self, reason: &str) {
        let _ = self.shutdown_tx.send(true);
        self.session.abort();
        self.session.abort_shell();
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
        let mut pending = self
            .pending_responses
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        pending.clear();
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

/// Manages daemon-hosted interactive coding sessions and coordinates leases with [`DaemonSessionRunner`].
pub struct InteractiveSessionManager {
    base_config: Config,
    sessions_dir: PathBuf,
    project_trust: ProjectTrustService,
    settings: SettingsManager,
    budget_service: Option<Arc<pi_plugin_budget::BudgetService>>,
    js_plugin_host: Option<Arc<dyn JsPluginHost>>,
    mcp_oauth_host: Option<Arc<dyn pi_mcp::McpOAuthHost>>,
    daemon_runner: Option<Arc<DaemonSessionRunner>>,
    idle_ttl: Duration,
    epoch_counter: AtomicU64,
    sessions: RwLock<HashMap<String, Arc<InteractiveSessionEntry>>>,
    open_lock: tokio::sync::Mutex<()>,
}

impl InteractiveSessionManager {
    /// Constructs an interactive session manager wired to the live [`DaemonSessionRunner`].
    pub fn from_daemon_runner(runner: Arc<DaemonSessionRunner>) -> Self {
        let base_config = runner.base_config().clone();
        let settings = runner.settings().clone();
        let initial_settings = settings.load(&base_config.settings_context(false));
        let sessions_dir = resolve_configured_session_dir(&initial_settings, &base_config.agent_dir)
            .unwrap_or_else(|| base_config.agent_dir.join("sessions"));
        let project_trust = runner.project_trust().clone();
        let budget_service = Some(Arc::clone(runner.budget_service()));
        let js_plugin_host = runner.js_plugin_host().cloned();
        let mcp_oauth_host = runner.mcp_oauth_host().cloned();
        Self {
            base_config,
            sessions_dir,
            project_trust,
            settings,
            budget_service,
            js_plugin_host,
            mcp_oauth_host,
            daemon_runner: Some(runner),
            idle_ttl: DEFAULT_INTERACTIVE_IDLE_TTL,
            epoch_counter: AtomicU64::new(1),
            sessions: RwLock::new(HashMap::new()),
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
        let (project_trust, _trust_rx) = ProjectTrustService::new(
            &config.agent_dir,
            config.trust_override,
            false,
            default_trust,
        )
        .map_err(|err| DaemonError::InvalidInput(err.to_string()))?;
        Ok(Self {
            base_config: config,
            sessions_dir,
            project_trust,
            settings,
            budget_service: None,
            js_plugin_host: None,
            mcp_oauth_host: None,
            daemon_runner: None,
            idle_ttl: DEFAULT_INTERACTIVE_IDLE_TTL,
            epoch_counter: AtomicU64::new(1),
            sessions: RwLock::new(HashMap::new()),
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

    /// Returns a currently loaded interactive session without triggering disk open.
    pub async fn get_live_session(&self, session_id: &str) -> Option<Arc<InteractiveSessionEntry>> {
        self.sessions.read().await.get(session_id).cloned()
    }

    /// Creates a fresh standard `pi-coding` interactive session under `sessions_dir`.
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

        let (connection, rpc_sender, rpc_receiver) = RpcConnection::channel_pair();
        let rpc_ui = connection.ui_bridge();
        let permissions =
            self.build_permission_controller(&config, req.permission_mode, Arc::clone(&rpc_ui));
        let manager = self.build_session_manager(
            config.clone(),
            Arc::clone(&rpc_ui),
            Arc::clone(&permissions),
        );

        let repo = JsonlSessionRepo::new(&self.sessions_dir);
        let target = repo
            .allocate_new(&cwd)
            .map_err(|err| DaemonError::TransientStorage(err.to_string()))?;
        let mut create_opts = jsonl_session_options(&target.path)
            .map_err(|err| DaemonError::TransientStorage(err.to_string()))?
            .with_cwd(&cwd)
            .map_err(|err| DaemonError::InvalidInput(err.to_string()))?;
        if req.workspace_preset.is_some() || !req.additional_directories.is_empty() {
            let resolved = load_coding_workspace(&config).map_err(DaemonError::InvalidInput)?;
            create_opts = create_opts
                .with_workspace(&resolved.spec)
                .map_err(|err| DaemonError::InvalidInput(err.to_string()))?;
        }

        let session = manager
            .create_session(create_opts)
            .await
            .map_err(|err| DaemonError::TransientStorage(err.to_string()))?;

        let entry = self.spawn_hosted_entry(
            session,
            cwd,
            req.workspace_preset,
            Some(target.path),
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
        Ok(entry)
    }

    /// Returns an already-live interactive session or opens its persisted v4 JSONL from disk.
    ///
    /// Rejects opening a session currently leased by the background daemon runner unless
    /// [`Self::takeover_background_session`] is called explicitly.
    pub async fn open_or_get_session(
        &self,
        session_id_or_path: &str,
    ) -> Result<Arc<InteractiveSessionEntry>, DaemonError> {
        let trimmed = session_id_or_path.trim();
        if trimmed.is_empty() {
            return Err(DaemonError::InvalidInput(
                "session id must not be empty".to_owned(),
            ));
        }
        if let Some(existing) = self.get_live_session(trimmed).await {
            existing.touch();
            return Ok(existing);
        }

        let _guard = self.open_lock.lock().await;
        if let Some(existing) = self.sessions.read().await.get(trimmed).cloned() {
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

        let jsonl_path = self.resolve_session_jsonl_path(trimmed)?;
        let meta = jsonl_metadata(&jsonl_path)
            .map_err(|err| DaemonError::TransientStorage(err.to_string()))?;
        let cwd = meta
            .cwd
            .clone()
            .filter(|p| p.is_dir())
            .unwrap_or_else(|| self.base_config.cwd.clone());

        let mut config = self.base_config.clone();
        config.cwd = cwd.clone();

        let (connection, rpc_sender, rpc_receiver) = RpcConnection::channel_pair();
        let rpc_ui = connection.ui_bridge();
        let permissions = self.build_permission_controller(&config, None, Arc::clone(&rpc_ui));
        let manager = self.build_session_manager(
            config,
            Arc::clone(&rpc_ui),
            Arc::clone(&permissions),
        );

        let session = manager
            .open_session(&jsonl_path, OpenSessionOptions::default())
            .await
            .map_err(|err| DaemonError::TransientStorage(err.to_string()))?;

        let entry = self.spawn_hosted_entry(
            session,
            cwd,
            None,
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
        Ok(entry)
    }

    /// Releases a background daemon lease for `session_id` and opens the exact v4 JSONL
    /// as a full-capability interactive session.
    pub async fn takeover_background_session(
        &self,
        session_id: &str,
    ) -> Result<Arc<InteractiveSessionEntry>, DaemonError> {
        let trimmed = session_id.trim();
        if let Some(existing) = self.get_live_session(trimmed).await {
            return Ok(existing);
        }
        let Some(ref runner) = self.daemon_runner else {
            return self.open_or_get_session(trimmed).await;
        };
        let release = DaemonSessionHost::release_session_lease(runner.as_ref(), trimmed).await?;
        self.open_or_get_session(&release.session_jsonl_path.to_string_lossy())
            .await
    }

    /// Unloads an interactive session from memory without deleting its JSONL file on disk.
    pub async fn release_session(&self, session_id: &str) -> bool {
        let removed = self.sessions.write().await.remove(session_id);
        if let Some(entry) = removed {
            entry.shutdown("lease_released");
            true
        } else {
            false
        }
    }

    /// Releases any in-memory lease (interactive or background) and removes the JSONL file from disk.
    pub async fn delete_session(&self, session_id: &str) -> Result<bool, DaemonError> {
        let _guard = self.open_lock.lock().await;
        let trimmed = session_id.trim();
        let mut path_to_remove: Option<PathBuf> = None;

        if let Some(entry) = self.sessions.write().await.remove(trimmed) {
            path_to_remove = entry.jsonl_path.clone();
            entry.shutdown("session_deleted");
        }
        if let Some(ref runner) = self.daemon_runner
            && let Ok(release) =
                DaemonSessionHost::release_session_lease(runner.as_ref(), trimmed).await
        {
            path_to_remove = Some(release.session_jsonl_path);
        }
        if path_to_remove.is_none()
            && let Ok(found) = self.resolve_session_jsonl_path(trimmed)
        {
            path_to_remove = Some(found);
        }

        let Some(path) = path_to_remove else {
            return Ok(false);
        };
        if path.exists() {
            fs::remove_file(&path)?;
            Ok(true)
        } else {
            Ok(false)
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
        let mut count = 0;
        if !to_evict.is_empty() {
            let mut map = self.sessions.write().await;
            for id in to_evict {
                let should_evict = map.get(&id).is_some_and(|entry| {
                    entry.active_subscribers() == 0
                        && entry.is_idle()
                        && entry.idle_for() >= self.idle_ttl
                });
                if should_evict && let Some(removed) = map.remove(&id) {
                    removed.shutdown("idle_evicted");
                    count += 1;
                }
            }
        }
        count
    }

    /// Shuts down every active interactive session (called when the daemon stops).
    pub async fn shutdown_all(&self) {
        let entries: Vec<Arc<InteractiveSessionEntry>> =
            self.sessions.write().await.drain().map(|(_, v)| v).collect();
        for entry in entries {
            entry.shutdown("daemon_stopping");
        }
    }

    /// Lists all sessions known to this host, merging live interactive sessions,
    /// background daemon sessions, and persisted v4 JSONL files under `sessions_dir`.
    pub async fn list_unified_sessions(
        &self,
        now_ms: i64,
    ) -> Result<Vec<UnifiedSessionSummary>, DaemonError> {
        let mut by_id: HashMap<String, UnifiedSessionSummary> = HashMap::new();

        // 1. Persisted v4 JSONL sessions on disk.
        for path in discover_jsonl_files(&self.sessions_dir) {
            let Ok(meta) = jsonl_metadata(&path) else {
                continue;
            };
            let updated_at_ms = file_mtime_ms(&path).unwrap_or(meta.created_at);
            let cwd = meta
                .cwd
                .clone()
                .unwrap_or_else(|| self.base_config.cwd.clone());
            by_id.insert(
                meta.id.clone(),
                UnifiedSessionSummary {
                    session_id: meta.id,
                    profile: SessionProfile::Interactive,
                    cwd,
                    workspace_preset: None,
                    branch: None,
                    jsonl_path: Some(path),
                    is_running: false,
                    in_memory: false,
                    active_subscribers: 0,
                    pending_approvals: 0,
                    updated_at_ms,
                },
            );
        }

        // 2. Background Always-On daemon sessions.
        if let Some(ref runner) = self.daemon_runner
            && let Ok(bg_sessions) = runner.list_sessions(now_ms).await
        {
            for bg in bg_sessions {
                by_id.insert(
                    bg.session_id.clone(),
                    UnifiedSessionSummary {
                        session_id: bg.session_id,
                        profile: SessionProfile::Background,
                        cwd: bg.worktree_path.unwrap_or(bg.cwd),
                        workspace_preset: bg.workspace,
                        branch: bg.branch,
                        jsonl_path: Some(bg.session_jsonl_path),
                        is_running: bg.is_running,
                        in_memory: bg.in_memory,
                        active_subscribers: 0,
                        pending_approvals: bg.pending_approvals,
                        updated_at_ms: bg.updated_at_ms,
                    },
                );
            }
        }

        // 3. Live in-memory interactive sessions take precedence.
        {
            let map = self.sessions.read().await;
            for entry in map.values() {
                let pending = entry.rpc_ui.pending_requests_snapshot();
                let updated_at_ms = entry
                    .jsonl_path
                    .as_deref()
                    .and_then(file_mtime_ms)
                    .unwrap_or(now_ms);
                by_id.insert(
                    entry.session_id.clone(),
                    UnifiedSessionSummary {
                        session_id: entry.session_id.clone(),
                        profile: SessionProfile::Interactive,
                        cwd: entry.cwd.clone(),
                        workspace_preset: entry.workspace_preset.clone(),
                        branch: None,
                        jsonl_path: entry.jsonl_path.clone(),
                        is_running: !entry.is_idle(),
                        in_memory: true,
                        active_subscribers: entry.active_subscribers(),
                        pending_approvals: pending.permissions.len() + pending.extension_ui.len(),
                        updated_at_ms,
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
        session: Session,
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
        let pending_responses: Arc<Mutex<HashMap<String, oneshot::Sender<Value>>>> =
            Arc::new(Mutex::new(HashMap::new()));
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
            while let Some(raw_frame) = rpc_receiver.recv_raw().await {
                *pump_touch
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Instant::now();
                let Ok(value) = serde_json::from_slice::<Value>(&raw_frame) else {
                    continue;
                };
                if value.get("type").and_then(Value::as_str) == Some("response")
                    && let Some(id) = value.get("id").and_then(Value::as_str)
                {
                    let waiter = pump_pending
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .remove(id);
                    if let Some(tx) = waiter {
                        let _ = tx.send(value);
                        continue;
                    }
                }
                pump_hub.publish_rpc_event(value);
            }
            pump_pending
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clear();
            pump_hub.publish_closed("rpc_ended");
        });

        Arc::new(InteractiveSessionEntry {
            session_id,
            cwd,
            workspace_preset,
            jsonl_path,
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
        })
    }

    fn resolve_session_jsonl_path(&self, session_id_or_path: &str) -> Result<PathBuf, DaemonError> {
        let mut allowed_roots = vec![
            fs::canonicalize(&self.sessions_dir).unwrap_or_else(|_| self.sessions_dir.clone()),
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
                if visited.insert(path.clone()) {
                    stack.push(path);
                }
            } else if meta.is_file()
                && path.extension().and_then(|e| e.to_str()) == Some("jsonl")
                && path.file_name().and_then(|n| n.to_str())
                    != Some(pi_daemon_kernel::DREAM_SESSION_FILENAME)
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
