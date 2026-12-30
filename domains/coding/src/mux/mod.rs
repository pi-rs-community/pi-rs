//! Multi-session interactive coding pool (`CodingSessionPool`) and shared JSON-RPC 2.0
//! session multiplexing engine used by both `pi --mode jsonrpc-mux` and `pi-daemon`.

pub mod confinement;
mod directory;
mod entry;
pub mod history;
pub mod hub;
pub mod jsonrpc_router;
mod jsonrpc_stdio;
mod offline_catalog;
pub mod preview;
mod search;
mod sidecar;
mod sweeper;
#[cfg(test)]
mod tests;
mod types;
pub mod watcher;

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use pi::SessionManager;
use pi::session::{
    CreateSessionOptions, ForkOptions, ForkPosition, OpenSessionOptions, PluginContextBinding,
    Session, SessionEntry, SessionRepository, SessionSource, SessionStore,
};
use pi_agent::permissions::{
    InteractivePermissionController, OwnerPermissionMode, PermissionRuleSet,
};
use pi_core::{ContentBlock, Message};
use pi_js_plugin::JsPluginHost;
use pi_plugin::{PresentationMode, SessionExecutionOrigin};
use pi_rpc::schema::RpcEventFrame;
use pi_rpc::ui::{RpcChannelReceiver, RpcChannelSender, RpcConnection, RpcUiBridge};
use pi_session_store::{JsonlSessionRepo, decode_jsonl_bytes, jsonl_metadata};
use pi_session_store::{LeaseHolderKind, SessionLease, SqliteSessionRepo};
use pi_settings::SettingsManager;
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{Value, json};
use tokio::sync::{Notify, RwLock, oneshot, watch};
use uuid::Uuid;

pub(crate) use crate::{
    Config, CreateSessionOptionsWorkspaceExt, EphemeralMcpServer, ProductSessionFactory,
    ProjectTrustService, SessionHeaderWorkspaceExt, jsonl_session_options, load_coding_workspace,
    resolve_configured_session_dir,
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

pub(crate) use confinement::{
    BlockingPoolFsContext, BoundedPreviewCache, canonicalize_cached, canonicalize_existing_dir,
    is_worktree_cached, run_blocking_mux,
};
pub(crate) use directory::{is_non_main_session_metadata, is_subagent_first_message};
pub(crate) use entry::LocalSessionOverrides;
pub use entry::{InteractiveSessionEntry, SubscriberGuard};
pub(crate) use sweeper::dispatch_catalog_change_inner;
pub use types::*;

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
}
