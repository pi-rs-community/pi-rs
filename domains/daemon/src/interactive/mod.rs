//! Thin `pi-daemon` wrapper around [`pi_coding::mux::CodingSessionPool`], wiring
//! [`DaemonSessionRunner`] as a [`BackgroundSessionBridge`] and attaching `SchedulePlugin`
//! for daemon-hosted interactive sessions.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use pi::session::SessionGenerationOverlay;
use pi_agent::permissions::OwnerPermissionMode;
use pi_coding::mux::{
    BackgroundLeaseRelease, BackgroundSessionBridge, BackgroundSessionSummary, CodingSessionPool,
    CodingSessionPoolOptions, CreateMuxSessionRequest, IdleParkPolicy, MuxError,
    SubscribeMuxSessionRequest, TransportTrust,
};
use pi_coding::{Config, LeaseHolderKind, ProjectTrustService};
use pi_daemon_store::DaemonError;
use pi_rpc::schema::RpcEventFrame;
use pi_settings::SettingsManager;
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, RwLock};
use uuid::Uuid;

use crate::DaemonSessionHost;
use crate::host::DaemonSessionRunner;

pub use pi_coding::mux::hub;
pub use pi_coding::mux::{
    ColdSessionHistory, DEFAULT_INTERACTIVE_IDLE_TTL, ForkOrCloneResult, InteractiveSessionEntry,
    InteractiveSessionSearchHit, InteractiveSessionSearchRequest, InteractiveSessionSearchResponse,
    InteractiveSessionSearchSessionHits, InteractiveSessionSnapshot, LeaseContentionInfo,
    MAX_RING_BYTES, MAX_RING_EVENTS, PromoteSidecarResult, SequencedRpcEvent, SessionBroadcastHub,
    SessionHubEvent, SessionKind, SessionProfile, SubscribePlan, SubscriberGuard,
    UnifiedSessionSummary, discover_jsonl_files, file_mtime_ms,
};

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

impl From<CreateInteractiveSessionRequest> for CreateMuxSessionRequest {
    fn from(req: CreateInteractiveSessionRequest) -> Self {
        Self {
            cwd: req.cwd,
            workspace_preset: req.workspace_preset,
            additional_directories: req.additional_directories,
            working_directory_override: None,
            permission_mode: req.permission_mode,
            model: req.model,
            thinking_level: None,
            system_prompt: None,
            trust_override: None,
            session_kind: req.session_kind,
            isolated_parent_session_id: req.parent_session_id,
            ephemeral: req.ephemeral,
            ephemeral_mcp_servers: Vec::new(),
            extensions: req.extensions,
        }
    }
}

/// Maps a [`MuxError`] from [`CodingSessionPool`] into [`DaemonError`].
pub fn mux_err_to_daemon(err: MuxError) -> DaemonError {
    match err {
        MuxError::InvalidInput(msg) | MuxError::NotFound(msg) => DaemonError::InvalidInput(msg),
        MuxError::PermissionDenied(msg) => DaemonError::PermissionDenied(msg),
        MuxError::LeasedElsewhere {
            session_id,
            holder_kind,
            holder_id,
            pid,
            expires_at_ms,
        } => DaemonError::TransientStorage(format!(
            "session {session_id} is currently leased by {holder_kind}:{holder_id} (pid {pid}) until {expires_at_ms}"
        )),
        MuxError::Storage(msg) => DaemonError::TransientStorage(msg),
        MuxError::Io(io_err) => DaemonError::Io(io_err),
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CachedDiscoveredProjects {
    pub(crate) generation: u64,
    pub(crate) captured_at: Instant,
    pub(crate) workspaces_mtime_ms: Option<i64>,
    pub(crate) projects: Vec<crate::remote::protocol::ProjectSummary>,
}

struct DaemonBackgroundBridge {
    runner: Option<Arc<DaemonSessionRunner>>,
    project_trust: ProjectTrustService,
    settings: SettingsManager,
}

#[async_trait]
impl BackgroundSessionBridge for DaemonBackgroundBridge {
    async fn list_background_sessions(
        &self,
        now_ms: i64,
    ) -> Result<Vec<BackgroundSessionSummary>, MuxError> {
        let Some(ref runner) = self.runner else {
            return Ok(Vec::new());
        };
        let list = runner
            .list_sessions(now_ms)
            .await
            .map_err(|err| MuxError::Storage(err.to_string()))?;
        Ok(list
            .into_iter()
            .map(|bg| BackgroundSessionSummary {
                session_id: bg.session_id,
                cwd: bg.cwd,
                worktree_path: bg.worktree_path,
                workspace: bg.workspace,
                branch: bg.branch,
                session_jsonl_path: bg.session_jsonl_path,
                is_running: bg.is_running,
                in_memory: bg.in_memory,
                pending_approvals: bg.pending_approvals,
                updated_at_ms: bg.updated_at_ms,
            })
            .collect())
    }

    fn is_session_leased_in_background(&self, session_id: &str) -> bool {
        self.runner.as_ref().is_some_and(|runner| {
            runner
                .active_sessions()
                .iter()
                .any(|s| s.session_id == session_id)
        })
    }

    async fn release_background_lease(
        &self,
        session_id: &str,
    ) -> Result<BackgroundLeaseRelease, MuxError> {
        let Some(ref runner) = self.runner else {
            return Err(MuxError::InvalidInput(
                "no background daemon runner attached".to_owned(),
            ));
        };
        let release = DaemonSessionHost::release_session_lease(runner.as_ref(), session_id)
            .await
            .map_err(|err| MuxError::Storage(err.to_string()))?;
        Ok(BackgroundLeaseRelease {
            session_id: release.session_id,
            session_jsonl_path: release.session_jsonl_path,
        })
    }

    fn extra_jsonl_roots(&self) -> Vec<PathBuf> {
        self.runner
            .as_ref()
            .map(|runner| vec![runner.sessions_dir().to_path_buf()])
            .unwrap_or_default()
    }

    fn generation_overlay(&self, config: &Config) -> SessionGenerationOverlay {
        let trusted = config.trust_override.unwrap_or_else(|| {
            self.project_trust
                .evaluate_resource_access(&config.cwd)
                .is_ok_and(|eval| matches!(eval, pi_coding::ProjectTrustEvaluation::Known(true)))
        });
        let loaded = self.settings.load(&config.settings_context(trusted));
        if !loaded.effective().features.schedule {
            return SessionGenerationOverlay::default();
        }
        let options =
            pi_plugin_schedule::ScheduleOptions::new(&config.cwd, &config.agent_dir, trusted)
                .with_daemon_socket_probe(config.agent_dir.join("daemon").join("daemon.sock"));
        SessionGenerationOverlay::new()
            .with_plugin(move || Arc::new(pi_plugin_schedule::SchedulePlugin::new(options.clone())))
    }
}

/// Manages daemon-hosted interactive coding sessions via [`CodingSessionPool`] and coordinates
/// leases with [`DaemonSessionRunner`].
pub struct InteractiveSessionManager {
    pool: Arc<CodingSessionPool>,
    daemon_runner: Option<Arc<DaemonSessionRunner>>,
    projects_cache_gen: AtomicU64,
    projects_cache: RwLock<HashMap<Vec<PathBuf>, CachedDiscoveredProjects>>,
}

impl InteractiveSessionManager {
    /// Constructs an interactive session manager wired to the live [`DaemonSessionRunner`].
    pub fn from_daemon_runner(runner: Arc<DaemonSessionRunner>) -> Self {
        let base_config = runner.base_config().clone();
        let settings = runner.settings().clone();
        let project_trust = runner.project_trust().clone();
        let sidecar_sessions_dir = base_config
            .agent_dir
            .join("daemon")
            .join("sidecar-sessions");
        let bridge: Arc<dyn BackgroundSessionBridge> = Arc::new(DaemonBackgroundBridge {
            runner: Some(Arc::clone(&runner)),
            project_trust: project_trust.clone(),
            settings: settings.clone(),
        });
        let holder_id = format!("daemon-{}-{}", std::process::id(), Uuid::now_v7());
        let pool = CodingSessionPool::open(CodingSessionPoolOptions {
            base_config,
            settings: Some(settings),
            project_trust: Some(project_trust),
            budget_service: Some(Arc::clone(runner.budget_service())),
            js_plugin_host: runner.js_plugin_host().cloned(),
            mcp_oauth_host: runner.mcp_oauth_host().cloned(),
            background: Some(bridge),
            lease_holder_kind: LeaseHolderKind::Daemon,
            lease_holder_id: holder_id,
            lease_ttl_ms: 60_000,
            idle_ttl: DEFAULT_INTERACTIVE_IDLE_TTL,
            idle_park_policy: IdleParkPolicy::disabled_focused(DEFAULT_INTERACTIVE_IDLE_TTL),
            sidecar_sessions_dir: Some(sidecar_sessions_dir),
        })
        .expect("CodingSessionPool initialization from daemon runner must succeed");

        Self {
            pool: Arc::new(pool),
            daemon_runner: Some(runner),
            projects_cache_gen: AtomicU64::new(1),
            projects_cache: RwLock::new(HashMap::new()),
        }
    }

    /// Constructs a standalone interactive session manager (useful for tests or headless remote mode).
    pub fn new_standalone(config: Config) -> Result<Self, DaemonError> {
        let settings = SettingsManager::new(&config.agent_dir);
        let initial_settings = settings.load(&config.settings_context(false));
        let default_trust = initial_settings.default_project_trust();
        let (project_trust, _trust_rx) = ProjectTrustService::new(
            &config.agent_dir,
            config.trust_override,
            false,
            default_trust,
        )
        .map_err(|err| DaemonError::InvalidInput(err.to_string()))?;
        let sidecar_sessions_dir = config.agent_dir.join("daemon").join("sidecar-sessions");
        let bridge: Arc<dyn BackgroundSessionBridge> = Arc::new(DaemonBackgroundBridge {
            runner: None,
            project_trust: project_trust.clone(),
            settings: settings.clone(),
        });
        let holder_id = format!("daemon-{}-{}", std::process::id(), Uuid::now_v7());
        let pool = CodingSessionPool::open(CodingSessionPoolOptions {
            base_config: config,
            settings: Some(settings),
            project_trust: Some(project_trust),
            budget_service: None,
            js_plugin_host: None,
            mcp_oauth_host: None,
            background: Some(bridge),
            lease_holder_kind: LeaseHolderKind::Daemon,
            lease_holder_id: holder_id,
            lease_ttl_ms: 60_000,
            idle_ttl: DEFAULT_INTERACTIVE_IDLE_TTL,
            idle_park_policy: IdleParkPolicy::disabled_focused(DEFAULT_INTERACTIVE_IDLE_TTL),
            sidecar_sessions_dir: Some(sidecar_sessions_dir),
        })
        .map_err(mux_err_to_daemon)?;

        Ok(Self {
            pool: Arc::new(pool),
            daemon_runner: None,
            projects_cache_gen: AtomicU64::new(1),
            projects_cache: RwLock::new(HashMap::new()),
        })
    }

    pub fn with_idle_ttl(mut self, idle_ttl: Duration) -> Self {
        if let Some(pool) = Arc::get_mut(&mut self.pool) {
            let owned = std::mem::replace(
                pool,
                CodingSessionPool::open_local(pool.base_config().clone())
                    .expect("placeholder pool"),
            );
            *pool = owned.with_idle_ttl(idle_ttl);
        }
        self
    }

    pub fn pool(&self) -> &Arc<CodingSessionPool> {
        &self.pool
    }

    pub fn base_config(&self) -> &Config {
        self.pool.base_config()
    }

    pub fn has_js_plugin_host(&self) -> bool {
        self.pool.has_js_plugin_host()
    }

    pub fn sessions_dir(&self) -> &Path {
        self.pool.sessions_dir()
    }

    pub fn settings(&self) -> &SettingsManager {
        self.pool.settings()
    }

    pub fn project_trust(&self) -> &ProjectTrustService {
        self.pool.project_trust()
    }

    pub fn daemon_runner(&self) -> Option<&Arc<DaemonSessionRunner>> {
        self.daemon_runner.as_ref()
    }

    pub fn active_session_notify(&self) -> Arc<Notify> {
        self.pool.active_session_notify()
    }

    pub async fn active_session_count(&self) -> usize {
        self.pool.active_session_count().await
    }

    pub async fn active_interactive_count(&self) -> usize {
        self.pool.active_session_count().await
    }

    pub async fn background_hub_for_session(&self, session_id: &str) -> Arc<SessionBroadcastHub> {
        self.pool.background_hub_for_session(session_id).await
    }

    pub async fn publish_background_event(&self, frame: &RpcEventFrame) -> u64 {
        self.pool.publish_background_event(frame).await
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

    pub async fn invalidate_discovered_projects_cache(&self) {
        self.projects_cache_gen.fetch_add(1, Ordering::AcqRel);
        self.projects_cache.write().await.clear();
    }

    pub async fn get_live_session(&self, session_id: &str) -> Option<Arc<InteractiveSessionEntry>> {
        self.pool.get_live_session(session_id).await
    }

    pub async fn find_session_with_pending_interaction(
        &self,
        interaction_id: &str,
    ) -> Option<(Arc<InteractiveSessionEntry>, &'static str)> {
        self.pool
            .find_session_with_pending_interaction(interaction_id)
            .await
    }

    pub async fn get_cold_history(
        &self,
        session_id: &str,
        include_tree: bool,
    ) -> Result<ColdSessionHistory, DaemonError> {
        self.pool
            .get_cold_history(session_id, include_tree)
            .await
            .map_err(mux_err_to_daemon)
    }

    pub async fn list_sidecars(
        &self,
        parent_session_id: &str,
    ) -> Result<Vec<UnifiedSessionSummary>, DaemonError> {
        self.pool
            .list_sidecars(parent_session_id)
            .await
            .map_err(mux_err_to_daemon)
    }

    pub async fn create_session(
        &self,
        req: CreateInteractiveSessionRequest,
    ) -> Result<Arc<InteractiveSessionEntry>, DaemonError> {
        let entry = self
            .pool
            .create_session(req.into(), &TransportTrust::LocalTrusted)
            .await
            .map_err(mux_err_to_daemon)?;
        self.invalidate_discovered_projects_cache().await;
        Ok(entry)
    }

    pub async fn ensure_session_allowed(
        &self,
        session_id_or_path: &str,
        allowed_roots: &[PathBuf],
        allow_missing: bool,
    ) -> Result<(), DaemonError> {
        self.pool
            .ensure_session_allowed(session_id_or_path, allowed_roots, allow_missing)
            .await
            .map_err(mux_err_to_daemon)
    }

    pub(crate) fn validate_live_entry_allowed(
        &self,
        entry: &InteractiveSessionEntry,
        allowed_roots: &[PathBuf],
        canonical_allowed: &[PathBuf],
    ) -> Result<(), DaemonError> {
        self.pool
            .validate_live_entry_allowed(entry, allowed_roots, canonical_allowed)
            .map_err(mux_err_to_daemon)
    }

    pub(crate) fn validate_jsonl_meta_allowed(
        &self,
        meta: &pi_session_store::JsonlSessionMetadata,
        allowed_roots: &[PathBuf],
        canonical_allowed: &[PathBuf],
    ) -> Result<(), DaemonError> {
        self.pool
            .validate_jsonl_meta_allowed(meta, allowed_roots, canonical_allowed)
            .map_err(mux_err_to_daemon)
    }

    pub async fn open_or_get_session(
        &self,
        session_id_or_path: &str,
    ) -> Result<Arc<InteractiveSessionEntry>, DaemonError> {
        self.open_or_get_session_with_extensions(session_id_or_path, &[], &[])
            .await
    }

    pub async fn open_or_get_session_confined(
        &self,
        session_id_or_path: &str,
        allowed_roots: &[PathBuf],
    ) -> Result<Arc<InteractiveSessionEntry>, DaemonError> {
        self.open_or_get_session_with_extensions(session_id_or_path, allowed_roots, &[])
            .await
    }

    pub async fn open_or_get_session_with_extensions(
        &self,
        session_id_or_path: &str,
        allowed_roots: &[PathBuf],
        extra_extensions: &[PathBuf],
    ) -> Result<Arc<InteractiveSessionEntry>, DaemonError> {
        let mut req = SubscribeMuxSessionRequest::for_id(session_id_or_path);
        req.extensions = extra_extensions.to_vec();
        let trust = if allowed_roots.is_empty() {
            TransportTrust::LocalTrusted
        } else {
            TransportTrust::RemoteConfined {
                allowed_roots: allowed_roots.to_vec(),
            }
        };
        let entry = self
            .pool
            .open_or_get_session(req, &trust)
            .await
            .map_err(mux_err_to_daemon)?;
        self.invalidate_discovered_projects_cache().await;
        Ok(entry)
    }

    pub async fn takeover_background_session(
        &self,
        session_id: &str,
    ) -> Result<Arc<InteractiveSessionEntry>, DaemonError> {
        self.takeover_background_session_confined(session_id, &[])
            .await
    }

    pub async fn takeover_background_session_confined(
        &self,
        session_id: &str,
        allowed_roots: &[PathBuf],
    ) -> Result<Arc<InteractiveSessionEntry>, DaemonError> {
        let trust = if allowed_roots.is_empty() {
            TransportTrust::LocalTrusted
        } else {
            TransportTrust::RemoteConfined {
                allowed_roots: allowed_roots.to_vec(),
            }
        };
        let entry = self
            .pool
            .takeover_background_session(session_id, &trust)
            .await
            .map_err(mux_err_to_daemon)?;
        self.invalidate_discovered_projects_cache().await;
        Ok(entry)
    }

    pub async fn release_session(&self, session_id: &str) -> bool {
        self.pool.release_session(session_id).await
    }

    pub async fn promote_sidecar_session(
        &self,
        session_id: &str,
    ) -> Result<PromoteSessionResult, DaemonError> {
        let res = self
            .pool
            .promote_sidecar_session(session_id)
            .await
            .map_err(mux_err_to_daemon)?;
        self.invalidate_discovered_projects_cache().await;
        Ok(PromoteSessionResult {
            session_id: res.session_id,
            session_kind: res.session_kind,
            jsonl_path: res.jsonl_path.unwrap_or_default(),
        })
    }

    pub async fn delete_session(&self, session_id: &str) -> Result<bool, DaemonError> {
        let deleted = self
            .pool
            .delete_session(session_id)
            .await
            .map_err(mux_err_to_daemon)?;
        if deleted {
            self.invalidate_discovered_projects_cache().await;
        }
        Ok(deleted)
    }

    pub async fn get_session_summary(
        &self,
        session_id: &str,
        now_ms: i64,
    ) -> Result<Option<UnifiedSessionSummary>, DaemonError> {
        self.pool
            .get_session_summary(session_id, now_ms)
            .await
            .map_err(mux_err_to_daemon)
    }

    pub async fn rename_session_cold_or_live(
        &self,
        session_id: &str,
        name: &str,
    ) -> Result<(), DaemonError> {
        self.pool
            .rename_session_cold_or_live(session_id, name)
            .await
            .map_err(mux_err_to_daemon)
    }

    pub async fn search_sessions(
        &self,
        req: InteractiveSessionSearchRequest,
    ) -> Result<InteractiveSessionSearchResponse, DaemonError> {
        self.pool
            .search_sessions(req, pi_coding::mux::SessionQueryConfinement::unconfined())
            .await
            .map_err(mux_err_to_daemon)
    }

    pub async fn fork_or_clone_session(
        &self,
        source_session_id: &str,
        entry_id: Option<&str>,
        extra_extensions: &[PathBuf],
    ) -> Result<ForkOrCloneResult, DaemonError> {
        let res = self
            .pool
            .fork_or_clone_session(
                source_session_id,
                entry_id,
                extra_extensions,
                &TransportTrust::LocalTrusted,
            )
            .await
            .map_err(mux_err_to_daemon)?;
        self.invalidate_discovered_projects_cache().await;
        Ok(res)
    }

    pub async fn evict_idle_sessions(&self) -> usize {
        self.pool.evict_idle_sessions().await
    }

    pub async fn shutdown_all(&self) {
        self.pool.shutdown_all().await;
    }

    pub async fn list_unified_sessions(
        &self,
        now_ms: i64,
    ) -> Result<Vec<UnifiedSessionSummary>, DaemonError> {
        self.pool
            .list_unified_sessions(now_ms)
            .await
            .map_err(mux_err_to_daemon)
    }

    pub async fn list_unified_sessions_confined(
        &self,
        now_ms: i64,
        allowed_roots: &[PathBuf],
    ) -> Result<Vec<UnifiedSessionSummary>, DaemonError> {
        self.pool
            .list_unified_sessions_filtered(
                now_ms,
                &[],
                None,
                pi_coding::mux::SessionQueryConfinement::with_allowed_roots(allowed_roots),
            )
            .await
            .map_err(mux_err_to_daemon)
    }

    pub async fn list_unified_sessions_filtered(
        &self,
        now_ms: i64,
        workspace_filters: &[PathBuf],
        limit: Option<usize>,
        profile: Option<SessionProfile>,
    ) -> Result<Vec<UnifiedSessionSummary>, DaemonError> {
        self.pool
            .list_unified_sessions_filtered(
                now_ms,
                workspace_filters,
                limit,
                pi_coding::mux::SessionQueryConfinement::unconfined().with_profile(profile),
            )
            .await
            .map_err(mux_err_to_daemon)
    }
}
