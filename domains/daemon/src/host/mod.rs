mod control_panel;
mod dreaming_runner;
mod guest_sandbox;
mod host_impl;
mod persona;
mod risk_classifier;
mod timer_source;
mod tool_fence;
mod wakeup_prompt;
mod workspace_tool;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use pi::SessionManager;
use pi::session::{
    CreateSessionOptions, OpenSessionOptions, PluginContextBinding, Session,
    SessionGenerationOverlay, SessionRepository,
};
use pi_channel_sdk::{
    ChannelLogLevel, ChannelLogSink, ChannelPluginDriver, OutboundLevel, ThreadKey,
};
use pi_coding::CreateSessionOptionsWorkspaceExt;
use pi_coding::{
    Config, Features, ProductSessionFactory, ProjectTrustService, expand_tilde_path,
    jsonl_session_options,
};
use pi_coding_tools::bash::BashToolOptions;
use pi_daemon_store::{
    AccessProfile, ApprovalGatePlugin, ApprovalService, AutoClassifierConfig,
    DEFAULT_AUTO_CLASSIFIER_TIMEOUT_MS, DREAM_SESSION_FILENAME, DaemonError, DaemonHomeMemory,
    DaemonStore, DreamingConfig, DreamingScheduler, DurableInbox, DurableOutbox,
    FinalizeRunOutcome, GlobalTimerTicker, MidRunPromptMode, OutboxEnqueueRequest, OutboxTarget,
    OwnerPermissionMode, PairingService, PermissionConfig, PermissionRuleSet, RulePersister,
    RunOutboxContext, SignalCardHandoff, SignalExecutionPolicy, SignalRouter, SignalRuleStore,
    UnattendedPolicy, is_dream_thread,
};
use pi_js_plugin::JsPluginHost;
use pi_plugin::PresentationMode;
use pi_plugin::SessionExecutionOrigin;
use pi_plugin_memory::{DreamService, WikiMemoryConfig, WikiMemoryStore, load_wiki_memory_config};
use pi_plugin_workspace::{
    NamedWorkspacePreset, WORKSPACES_FILE_NAME, WorkspacesDocument, resolve_preset_instructions,
    resolve_preset_spec,
};
use pi_session_store::JsonlSessionRepo;
use pi_settings::SettingsManager;
use pi_workspace::WorkspaceSpec;
pub use pi_workspace::worktrees::{ManagedWorktree, ManagedWorktreeService};
use pi_workspace::worktrees::{ensure_private_dir, short_hex_hash};
use serde::{Deserialize, Serialize};

use crate::runtime::LiveEventSink;

pub use dreaming_runner::{
    DreamRunRequest, WikiDreamActionResult, WikiDreamStatusSnapshot, apply_staging_run_in_store,
    build_wiki_status_snapshot, discard_staging_run_in_store, rollback_wiki_in_store,
};
pub use timer_source::CodingTimerSource;
pub use workspace_tool::{WORKSPACE_ENTER_TOOL_NAME, WorkspaceEnterMode, WorkspaceEnterTool};

use guest_sandbox::{
    CHANNEL_THREAD_CONTEXT_TOOL_NAME, ESCALATE_TO_OWNER_TOOL_NAME, GuestRunState,
    GuestSessionPlugin,
};
use risk_classifier::DaemonLlmRiskClassifier;
use wakeup_prompt::{DaemonLiveApprovalGatePlugin, DaemonSessionPlugin};
use workspace_tool::{
    DaemonSessionState, DaemonWorkspaceState, PersistedDaemonWorkspaceState,
    merge_allowlisted_commands, read_persisted_workspace_state, write_persisted_workspace_state,
};

/// Default idle eviction TTL for daemon-managed [`Session`]s (5 minutes).
pub const DEFAULT_DAEMON_SESSION_IDLE_TTL: Duration = Duration::from_secs(300);

/// Snapshot of an in-memory cached daemon session reported by [`DaemonSessionRunner::active_sessions`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActiveDaemonSessionInfo {
    pub thread: ThreadKey,
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_file: Option<PathBuf>,
    pub active_cwd: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_workspace: Option<String>,
    pub is_idle: bool,
    pub idle_for_ms: u64,
}

/// Summary returned after [`DaemonSessionRunner::execute_claim`] completes one [`pi_daemon_store::InboxClaim`].
#[derive(Debug, Clone)]
pub struct DaemonClaimOutcome {
    pub claim_id: String,
    pub thread: ThreadKey,
    pub session_id: String,
    pub session_file: Option<PathBuf>,
    pub active_cwd: PathBuf,
    pub active_workspace: Option<String>,
    pub assistant_text: Option<String>,
    pub finalize_outcome: FinalizeRunOutcome,
    pub diagnostics: Vec<String>,
    pub deferred_for_approval: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PersistedThreadBinding {
    thread: ThreadKey,
    session_id: String,
    jsonl_path: PathBuf,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    manual_model_override: bool,
}

#[derive(Clone)]
enum CachedSessionKind {
    Standard {
        state: Arc<DaemonSessionState>,
        jsonl_path: PathBuf,
    },
    Guest {
        state: Arc<GuestRunState>,
    },
}

#[derive(Clone)]
struct CachedDaemonSession {
    thread: ThreadKey,
    session: Session,
    kind: CachedSessionKind,
    sqlite_lease: Option<Arc<tokio::sync::Mutex<Option<pi_coding::SessionLease>>>>,
    use_subagent_origin: bool,
    last_target: OutboxTarget,
    last_active_at: Instant,
    diagnostics_reported: Arc<AtomicBool>,
    applied_signal_model: Option<String>,
    manual_model_override: bool,
}

impl CachedDaemonSession {
    fn is_guest(&self) -> bool {
        matches!(self.kind, CachedSessionKind::Guest { .. })
    }

    fn standard_state(&self) -> Option<&Arc<DaemonSessionState>> {
        match &self.kind {
            CachedSessionKind::Standard { state, .. } => Some(state),
            CachedSessionKind::Guest { .. } => None,
        }
    }

    fn standard_jsonl_path(&self) -> Option<&PathBuf> {
        match &self.kind {
            CachedSessionKind::Standard { jsonl_path, .. } => Some(jsonl_path),
            CachedSessionKind::Guest { .. } => None,
        }
    }

    fn guest_state(&self) -> Option<&Arc<GuestRunState>> {
        match &self.kind {
            CachedSessionKind::Guest { state } => Some(state),
            CachedSessionKind::Standard { .. } => None,
        }
    }
}

/// Backward-compatible type alias preserved for callers migrating from `pi_coding::CodingDaemonSessionRunner`.
pub type CodingDaemonSessionRunner = DaemonSessionRunner;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ThreadBindingFileStamp {
    len: u64,
    modified: Option<std::time::SystemTime>,
    #[cfg(unix)]
    ctime: i64,
    #[cfg(unix)]
    ctime_nsec: i64,
    #[cfg(unix)]
    ino: u64,
}

impl ThreadBindingFileStamp {
    fn from_metadata(meta: &fs::Metadata) -> Self {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            Self {
                len: meta.len(),
                modified: meta.modified().ok(),
                ctime: meta.ctime(),
                ctime_nsec: meta.ctime_nsec(),
                ino: meta.ino(),
            }
        }
        #[cfg(not(unix))]
        {
            Self {
                len: meta.len(),
                modified: meta.modified().ok(),
            }
        }
    }
}

/// Coding-domain daemon session runner executing [`pi_daemon_store::InboxClaim`]s against
/// `idle_ttl`-cached [`Session`]s with lazy `workspace_enter` worktrees and native-only
/// JavaScript extension fallback.
pub struct DaemonSessionRunner {
    base_config: Config,
    owner_config: Config,
    guest_sandbox_dir: PathBuf,
    home_memory: DaemonHomeMemory,
    frozen_prefix: Arc<[String]>,
    home_dir: PathBuf,
    sessions_dir: PathBuf,
    settings: SettingsManager,
    project_trust: ProjectTrustService,
    store: DaemonStore,
    pairing: PairingService,
    inbox: DurableInbox,
    outbox: DurableOutbox,
    approvals: ApprovalService,
    worktrees: ManagedWorktreeService,
    budget_service: Arc<pi_plugin_budget::BudgetService>,
    sqlite_lease_repo: Option<Arc<pi_coding::SqliteSessionRepo>>,
    startup_sqlite_lease_warning: Option<String>,
    owner_manager: SessionManager,
    guest_manager: SessionManager,
    schedule_enabled: Option<bool>,
    idle_ttl: Duration,
    timer_ticker: Option<GlobalTimerTicker>,
    channel_driver: Option<Arc<ChannelPluginDriver>>,
    js_plugin_host: Option<Arc<dyn JsPluginHost>>,
    mcp_oauth_host: Option<Arc<dyn pi_mcp::McpOAuthHost>>,
    permission_config: Arc<std::sync::RwLock<PermissionConfig>>,
    configured_permission_mode: std::sync::RwLock<OwnerPermissionMode>,
    runtime_override_mode: std::sync::RwLock<Option<OwnerPermissionMode>>,
    configured_mid_run_prompt_mode: std::sync::RwLock<MidRunPromptMode>,
    runtime_override_mid_run_prompt_mode: std::sync::RwLock<Option<MidRunPromptMode>>,
    prompt_debounce_ms: AtomicU64,
    permission_config_reload_epoch: Arc<AtomicU64>,
    last_observed_reload_epoch: AtomicU64,
    log_sink: Option<Arc<dyn ChannelLogSink>>,
    dreaming_config: Arc<std::sync::RwLock<DreamingConfig>>,
    wiki_config: Arc<std::sync::RwLock<WikiMemoryConfig>>,
    wiki_store: Arc<std::sync::RwLock<Arc<WikiMemoryStore>>>,
    dreaming_scheduler: DreamingScheduler,
    dream_service: Arc<DreamService>,
    last_pruned_checkpoints: Arc<AtomicUsize>,
    dream_lock: Arc<tokio::sync::Mutex<()>>,
    active_ordinary_claims: Arc<AtomicUsize>,
    extra_readonly_tools: BTreeSet<String>,
    base_allowlisted_build_commands: Vec<String>,
    extra_presets: Arc<BTreeMap<String, NamedWorkspacePreset>>,
    signal_router: Option<Arc<SignalRouter>>,
    signal_rules: SignalRuleStore,
    cache: Arc<Mutex<HashMap<ThreadKey, CachedDaemonSession>>>,
    thread_turn_gates: Mutex<HashMap<ThreadKey, Arc<tokio::sync::Mutex<()>>>>,
    session_id_to_thread: Mutex<HashMap<String, ThreadKey>>,
    thread_binding_cache: Mutex<HashMap<PathBuf, (ThreadBindingFileStamp, PersistedThreadBinding)>>,
    adopted_locators: Mutex<HashMap<ThreadKey, PathBuf>>,
    pending_model_overrides: Mutex<HashMap<ThreadKey, (String, String)>>,
    pending_workspace_overrides: Mutex<HashMap<ThreadKey, Option<String>>>,
    live_event_sink: std::sync::RwLock<Option<LiveEventSink>>,
}

impl std::fmt::Debug for DaemonSessionRunner {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let active_count = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len();
        formatter
            .debug_struct("DaemonSessionRunner")
            .field("home_dir", &self.home_dir)
            .field("sessions_dir", &self.sessions_dir)
            .field("idle_ttl", &self.idle_ttl)
            .field("active_sessions", &active_count)
            .finish_non_exhaustive()
    }
}

impl DaemonSessionRunner {
    pub fn new(mut config: Config, store: DaemonStore) -> Result<Self, DaemonError> {
        // Disable `pi-plugin-memory-hermes` unconditionally for Daemon sessions;
        // `DaemonHomeMemory` + `persona::load_frozen_daemon_prefix` own Daemon memory.
        config.features.memory = false;
        // Boundary sync fsyncs durable turn/side-effect commits while avoiding
        // per-append overhead; idle eviction and graceful shutdown explicitly
        // flush `SessionStore::sync()` via `Generation::shutdown_with`.
        config.session_sync_policy = pi_coding::SyncPolicy::Boundary;
        fs::create_dir_all(&config.agent_dir)?;

        let daemon_root = config.agent_dir.join("daemon");
        let home_memory = DaemonHomeMemory::open_and_initialize_dir(&daemon_root)?;
        let home_dir = home_memory.home_dir().to_path_buf();
        let sessions_dir = daemon_root.join("sessions");
        ensure_private_dir(&sessions_dir).map_err(DaemonError::InsecurePath)?;
        let guest_sandbox_dir = daemon_root.join("guest-sandbox");
        ensure_private_dir(&guest_sandbox_dir).map_err(DaemonError::InsecurePath)?;
        let frozen_prefix: Arc<[String]> =
            persona::load_frozen_daemon_prefix(&config.agent_dir, &home_memory).into();

        let settings = SettingsManager::new(&config.agent_dir);
        let initial_settings = settings.load(&config.settings_context(false));
        let default_trust = initial_settings.default_project_trust();
        let initial_permission_config = Arc::new(std::sync::RwLock::new(
            permission_config_from_settings(&initial_settings.global().permissions),
        ));
        let (project_trust, _trust_rx) = ProjectTrustService::new(
            &config.agent_dir,
            config.trust_override,
            false,
            default_trust,
        )
        .map_err(|err| DaemonError::InvalidInput(err.to_string()))?;

        let mut owner_config = config.clone();
        owner_config.cwd = home_dir.clone();
        owner_config.workspace = None;
        owner_config.workspace_preset = None;
        owner_config.additional_dirs.clear();

        let mut guest_config = config.clone();
        guest_config.cwd = guest_sandbox_dir.clone();
        guest_config.features = Features::none();
        guest_config.workspace = None;
        guest_config.workspace_preset = None;
        guest_config.additional_dirs.clear();
        guest_config.trust_override = Some(false);
        guest_config.native_plugins.clear();
        guest_config.discover_native_plugins = false;
        guest_config.extensions.clear();
        guest_config.discover_extensions = false;
        guest_config.discover_prompt_resources = false;
        guest_config.discover_skills = false;
        guest_config.explicit_skill_paths.clear();
        guest_config.discover_prompt_templates = false;
        guest_config.explicit_prompt_paths.clear();
        guest_config.load_workspace_config = false;
        guest_config.load_mcp_config = false;
        guest_config.selected_tools = Some(vec![
            CHANNEL_THREAD_CONTEXT_TOOL_NAME.to_owned(),
            ESCALATE_TO_OWNER_TOOL_NAME.to_owned(),
        ]);

        let pairing = PairingService::new(store.clone());
        let inbox = DurableInbox::new(store.clone(), pairing.clone());
        let outbox = DurableOutbox::new(store.clone(), pairing.clone());
        let outbox_for_budget = outbox.clone();
        let budget_service = pi_plugin_budget::BudgetService::from_agent_dir(&config.agent_dir)
            .with_alert_sink(Arc::new(move |alert: pi_plugin_budget::BudgetAlert| {
                let now_ms = pi_core::time::unix_timestamp_ms();
                let mut req = OutboxEnqueueRequest::to_default_owner(
                    OutboundLevel::Digest,
                    alert.owner_message,
                );
                req.topic_key = Some(format!(
                    "budget:{}:{}",
                    alert.scope_key,
                    alert.kind.as_str()
                ));
                let _ = outbox_for_budget.enqueue(req, now_ms);
            }));

        let owner_manager = build_manager(
            owner_config.clone(),
            project_trust.clone(),
            settings.clone(),
            Arc::clone(&budget_service),
            None,
            None,
        );
        let guest_manager = build_guest_manager(
            guest_config,
            project_trust.clone(),
            settings.clone(),
            Arc::clone(&budget_service),
        );

        let approvals = ApprovalService::new(store.clone(), outbox.clone()).with_rule_persister(
            build_rule_persister(settings.clone(), Arc::clone(&initial_permission_config)),
        );
        let worktrees = ManagedWorktreeService::new(&config.agent_dir);

        let persisted_index = load_persisted_session_index(&sessions_dir);
        let signal_rules = SignalRuleStore::new(store.clone());
        let initial_wiki_cfg = load_wiki_memory_config(&config.agent_dir, None)
            .map_err(|err| DaemonError::InvalidInput(err.to_string()))?;
        let initial_wiki_store = WikiMemoryStore::open(initial_wiki_cfg.clone())
            .map_err(|err| DaemonError::InsecurePath(err.to_string()))?;
        let _ = initial_wiki_store
            .migrate_legacy_markdown_dir(&home_dir, pi_core::time::unix_timestamp_ms());
        let initial_dreaming_cfg = DreamingConfig {
            enabled: initial_wiki_cfg.dreaming.enabled,
            interval_ms: initial_wiki_cfg.dreaming.interval_ms,
            min_idle_ms: initial_wiki_cfg.dreaming.min_idle_ms,
            ..DreamingConfig::default()
        };
        let dreaming_config = Arc::new(std::sync::RwLock::new(initial_dreaming_cfg.clone()));
        let wiki_config = Arc::new(std::sync::RwLock::new(initial_wiki_cfg));
        let wiki_store = Arc::new(std::sync::RwLock::new(Arc::new(initial_wiki_store)));
        let dreaming_scheduler = DreamingScheduler::new(
            store.clone(),
            inbox.clone(),
            sessions_dir.clone(),
            initial_dreaming_cfg,
        )
        .with_shared_config(Arc::clone(&dreaming_config));
        let dream_lock = Arc::new(tokio::sync::Mutex::new(()));
        let active_ordinary_claims = Arc::new(AtomicUsize::new(0));
        let last_pruned_checkpoints = Arc::new(AtomicUsize::new(0));
        let cache = Arc::new(Mutex::new(HashMap::<ThreadKey, CachedDaemonSession>::new()));
        let dream_service = dreaming_runner::build_daemon_dream_service(
            config.agent_dir.clone(),
            owner_config.clone(),
            settings.clone(),
            Arc::clone(&wiki_store),
            Arc::clone(&dreaming_config),
            owner_manager.clone(),
            Arc::clone(&budget_service),
            dreaming_scheduler.clone(),
            inbox.clone(),
            outbox.clone(),
            Arc::clone(&active_ordinary_claims),
            {
                let cache = Arc::clone(&cache);
                Arc::new(move || {
                    cache
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .values()
                        .filter(|entry| !entry.session.is_idle())
                        .map(|entry| entry.session.id())
                        .collect()
                })
            },
            Arc::clone(&dream_lock),
            Arc::clone(&last_pruned_checkpoints),
            None,
        );

        let initial_permission_mode = initial_permission_config
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .mode;
        let initial_mid_run_prompt_mode = initial_settings
            .global()
            .daemon
            .mid_run_prompt_mode
            .as_deref()
            .and_then(|raw| raw.parse::<MidRunPromptMode>().ok())
            .unwrap_or_default();
        let initial_prompt_debounce_ms = initial_settings
            .global()
            .daemon
            .prompt_debounce_ms
            .unwrap_or(0);

        let (sqlite_lease_repo, startup_sqlite_lease_warning) =
            match pi_coding::SqliteSessionRepo::open_with_lease_owner(
                config.agent_dir.join("sessions.db"),
                Some(&config.agent_dir.join("sessions")),
                pi_coding::LeaseHolderKind::Daemon,
                "daemon",
                60_000,
            ) {
                Ok(repo) => (Some(repo), None),
                Err(err) => (
                    None,
                    Some(format!(
                        "could not open {} for cross-process session leases: {err}",
                        config.agent_dir.join("sessions.db").display()
                    )),
                ),
            };

        Ok(Self {
            base_config: config,
            owner_config,
            guest_sandbox_dir,
            home_memory,
            frozen_prefix,
            home_dir,
            sessions_dir,
            settings,
            project_trust,
            store,
            pairing,
            inbox,
            outbox,
            approvals,
            worktrees,
            budget_service,
            sqlite_lease_repo,
            startup_sqlite_lease_warning,
            owner_manager,
            guest_manager,
            schedule_enabled: None,
            idle_ttl: DEFAULT_DAEMON_SESSION_IDLE_TTL,
            timer_ticker: None,
            channel_driver: None,
            js_plugin_host: None,
            mcp_oauth_host: None,
            permission_config: initial_permission_config,
            configured_permission_mode: std::sync::RwLock::new(initial_permission_mode),
            runtime_override_mode: std::sync::RwLock::new(None),
            configured_mid_run_prompt_mode: std::sync::RwLock::new(initial_mid_run_prompt_mode),
            runtime_override_mid_run_prompt_mode: std::sync::RwLock::new(None),
            prompt_debounce_ms: AtomicU64::new(initial_prompt_debounce_ms),
            permission_config_reload_epoch: Arc::new(AtomicU64::new(0)),
            last_observed_reload_epoch: AtomicU64::new(0),
            log_sink: None,
            dreaming_config,
            wiki_config,
            wiki_store,
            dreaming_scheduler,
            dream_service,
            last_pruned_checkpoints,
            dream_lock,
            active_ordinary_claims,
            extra_readonly_tools: BTreeSet::new(),
            base_allowlisted_build_commands: Vec::new(),
            extra_presets: Arc::new(BTreeMap::new()),
            signal_router: None,
            signal_rules,
            cache,
            thread_turn_gates: Mutex::new(HashMap::new()),
            session_id_to_thread: Mutex::new(persisted_index),
            thread_binding_cache: Mutex::new(HashMap::new()),
            adopted_locators: Mutex::new(HashMap::new()),
            pending_model_overrides: Mutex::new(HashMap::new()),
            pending_workspace_overrides: Mutex::new(HashMap::new()),
            live_event_sink: std::sync::RwLock::new(None),
        })
    }

    pub fn with_idle_ttl(mut self, idle_ttl: Duration) -> Self {
        self.idle_ttl = idle_ttl;
        self
    }

    pub fn with_schedule_enabled(mut self, enabled: bool) -> Self {
        self.schedule_enabled = Some(enabled);
        self
    }

    pub fn with_timer_ticker(mut self, ticker: GlobalTimerTicker) -> Self {
        self.timer_ticker = Some(ticker);
        self
    }

    pub fn with_channel_driver(mut self, driver: Arc<ChannelPluginDriver>) -> Self {
        self.channel_driver = Some(driver);
        self
    }

    pub fn with_signal_router(mut self, router: Arc<SignalRouter>) -> Self {
        self.signal_rules = router.rule_store().clone();
        self.signal_router = Some(router);
        self
    }

    pub fn signal_router(&self) -> Option<&Arc<SignalRouter>> {
        self.signal_router.as_ref()
    }

    pub fn signal_rule_store(&self) -> &SignalRuleStore {
        &self.signal_rules
    }

    pub fn with_js_plugin_host(mut self, host: Arc<dyn JsPluginHost>) -> Self {
        self.js_plugin_host = Some(host);
        self.rebuild_managers();
        self
    }

    pub fn with_mcp_oauth_host(mut self, host: Arc<dyn pi_mcp::McpOAuthHost>) -> Self {
        self.mcp_oauth_host = Some(host);
        self.rebuild_managers();
        self
    }

    pub fn with_readonly_tools(
        mut self,
        tools: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        for tool in tools {
            let trimmed = tool.into().trim().to_owned();
            if !trimmed.is_empty() {
                self.extra_readonly_tools.insert(trimmed);
            }
        }
        self
    }

    pub fn with_permission_mode(self, mode: OwnerPermissionMode) -> Self {
        self.permission_config
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .mode = mode;
        *self
            .configured_permission_mode
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = mode;
        *self
            .runtime_override_mode
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        self
    }

    pub fn with_shared_permission_config(
        mut self,
        config: Arc<std::sync::RwLock<PermissionConfig>>,
    ) -> Self {
        let baseline = config
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .mode;
        *self
            .configured_permission_mode
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = baseline;
        *self
            .runtime_override_mode
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        self.approvals = self.approvals.with_rule_persister(build_rule_persister(
            self.settings.clone(),
            Arc::clone(&config),
        ));
        self.permission_config = config;
        self
    }

    pub fn with_permission_config_reload_epoch(mut self, epoch: Arc<AtomicU64>) -> Self {
        let current = epoch.load(Ordering::Acquire);
        self.last_observed_reload_epoch
            .store(current, Ordering::Release);
        self.permission_config_reload_epoch = epoch;
        self
    }

    fn rebuild_dream_service(&mut self) {
        let cache = Arc::clone(&self.cache);
        self.dream_service = dreaming_runner::build_daemon_dream_service(
            self.base_config.agent_dir.clone(),
            self.owner_config.clone(),
            self.settings.clone(),
            Arc::clone(&self.wiki_store),
            Arc::clone(&self.dreaming_config),
            self.owner_manager.clone(),
            Arc::clone(&self.budget_service),
            self.dreaming_scheduler.clone(),
            self.inbox.clone(),
            self.outbox.clone(),
            Arc::clone(&self.active_ordinary_claims),
            Arc::new(move || {
                cache
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .values()
                    .filter(|entry| !entry.session.is_idle())
                    .map(|entry| entry.session.id())
                    .collect()
            }),
            Arc::clone(&self.dream_lock),
            Arc::clone(&self.last_pruned_checkpoints),
            self.log_sink.clone(),
        );
    }

    pub fn with_log_sink(mut self, sink: Arc<dyn ChannelLogSink>) -> Self {
        if let Some(warning) = self.startup_sqlite_lease_warning.take() {
            sink.log(ChannelLogLevel::Warn, "daemon.session_store", &warning);
        }
        self.log_sink = Some(sink);
        self.rebuild_dream_service();
        self
    }

    pub(super) fn log_event(&self, level: ChannelLogLevel, component: &str, message: &str) {
        if let Some(ref sink) = self.log_sink {
            sink.log(level, component, message);
        }
    }

    pub fn set_runtime_permission_mode(&self, mode: OwnerPermissionMode) {
        *self
            .runtime_override_mode
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(mode);
        self.permission_config
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .mode = mode;
    }

    pub fn is_permission_mode_runtime_override(&self) -> bool {
        self.runtime_override_mode
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_some()
    }

    pub fn with_mid_run_prompt_mode(self, mode: MidRunPromptMode) -> Self {
        *self
            .configured_mid_run_prompt_mode
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = mode;
        *self
            .runtime_override_mid_run_prompt_mode
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        self
    }

    pub fn with_prompt_debounce_ms(self, debounce_ms: u64) -> Self {
        self.prompt_debounce_ms
            .store(debounce_ms, Ordering::Release);
        self
    }

    pub fn mid_run_prompt_mode(&self) -> MidRunPromptMode {
        if let Some(override_mode) = *self
            .runtime_override_mid_run_prompt_mode
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
        {
            return override_mode;
        }
        *self
            .configured_mid_run_prompt_mode
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub fn set_runtime_mid_run_prompt_mode(&self, mode: MidRunPromptMode) {
        *self
            .runtime_override_mid_run_prompt_mode
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(mode);
    }

    pub fn is_mid_run_prompt_mode_runtime_override(&self) -> bool {
        self.runtime_override_mid_run_prompt_mode
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_some()
    }

    pub fn prompt_debounce_ms(&self) -> u64 {
        self.prompt_debounce_ms.load(Ordering::Acquire)
    }

    pub async fn reload_host(&self) -> Result<Vec<String>, DaemonError> {
        self.dreaming_scheduler.reset_scan_throttle();
        self.dream_service.reset_scan_throttle();
        let fresh_wiki_cfg = self.wiki_config();
        let next_store = WikiMemoryStore::open(fresh_wiki_cfg)
            .map_err(|err| DaemonError::InvalidInput(err.to_string()))?;
        let _ = next_store
            .migrate_legacy_markdown_dir(&self.home_dir, pi_core::time::unix_timestamp_ms());
        *self
            .wiki_store
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::new(next_store);
        let mut override_guard = self
            .runtime_override_mode
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *override_guard = None;

        *self
            .runtime_override_mid_run_prompt_mode
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;

        let fresh_settings = self
            .settings
            .load(&self.base_config.settings_context(false));
        let fresh_daemon = &fresh_settings.global().daemon;
        let fresh_prompt_mode = fresh_daemon
            .mid_run_prompt_mode
            .as_deref()
            .and_then(|raw| raw.parse::<MidRunPromptMode>().ok())
            .unwrap_or_default();
        *self
            .configured_mid_run_prompt_mode
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = fresh_prompt_mode;
        self.prompt_debounce_ms.store(
            fresh_daemon.prompt_debounce_ms.unwrap_or(0),
            Ordering::Release,
        );

        let current_epoch = self.permission_config_reload_epoch.load(Ordering::Acquire);
        let observed_epoch = self
            .last_observed_reload_epoch
            .swap(current_epoch, Ordering::AcqRel);

        let mut perm_cfg = self
            .permission_config
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if observed_epoch != current_epoch {
            let fresh_mode = perm_cfg.mode;
            *self
                .configured_permission_mode
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = fresh_mode;
        } else {
            let baseline = *self
                .configured_permission_mode
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            perm_cfg.mode = baseline;
            perm_cfg.auto_classifier =
                auto_classifier_config_from_settings(&fresh_settings.global().permissions);
        }
        Ok(Vec::new())
    }

    pub fn permission_config(&self) -> PermissionConfig {
        self.permission_config
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub fn permission_mode(&self) -> OwnerPermissionMode {
        self.permission_config
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .mode
    }

    pub fn with_shared_dreaming_config(
        mut self,
        config: Arc<std::sync::RwLock<DreamingConfig>>,
    ) -> Self {
        self.dreaming_scheduler = self
            .dreaming_scheduler
            .with_shared_config(Arc::clone(&config));
        self.dreaming_config = config;
        self.rebuild_dream_service();
        self
    }

    pub fn with_shared_wiki_config(
        mut self,
        config: Arc<std::sync::RwLock<WikiMemoryConfig>>,
    ) -> Self {
        let current_cfg = config
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Ok(next_store) = WikiMemoryStore::open(current_cfg) {
            let _ = next_store
                .migrate_legacy_markdown_dir(&self.home_dir, pi_core::time::unix_timestamp_ms());
            *self
                .wiki_store
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::new(next_store);
        }
        self.wiki_config = config;
        self.rebuild_dream_service();
        self
    }

    pub fn wiki_config(&self) -> WikiMemoryConfig {
        self.wiki_config
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub fn wiki_store(&self) -> Arc<WikiMemoryStore> {
        Arc::clone(
            &self
                .wiki_store
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    pub fn dreaming_config(&self) -> DreamingConfig {
        self.dreaming_config
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub fn dreaming_scheduler(&self) -> &DreamingScheduler {
        &self.dreaming_scheduler
    }

    /// Returns a [`RulePersister`] that atomically appends remembered `permissions.allow` rules
    /// to global `settings.json` and hot-updates this runner's shared [`PermissionConfig`].
    pub fn rule_persister(&self) -> RulePersister {
        build_rule_persister(self.settings.clone(), Arc::clone(&self.permission_config))
    }

    pub fn with_allowlisted_build_commands(
        mut self,
        commands: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        let extra: Vec<String> = commands.into_iter().map(Into::into).collect();
        self.base_allowlisted_build_commands =
            merge_allowlisted_commands(&self.base_allowlisted_build_commands, &extra);
        self
    }

    pub fn with_workspace_preset(mut self, preset: NamedWorkspacePreset) -> Self {
        let mut map = (*self.extra_presets).clone();
        map.insert(preset.name.clone(), preset);
        self.extra_presets = Arc::new(map);
        self
    }

    fn rebuild_managers(&mut self) {
        self.owner_manager = build_manager(
            self.owner_config.clone(),
            self.project_trust.clone(),
            self.settings.clone(),
            Arc::clone(&self.budget_service),
            self.js_plugin_host.clone(),
            self.mcp_oauth_host.clone(),
        );
    }

    pub fn home_dir(&self) -> &Path {
        &self.home_dir
    }

    pub fn base_config(&self) -> &Config {
        &self.base_config
    }

    pub fn project_trust(&self) -> &ProjectTrustService {
        &self.project_trust
    }

    pub fn settings(&self) -> &SettingsManager {
        &self.settings
    }

    pub fn budget_service(&self) -> &Arc<pi_plugin_budget::BudgetService> {
        &self.budget_service
    }

    pub fn js_plugin_host(&self) -> Option<&Arc<dyn JsPluginHost>> {
        self.js_plugin_host.as_ref()
    }

    pub fn mcp_oauth_host(&self) -> Option<&Arc<dyn pi_mcp::McpOAuthHost>> {
        self.mcp_oauth_host.as_ref()
    }

    pub fn home_memory(&self) -> &DaemonHomeMemory {
        &self.home_memory
    }

    pub fn sessions_dir(&self) -> &Path {
        &self.sessions_dir
    }

    pub fn store(&self) -> &DaemonStore {
        &self.store
    }

    pub fn owner_active_session_count(&self) -> usize {
        self.owner_manager.sessions().len()
    }

    pub fn pairing(&self) -> &PairingService {
        &self.pairing
    }

    pub fn inbox(&self) -> &DurableInbox {
        &self.inbox
    }

    pub fn outbox(&self) -> &DurableOutbox {
        &self.outbox
    }

    pub fn approvals(&self) -> &ApprovalService {
        &self.approvals
    }

    pub fn worktrees(&self) -> &ManagedWorktreeService {
        &self.worktrees
    }

    pub fn timer_source(&self) -> CodingTimerSource {
        let mut source =
            CodingTimerSource::new(&self.base_config.agent_dir, self.project_trust.clone())
                .with_configured_cwd(&self.base_config.cwd);
        for preset in self.extra_presets.values() {
            source = source.with_workspace_preset(preset.clone());
        }
        source
    }

    pub fn timer_ticker(&self) -> Option<&GlobalTimerTicker> {
        self.timer_ticker.as_ref()
    }

    /// Snapshots all currently cached in-memory daemon sessions.
    pub fn active_sessions(&self) -> Vec<ActiveDaemonSessionInfo> {
        let now = Instant::now();
        let mut list: Vec<ActiveDaemonSessionInfo> = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .map(|entry| {
                let (session_file, active_cwd, active_workspace) = match &entry.kind {
                    CachedSessionKind::Standard { state, jsonl_path } => (
                        entry
                            .session
                            .location()
                            .file_path()
                            .map(Path::to_path_buf)
                            .or_else(|| Some(jsonl_path.clone())),
                        state.active_cwd(),
                        state.active_workspace_name(),
                    ),
                    CachedSessionKind::Guest { .. } => (None, self.guest_sandbox_dir.clone(), None),
                };
                ActiveDaemonSessionInfo {
                    thread: entry.thread.clone(),
                    session_id: entry.session.id(),
                    session_file,
                    active_cwd,
                    active_workspace,
                    is_idle: entry.session.is_idle(),
                    idle_for_ms: u64::try_from(
                        now.saturating_duration_since(entry.last_active_at)
                            .as_millis(),
                    )
                    .unwrap_or(u64::MAX),
                }
            })
            .collect();
        list.sort_by(|left, right| left.session_id.cmp(&right.session_id));
        list
    }

    async fn close_cached_session(&self, entry: &CachedDaemonSession) {
        if entry.is_guest() {
            let _ = self.guest_manager.close_session(&entry.session).await;
        } else {
            let _ = self.owner_manager.close_session(&entry.session).await;
        }
        if let (Some(repo), Some(jsonl_path)) =
            (&self.sqlite_lease_repo, entry.standard_jsonl_path())
            && jsonl_path.exists()
        {
            let _ = repo.sync_jsonl_file(jsonl_path);
        }
        if let Some(ref lease_slot) = entry.sqlite_lease
            && let Some(lease) = lease_slot.lock().await.take()
        {
            let _ = lease.release().await;
        }
    }

    /// Closes and evicts idle sessions from memory whose idle time has reached `self.idle_ttl`,
    /// preserving their Pi v4 JSONL session logs and workspace sidecars on disk for seamless resume.
    pub async fn evict_idle_sessions(&self) -> usize {
        let now = Instant::now();
        let to_evict: Vec<CachedDaemonSession> = {
            let mut guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let expired_keys: Vec<ThreadKey> = guard
                .iter()
                .filter(|(_, entry)| {
                    entry.session.is_idle()
                        && now.saturating_duration_since(entry.last_active_at) >= self.idle_ttl
                })
                .map(|(thread, _)| thread.clone())
                .collect();
            expired_keys
                .into_iter()
                .filter_map(|key| guard.remove(&key))
                .collect()
        };

        let mut evicted = 0;
        for entry in to_evict {
            self.close_cached_session(&entry).await;
            evicted += 1;
        }
        self.prune_idle_thread_turn_gates();
        evicted
    }

    fn prune_idle_thread_turn_gates(&self) {
        self.thread_turn_gates
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|_, gate| Arc::strong_count(gate) > 1);
    }

    /// Releases an in-memory session lease for `thread` (closing the live handle while keeping
    /// its persisted Pi v4 JSONL file on disk, e.g. for `pi attach`).
    pub async fn release_session_lease(&self, thread: &ThreadKey) -> bool {
        let removed = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(thread);
        let Some(entry) = removed else {
            return false;
        };
        self.close_cached_session(&entry).await;
        self.prune_idle_thread_turn_gates();
        true
    }

    /// Releases an in-memory session lease by `session_id`, returning its JSONL file path if known.
    pub async fn release_session_by_id(&self, session_id: &str) -> Option<PathBuf> {
        let thread = {
            let cache_guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            cache_guard
                .iter()
                .find_map(|(thread, entry)| {
                    (entry.session.id() == session_id).then(|| thread.clone())
                })
                .or_else(|| {
                    self.session_id_to_thread
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .get(session_id)
                        .cloned()
                })
        }?;
        let path = self.jsonl_path_for_thread(&thread);
        let _ = self.release_session_lease(&thread).await;
        path.exists().then_some(path)
    }

    /// Binds `thread` to an existing Pi v4 JSONL session file on disk (`pi handoff` / `AdoptSession`),
    /// returning the adopted session ID.
    pub async fn adopt_session(
        &self,
        thread: &ThreadKey,
        session_locator: &Path,
    ) -> Result<String, DaemonError> {
        let canonical = fs::canonicalize(session_locator).map_err(|err| {
            DaemonError::InvalidInput(format!(
                "cannot adopt session {}: {err}",
                session_locator.display()
            ))
        })?;
        let read_path = canonical.clone();
        let doc = tokio::task::spawn_blocking(move || pi_session_store::read_jsonl(&read_path))
            .await
            .map_err(|err| {
                DaemonError::TransientStorage(format!("adopt_session blocking task failed: {err}"))
            })?
            .map_err(|err| {
                DaemonError::InvalidInput(format!(
                    "invalid Pi v4 session {}: {err}",
                    canonical.display()
                ))
            })?;
        let _ = self.release_session_lease(thread).await;
        self.adopted_locators
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(thread.clone(), canonical.clone());
        self.record_thread_binding(thread, &doc.header.id, &canonical);
        Ok(doc.header.id)
    }

    /// Gracefully closes all cached daemon sessions.
    pub async fn shutdown(&self) -> Result<(), DaemonError> {
        let cached_entries: Vec<CachedDaemonSession> = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .drain()
            .map(|(_, entry)| entry)
            .collect();
        let owner_res = self.owner_manager.shutdown().await;
        let guest_res = self.guest_manager.shutdown().await;
        for entry in &cached_entries {
            if let (Some(repo), Some(jsonl_path)) =
                (&self.sqlite_lease_repo, entry.standard_jsonl_path())
                && jsonl_path.exists()
            {
                let _ = repo.sync_jsonl_file(jsonl_path);
            }
            if let Some(ref lease_slot) = entry.sqlite_lease
                && let Some(lease) = lease_slot.lock().await.take()
            {
                let _ = lease.release().await;
            }
        }
        owner_res.map_err(|err| DaemonError::TransientStorage(err.to_string()))?;
        guest_res.map_err(|err| DaemonError::TransientStorage(err.to_string()))?;
        Ok(())
    }

    fn default_catalog_model(&self) -> Option<(String, String)> {
        let catalog = pi_coding::load_offline_model_catalog(&self.base_config);
        catalog
            .default_provider
            .zip(catalog.default_model)
            .or_else(|| {
                self.base_config
                    .model
                    .as_ref()
                    .map(|model_id| (self.base_config.provider.clone(), model_id.clone()))
            })
    }

    async fn reset_session_to_default_model(&self, session: &Session) {
        if let Some((provider, model_id)) = self.default_catalog_model() {
            let _ = session
                .config()
                .set_model_with_hooks(provider.into(), model_id.into())
                .await;
        }
    }

    async fn apply_signal_model_override(
        &self,
        session: &Session,
        rule_id: &str,
        model_spec: &str,
    ) -> bool {
        let trimmed = model_spec.trim();
        let Some((provider, model_id)) = trimmed.split_once('/') else {
            self.log_event(
                ChannelLogLevel::Warn,
                "daemon.signals",
                &format!(
                    "signal rule `{rule_id}` has malformed model `{trimmed}`; falling back to default model"
                ),
            );
            return false;
        };
        let catalog = pi_coding::load_offline_model_catalog(&self.base_config);
        let exists_in_catalog = catalog
            .entries
            .iter()
            .any(|entry| entry.provider == provider && entry.id == model_id);
        if !exists_in_catalog {
            self.log_event(
                ChannelLogLevel::Warn,
                "daemon.signals",
                &format!(
                    "signal rule `{rule_id}` model `{trimmed}` not found in offline model catalog; falling back to default model"
                ),
            );
            return false;
        }
        if let Err(err) = session
            .config()
            .set_model_with_hooks(provider.to_owned().into(), model_id.to_owned().into())
            .await
        {
            self.log_event(
                ChannelLogLevel::Warn,
                "daemon.signals",
                &format!(
                    "signal rule `{rule_id}` model `{trimmed}` could not be applied ({err}); falling back to default model"
                ),
            );
            return false;
        }
        true
    }

    async fn sync_cached_signal_model(
        &self,
        thread: &ThreadKey,
        cached: &mut CachedDaemonSession,
        sig_policy: Option<&SignalExecutionPolicy>,
    ) {
        let pending_model = self
            .pending_model_overrides
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(thread)
            .cloned();
        if let Some((provider, model_id)) = pending_model
            && cached
                .session
                .config()
                .set_model_with_hooks(provider.clone().into(), model_id.clone().into())
                .await
                .is_ok()
        {
            self.pending_model_overrides
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(thread);
            cached.manual_model_override = true;
            if let Some(policy) = sig_policy {
                cached.applied_signal_model = policy.model.clone();
            }
            self.mark_thread_manual_model_override(thread, true);
            return;
        }

        if cached.manual_model_override {
            return;
        }
        let Some(policy) = sig_policy else {
            return;
        };
        if cached.applied_signal_model == policy.model {
            return;
        }
        if let Some(ref model_spec) = policy.model {
            let applied = self
                .apply_signal_model_override(&cached.session, &policy.rule_id, model_spec)
                .await;
            if !applied {
                self.reset_session_to_default_model(&cached.session).await;
            }
        } else {
            self.reset_session_to_default_model(&cached.session).await;
        }
        cached.applied_signal_model = policy.model.clone();
        if let Some(entry) = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_mut(thread)
        {
            entry.applied_signal_model = policy.model.clone();
        }
    }

    async fn acquire_guest_session_for_thread(
        &self,
        thread: &ThreadKey,
        policy: &SignalExecutionPolicy,
        run_ctx: &RunOutboxContext,
    ) -> Result<CachedDaemonSession, DaemonError> {
        let stale_non_guest = {
            let mut guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(existing) = guard.get_mut(thread) {
                if existing.is_guest() {
                    existing.last_active_at = Instant::now();
                    return Ok(existing.clone());
                }
                guard.remove(thread)
            } else {
                None
            }
        };
        if let Some(evicted) = stale_non_guest {
            self.close_cached_session(&evicted).await;
        }

        let guest_state = Arc::new(GuestRunState::new());
        let state_for_plugin = Arc::clone(&guest_state);
        let channel_driver = self.channel_driver.clone();
        let signal_router = self.signal_router.clone();
        let outbox = self.outbox.clone();
        let log_sink = self.log_sink.clone();
        let allowed_tools = GuestSessionPlugin::allowed_tools_for_driver(channel_driver.is_some());

        let overlay = SessionGenerationOverlay::new()
            .with_execution_origin(SessionExecutionOrigin::Subagent)
            .with_plugin(move || {
                Arc::new(GuestSessionPlugin {
                    state: Arc::clone(&state_for_plugin),
                    channel_driver: channel_driver.clone(),
                    signal_router: signal_router.clone(),
                    outbox: outbox.clone(),
                    log_sink: log_sink.clone(),
                })
            });

        let create_opts = CreateSessionOptions::ephemeral()
            .overlay(overlay)
            .with_cwd(&self.guest_sandbox_dir)
            .map_err(|err| DaemonError::InvalidInput(err.to_string()))?;
        let session = self
            .guest_manager
            .create_session(create_opts)
            .await
            .map_err(|err| DaemonError::TransientStorage(err.to_string()))?;
        session
            .config()
            .set_active_tools(allowed_tools)
            .await
            .map_err(|err| DaemonError::TransientStorage(err.to_string()))?;

        let mut manual_model_override = false;
        let pending_model = self
            .pending_model_overrides
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(thread)
            .cloned();
        if let Some((provider, model_id)) = pending_model {
            session
                .config()
                .set_model_with_hooks(provider.clone().into(), model_id.clone().into())
                .await
                .map_err(|err| {
                    DaemonError::InvalidInput(format!(
                        "failed applying pending model {provider}/{model_id}: {err}"
                    ))
                })?;
            self.pending_model_overrides
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(thread);
            manual_model_override = true;
        } else if let Some(ref model_spec) = policy.model {
            self.apply_signal_model_override(&session, &policy.rule_id, model_spec)
                .await;
        }

        let entry = CachedDaemonSession {
            thread: thread.clone(),
            session,
            kind: CachedSessionKind::Guest { state: guest_state },
            sqlite_lease: None,
            use_subagent_origin: true,
            last_target: run_ctx.target().clone(),
            last_active_at: Instant::now(),
            diagnostics_reported: Arc::new(AtomicBool::new(false)),
            applied_signal_model: policy.model.clone(),
            manual_model_override,
        };
        let (winner, loser) = {
            let mut guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match guard.entry(thread.clone()) {
                std::collections::hash_map::Entry::Occupied(occupied) => {
                    (occupied.get().clone(), Some(entry))
                }
                std::collections::hash_map::Entry::Vacant(vacant) => {
                    vacant.insert(entry.clone());
                    (entry, None)
                }
            }
        };
        if let Some(loser) = loser {
            self.close_cached_session(&loser).await;
        }
        Ok(winner)
    }

    async fn acquire_session_for_thread(
        &self,
        thread: &ThreadKey,
        access_profile: &AccessProfile,
        run_ctx: &RunOutboxContext,
        chain_depth: u32,
        use_subagent_origin: bool,
        initial_signal_policy: Option<SignalExecutionPolicy>,
    ) -> Result<CachedDaemonSession, DaemonError> {
        enum CacheLookup {
            Hit(CachedDaemonSession),
            StaleOrigin(CachedDaemonSession),
            Miss,
        }
        let lookup = {
            let mut guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(existing) = guard.get_mut(thread) {
                if !existing.is_guest() && existing.use_subagent_origin == use_subagent_origin {
                    existing.last_active_at = Instant::now();
                    CacheLookup::Hit(existing.clone())
                } else {
                    match guard.remove(thread) {
                        Some(evicted) => CacheLookup::StaleOrigin(evicted),
                        None => CacheLookup::Miss,
                    }
                }
            } else {
                CacheLookup::Miss
            }
        };
        let stale_origin_entry = match lookup {
            CacheLookup::Hit(existing) => {
                if let Some(ref slot) = existing.sqlite_lease
                    && let Some(ref mut lease) = *slot.lock().await
                {
                    let _ = lease.renew(60_000).await;
                }
                return Ok(existing);
            }
            CacheLookup::StaleOrigin(evicted) => Some(evicted),
            CacheLookup::Miss => None,
        };
        let inherited_diagnostics_reported = stale_origin_entry
            .as_ref()
            .map(|entry| Arc::clone(&entry.diagnostics_reported));
        if let Some(evicted) = stale_origin_entry {
            self.close_cached_session(&evicted).await;
        }

        let jsonl_path = self.jsonl_path_for_thread(thread);
        let state_sidecar_path = Some(self.workspace_sidecar_path_for_thread(thread));

        let AccessProfile::Owner {
            in_isolated_worktree,
            allowlisted_build_commands,
            ..
        } = access_profile;
        let merged_allowlist = merge_allowlisted_commands(
            &self.base_allowlisted_build_commands,
            allowlisted_build_commands,
        );
        let initial_ws_state = DaemonWorkspaceState {
            workspace_name: None,
            mode: None,
            snapshot: WorkspaceSpec::from_cwd(&self.home_dir).snapshot(),
            confine_to_roots: false,
            worktree: None,
            workspace_instructions: None,
            context_files: Vec::new(),
        };
        let initial_profile = AccessProfile::Owner {
            in_isolated_worktree: *in_isolated_worktree,
            allowlisted_build_commands: merged_allowlist,
            is_background_wake: use_subagent_origin,
        };

        let pending_ws = self
            .pending_workspace_overrides
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(thread)
            .cloned();
        if let Some(target_preset) = pending_ws {
            self.set_thread_workspace_readonly(thread, target_preset.as_deref())
                .map_err(DaemonError::InvalidInput)?;
            self.pending_workspace_overrides
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(thread);
        }

        let state = Arc::new(
            DaemonSessionState::new(
                self.base_config.agent_dir.clone(),
                self.home_memory.clone(),
                self.project_trust.clone(),
                false,
                initial_ws_state,
                initial_profile,
                self.base_allowlisted_build_commands.clone(),
                state_sidecar_path.clone(),
            )
            .with_permission_config(Arc::clone(&self.permission_config))
            .with_wiki_store(Arc::clone(&self.wiki_store)),
        );
        if let Some(ref sidecar) = state_sidecar_path
            && let Some(persisted) =
                read_persisted_workspace_state(sidecar).map_err(DaemonError::FatalStorage)?
        {
            state.apply_persisted(&persisted);
        }
        let initial_signal_model = initial_signal_policy
            .as_ref()
            .and_then(|sig| sig.model.clone());
        let initial_signal_rule_id = initial_signal_policy
            .as_ref()
            .map(|sig| sig.rule_id.clone());
        state.set_signal_policy(initial_signal_policy);
        state.set_run_context(Some(run_ctx.clone()), chain_depth);

        let overlay =
            self.build_generation_overlay(thread.clone(), Arc::clone(&state), use_subagent_origin);

        let prepared_create_opts = tokio::task::spawn_blocking({
            let jsonl_path = jsonl_path.clone();
            move || -> Result<Option<CreateSessionOptions>, DaemonError> {
                if jsonl_path.exists() {
                    Ok(None)
                } else {
                    jsonl_session_options(&jsonl_path)
                        .map(Some)
                        .map_err(|err| DaemonError::TransientStorage(err.to_string()))
                }
            }
        })
        .await
        .map_err(|err| {
            DaemonError::TransientStorage(format!("session probe task failed: {err}"))
        })??;

        let session = match prepared_create_opts {
            None => self
                .owner_manager
                .open_session(
                    &jsonl_path,
                    OpenSessionOptions {
                        generation_overlay: overlay,
                    },
                )
                .await
                .map_err(|err| DaemonError::TransientStorage(err.to_string()))?,
            Some(base_opts) => {
                let initial_spec = state.active_workspace_spec();
                let overlaid = base_opts.overlay(overlay);
                let create_opts = if initial_spec.roots().len() > 1 {
                    let canonical_spec = canonicalize_workspace_spec(&initial_spec);
                    overlaid.with_workspace(&canonical_spec)
                } else {
                    overlaid.with_cwd(initial_spec.cwd())
                }
                .map_err(|err| DaemonError::InvalidInput(err.to_string()))?;
                self.owner_manager
                    .create_session(create_opts)
                    .await
                    .map_err(|err| DaemonError::TransientStorage(err.to_string()))?
            }
        };

        let mut manual_model_override = self
            .load_thread_binding(thread)
            .is_some_and(|binding| binding.manual_model_override);
        let mut applied_signal_model = initial_signal_model.clone();
        let pending_model = self
            .pending_model_overrides
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(thread)
            .cloned();
        if let Some((provider, model_id)) = pending_model {
            session
                .config()
                .set_model_with_hooks(provider.clone().into(), model_id.clone().into())
                .await
                .map_err(|err| {
                    DaemonError::InvalidInput(format!(
                        "failed applying pending model {provider}/{model_id}: {err}"
                    ))
                })?;
            self.pending_model_overrides
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(thread);
            manual_model_override = true;
        } else if !manual_model_override {
            if let Some(ref model_spec) = initial_signal_model {
                let rule_label = initial_signal_rule_id.as_deref().unwrap_or("signal");
                let applied = self
                    .apply_signal_model_override(&session, rule_label, model_spec)
                    .await;
                if !applied && jsonl_path.exists() {
                    self.reset_session_to_default_model(&session).await;
                }
            } else {
                if initial_signal_rule_id.is_some() && jsonl_path.exists() {
                    self.reset_session_to_default_model(&session).await;
                }
                applied_signal_model = None;
            }
        }

        let session_id = session.id();
        let sqlite_lease = if let Some(ref repo) = self.sqlite_lease_repo {
            match repo
                .acquire_lease(
                    &session_id,
                    pi_coding::LeaseHolderKind::Daemon,
                    "daemon",
                    60_000,
                )
                .await
            {
                Ok(lease) => {
                    if jsonl_path.exists() {
                        let _ = repo.sync_jsonl_file(&jsonl_path);
                    }
                    Some(Arc::new(tokio::sync::Mutex::new(Some(lease))))
                }
                Err(err) => {
                    let _ = self.owner_manager.close_session(&session).await;
                    return Err(DaemonError::TransientStorage(err.to_string()));
                }
            }
        } else {
            None
        };
        state.set_session_id_hint(session_id.clone());
        self.record_thread_binding_with_manual(
            thread,
            &session_id,
            &jsonl_path,
            Some(manual_model_override),
        );

        let entry = CachedDaemonSession {
            thread: thread.clone(),
            session,
            kind: CachedSessionKind::Standard { state, jsonl_path },
            sqlite_lease,
            use_subagent_origin,
            last_target: run_ctx.target().clone(),
            last_active_at: Instant::now(),
            diagnostics_reported: inherited_diagnostics_reported
                .unwrap_or_else(|| Arc::new(AtomicBool::new(false))),
            applied_signal_model,
            manual_model_override,
        };
        let (winner, loser) = {
            let mut guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match guard.entry(thread.clone()) {
                std::collections::hash_map::Entry::Occupied(occupied) => {
                    (occupied.get().clone(), Some(entry))
                }
                std::collections::hash_map::Entry::Vacant(vacant) => {
                    vacant.insert(entry.clone());
                    (entry, None)
                }
            }
        };
        if let Some(loser) = loser {
            self.close_cached_session(&loser).await;
        }
        Ok(winner)
    }

    pub(super) fn list_workspace_presets(&self) -> BTreeMap<String, NamedWorkspacePreset> {
        let mut presets = BTreeMap::new();
        let path = self.base_config.agent_dir.join(WORKSPACES_FILE_NAME);
        if let Ok(Some(doc)) = WorkspacesDocument::load_file(&path) {
            for preset in doc.workspaces() {
                presets.insert(preset.name.clone(), preset.clone());
            }
        }
        for (name, preset) in self.extra_presets.iter() {
            presets.insert(name.clone(), preset.clone());
        }
        presets
    }

    pub(super) fn resolve_workspace_preset(
        &self,
        requested: &str,
    ) -> Result<NamedWorkspacePreset, String> {
        let name = requested.trim();
        if name.is_empty() {
            return Err("workspace preset name must not be empty".to_owned());
        }
        if let Some(preset) = self.extra_presets.get(name) {
            return Ok(preset.clone());
        }
        if name == "default"
            && let Some(preset) = self.extra_presets.values().find(|entry| entry.default)
        {
            return Ok(preset.clone());
        }
        let path = self.base_config.agent_dir.join(WORKSPACES_FILE_NAME);
        let doc = WorkspacesDocument::load_file(&path)
            .map_err(|err| err.to_string())?
            .ok_or_else(|| {
                format!(
                    "workspace '{name}' not found ({} does not exist)",
                    path.display()
                )
            })?;
        doc.resolve(name).cloned().map_err(|err| err.to_string())
    }

    pub fn set_thread_workspace_readonly(
        &self,
        thread: &ThreadKey,
        preset_name: Option<&str>,
    ) -> Result<Option<String>, String> {
        let sidecar = self.workspace_sidecar_path_for_thread(thread);
        let Some(name) = preset_name.map(str::trim).filter(|n| !n.is_empty()) else {
            match fs::symlink_metadata(&sidecar) {
                Ok(meta) => {
                    if meta.file_type().is_symlink() {
                        return Err(format!(
                            "workspace sidecar {} must not be a symlink",
                            sidecar.display()
                        ));
                    }
                    if meta.is_file() {
                        fs::remove_file(&sidecar).map_err(|err| {
                            format!("failed removing {}: {err}", sidecar.display())
                        })?;
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => {
                    return Err(format!("failed inspecting {}: {err}", sidecar.display()));
                }
            }
            if let Some(entry) = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(thread)
                .cloned()
                && let Some(state) = entry.standard_state()
            {
                state.reset_to_home(&self.home_dir);
            }
            return Ok(None);
        };

        let preset = self.resolve_workspace_preset(name)?;
        let base_spec =
            resolve_preset_spec(&preset, &self.base_config.agent_dir).map_err(|e| e.to_string())?;
        let source_repo_root = base_spec.cwd().to_path_buf();
        let (instructions, _) = resolve_preset_instructions(&preset, &self.base_config.agent_dir);
        let persisted = PersistedDaemonWorkspaceState {
            workspace_name: Some(preset.name.clone()),
            mode: Some(WorkspaceEnterMode::ReadOnly),
            active_cwd: source_repo_root.clone(),
            source_repo_root: Some(source_repo_root),
            spec: base_spec,
            confine_to_roots: true,
            worktree: None,
            allowlisted_build_commands: preset.allowlisted_build_commands.clone(),
        };
        write_persisted_workspace_state(&sidecar, &persisted)?;
        if let Some(entry) = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(thread)
            .cloned()
            && let Some(state) = entry.standard_state()
        {
            state.apply_persisted_with_instructions(&persisted, instructions);
        }
        Ok(Some(preset.name))
    }

    fn build_generation_overlay(
        &self,
        bound_thread: ThreadKey,
        state: Arc<DaemonSessionState>,
        use_subagent_origin: bool,
    ) -> SessionGenerationOverlay {
        let shared_permission_config = Arc::clone(&self.permission_config);
        build_generation_overlay_from_parts(GenerationOverlayParts {
            bound_thread,
            state,
            use_subagent_origin,
            settings: &self.settings,
            owner_config: &self.owner_config,
            schedule_enabled: self.schedule_enabled,
            outbox: &self.outbox,
            worktrees: &self.worktrees,
            channel_driver: self.channel_driver.as_ref(),
            extra_presets: &self.extra_presets,
            approvals: &self.approvals,
            shared_permission_config,
            extra_readonly_tools: &self.extra_readonly_tools,
            home_memory: &self.home_memory,
            frozen_prefix: &self.frozen_prefix,
            log_sink: self.log_sink.clone(),
        })
    }

    async fn resolve_adoptable_session_path(
        &self,
        session_id_or_path: &str,
    ) -> Result<PathBuf, DaemonError> {
        let candidate = Path::new(session_id_or_path.trim());
        if candidate.is_file()
            && candidate.file_name().and_then(|n| n.to_str()) != Some(DREAM_SESSION_FILENAME)
        {
            return Ok(candidate.to_path_buf());
        }
        let target_id = session_id_or_path.trim();
        for root in [
            self.sessions_dir.clone(),
            self.base_config.agent_dir.join("sessions"),
        ] {
            if !root.is_dir() {
                continue;
            }
            let repo = JsonlSessionRepo::new(&root);
            if let Ok(summaries) = SessionRepository::list(&repo).await
                && let Some(path) = summaries
                    .into_iter()
                    .find(|summary| {
                        summary.id == target_id
                            && summary
                                .session_file
                                .as_deref()
                                .and_then(|p| p.file_name())
                                .and_then(|n| n.to_str())
                                != Some(DREAM_SESSION_FILENAME)
                    })
                    .and_then(|summary| summary.session_file)
            {
                return Ok(path);
            }
        }
        Err(DaemonError::InvalidInput(format!(
            "unknown session to adopt: {session_id_or_path:?}"
        )))
    }

    fn thread_file_stem(&self, thread: &ThreadKey) -> String {
        let canonical = serde_json::to_string(&(
            &thread.channel_id,
            &thread.conversation_id,
            &thread.thread_id,
        ))
        .unwrap_or_else(|_| thread.to_string());
        let hash = short_hex_hash(&canonical);
        let slug: String = format!("{}-{}", thread.channel_id, thread.conversation_id)
            .chars()
            .map(|ch| {
                if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_') {
                    ch
                } else {
                    '-'
                }
            })
            .take(36)
            .collect();
        let slug = slug.trim_matches('-');
        let slug = if slug.is_empty() { "thread" } else { slug };
        format!("{slug}-{hash}")
    }

    fn jsonl_path_for_thread(&self, thread: &ThreadKey) -> PathBuf {
        if let Some(adopted) = self
            .adopted_locators
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(thread)
            .cloned()
        {
            return adopted;
        }
        let binding_path = self.thread_binding_path_for_thread(thread);
        if let Ok(raw) = fs::read_to_string(&binding_path)
            && let Ok(binding) = serde_json::from_str::<PersistedThreadBinding>(&raw)
        {
            return binding.jsonl_path;
        }
        self.sessions_dir
            .join(format!("{}.jsonl", self.thread_file_stem(thread)))
    }

    fn workspace_sidecar_path_for_thread(&self, thread: &ThreadKey) -> PathBuf {
        self.sessions_dir
            .join(format!("{}.workspace.json", self.thread_file_stem(thread)))
    }

    fn thread_binding_path_for_thread(&self, thread: &ThreadKey) -> PathBuf {
        self.sessions_dir
            .join(format!("{}.thread.json", self.thread_file_stem(thread)))
    }

    fn write_thread_binding_file(
        &self,
        binding: &PersistedThreadBinding,
    ) -> Result<(), DaemonError> {
        let path = self.thread_binding_path_for_thread(&binding.thread);
        let bytes = serde_json::to_vec_pretty(binding).map_err(|err| {
            DaemonError::FatalStorage(format!("failed to serialize thread binding: {err}"))
        })?;
        let mut temp = tempfile::NamedTempFile::new_in(&self.sessions_dir)?;
        temp.write_all(&bytes)?;
        temp.flush()?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let _ = temp
                .as_file()
                .set_permissions(fs::Permissions::from_mode(0o600));
        }
        temp.persist(&path)
            .map_err(|err| DaemonError::Io(err.error))?;
        if let Ok(meta) = fs::metadata(&path) {
            self.thread_binding_cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(
                    path,
                    (
                        ThreadBindingFileStamp::from_metadata(&meta),
                        binding.clone(),
                    ),
                );
        }
        Ok(())
    }

    fn load_thread_binding_by_path(&self, binding_path: &Path) -> Option<PersistedThreadBinding> {
        let Ok(meta) = fs::metadata(binding_path) else {
            self.thread_binding_cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(binding_path);
            return None;
        };
        let stamp = ThreadBindingFileStamp::from_metadata(&meta);
        if let Some((cached_stamp, cached)) = self
            .thread_binding_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(binding_path)
            && *cached_stamp == stamp
        {
            return Some(cached.clone());
        }
        let raw = fs::read_to_string(binding_path).ok()?;
        let binding = serde_json::from_str::<PersistedThreadBinding>(&raw).ok()?;
        self.thread_binding_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(binding_path.to_path_buf(), (stamp, binding.clone()));
        Some(binding)
    }

    fn load_thread_binding(&self, thread: &ThreadKey) -> Option<PersistedThreadBinding> {
        let binding_path = self.thread_binding_path_for_thread(thread);
        self.load_thread_binding_by_path(&binding_path)
    }

    pub(super) fn mark_thread_manual_model_override(&self, thread: &ThreadKey, manual: bool) {
        if let Some(entry) = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_mut(thread)
        {
            entry.manual_model_override = manual;
        }
        if let Some(mut binding) = self.load_thread_binding(thread)
            && binding.manual_model_override != manual
        {
            binding.manual_model_override = manual;
            let _ = self.write_thread_binding_file(&binding);
        }
    }

    fn record_thread_binding(&self, thread: &ThreadKey, session_id: &str, jsonl_path: &Path) {
        self.record_thread_binding_with_manual(thread, session_id, jsonl_path, None);
    }

    fn record_thread_binding_with_manual(
        &self,
        thread: &ThreadKey,
        session_id: &str,
        jsonl_path: &Path,
        manual_override: Option<bool>,
    ) {
        if is_dream_thread(thread)
            || jsonl_path.file_name().and_then(|n| n.to_str()) == Some(DREAM_SESSION_FILENAME)
        {
            return;
        }
        if !session_id.trim().is_empty() {
            self.session_id_to_thread
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(session_id.to_owned(), thread.clone());
        }
        let preserved_manual = manual_override.unwrap_or_else(|| {
            self.load_thread_binding(thread)
                .is_some_and(|existing| existing.manual_model_override)
        });
        let binding = PersistedThreadBinding {
            thread: thread.clone(),
            session_id: session_id.to_owned(),
            jsonl_path: jsonl_path.to_path_buf(),
            manual_model_override: preserved_manual,
        };
        let _ = self.write_thread_binding_file(&binding);
    }

    /// Atomically transfers an isolated signal session (`cache` entry, `session_id_to_thread`,
    /// `.thread.json`, `.workspace.json`, and managed worktree ownership) to an Owner DM
    /// quote-reply thread while consuming the handoff and rotating the signal rule's
    /// `coalesce_bucket_id`.
    ///
    /// Callers running concurrently with active turns MUST serialize on
    /// `self.thread_turn_gate(&handoff.signal_thread)` first and drop that guard before acquiring
    /// `self.thread_turn_gate(dm_thread)`.
    pub async fn transfer_signal_handoff_to_dm_thread(
        &self,
        dm_thread: &ThreadKey,
        handoff: &SignalCardHandoff,
        now_ms: i64,
    ) -> Result<(), DaemonError> {
        if let Some(displaced) =
            self.transfer_signal_handoff_to_dm_thread_inner(dm_thread, handoff, now_ms)?
        {
            self.close_cached_session(&displaced).await;
        }
        Ok(())
    }

    fn transfer_signal_handoff_to_dm_thread_inner(
        &self,
        dm_thread: &ThreadKey,
        handoff: &SignalCardHandoff,
        now_ms: i64,
    ) -> Result<Option<CachedDaemonSession>, DaemonError> {
        let old_thread = &handoff.signal_thread;
        let old_binding_path = self.thread_binding_path_for_thread(old_thread);
        let new_binding_path = self.thread_binding_path_for_thread(dm_thread);
        let old_sidecar_path = self.workspace_sidecar_path_for_thread(old_thread);
        let new_sidecar_path = self.workspace_sidecar_path_for_thread(dm_thread);

        let (cached_sid, cached_jsonl) = {
            let guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match guard.get(old_thread) {
                Some(entry) if !entry.is_guest() => (
                    Some(entry.session.id()),
                    entry
                        .session
                        .location()
                        .file_path()
                        .map(Path::to_path_buf)
                        .or_else(|| entry.standard_jsonl_path().cloned()),
                ),
                _ => (None, None),
            }
        };

        let old_binding: Option<PersistedThreadBinding> =
            match fs::read_to_string(&old_binding_path) {
                Ok(raw) => serde_json::from_str::<PersistedThreadBinding>(&raw)
                    .map(Some)
                    .map_err(|err| {
                        DaemonError::FatalStorage(format!(
                            "corrupt thread binding {}: {err}",
                            old_binding_path.display()
                        ))
                    })?,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
                Err(err) => return Err(DaemonError::Io(err)),
            };

        let session_id = cached_sid
            .or_else(|| old_binding.as_ref().map(|b| b.session_id.clone()))
            .filter(|id| !id.trim().is_empty())
            .unwrap_or_else(|| handoff.source_session_id.clone());
        let jsonl_path = cached_jsonl
            .or_else(|| old_binding.as_ref().map(|b| b.jsonl_path.clone()))
            .unwrap_or_else(|| self.jsonl_path_for_thread(old_thread));

        let persisted_ws =
            read_persisted_workspace_state(&old_sidecar_path).map_err(DaemonError::FatalStorage)?;

        let consumed = self.signal_rules.consume_handoff_and_rotate_bucket(
            &dm_thread.channel_id,
            &dm_thread.conversation_id,
            &handoff.card_message_id,
            now_ms,
        )?;
        if consumed.is_none() || old_thread == dm_thread {
            return Ok(None);
        }

        if let Some(ref ws) = persisted_ws {
            write_persisted_workspace_state(&new_sidecar_path, ws)
                .map_err(DaemonError::FatalStorage)?;
            if old_sidecar_path != new_sidecar_path {
                remove_regular_file_if_exists(&old_sidecar_path)?;
            }
        } else {
            remove_regular_file_if_exists(&new_sidecar_path)?;
        }

        let new_binding = PersistedThreadBinding {
            thread: dm_thread.clone(),
            session_id: session_id.clone(),
            jsonl_path,
            manual_model_override: old_binding
                .as_ref()
                .is_some_and(|b| b.manual_model_override),
        };
        self.write_thread_binding_file(&new_binding)?;
        {
            let mut map = self
                .session_id_to_thread
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            map.retain(|sid, thread| thread != dm_thread || sid == session_id.as_str());
            if !session_id.trim().is_empty() {
                map.insert(session_id.clone(), dm_thread.clone());
            }
        }
        if old_binding_path != new_binding_path {
            remove_regular_file_if_exists(&old_binding_path)?;
        }

        {
            let mut adopted = self
                .adopted_locators
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            adopted.remove(old_thread);
            adopted.remove(dm_thread);
        }
        self.pending_model_overrides
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(old_thread);
        self.pending_workspace_overrides
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(old_thread);

        let displaced = {
            let mut guard = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let prev_dm = guard.remove(dm_thread);
            if let Some(mut entry) = guard.remove(old_thread)
                && let Some(state) = entry.standard_state().cloned()
            {
                entry.thread = dm_thread.clone();
                state.set_signal_policy(None);
                state.set_background_wake(false);
                state.set_state_sidecar_path(Some(new_sidecar_path));
                entry.last_active_at = Instant::now();
                guard.insert(dm_thread.clone(), entry);
            }
            prev_dm.filter(|entry| entry.session.id() != session_id)
        };

        Ok(displaced)
    }

    fn lookup_thread_for_session_id(&self, session_id: &str) -> Option<ThreadKey> {
        let trimmed = session_id.trim();
        if trimmed.is_empty() {
            return None;
        }
        if let Some(found) = self
            .session_id_to_thread
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(trimmed)
            .cloned()
        {
            return Some(found);
        }
        self.cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .find_map(|(thread, entry)| (entry.session.id() == trimmed).then(|| thread.clone()))
    }

    fn update_cached_target(&self, thread: &ThreadKey, target: OutboxTarget) {
        if let Some(entry) = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_mut(thread)
        {
            entry.last_target = target;
            entry.last_active_at = Instant::now();
        }
    }

    pub(super) fn thread_turn_gate(&self, thread: &ThreadKey) -> Arc<tokio::sync::Mutex<()>> {
        let mut gates = self
            .thread_turn_gates
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if gates.len() > 256 {
            gates.retain(|_, gate| Arc::strong_count(gate) > 1);
        }
        Arc::clone(
            gates
                .entry(thread.clone())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    #[doc(hidden)]
    pub async fn lock_thread_turn_gate(
        &self,
        thread: &ThreadKey,
    ) -> tokio::sync::OwnedMutexGuard<()> {
        self.thread_turn_gate(thread).lock_owned().await
    }

    fn touch_cached_guest_session(&self, thread: &ThreadKey) {
        if let Some(entry) = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_mut(thread)
        {
            entry.last_active_at = Instant::now();
        }
    }

    fn touch_cached_session(&self, thread: &ThreadKey, session_id: &str, jsonl_path: &Path) {
        if let Some(entry) = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_mut(thread)
        {
            entry.last_active_at = Instant::now();
        }
        self.record_thread_binding(thread, session_id, jsonl_path);
    }
}

struct GenerationOverlayParts<'a> {
    bound_thread: ThreadKey,
    state: Arc<DaemonSessionState>,
    use_subagent_origin: bool,
    settings: &'a SettingsManager,
    owner_config: &'a Config,
    schedule_enabled: Option<bool>,
    outbox: &'a DurableOutbox,
    worktrees: &'a ManagedWorktreeService,
    channel_driver: Option<&'a Arc<ChannelPluginDriver>>,
    extra_presets: &'a Arc<BTreeMap<String, NamedWorkspacePreset>>,
    approvals: &'a ApprovalService,
    shared_permission_config: Arc<std::sync::RwLock<PermissionConfig>>,
    extra_readonly_tools: &'a BTreeSet<String>,
    home_memory: &'a DaemonHomeMemory,
    frozen_prefix: &'a Arc<[String]>,
    log_sink: Option<Arc<dyn ChannelLogSink>>,
}

fn build_generation_overlay_from_parts(
    parts: GenerationOverlayParts<'_>,
) -> SessionGenerationOverlay {
    let settings_snapshot = parts.settings.load(
        &parts
            .owner_config
            .settings_context(parts.state.is_project_trusted()),
    );
    let effective_settings = settings_snapshot.effective();
    let effective_features = parts.owner_config.effective_features(effective_settings);
    let auto_resize_images = effective_settings.images.auto_resize;
    let has_hashline = effective_features.hashline;
    let has_schedule = parts
        .schedule_enabled
        .unwrap_or(effective_settings.features.schedule);
    let bash_options = BashToolOptions::new(
        effective_settings
            .shell_path
            .as_deref()
            .map(expand_tilde_path),
        effective_settings.shell_command_prefix.clone(),
    );

    let outbox = parts.outbox.clone();
    let worktrees = parts.worktrees.clone();
    let channel_driver = parts.channel_driver.cloned();
    let extra_presets = Arc::clone(parts.extra_presets);
    let state_for_daemon_plugin = Arc::clone(&parts.state);

    let approvals = parts.approvals.clone();
    let effective_permission_config = parts
        .shared_permission_config
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    let shared_permission_config = parts.shared_permission_config;
    let scoped_overlay_perms = if parts.owner_config.workspace_preset.is_some() {
        &settings_snapshot.workspace().permissions
    } else {
        &settings_snapshot.project().permissions
    };
    let scoped_rules = PermissionRuleSet {
        deny: scoped_overlay_perms.deny.clone(),
        ask: scoped_overlay_perms.ask.clone(),
        allow: scoped_overlay_perms.allow.clone(),
    };
    let policy = UnattendedPolicy::new()
        .with_permission_config(effective_permission_config)
        .with_rules(scoped_rules)
        .with_readonly_tools(parts.extra_readonly_tools.iter().cloned())
        .with_daemon_home(parts.home_memory.clone())
        .with_cwd(parts.state.active_cwd());
    let state_for_approval_gate = Arc::clone(&parts.state);
    let log_sink_for_classifier = parts.log_sink.clone();
    let frozen_prefix = Arc::clone(parts.frozen_prefix);
    let bound_thread = parts.bound_thread;

    let mut overlay = SessionGenerationOverlay::new();
    if parts.use_subagent_origin {
        overlay = overlay.with_execution_origin(SessionExecutionOrigin::Subagent);
    }

    overlay
        .with_plugin(move || {
            Arc::new(DaemonSessionPlugin {
                state: Arc::clone(&state_for_daemon_plugin),
                outbox: outbox.clone(),
                worktrees: worktrees.clone(),
                channel_driver: channel_driver.clone(),
                bound_thread: bound_thread.clone(),
                extra_presets: Arc::clone(&extra_presets),
                frozen_prefix: Arc::clone(&frozen_prefix),
                auto_resize_images,
                has_hashline,
                has_schedule,
                bash_options: bash_options.clone(),
            })
        })
        .with_plugin(move || {
            let clock_state = Arc::clone(&state_for_approval_gate);
            let classifier = Arc::new(DaemonLlmRiskClassifier::new(
                Arc::clone(&shared_permission_config),
                Arc::clone(&state_for_approval_gate),
                log_sink_for_classifier.clone(),
            ));
            let mut gate = ApprovalGatePlugin::new(approvals.clone())
                .with_policy(policy.clone())
                .with_shared_permission_config(Arc::clone(&shared_permission_config))
                .with_shared_access_profile(Arc::clone(&state_for_approval_gate.access_profile))
                .with_shared_signal_policy(Arc::clone(&state_for_approval_gate.signal_policy))
                .with_async_risk_classifier(classifier)
                .with_clock(move || clock_state.effective_now_ms());
            if let Some(sid) = state_for_approval_gate.session_id_hint() {
                gate = gate.with_session_id(sid);
            }
            Arc::new(DaemonLiveApprovalGatePlugin {
                inner: gate,
                state: Arc::clone(&state_for_approval_gate),
            })
        })
}

fn build_guest_manager(
    config: Config,
    project_trust: ProjectTrustService,
    settings: SettingsManager,
    budget_service: Arc<pi_plugin_budget::BudgetService>,
) -> SessionManager {
    let factory = ProductSessionFactory::new(config, project_trust, settings)
        .with_daemon_native_only(true)
        .with_budget_service(budget_service)
        .with_budget_origin_override("daemon-guest")
        .with_plugin_context(PresentationMode::Print, PluginContextBinding::new());
    SessionManager::new(factory)
}

fn build_manager(
    config: Config,
    project_trust: ProjectTrustService,
    settings: SettingsManager,
    budget_service: Arc<pi_plugin_budget::BudgetService>,
    js_plugin_host: Option<Arc<dyn JsPluginHost>>,
    mcp_oauth_host: Option<Arc<dyn pi_mcp::McpOAuthHost>>,
) -> SessionManager {
    let mut factory = ProductSessionFactory::new(config, project_trust, settings)
        .with_daemon_native_only(true)
        .with_budget_service(budget_service)
        .with_budget_origin_override("daemon")
        .with_plugin_context(PresentationMode::Print, PluginContextBinding::new());
    if let Some(host) = js_plugin_host {
        factory = factory.with_js_plugin_host(host);
    }
    if let Some(oauth) = mcp_oauth_host {
        factory = factory.with_mcp_oauth_host(oauth);
    }
    SessionManager::new(factory)
}

fn load_persisted_session_index(sessions_dir: &Path) -> HashMap<String, ThreadKey> {
    let mut index = HashMap::new();
    let Ok(entries) = fs::read_dir(sessions_dir) else {
        return index;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if !name_str.ends_with(".thread.json") {
            continue;
        }
        if let Ok(raw) = fs::read_to_string(entry.path())
            && let Ok(binding) = serde_json::from_str::<PersistedThreadBinding>(&raw)
            && !binding.session_id.trim().is_empty()
            && !is_dream_thread(&binding.thread)
            && binding.jsonl_path.file_name().and_then(|n| n.to_str())
                != Some(DREAM_SESSION_FILENAME)
        {
            index.insert(binding.session_id, binding.thread);
        }
    }
    index
}

/// Converts global `settings.json` `permissions.autoClassifier` into a live
/// [`AutoClassifierConfig`]. When `enabled` is omitted, defaults to `true` iff `model` is set.
pub fn auto_classifier_config_from_settings(
    perms: &pi_settings::PermissionsSettings,
) -> AutoClassifierConfig {
    let model = perms
        .auto_classifier
        .model
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let enabled = perms
        .auto_classifier
        .enabled
        .unwrap_or_else(|| model.is_some());
    let timeout_ms = perms
        .auto_classifier
        .timeout_ms
        .unwrap_or(DEFAULT_AUTO_CLASSIFIER_TIMEOUT_MS);
    AutoClassifierConfig {
        enabled,
        model,
        timeout_ms,
    }
}

pub fn permission_config_from_settings(
    perms: &pi_settings::PermissionsSettings,
) -> PermissionConfig {
    let mode = perms
        .default_mode
        .as_deref()
        .and_then(|raw| raw.parse::<OwnerPermissionMode>().ok())
        .unwrap_or_default();
    PermissionConfig::new(
        mode,
        PermissionRuleSet {
            deny: perms.deny.clone(),
            ask: perms.ask.clone(),
            allow: perms.allow.clone(),
        },
    )
    .with_auto_classifier(auto_classifier_config_from_settings(perms))
}

fn build_rule_persister(
    settings: SettingsManager,
    shared_config: Arc<std::sync::RwLock<PermissionConfig>>,
) -> RulePersister {
    Arc::new(move |rule: &str| {
        settings
            .add_global_allow_permission_rule(rule)
            .map_err(|err| DaemonError::InvalidInput(err.to_string()))?;
        shared_config
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .rules
            .add_allow_rule(rule);
        Ok(())
    })
}

pub(super) fn canonicalize_workspace_spec(spec: &WorkspaceSpec) -> WorkspaceSpec {
    let canonicalize_path = |p: &Path| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
    let roots = spec
        .roots()
        .iter()
        .map(|root| {
            let mut updated = root.clone();
            updated.path = canonicalize_path(&root.path);
            updated
        })
        .collect();
    let execution_dir = canonicalize_path(spec.cwd());
    WorkspaceSpec::new(roots, spec.primary_root_id().clone(), execution_dir)
        .unwrap_or_else(|_| spec.clone())
}

fn remove_regular_file_if_exists(path: &Path) -> Result<(), DaemonError> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(DaemonError::InsecurePath(format!(
                    "refusing to remove symlinked daemon state file {}",
                    path.display()
                )));
            }
            if meta.is_file() {
                fs::remove_file(path)?;
            }
            Ok(())
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(DaemonError::Io(err)),
    }
}
