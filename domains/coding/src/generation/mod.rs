//! Complete product-generation preparation and its staged activation transaction.

mod activation;
pub(crate) mod composition;
mod inventory;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use pi::SubagentRuntime;
use pi::providers::catalog::{
    BuiltinProviderSet, DynamicProviderCandidate, DynamicProviderOverlay, DynamicProviderSeed,
};
use pi::runtime::{DiagnosticKind, ResourceDiagnostic};
use pi::session::{
    AllocatedSessionTarget, GenerationHandle, LiveRuntimeScopeId, NewSessionAllocationRequest,
    PiPluginContext, PluginContextBinding, PluginMcpMutationAccess, PluginProviderMutationAccess,
    PluginUiBridge, PreparedSessionGeneration, Session, SessionError, SessionGenerationFactory,
    SessionGenerationOverlay, SessionGenerationRequest, SessionLocation, SessionPersistenceConfig,
    SessionPersistenceSnapshot, SessionRepository, SessionRuntimeInventory, SessionStartReason,
    default_allocate_new_session, validate_initial_model_scope,
};
use pi_js_plugin::package_manager::PackageManager as JsPackageManager;
use pi_js_plugin::{
    JsGenerationRequest, JsPluginGeneration, JsPluginHost, JsResourceDiscoverReason,
};
use pi_plugin::{PluginContext, PresentationMode};
use pi_plugin_manager::loader::NativePluginLoaderOptions;
use pi_plugin_mcp::{DynamicMcpCandidate, DynamicMcpRegistry, McpSessionCache};
use pi_session_store::SqliteSessionRepo;
use pi_session_store::{JsonlJournal, JsonlSessionRepo, NewSessionTarget};
use pi_settings::{SettingsContext, SettingsManager};
use pi_workspace::SessionHeaderWorkspaceExt;

use crate::auth::{CodingProviderAuthAccess, JsOAuthCredentialSource};
use crate::cache::{BuiltinProvidersCacheKey, WorkspaceGenerationCache};
use crate::host::disk_bridge::{
    CodingMcpInput, empty_prepared_mcp, load_coding_workspace_for_generation,
    load_provider_catalog_config_with_codex, persist_refreshed_catalog_caches, prepare_coding_mcp,
};
use crate::host::settings::{
    CodingSessionSettings, GenerationSettings, initial_model_request, session_options,
};
use crate::host::{FeaturesPlugin, ProjectTrustService};
use crate::{Config, read_stored_credential};

use activation::{BaseToolSelectionScopes, PreparedProductActivation, prepare_native_packages};
use composition::{
    GenerationComponents, RuntimeBuildInput, RuntimeBuildOutcome, additional_active_tools,
    prepare_memory,
};
use inventory::{configured_native_plugin_ids, javascript_inventory_labels};

type GenerationBinding = Arc<dyn Fn(&GenerationHandle) + Send + Sync>;
type CachedHostTransport = (
    pi::provider::ReqwestTransportConfig,
    Arc<dyn pi::provider::HttpTransport>,
);

fn subagent_overlay_excludes_mcp(
    overlay: &SessionGenerationOverlay,
    has_extension_mcp: bool,
) -> bool {
    if has_extension_mcp {
        return false;
    }
    let Some(allowed) = overlay.allowed_tools() else {
        return false;
    };
    const NON_MCP_FEATURE_TOOLS: &[&str] = &[
        "spawn_agent",
        "send_message",
        "followup_task",
        "wait_agent",
        "pause_agent",
        "resume_agent",
        "interrupt_agent",
        "list_agents",
        "memory",
        "session_search",
        "skill_view",
        "skills_list",
        "skill_manage",
        "wiki_note_save",
        "schedule",
    ];
    allowed.iter().all(|name| {
        pi_coding_tools::is_first_party_coding_tool(name.as_str())
            || NON_MCP_FEATURE_TOOLS.contains(&name.as_str())
    })
}

#[derive(Clone)]
pub struct ProductSessionFactory {
    config: Config,
    project_trust: ProjectTrustService,
    settings: SettingsManager,
    js_plugin_host: Option<Arc<dyn JsPluginHost>>,
    plugin_context_binding: PluginContextBinding,
    plugin_ui_bridge: Option<Arc<dyn PluginUiBridge>>,
    mcp_oauth_host: Option<Arc<dyn pi_mcp::McpOAuthHost>>,
    mcp_auth: pi_mcp::McpClientAuth,
    mcp_sessions: McpSessionCache,
    generation_bindings: Vec<GenerationBinding>,
    presentation_mode: PresentationMode,
    dynamic_providers: DynamicProviderOverlay,
    dynamic_mcp: DynamicMcpRegistry,
    base_tool_scopes: BaseToolSelectionScopes,
    subagents: SubagentRuntime,
    background_tasks: Arc<pi_coding_tools::support::background::BackgroundTaskRegistry>,
    budget_service: Arc<pi_plugin_budget::BudgetService>,
    budget_origin_override: Option<String>,
    permission_controller: Option<Arc<pi_agent::permissions::InteractivePermissionController>>,
    daemon_native_only: bool,
    js_fallback_warned: Arc<AtomicBool>,
    shared_transport: Arc<Mutex<Option<CachedHostTransport>>>,
    workspace_cache: Arc<WorkspaceGenerationCache>,
    sqlite_repo: Arc<Mutex<Option<Arc<SqliteSessionRepo>>>>,
    sqlite_open_error: Arc<Mutex<Option<String>>>,
    explicit_jsonl_persistence: Option<bool>,
    #[cfg(feature = "ratatui")]
    tui_overlay_launcher: pi_tui_sdk::TuiOverlayLauncher,
}

impl ProductSessionFactory {
    pub fn new(
        config: Config,
        project_trust: ProjectTrustService,
        settings: SettingsManager,
    ) -> Self {
        let mcp_auth = crate::mcp_client_auth(&config.agent_dir);
        let budget_service = pi_plugin_budget::BudgetService::from_agent_dir(&config.agent_dir);
        Self {
            config,
            project_trust,
            settings,
            js_plugin_host: None,
            plugin_context_binding: PluginContextBinding::new(),
            plugin_ui_bridge: None,
            mcp_oauth_host: None,
            mcp_auth,
            mcp_sessions: McpSessionCache::default(),
            generation_bindings: Vec::new(),
            presentation_mode: PresentationMode::Print,
            dynamic_providers: DynamicProviderOverlay::default(),
            dynamic_mcp: DynamicMcpRegistry::default(),
            base_tool_scopes: BaseToolSelectionScopes::default(),
            subagents: SubagentRuntime::default(),
            background_tasks: Arc::new(
                pi_coding_tools::support::background::BackgroundTaskRegistry::new(),
            ),
            budget_service,
            budget_origin_override: None,
            permission_controller: None,
            daemon_native_only: false,
            js_fallback_warned: Arc::new(AtomicBool::new(false)),
            shared_transport: Arc::new(Mutex::new(None)),
            workspace_cache: Arc::new(WorkspaceGenerationCache::new()),
            sqlite_repo: Arc::new(Mutex::new(None)),
            sqlite_open_error: Arc::new(Mutex::new(None)),
            explicit_jsonl_persistence: None,
            #[cfg(feature = "ratatui")]
            tui_overlay_launcher: pi_tui_sdk::TuiOverlayLauncher::unavailable(),
        }
    }

    /// Opens (or reuses) the factory's primary WAL-backed `<agent_dir>/sessions.db` repository,
    /// performing lazy one-time auto-import of legacy `<agent_dir>/sessions/**/*.jsonl` files.
    pub fn sqlite_session_repository(&self) -> Result<Arc<SqliteSessionRepo>, pi::HistoryError> {
        let mut guard = self
            .sqlite_repo
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(existing) = guard.as_ref() {
            return Ok(Arc::clone(existing));
        }
        let db_path = self.config.agent_dir.join("sessions.db");
        let legacy_root = self.config.agent_dir.join("sessions");
        let holder_kind = if self.daemon_native_only {
            pi_session_store::LeaseHolderKind::Daemon
        } else if self.presentation_mode == PresentationMode::Rpc {
            pi_session_store::LeaseHolderKind::Rpc
        } else {
            pi_session_store::LeaseHolderKind::Cli
        };
        let holder_id = holder_kind.as_str().to_owned();
        match SqliteSessionRepo::open_with_lease_owner(
            &db_path,
            Some(&legacy_root),
            holder_kind,
            holder_id,
            60_000,
        ) {
            Ok(repo) => {
                *self
                    .sqlite_open_error
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
                *guard = Some(Arc::clone(&repo));
                Ok(repo)
            }
            Err(err) => {
                *self
                    .sqlite_open_error
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(format!(
                    "Failed to open SQLite session repository {}: {err}",
                    db_path.display()
                ));
                Err(err)
            }
        }
    }

    /// Supplies a shared [`SqliteSessionRepo`] (with caller-owned lease identity) to be reused
    /// across all sessions created or opened by this factory.
    pub fn with_sqlite_repo(mut self, repo: Arc<SqliteSessionRepo>) -> Self {
        self.sqlite_repo = Arc::new(Mutex::new(Some(repo)));
        self
    }

    /// Records whether the caller explicitly requested JSONL file persistence (`--session` /
    /// `--session-dir`) versus default SQLite persistence (`false`), so workspace-switched new
    /// sessions remain on [`SqliteSessionRepo`] unless explicit JSONL persistence was configured.
    pub fn with_explicit_jsonl_persistence(mut self, explicit_jsonl: bool) -> Self {
        self.explicit_jsonl_persistence = Some(explicit_jsonl);
        self
    }

    /// Reuses a pool-shared [`WorkspaceGenerationCache`] across sessions created by this factory.
    pub(crate) fn with_workspace_cache(mut self, cache: Arc<WorkspaceGenerationCache>) -> Self {
        self.workspace_cache = cache;
        self
    }

    /// Configures this factory for native-only daemon hosting: when JavaScript extensions
    /// are configured without an embedded [`JsPluginHost`], skips JavaScript extension
    /// execution with a one-time startup diagnostic warning instead of failing session creation.
    pub fn with_daemon_native_only(mut self, enabled: bool) -> Self {
        self.daemon_native_only = enabled;
        self
    }

    /// Attaches a shared live permission controller enforced across the user session
    /// and every spawned subagent generation.
    pub fn with_permission_controller(
        mut self,
        controller: Arc<pi_agent::permissions::InteractivePermissionController>,
    ) -> Self {
        self.permission_controller = Some(controller);
        self
    }

    pub fn with_mcp_oauth_host(mut self, host: Arc<dyn pi_mcp::McpOAuthHost>) -> Self {
        self.mcp_oauth_host = Some(host);
        self
    }

    pub fn with_js_plugin_host(mut self, host: Arc<dyn JsPluginHost>) -> Self {
        self.js_plugin_host = Some(host);
        self
    }

    pub fn with_plugin_context(
        mut self,
        mode: PresentationMode,
        session_binding: PluginContextBinding,
    ) -> Self {
        self.presentation_mode = mode;
        self.plugin_context_binding = session_binding;
        self
    }

    /// Bind frontend observers to every prepared generation before session_start.
    /// Core plugin capabilities are already bound; activation/rollback stays owned
    /// by the existing session-generation transaction.
    pub fn with_generation_binding(
        mut self,
        binding: impl Fn(&GenerationHandle) + Send + Sync + 'static,
    ) -> Self {
        self.generation_bindings.push(Arc::new(binding));
        self
    }

    pub fn with_plugin_ui_bridge(mut self, bridge: Arc<dyn PluginUiBridge>) -> Self {
        self.plugin_ui_bridge = Some(bridge);
        self
    }

    pub fn with_budget_service(mut self, service: Arc<pi_plugin_budget::BudgetService>) -> Self {
        self.budget_service = service;
        self
    }

    pub fn with_budget_origin_override(mut self, origin: impl Into<String>) -> Self {
        self.budget_origin_override = Some(origin.into());
        self
    }

    #[cfg(feature = "ratatui")]
    pub fn with_tui_overlay_launcher(mut self, launcher: pi_tui_sdk::TuiOverlayLauncher) -> Self {
        self.tui_overlay_launcher = launcher;
        self
    }
}

struct PreparedJavaScriptPhase {
    generation: Option<JsPluginGeneration>,
    extension_labels: Vec<String>,
    extension_mcp_servers: Vec<pi_plugin_mcp::McpExtensionServerDefinition>,
    dynamic_mcp_candidate: Option<DynamicMcpCandidate>,
    dynamic_provider_candidate: Option<DynamicProviderCandidate>,
    oauth_sources: BTreeMap<pi_core::ProviderId, Arc<JsOAuthCredentialSource>>,
    explicit_api_keys: BTreeMap<pi_core::ProviderId, String>,
}

#[async_trait]
impl SessionGenerationFactory for ProductSessionFactory {
    fn session_registered(&self, session: &Session) {
        self.plugin_context_binding.bind(session.clone());
    }

    fn session_repository(&self) -> Option<Arc<dyn SessionRepository>> {
        self.sqlite_session_repository()
            .ok()
            .map(|repo| repo as Arc<dyn SessionRepository>)
    }

    async fn open_session_store(
        &self,
        locator: &str,
    ) -> Result<pi::session::SessionStore, SessionError> {
        let path = Path::new(locator);
        if path.extension() == Some(std::ffi::OsStr::new("jsonl")) {
            let opened = pi_session_store::open_jsonl_journal_with_sync_policy(
                path,
                self.config.session_sync_policy,
            )
            .await?;
            return Ok(pi::session::SessionStore::from_opened(
                opened,
                tokio::runtime::Handle::current(),
            )?);
        }
        let repo = self.sqlite_session_repository()?;
        let opened = repo.open(locator).await?;
        Ok(pi::session::SessionStore::from_opened(
            opened,
            tokio::runtime::Handle::current(),
        )?)
    }

    async fn allocate_new_session(
        &self,
        request: NewSessionAllocationRequest<'_>,
    ) -> Result<AllocatedSessionTarget, SessionError> {
        let Some(requested) = request.requested_metadata else {
            return self.allocate_sibling_or_default(request).await;
        };
        let Some(workspace_value) = requested.get(pi_workspace::WORKSPACE_METADATA_KEY) else {
            return self.allocate_sibling_or_default(request).await;
        };
        let raw_workspace = serde_json::value::to_raw_value(workspace_value)
            .map_err(|error| SessionError::Runtime(error.to_string()))?;
        let target_spec = pi_workspace::decode_workspace_metadata_raw(&raw_workspace, None)
            .map_err(|error| SessionError::Runtime(error.to_string()))?;

        let metadata: Arc<serde_json::value::RawValue> =
            serde_json::value::to_raw_value(&serde_json::Value::Object(requested.clone()))
                .map(Arc::from)
                .map_err(|error| SessionError::Runtime(error.to_string()))?;
        let mut wire_fields = BTreeMap::new();
        wire_fields.insert(
            pi_workspace::WORKSPACE_WIRE_CWD_KEY.to_string(),
            pi_workspace::encode_wire_cwd(target_spec.cwd())
                .map_err(|error| SessionError::Runtime(error.to_string()))?,
        );

        let (target_preset, _) =
            pi_plugin_workspace::parse_workspace_preset_metadata(Some(metadata.as_ref()));
        let (persistence, session_id) = match request.current_persistence {
            SessionPersistenceSnapshot::Ephemeral => (SessionPersistenceConfig::Ephemeral, None),
            SessionPersistenceSnapshot::Persistent(location) => {
                let prefer_sqlite_repo = (location.file_path().is_none()
                    || self.explicit_jsonl_persistence == Some(false))
                    && self.session_repository().is_some();
                let agent_dir = self.config.agent_dir.clone();
                let sync_policy = self.config.session_sync_policy;
                let settings = self.settings.clone();
                let target_cwd = target_spec.cwd().to_path_buf();
                tokio::task::spawn_blocking(move || {
                    let settings_context = crate::host::workspace_settings_context(
                        &agent_dir,
                        &target_cwd,
                        target_preset.as_deref(),
                        false,
                    );
                    let target_settings = settings.load(&settings_context);
                    let custom_session_dir =
                        crate::host::resolve_configured_session_dir(&target_settings, &target_cwd);
                    if prefer_sqlite_repo && custom_session_dir.is_none() {
                        return Ok::<_, SessionError>((SessionPersistenceConfig::Repository, None));
                    }
                    let repo = JsonlSessionRepo::new(agent_dir.join("sessions"))
                        .with_sync_policy(sync_policy);
                    let target: NewSessionTarget = if let Some(dir) = &custom_session_dir {
                        JsonlSessionRepo::allocate_new_in_directory(dir, &target_cwd)?
                    } else if let Some(preset) = target_preset.as_deref() {
                        let bucket = pi_plugin_workspace::workspace_session_directory_name(preset);
                        repo.allocate_new_in_bucket(&bucket, &target_cwd)?
                    } else {
                        repo.allocate_new(&target_cwd)?
                    };
                    let journal =
                        JsonlJournal::deferred_with_sync_policy(target.path, sync_policy)?;
                    Ok::<_, SessionError>((
                        SessionPersistenceConfig::Journal(Box::new(journal)),
                        Some(target.id),
                    ))
                })
                .await
                .map_err(|error| {
                    SessionError::storage(format!("session allocation task failed: {error}"))
                })??
            }
        };

        Ok(AllocatedSessionTarget {
            persistence,
            session_id,
            metadata: Some(metadata),
            wire_fields,
        })
    }

    async fn prepare_generation(
        &self,
        request: SessionGenerationRequest,
    ) -> Result<PreparedSessionGeneration, SessionError> {
        let SessionGenerationRequest {
            storage_key: _,
            session_file: _,
            runtime_scope,
            reason,
            generation_overlay,
            initial_state,
            reload_model,
            reload_registered_tools,
            restored_configuration,
            header_metadata,
            header_wire_fields,
        } = request;

        let requested_workspace = pi_workspace::decode_workspace_from_header_parts(
            header_metadata.as_deref(),
            &header_wire_fields,
        )
        .map_err(|error| SessionError::Runtime(error.to_string()))?;
        let base_workspace = match requested_workspace {
            Some(spec) => spec.snapshot(),
            None => self.config.workspace.clone().unwrap_or_else(|| {
                pi_workspace::WorkspaceSpec::from_cwd(&self.config.cwd).snapshot()
            }),
        };

        let reloading = reason == SessionStartReason::Reload;
        let dynamic_provider_preparation = self.dynamic_providers.begin_preparation();
        let dynamic_mcp_preparation = self.dynamic_mcp.begin_preparation(runtime_scope);

        let mut config = self.config.clone();
        config.cwd = base_workspace.cwd().to_path_buf();
        config.workspace = Some(base_workspace);
        let (metadata_preset, metadata_confine) =
            pi_plugin_workspace::parse_workspace_preset_metadata(header_metadata.as_deref());
        let has_metadata_preset = metadata_preset.is_some();
        let allow_startup_workspace_overrides = !has_metadata_preset
            && matches!(
                reason,
                SessionStartReason::Startup | SessionStartReason::Reload
            )
            && config.cwd == self.config.cwd;
        config.workspace_preset = metadata_preset.or_else(|| {
            allow_startup_workspace_overrides
                .then(|| self.config.workspace_preset.clone())
                .flatten()
        });
        if !allow_startup_workspace_overrides {
            config.additional_dirs.clear();
        }
        if reloading {
            // Startup CLI selections must not overwrite later model changes.
            // Treat the settled live selection as explicit during reload so
            // intentionally unlisted provider models remain selectable too.
            config.requested_provider = reload_model
                .as_ref()
                .map(|model| model.provider.to_string());
            config.model = reload_model.map(|model| model.model_id.to_string());
        }

        let execution_origin = generation_overlay.execution_origin();
        let is_subagent = execution_origin == pi_plugin::SessionExecutionOrigin::Subagent;
        let project_trusted = self
            .project_trust
            .resolve(&config.cwd)
            .await
            .map_err(|error| SessionError::Runtime(error.to_string()))?;
        if !is_subagent && config.agent_dir.exists() {
            crate::host::spawn_sync_agent_schemas(config.agent_dir.clone());
        }
        let strict_workspace_preset = reason == SessionStartReason::Startup && !has_metadata_preset;
        let resolved_workspace = load_coding_workspace_for_generation(
            &config,
            strict_workspace_preset,
            metadata_confine,
        )
        .map_err(SessionError::Runtime)?;
        let resolved_cwd = resolved_workspace.spec.cwd().to_path_buf();
        config.cwd = resolved_cwd.clone();
        config.workspace = Some(resolved_workspace.spec.clone().into());
        let settings_context = resolved_workspace.settings_context(project_trusted);
        let settings_snapshot = self.workspace_cache.load_settings(
            &self.settings,
            &config.agent_dir,
            &settings_context,
        );
        let mut settings = GenerationSettings::from_snapshot(&config, &settings_snapshot);
        settings
            .diagnostics
            .extend(resolved_workspace.diagnostics.clone());
        if let Some(sqlite_err) = self
            .sqlite_open_error
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
        {
            settings.diagnostics.push(ResourceDiagnostic {
                kind: DiagnosticKind::Warning,
                message: sqlite_err,
                path: Some(config.agent_dir.join("sessions.db")),
                source: Some("session_store".to_string()),
            });
        }
        let workspace_plugin = resolved_workspace.into_plugin();

        let js_phase = self
            .prepare_javascript_generation(
                &config,
                &settings_context,
                &mut settings,
                project_trusted,
                reloading,
                runtime_scope,
                execution_origin,
            )
            .await?;

        let skip_subagent_mcp = is_subagent
            && subagent_overlay_excludes_mcp(
                &generation_overlay,
                !js_phase.extension_mcp_servers.is_empty()
                    || !config.ephemeral_mcp_servers.is_empty(),
            );
        let mcp_fut = async {
            if skip_subagent_mcp {
                Ok(empty_prepared_mcp())
            } else {
                prepare_coding_mcp(CodingMcpInput {
                    config: &config,
                    project_trusted,
                    has_js_host: self.js_plugin_host.is_some(),
                    runtime_scope,
                    generation_overlay: &generation_overlay,
                    restored_configuration: restored_configuration.as_ref(),
                    extension_servers: js_phase.extension_mcp_servers,
                    client_auth: &self.mcp_auth,
                    oauth_host: self.mcp_oauth_host.as_ref(),
                    session_cache: &self.mcp_sessions,
                })
                .await
            }
        };
        let pkg_fut = async {
            if is_subagent || config.offline || !config.discover_native_plugins {
                Ok(Vec::new())
            } else {
                prepare_native_packages(&config.cwd, &config.agent_dir, project_trusted).await
            }
        };
        let (mcp_result, pkg_result) = tokio::join!(mcp_fut, pkg_fut);
        let mcp_phase = mcp_result?;
        let package_reconciliations = match pkg_result {
            Ok(reconciliations) => reconciliations,
            Err(error) => {
                settings.diagnostics.push(ResourceDiagnostic {
                    kind: DiagnosticKind::Warning,
                    message: format!("Native plugin package reconciliation failed: {error}"),
                    path: Some(config.agent_dir.join("plugins.json")),
                    source: Some("native_plugin".to_string()),
                });
                Vec::new()
            }
        };

        let auto_dream_enabled = !is_subagent
            && matches!(
                self.presentation_mode,
                PresentationMode::Tui | PresentationMode::Rpc
            );
        let background_tasks_enabled = !is_subagent
            && matches!(
                self.presentation_mode,
                PresentationMode::Tui | PresentationMode::Rpc
            );
        let memory = prepare_memory(
            &config,
            &settings,
            project_trusted,
            Some(&self.project_trust),
            auto_dream_enabled,
            Some(&self.workspace_cache),
        )
        .map_err(SessionError::Runtime)?;
        let native_plugins = if config.discover_native_plugins || !config.native_plugins.is_empty()
        {
            let mut native_options = NativePluginLoaderOptions::new(&config.cwd, &config.agent_dir);
            native_options.project_trusted = project_trusted && config.discover_native_plugins;
            native_options.explicit_paths = config.native_plugins.clone();
            let (plugins, diagnostics) = self
                .workspace_cache
                .discover_native_plugins(&native_options);
            let explicit_paths: HashSet<&Path> =
                config.native_plugins.iter().map(PathBuf::as_path).collect();
            for diag in diagnostics {
                if explicit_paths.contains(diag.path.as_path()) {
                    return Err(SessionError::Runtime(diag.message));
                }
                settings.diagnostics.push(ResourceDiagnostic {
                    kind: DiagnosticKind::Warning,
                    message: diag.message,
                    path: Some(diag.path),
                    source: Some("native_plugin".to_string()),
                });
            }
            plugins
        } else {
            pi_plugin_manager::NativePlugins::default()
        };
        let configured_native_plugins =
            configured_native_plugin_ids(&package_reconciliations, &native_plugins);

        let plugin_context = self.build_plugin_context(
            &config,
            &settings,
            runtime_scope,
            execution_origin,
            js_phase.oauth_sources,
            js_phase.explicit_api_keys,
        );
        let context_access: Arc<dyn PluginContext> = plugin_context.clone();

        let components = GenerationComponents {
            features: FeaturesPlugin::new(self.settings.clone(), settings_context, config.features),
            workspace_plugin,
            native: &native_plugins,
            javascript: js_phase.generation.as_ref(),
            mcp: mcp_phase.plugin.as_ref(),
            memory: memory.as_ref(),
            subagents: &self.subagents,
            background_tasks: background_tasks_enabled.then_some(&self.background_tasks),
            budget_service: Some(&self.budget_service),
            budget_origin_override: self.budget_origin_override.as_deref(),
            permission_controller: self.permission_controller.as_ref(),
            workspace_cache: Some(&self.workspace_cache),
            is_subagent,
        };
        let (telemetry_override, telemetry_gate, telemetry_context) = prepare_telemetry(&config);

        let dynamic_provider_candidate = js_phase.dynamic_provider_candidate;
        let base_tool_lease = self.base_tool_scopes.lease(runtime_scope);
        let provider_cache_key = (dynamic_provider_candidate.is_none() && !reloading).then(|| {
            BuiltinProvidersCacheKey {
                agent_dir: config.agent_dir.clone(),
                offline: config.offline,
                primary_provider: config.provider.clone(),
                primary_base_url: config.base_url.clone(),
                primary_api_key: config.api_key.clone(),
            }
        });
        let can_cache_model_runtime = provider_cache_key.is_some()
            && dynamic_provider_candidate.is_none()
            && native_plugins.is_empty()
            && js_phase.generation.is_none();
        let cached_hit = provider_cache_key
            .as_ref()
            .and_then(|key| self.workspace_cache.get_builtin_providers(key));
        let (catalog_config, prepared_providers) = match (can_cache_model_runtime, cached_hit) {
            (true, Some((set, diags, Some(model_runtime)))) => {
                (None, Ok((set, diags, Some(model_runtime))))
            }
            (_, cached_hit) => {
                let cached_transport = self.reuse_or_build_transport(&settings.values);
                let codex_credentials = self.workspace_cache.load_codex_credentials();
                let catalog_config = load_provider_catalog_config_with_codex(
                    &config,
                    &settings.values,
                    cached_transport,
                    codex_credentials,
                )
                .with_runtime_scope(runtime_scope);
                let prepared = if let Some((set, diags, model_runtime)) = cached_hit {
                    Ok((set, diags, model_runtime))
                } else {
                    let res = BuiltinProviderSet::prepare_with_catalog(
                        &catalog_config,
                        dynamic_provider_candidate.as_ref(),
                    )
                    .await;
                    if let Ok((ref builtin_providers, ref catalog_diagnostics)) = res
                        && let Some(key) = provider_cache_key.clone()
                    {
                        self.workspace_cache.put_builtin_providers(
                            key,
                            builtin_providers.clone(),
                            catalog_diagnostics.clone(),
                        );
                    }
                    res.map(|(set, diags)| (set, diags, None))
                };
                (Some(catalog_config), prepared)
            }
        };
        let built_runtime = match prepared_providers
            .and_then(
                |(builtin_providers, catalog_diagnostics, cached_model_runtime)| {
                    persist_refreshed_catalog_caches(&config.agent_dir, &builtin_providers);
                    settings.diagnostics.extend(catalog_diagnostics);
                    components.build_runtime(RuntimeBuildInput {
                        config: &config,
                        settings: &settings,
                        catalog_config: catalog_config.as_ref(),
                        runtime_scope: Some(runtime_scope.as_u64()),
                        project_trusted,
                        context: context_access,
                        overlay: &generation_overlay,
                        dynamic_providers: dynamic_provider_candidate.as_ref(),
                        builtin_providers,
                        cached_model_runtime: can_cache_model_runtime
                            .then_some(cached_model_runtime)
                            .flatten(),
                        telemetry: telemetry_context,
                        base_tool_lease: Some(base_tool_lease),
                        #[cfg(feature = "ratatui")]
                        tui_overlay_launcher: match execution_origin {
                            pi_plugin::SessionExecutionOrigin::User => {
                                self.tui_overlay_launcher.clone()
                            }
                            pi_plugin::SessionExecutionOrigin::Subagent => {
                                pi_tui_sdk::TuiOverlayLauncher::unavailable()
                            }
                        },
                    })
                },
            )
            .map_err(SessionError::from)
            .and_then(|built| {
                if can_cache_model_runtime
                    && let Some(ref key) = provider_cache_key
                    && let Some(mr) = built
                        .runtime
                        .registries()
                        .extension_for_slot::<pi_provider_core::ModelRuntime>(
                            pi_provider_core::MODEL_RUNTIME_SLOT,
                        )
                {
                    self.workspace_cache.put_model_runtime(key, mr);
                }
                if let Some(initial_state) = &initial_state {
                    validate_initial_model_scope(
                        &initial_state.model,
                        initial_state.model_source,
                        settings.values.enabled_models.as_deref(),
                        &built.runtime.available_models(),
                    )?;
                }
                Ok(built)
            }) {
            Ok(built) => built,
            Err(error) => {
                if let Some(candidate) = &dynamic_provider_candidate {
                    self.dynamic_providers.reject(candidate);
                }
                return Err(error);
            }
        };

        let RuntimeBuildOutcome {
            runtime,
            resolved_base_tools,
            initial_model_fallback_message,
            context_files,
            skills,
            prompts,
            diagnostics,
        } = built_runtime;
        let effective_features = config.effective_features(&settings.values);
        let memory_flags = memory
            .as_ref()
            .map(composition::ActiveMemoryPlugin::flags)
            .unwrap_or_default();
        let mut activated_feature_tools = Vec::new();
        if effective_features.memory {
            activated_feature_tools.push("session_search".to_string());
            if effective_features.skills {
                activated_feature_tools.extend([
                    "skill_view".to_string(),
                    "skills_list".to_string(),
                    "skill_manage".to_string(),
                ]);
            }
        }
        let base_tool_candidate = self.base_tool_scopes.candidate(
            runtime_scope,
            resolved_base_tools,
            activated_feature_tools,
        );
        let reload_added_base_tools = base_tool_candidate.added_on_reload(reloading);
        let reload_removed_feature_tools = base_tool_candidate.removed_on_reload(reloading);
        let theme_paths = settings
            .theme_paths
            .iter()
            .map(|path| path.display().to_string())
            .collect::<Vec<_>>();
        let mut session_options = session_options(
            &settings.values,
            initial_model_request(
                config.requested_provider.as_deref(),
                config.model.as_deref(),
                &settings.values,
            ),
            &resolved_cwd,
        )
        .initial_model_fallback_message(initial_model_fallback_message)
        .settings_writer(Arc::new(CodingSessionSettings(self.settings.clone())))
        .additional_active_tools(additional_active_tools(
            &runtime,
            effective_features,
            memory_flags,
            background_tasks_enabled,
            reload_registered_tools.as_deref(),
            &reload_added_base_tools,
        ))
        .removed_active_tools(reload_removed_feature_tools)
        .tool_selection_availability(mcp_phase.tool_selection)
        .runtime_inventory(
            SessionRuntimeInventory::new(js_phase.extension_labels, configured_native_plugins)
                .with_context_files(context_files)
                .with_skills(skills)
                .with_prompts(prompts)
                .with_theme_paths(theme_paths)
                .with_diagnostics(diagnostics),
        );
        session_options.header_wire_fields.insert(
            pi_workspace::WORKSPACE_WIRE_CWD_KEY.to_string(),
            pi_workspace::encode_wire_cwd(&resolved_cwd)
                .map_err(|error| SessionError::Runtime(error.to_string()))?,
        );
        session_options.generation_freshness = mcp_phase.freshness;

        let activation = PreparedProductActivation {
            dynamic_providers: self.dynamic_providers.clone(),
            dynamic_provider_candidate,
            dynamic_provider_preparation,
            dynamic_mcp_candidate: js_phase.dynamic_mcp_candidate,
            dynamic_mcp_preparation,
            base_tool_candidate,
            package_reconciliations,
        };
        let bindings = self.generation_bindings.clone();
        let selection_binding = mcp_phase.selection_binding;
        Ok(PreparedSessionGeneration::new(runtime, session_options)
            .bind_plugin_context(plugin_context)
            .bind_generation(move |generation| {
                if let Some(gate) = &telemetry_gate
                    && (generation.history().is_persistent() || telemetry_override == Some(true))
                {
                    gate.set_enabled(true);
                }
                selection_binding.bind(&generation);
                for binding in bindings {
                    binding(&generation);
                }
            })
            .with_activation(activation))
    }
}

impl ProductSessionFactory {
    fn reuse_or_build_transport(
        &self,
        settings: &pi_settings::SettingsValues,
    ) -> Option<Arc<dyn pi::provider::HttpTransport>> {
        let env_lookup = pi::provider::process_env_lookup();
        let mut desired = crate::host::settings::provider_transport_config(settings)
            .with_env_overrides(&env_lookup);
        if desired.proxy.is_none() {
            desired.proxy = settings.http_proxy.clone();
        }
        let mut guard = self
            .shared_transport
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((cached_cfg, transport)) = guard.as_ref()
            && *cached_cfg == desired
        {
            return Some(Arc::clone(transport));
        }
        let built: Arc<dyn pi::provider::HttpTransport> =
            Arc::new(pi::provider::ReqwestTransport::with_config(desired.clone()).ok()?);
        *guard = Some((desired, Arc::clone(&built)));
        Some(built)
    }

    async fn allocate_sibling_or_default(
        &self,
        request: NewSessionAllocationRequest<'_>,
    ) -> Result<AllocatedSessionTarget, SessionError> {
        let mut allocated = default_allocate_new_session(request.clone())?;
        if matches!(
            request.current_persistence,
            SessionPersistenceSnapshot::Persistent(_)
        ) {
            let cwd = request
                .current_header
                .cwd()
                .ok()
                .flatten()
                .unwrap_or_else(|| self.config.cwd.clone());
            let (header_preset, _) = pi_plugin_workspace::parse_workspace_preset_metadata(
                request.current_header.metadata.as_deref(),
            );
            let current_preset = header_preset.or_else(|| self.config.workspace_preset.clone());
            let agent_dir = self.config.agent_dir.clone();
            let settings = self.settings.clone();
            let cwd_for_settings = cwd.clone();
            let custom_session_dir = tokio::task::spawn_blocking(move || {
                let settings_context = crate::host::workspace_settings_context(
                    &agent_dir,
                    &cwd_for_settings,
                    current_preset.as_deref(),
                    false,
                );
                let loaded = settings.load(&settings_context);
                crate::host::resolve_configured_session_dir(&loaded, &cwd_for_settings)
            })
            .await
            .map_err(|error| {
                SessionError::storage(format!("session allocation task failed: {error}"))
            })?;

            if let Some(dir) = custom_session_dir {
                let sync_policy = self.config.session_sync_policy;
                let (journal, session_id) = tokio::task::spawn_blocking(move || {
                    let target = JsonlSessionRepo::allocate_new_in_directory(&dir, &cwd)?;
                    let journal =
                        JsonlJournal::deferred_with_sync_policy(target.path, sync_policy)?;
                    Ok::<_, SessionError>((journal, target.id))
                })
                .await
                .map_err(|error| {
                    SessionError::storage(format!("session allocation task failed: {error}"))
                })??;
                allocated.persistence = SessionPersistenceConfig::Journal(Box::new(journal));
                allocated.session_id = Some(session_id);
                return Ok(allocated);
            }
        }
        if self.explicit_jsonl_persistence == Some(false) && self.session_repository().is_some() {
            return Ok(allocated);
        }
        if let SessionPersistenceSnapshot::Persistent(SessionLocation::File { path, .. }) =
            &request.current_persistence
            && let Some(parent_dir) = path
                .parent()
                .filter(|dir| !dir.as_os_str().is_empty())
                .map(std::path::Path::to_path_buf)
        {
            let cwd = request
                .current_header
                .cwd()
                .ok()
                .flatten()
                .unwrap_or_else(|| self.config.cwd.clone());
            let sync_policy = self.config.session_sync_policy;
            let (journal, session_id) = tokio::task::spawn_blocking(move || {
                let target = JsonlSessionRepo::allocate_new_in_directory(&parent_dir, &cwd)?;
                let journal = JsonlJournal::deferred_with_sync_policy(target.path, sync_policy)?;
                Ok::<_, SessionError>((journal, target.id))
            })
            .await
            .map_err(|error| {
                SessionError::storage(format!("session allocation task failed: {error}"))
            })??;
            allocated.persistence = SessionPersistenceConfig::Journal(Box::new(journal));
            allocated.session_id = Some(session_id);
        }
        Ok(allocated)
    }

    #[allow(clippy::too_many_arguments)]
    async fn prepare_javascript_generation(
        &self,
        config: &Config,
        settings_context: &SettingsContext,
        settings: &mut GenerationSettings,
        project_trusted: bool,
        reloading: bool,
        runtime_scope: LiveRuntimeScopeId,
        execution_origin: pi_plugin::SessionExecutionOrigin,
    ) -> Result<PreparedJavaScriptPhase, SessionError> {
        let js_packages = JsPackageManager::with_settings_context(
            config.javascript_resolve_request(project_trusted),
            self.settings.clone(),
            settings_context.clone(),
        );
        // Native-only frontends must not silently omit extensions or install
        // packages before discovering that they cannot execute their code.
        if self.js_plugin_host.is_none() && js_packages.requires_javascript_host() {
            if self.daemon_native_only {
                if !self.js_fallback_warned.swap(true, Ordering::AcqRel) {
                    settings.diagnostics.push(ResourceDiagnostic::for_source(
                        DiagnosticKind::Warning,
                        "daemon-native-only",
                        "JavaScript extensions are configured, but the native daemon does not embed a JavaScript host; skipping JavaScript extensions",
                    ));
                }
                let mut explicit_api_keys = BTreeMap::new();
                if let Some(key) = config
                    .api_key
                    .as_deref()
                    .map(str::trim)
                    .filter(|key| !key.is_empty())
                {
                    explicit_api_keys
                        .insert(pi_core::ProviderId::new(&config.provider), key.to_string());
                }
                return Ok(PreparedJavaScriptPhase {
                    generation: None,
                    extension_labels: Vec::new(),
                    extension_mcp_servers: Vec::new(),
                    dynamic_mcp_candidate: None,
                    dynamic_provider_candidate: None,
                    oauth_sources: BTreeMap::new(),
                    explicit_api_keys,
                });
            }
            return Err(SessionError::Runtime(
                "JavaScript extensions require a JavaScript host; this frontend is native-only"
                    .to_string(),
            ));
        }
        let js_resolution = js_packages
            .resolve()
            .await
            .map_err(|error| SessionError::Runtime(error.to_string()))?;
        settings
            .skill_paths
            .extend(js_resolution.skill_paths.iter().cloned());
        settings
            .js_skill_resources
            .extend(js_resolution.skill_resources.iter().cloned());
        settings
            .prompt_paths
            .extend(js_resolution.prompt_paths.iter().cloned());
        settings
            .js_prompt_resources
            .extend(js_resolution.prompt_resources.iter().cloned());
        settings
            .theme_paths
            .extend(js_resolution.theme_paths.iter().cloned());

        // Extension-owned MCP registrations are generation contributions, so JavaScript loading
        // must finish before the candidate MCP inventory is prepared. Runtime mutations are replayed
        // into the newly loaded extension registry before its manifest crosses the native boundary.
        let extension_paths = js_resolution
            .extension_paths
            .iter()
            .map(|path| path.display().to_string())
            .collect::<Vec<_>>();
        let dynamic_mcp_candidate = self
            .js_plugin_host
            .as_ref()
            .map(|_| self.dynamic_mcp.candidate(runtime_scope, &extension_paths));

        let mut explicit_api_keys = BTreeMap::new();
        if let Some(key) = config
            .api_key
            .as_deref()
            .map(str::trim)
            .filter(|key| !key.is_empty())
        {
            explicit_api_keys.insert(pi_core::ProviderId::new(&config.provider), key.to_string());
        }

        let Some(host) = &self.js_plugin_host else {
            return Ok(PreparedJavaScriptPhase {
                generation: None,
                extension_labels: Vec::new(),
                extension_mcp_servers: Vec::new(),
                dynamic_mcp_candidate,
                dynamic_provider_candidate: None,
                oauth_sources: BTreeMap::new(),
                explicit_api_keys,
            });
        };

        let workspace_json = config
            .workspace
            .as_ref()
            .map(|workspace| serde_json::to_value(workspace.spec()))
            .transpose()
            .map_err(|error| SessionError::Runtime(error.to_string()))?;
        let manifest = host
            .prepare_generation(JsGenerationRequest {
                project_trusted,
                agent_dir: config.agent_dir.display().to_string(),
                extension_paths: extension_paths.clone(),
                output_pad: settings.values.output_pad,
                show_images: settings.values.terminal.show_images,
                mode: match execution_origin {
                    pi_plugin::SessionExecutionOrigin::User => self.presentation_mode,
                    pi_plugin::SessionExecutionOrigin::Subagent => PresentationMode::Print,
                },
                cwd: config.cwd.display().to_string(),
                workspace: workspace_json,
                flag_values: config.extension_flag_values.clone(),
                mcp_server_mutations: dynamic_mcp_candidate
                    .as_ref()
                    .map(|candidate| {
                        candidate
                            .mutations()
                            .iter()
                            .map(|mutation| match mutation {
                                pi_plugin_mcp::McpServerOverlayMutation::Register {
                                    extension_path,
                                    name,
                                    config,
                                } => pi_js_plugin::JsMcpServerMutation::Register {
                                    extension_path: extension_path.clone(),
                                    name: name.clone(),
                                    config: config.clone(),
                                },
                                pi_plugin_mcp::McpServerOverlayMutation::Unregister {
                                    extension_path,
                                    name,
                                } => pi_js_plugin::JsMcpServerMutation::Unregister {
                                    extension_path: extension_path.clone(),
                                    name: name.clone(),
                                },
                            })
                            .collect()
                    })
                    .unwrap_or_default(),
                mcp_servers_changed: dynamic_mcp_candidate
                    .as_ref()
                    .is_some_and(DynamicMcpCandidate::has_changes),
                reason: if reloading {
                    JsResourceDiscoverReason::Reload
                } else {
                    JsResourceDiscoverReason::Startup
                },
                offline: config.offline,
                settings: settings.js_effective_settings(),
            })
            .await
            .map_err(|error| SessionError::Runtime(error.to_string()))?;

        let failed_load_paths: std::collections::HashSet<&str> = manifest
            .diagnostics
            .iter()
            .filter(|diagnostic| {
                diagnostic.feature == "load"
                    && diagnostic.status == pi_js_plugin::JsExtensionSupportStatus::Error
            })
            .map(|diagnostic| diagnostic.path.as_str())
            .collect();
        let loaded_identities: Vec<_> = extension_paths
            .iter()
            .zip(&js_resolution.extension_identities)
            .filter(|(path, _)| !failed_load_paths.contains(path.as_str()))
            .map(|(_, identity)| identity.clone())
            .collect();
        let extension_labels = javascript_inventory_labels(&loaded_identities);

        settings.skill_paths.extend(
            manifest
                .discovered_resources
                .skill_paths
                .iter()
                .map(PathBuf::from),
        );
        settings.extension_skill_paths.extend(
            manifest
                .discovered_resources
                .skill_paths
                .iter()
                .map(PathBuf::from),
        );
        settings.prompt_paths.extend(
            manifest
                .discovered_resources
                .prompt_paths
                .iter()
                .map(PathBuf::from),
        );
        settings.extension_prompt_paths.extend(
            manifest
                .discovered_resources
                .prompt_paths
                .iter()
                .map(PathBuf::from),
        );
        settings.theme_paths.extend(
            manifest
                .discovered_resources
                .theme_paths
                .iter()
                .map(PathBuf::from),
        );
        for diagnostic in &manifest.diagnostics {
            let path = (!diagnostic.path.is_empty()).then(|| PathBuf::from(&diagnostic.path));
            settings.diagnostics.push(ResourceDiagnostic {
                kind: DiagnosticKind::Warning,
                message: diagnostic.message.clone(),
                path,
                source: Some("extension".to_string()),
            });
        }

        let extension_mcp_servers = manifest
            .mcp_server_registrations
            .iter()
            .map(|registration| {
                pi_plugin_mcp::McpExtensionServerDefinition::new(
                    registration.name.clone(),
                    registration.config.clone(),
                    registration.path.clone(),
                )
            })
            .collect::<Vec<_>>();

        // Materialize the JavaScript generation now so every later preparation failure drops its
        // lease and retires the host generation instead of leaking callbacks.
        let generation = JsPluginGeneration::prepare_with_host(manifest, Arc::clone(host))
            .map_err(|error| SessionError::Runtime(error.to_string()))?;
        let seeds = generation
            .provider_registrations()
            .iter()
            .map(|registration| {
                if registration.stream_simple_callback_id.is_some() {
                    DynamicProviderSeed::suppressed(&registration.name)
                } else {
                    DynamicProviderSeed::registered(&registration.name, registration.config.clone())
                }
            })
            .collect::<Vec<_>>();
        let mut candidate = self
            .dynamic_providers
            .candidate(&seeds)
            .map_err(SessionError::Runtime)?;
        let mut oauth_sources = BTreeMap::new();
        let callback_client = generation.provider_callback_client();
        for registration in generation.provider_registrations() {
            let provider_id = pi_core::ProviderId::new(&registration.name);
            if let Some(key) = registration
                .config
                .get("apiKey")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|key| !key.is_empty())
            {
                explicit_api_keys.insert(provider_id.clone(), key.to_string());
            }
            if let Some(oauth) = &registration.oauth {
                let source = Arc::new(JsOAuthCredentialSource {
                    agent_dir: config.agent_dir.clone(),
                    provider: registration.name.clone(),
                    client: callback_client.clone(),
                    oauth: oauth.clone(),
                });
                let available = read_stored_credential(&config.agent_dir, &registration.name)
                    .ok()
                    .flatten()
                    .is_some_and(|cred| cred.is_oauth() && cred.secret().is_some());
                generation.set_provider_credential_resolver(
                    provider_id.clone(),
                    source.clone(),
                    available,
                );
                candidate.set_oauth_source(provider_id.clone(), source.clone(), available);
                oauth_sources.insert(provider_id, source);
            }
        }

        Ok(PreparedJavaScriptPhase {
            generation: Some(generation),
            extension_labels,
            extension_mcp_servers,
            dynamic_mcp_candidate,
            dynamic_provider_candidate: Some(candidate),
            oauth_sources,
            explicit_api_keys,
        })
    }

    fn build_plugin_context(
        &self,
        config: &Config,
        settings: &GenerationSettings,
        runtime_scope: LiveRuntimeScopeId,
        execution_origin: pi_plugin::SessionExecutionOrigin,
        oauth_sources: BTreeMap<pi_core::ProviderId, Arc<JsOAuthCredentialSource>>,
        explicit_api_keys: BTreeMap<pi_core::ProviderId, String>,
    ) -> Arc<PiPluginContext> {
        let mutation_access: Arc<dyn PluginProviderMutationAccess> =
            Arc::new(self.dynamic_providers.clone());
        let mcp_mutation_access: Arc<dyn PluginMcpMutationAccess> =
            self.dynamic_mcp.scoped_access(runtime_scope);
        let presentation_mode = match execution_origin {
            pi_plugin::SessionExecutionOrigin::User => self.presentation_mode,
            pi_plugin::SessionExecutionOrigin::Subagent => PresentationMode::Print,
        };
        let plugin_context =
            PiPluginContext::new(presentation_mode, self.plugin_context_binding.clone())
                .with_model_scope(settings.values.enabled_models.clone().unwrap_or_default())
                .with_provider_mutations(mutation_access)
                .with_provider_auth(Arc::new(CodingProviderAuthAccess {
                    agent_dir: config.agent_dir.clone(),
                    oauth_sources,
                    explicit_api_keys,
                }))
                .with_mcp_mutations(mcp_mutation_access);
        let plugin_context = match (execution_origin, &self.plugin_ui_bridge) {
            (pi_plugin::SessionExecutionOrigin::User, Some(bridge)) => {
                plugin_context.with_ui_bridge(Arc::clone(bridge))
            }
            _ => plugin_context,
        };
        Arc::new(plugin_context)
    }
}

fn prepare_telemetry(
    config: &Config,
) -> (
    Option<bool>,
    Option<Arc<pi_telemetry::GatedTelemetrySink>>,
    pi_telemetry::TelemetryContext,
) {
    let telemetry_override = pi_telemetry::env_telemetry_log_override();
    let telemetry_gate = (telemetry_override != Some(false)).then(|| {
        let recorder = Arc::new(pi_telemetry::FlightRecorderSink::new(
            pi_telemetry::FlightRecorderConfig::new(config.agent_dir.join("logs")),
        ));
        pi_telemetry::GatedTelemetrySink::new(recorder, telemetry_override == Some(true))
    });
    let telemetry_context =
        telemetry_gate
            .as_ref()
            .map_or_else(pi_telemetry::TelemetryContext::noop, |gate| {
                let sink: Arc<dyn pi_telemetry::TelemetrySink> = Arc::clone(gate) as _;
                pi_telemetry::TelemetryContext::new(sink)
            });
    (telemetry_override, telemetry_gate, telemetry_context)
}
