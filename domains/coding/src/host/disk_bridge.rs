//! Coding's imperative disk shell: loads `models.json`, `models-store.json`, `~/.codex`,
//! `auth.json`, `workspaces.json`, and `.pi/mcp.json` from disk and feeds
//! pure values/traits into the SDK.

use pi_provider_core::ProviderFrozenRegistriesExt;
use pi_provider_core::ProviderRegistriesBuilderExt;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::SystemTime;

use pi::provider::{CredentialRepository, process_env_lookup};
use pi::providers::catalog::{BuiltinProviderSet, ProviderCatalogConfig};
use pi::runtime::{DiagnosticKind, ResourceDiagnostic};
use pi::session::{
    LiveRuntimeScopeId, RestoredSessionConfiguration, SessionError, SessionGenerationOverlay,
};
use pi_mcp::{McpClientAuth, McpOAuthCredentialStore};
use pi_plugin_mcp::{
    McpSessionCache, McpToolSelectionBinding, PreparedMcpSessionGeneration, build_mcp_client_auth,
    filtered_restored_mcp_selection, supervise_mcp_library,
};
use pi_plugin_workspace::{
    NamedWorkspacePreset, WORKSPACES_FILE_NAME, WORKSPACES_SCHEMA_FILE_NAME, WorkspaceConfig,
    WorkspaceContextFile, WorkspacePlugin, WorkspaceRootEntry, WorkspacesDocument,
    build_workspace_spec, load_preset_settings, resolve_preset_cwd, resolve_preset_instructions,
    workspace_preset_metadata, workspaces_json_schema,
};
use pi_settings::SettingsValues;
use pi_wire_openai::CodexCredentials;

use crate::auth::FileCredentialRepository;
use crate::host::settings::{codex_transport_options, provider_transport_config};
use crate::{Config, expand_tilde_path};

/// Loads `<agent_dir>` disk files and ambient host environment into a programmable
/// [`ProviderCatalogConfig`], optionally reusing a cached [`pi::provider::HttpTransport`].
pub(crate) fn load_provider_catalog_config(
    config: &Config,
    settings: &SettingsValues,
    shared_transport: Option<Arc<dyn pi::provider::HttpTransport>>,
) -> ProviderCatalogConfig {
    load_provider_catalog_config_with_codex(
        config,
        settings,
        shared_transport,
        CodexCredentials::discover(),
    )
}

pub(crate) fn load_provider_catalog_config_with_codex(
    config: &Config,
    settings: &SettingsValues,
    shared_transport: Option<Arc<dyn pi::provider::HttpTransport>>,
    codex_credentials: CodexCredentials,
) -> ProviderCatalogConfig {
    let env_lookup = process_env_lookup();
    let transport_config = provider_transport_config(settings).with_env_overrides(&env_lookup);
    let mut catalog = ProviderCatalogConfig::new(FileCredentialRepository::new(&config.agent_dir))
        .with_ambient_host_environment(env_lookup)
        .with_primary_provider(config.provider.clone())
        .with_primary_base_url(config.base_url.clone())
        .with_primary_api_key(config.api_key.clone())
        .with_codex_credentials(codex_credentials)
        .with_transport_config(transport_config)
        .with_codex_transport_options(codex_transport_options(settings))
        .with_http_proxy(settings.http_proxy.clone())
        .with_offline(config.offline);

    if let Some(transport) = shared_transport {
        catalog = catalog.with_shared_transport(transport);
    }

    let writer_dir = config.agent_dir.clone();
    catalog = catalog.with_radius_cache_writer(Arc::new(move |provider_id, models| {
        let dir = writer_dir.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn_blocking(move || {
                let _ = pi_provider_catalog::gateways::radius::write_models_store_all_models(
                    &dir,
                    &provider_id,
                    &models,
                );
            });
        } else {
            let _ = pi_provider_catalog::gateways::radius::write_models_store_all_models(
                &dir,
                &provider_id,
                &models,
            );
        }
    }));

    let models_path = config.agent_dir.join("models.json");
    match std::fs::read_to_string(&models_path) {
        Ok(content) => {
            catalog = catalog
                .with_models_document(models_path.display().to_string(), content)
                .with_allow_command_values(true);
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            catalog = catalog.with_models_read_error(format!(
                "failed to read models.json at {}: {error}",
                models_path.display()
            ));
        }
    }

    catalog.with_radius_cached_all_models(load_radius_models_cache(&config.agent_dir))
}

/// Persists any live-refreshed Radius catalogs back into `<agent_dir>/models-store.json`.
pub(crate) fn persist_refreshed_catalog_caches(agent_dir: &Path, builtins: &BuiltinProviderSet) {
    if !builtins.refreshed_radius_all_models().is_empty() {
        for (provider_id, models) in builtins.refreshed_radius_all_models() {
            let _ = pi_provider_catalog::gateways::radius::write_models_store_all_models(
                agent_dir,
                provider_id,
                models,
            );
        }
        return;
    }
    for (provider_id, models) in builtins.refreshed_radius_models() {
        let _ = pi_provider_catalog::gateways::radius::write_models_store_chat_models(
            agent_dir,
            provider_id,
            models,
        );
    }
}

struct OfflineNoopTransport;

#[async_trait::async_trait]
impl pi::provider::HttpTransport for OfflineNoopTransport {
    async fn post_json(
        &self,
        _url: &str,
        _headers: &BTreeMap<String, String>,
        _body: &Arc<serde_json::value::RawValue>,
        _signal: pi_core::AbortSignal,
    ) -> Result<pi::provider::HttpResponse, pi::provider::TransportError> {
        Err(pi::provider::TransportError::Request(
            "network transport disabled in offline catalog".to_owned(),
        ))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ModelsJsonStamp {
    len: u64,
    modified: Option<SystemTime>,
    #[cfg(unix)]
    ino: u64,
}

impl ModelsJsonStamp {
    fn from_metadata(meta: &std::fs::Metadata) -> Self {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Self {
                len: meta.len(),
                modified: meta.modified().ok(),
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

type RadiusGatewayDiskCache = HashMap<PathBuf, (Option<ModelsJsonStamp>, BTreeMap<String, String>)>;

pub(crate) fn configured_radius_gateways_on_disk(agent_dir: &Path) -> BTreeMap<String, String> {
    static CACHE: OnceLock<Mutex<RadiusGatewayDiskCache>> = OnceLock::new();
    let models_path = agent_dir.join("models.json");
    let stamp = std::fs::metadata(&models_path)
        .ok()
        .map(|meta| ModelsJsonStamp::from_metadata(&meta));
    let mut gateways = BTreeMap::from([(
        "radius".to_owned(),
        pi_provider_catalog::gateways::radius::radius_gateway_url(),
    )]);
    let Some(stamp) = stamp else {
        return gateways;
    };
    let cache = CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    {
        let guard = cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((cached_stamp, cached_extra)) = guard.get(&models_path)
            && *cached_stamp == Some(stamp)
        {
            gateways.extend(cached_extra.iter().map(|(k, v)| (k.clone(), v.clone())));
            return gateways;
        }
    }
    let mut extra = BTreeMap::new();
    if let Ok(models) = pi_provider_catalog::models::ModelsPlugin::load_with_transport(
        pi_provider_catalog::models::ModelsPluginOptions::for_agent_dir(agent_dir),
        Arc::new(OfflineNoopTransport),
    ) {
        for (id, _, base_url) in models.radius_oauth_providers() {
            extra.insert(
                id.to_string(),
                pi_provider_catalog::gateways::radius::gateway_from_base_url(&base_url),
            );
        }
    }
    {
        let mut guard = cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.len() >= 16 {
            guard.clear();
        }
        guard.insert(models_path, (Some(stamp), extra.clone()));
    }
    gateways.extend(extra);
    gateways
}

fn load_radius_models_cache(agent_dir: &Path) -> BTreeMap<String, Vec<pi_core::AnyModelSpec>> {
    pi_provider_catalog::gateways::radius::read_all_models_store_all_models(agent_dir)
}

/// Supplies Coding's durable `<agent_dir>/mcp-auth.json` store and `<agent_dir>/auth.json`
/// provider credentials to MCP generations and CLI management commands.
pub fn mcp_client_auth(agent_dir: &Path) -> McpClientAuth {
    let dir = agent_dir.to_path_buf();
    let credentials: Arc<dyn CredentialRepository> = FileCredentialRepository::new(agent_dir);
    let env_lookup = process_env_lookup();
    let transport = crate::host::settings::configured_transport_for_agent_dir(agent_dir).ok();
    build_mcp_client_auth(
        McpOAuthCredentialStore::new(agent_dir.join("mcp-auth.json")),
        Arc::new(move |provider| {
            let gateways = configured_radius_gateways_on_disk(&dir);
            pi_provider_catalog::builtin_credential_source_with_precedence_and_transport(
                credentials.clone(),
                &gateways,
                Some(env_lookup.clone()),
                provider,
                None,
                pi_provider_core::CredentialPrecedence::StoredFirst,
                transport.clone(),
            )
        }),
    )
}

pub(crate) struct CodingMcpInput<'a> {
    pub config: &'a Config,
    pub project_trusted: bool,
    pub has_js_host: bool,
    pub runtime_scope: LiveRuntimeScopeId,
    pub generation_overlay: &'a SessionGenerationOverlay,
    pub restored_configuration: Option<&'a RestoredSessionConfiguration>,
    pub extension_servers: Vec<pi_plugin_mcp::McpExtensionServerDefinition>,
    pub client_auth: &'a McpClientAuth,
    pub oauth_host: Option<&'a Arc<dyn pi_mcp::McpOAuthHost>>,
    pub session_cache: &'a McpSessionCache,
}

pub(crate) fn empty_prepared_mcp() -> PreparedMcpSessionGeneration {
    PreparedMcpSessionGeneration {
        plugin: None,
        freshness: None,
        tool_selection: BTreeMap::new(),
        selection_binding: McpToolSelectionBinding::default(),
    }
}

pub(crate) async fn prepare_coding_mcp(
    input: CodingMcpInput<'_>,
) -> Result<PreparedMcpSessionGeneration, SessionError> {
    let selection_binding = McpToolSelectionBinding::default();
    let mut extension_servers = input.extension_servers;
    for ephemeral in &input.config.ephemeral_mcp_servers {
        let raw = serde_json::value::RawValue::from_string(ephemeral.config_json.clone()).map_err(
            |err| {
                SessionError::Runtime(format!(
                    "Invalid ephemeral MCP server `{}` JSON: {err}",
                    ephemeral.name
                ))
            },
        )?;
        extension_servers.retain(|existing| existing.name != ephemeral.name);
        extension_servers.push(pi_plugin_mcp::McpExtensionServerDefinition {
            name: ephemeral.name.clone(),
            config: Arc::from(raw),
            source: PathBuf::from("<ephemeral-mcp>"),
        });
    }

    let register_mcp_management = input.config.load_mcp_config || !extension_servers.is_empty();

    if !input.config.load_mcp_config && !input.has_js_host && extension_servers.is_empty() {
        return Ok(PreparedMcpSessionGeneration {
            plugin: None,
            freshness: None,
            tool_selection: BTreeMap::new(),
            selection_binding,
        });
    }

    let (selected, candidates) =
        filtered_restored_mcp_selection(input.restored_configuration, input.generation_overlay);

    let credentials: Arc<dyn CredentialRepository> =
        FileCredentialRepository::new(&input.config.agent_dir);

    let mut library = pi_plugin_mcp::McpLibrary::new(
        &input.config.agent_dir,
        Some(&input.config.cwd),
        input.project_trusted,
    )
    .with_tool_search_registration(false)
    .with_command_values(true)
    .with_configured_servers(input.config.load_mcp_config)
    .with_management_registration(register_mcp_management)
    .with_client_auth(input.client_auth.clone())
    .with_preserved_tool_selection(selected)
    .with_tool_selection_candidates(candidates)
    .with_tool_selection_reader(selection_binding.reader())
    .with_extension_servers(extension_servers)
    .map_err(SessionError::Runtime)?;

    if let Some(host) = input.oauth_host {
        library = library.with_oauth_host(host.clone());
    }

    supervise_mcp_library(
        library,
        credentials,
        input.runtime_scope,
        selection_binding,
        input.session_cache,
    )
    .await
}

/// Subdirectory under `<agent_dir>` containing local JSON Schema files for configuration editors.
pub const AGENT_SCHEMAS_DIR_NAME: &str = "schemas";

fn cached_agent_schemas() -> &'static [(&'static str, String); 2] {
    static SCHEMAS: std::sync::OnceLock<[(&'static str, String); 2]> = std::sync::OnceLock::new();
    SCHEMAS.get_or_init(|| {
        let render = |schema: &serde_json::Value| {
            let mut rendered =
                serde_json::to_string_pretty(schema).expect("built-in JSON schema must serialize");
            rendered.push('\n');
            rendered
        };
        [
            (
                pi_settings::SETTINGS_SCHEMA_FILE_NAME,
                render(&pi_settings::settings_json_schema()),
            ),
            (
                WORKSPACES_SCHEMA_FILE_NAME,
                render(&workspaces_json_schema()),
            ),
        ]
    })
}

/// Schedules [`sync_agent_schemas`] once per `<agent_dir>` per process on a background
/// blocking worker so startup never blocks on schema JSON serialization or disk reads.
pub fn spawn_sync_agent_schemas(agent_dir: PathBuf) {
    static SYNCED_DIRS: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();
    let inserted = SYNCED_DIRS
        .get_or_init(|| Mutex::new(HashSet::new()))
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(agent_dir.clone());
    if !inserted {
        return;
    }
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn_blocking(move || {
            let _ = sync_agent_schemas(&agent_dir);
        });
    } else {
        let _ = sync_agent_schemas(&agent_dir);
    }
}

/// Idempotently materializes `<agent_dir>/schemas/{settings,workspaces}.schema.json`
/// so `<agent_dir>/settings.json`, `<cwd>/.pi/settings.json`, and `<agent_dir>/workspaces.json`
/// can reference local `$schema` paths offline.
pub fn sync_agent_schemas(agent_dir: &Path) -> std::io::Result<()> {
    let schemas_dir = agent_dir.join(AGENT_SCHEMAS_DIR_NAME);
    std::fs::create_dir_all(&schemas_dir)?;
    for (filename, rendered) in cached_agent_schemas() {
        let path = schemas_dir.join(filename);
        let unchanged = std::fs::read_to_string(&path)
            .ok()
            .is_some_and(|existing| existing == *rendered);
        if !unchanged {
            std::fs::write(&path, rendered)?;
        }
    }
    Ok(())
}

/// Resolves the canonical workspace preset name (expanding `"default"`) and primary `cwd`
/// from `<agent_dir>/workspaces.json`.
pub fn resolve_workspace_preset(
    agent_dir: &Path,
    preset_name: &str,
) -> Result<(String, PathBuf), String> {
    let path = agent_dir.join(WORKSPACES_FILE_NAME);
    let document = WorkspacesDocument::load_file(&path)
        .map_err(|error| format!("{} ({error})", path.display()))?
        .ok_or_else(|| {
            format!(
                "workspace '{preset_name}' requested, but {} does not exist",
                path.display()
            )
        })?;
    let preset = document
        .resolve(preset_name)
        .map_err(|error| format!("{} ({error})", path.display()))?;
    let cwd = resolve_preset_cwd(preset, agent_dir).map_err(|error| error.to_string())?;
    Ok((preset.name.clone(), cwd))
}

/// Resolves the canonical workspace preset name (expanding `"default"`) from `<agent_dir>/workspaces.json`.
pub fn resolve_workspace_preset_name(
    agent_dir: &Path,
    preset_name: &str,
) -> Result<String, String> {
    let path = agent_dir.join(WORKSPACES_FILE_NAME);
    let document = WorkspacesDocument::load_file(&path)
        .map_err(|error| format!("{} ({error})", path.display()))?
        .ok_or_else(|| {
            format!(
                "workspace '{preset_name}' requested, but {} does not exist",
                path.display()
            )
        })?;
    let preset = document
        .resolve(preset_name)
        .map_err(|error| format!("{} ({error})", path.display()))?;
    Ok(preset.name.clone())
}

/// Resolves the canonical primary `cwd` of a named workspace in `<agent_dir>/workspaces.json`.
pub fn resolve_workspace_preset_cwd(
    agent_dir: &Path,
    preset_name: &str,
) -> Result<PathBuf, String> {
    resolve_workspace_preset(agent_dir, preset_name).map(|(_, cwd)| cwd)
}

/// Resolves the effective configured custom `sessionDir` (if any) from a settings snapshot:
/// workspace preset `settings.sessionDir` (relative paths resolved against `cwd`) takes priority
/// over global `settings.json` `sessionDir`.
pub fn resolve_configured_session_dir(
    snapshot: &pi_settings::SettingsSnapshot,
    cwd: &Path,
) -> Option<PathBuf> {
    if let Some(raw) = snapshot
        .workspace()
        .session_dir
        .as_deref()
        .map(str::trim)
        .filter(|path| !path.is_empty())
    {
        let expanded = expand_tilde_path(raw);
        return Some(if expanded.is_absolute() {
            expanded
        } else {
            cwd.join(expanded)
        });
    }
    snapshot
        .global()
        .session_dir
        .as_deref()
        .map(str::trim)
        .filter(|path| !path.is_empty())
        .map(expand_tilde_path)
}

/// Builds a [`pi_settings::SettingsContext`] including any inline `settings` overlay
/// from `workspace_preset` in `<agent_dir>/workspaces.json`.
pub fn workspace_settings_context(
    agent_dir: &Path,
    cwd: &Path,
    workspace_preset: Option<&str>,
    project_trusted: bool,
) -> pi_settings::SettingsContext {
    let context = pi_settings::SettingsContext::new(cwd, project_trusted);
    let Some(preset_name) = workspace_preset
        .map(str::trim)
        .filter(|name| !name.is_empty())
    else {
        return context;
    };
    match load_preset_settings(agent_dir, preset_name) {
        Ok(Some(loaded)) => context.with_workspace_overlay(loaded.path, loaded.settings),
        Ok(None) | Err(_) => context
            .with_workspace_overlay(agent_dir.join(WORKSPACES_FILE_NAME), serde_json::Map::new()),
    }
}

#[derive(Debug, Clone)]
pub struct ResolvedCodingWorkspace {
    pub spec: pi_workspace::WorkspaceSpec,
    pub confine_to_roots: bool,
    pub preset_confine_to_roots: bool,
    pub preset_settings: Option<pi_settings::WorkspaceSettingsOverlay>,
    pub active_workspace_name: Option<String>,
    pub active_workspace_description: Option<String>,
    pub workspace_instructions: Option<WorkspaceContextFile>,
    pub workspaces_file: Option<PathBuf>,
    pub configured_workspaces: Vec<NamedWorkspacePreset>,
    pub diagnostics: Vec<ResourceDiagnostic>,
}

impl ResolvedCodingWorkspace {
    pub fn into_plugin(self) -> WorkspacePlugin {
        let active_workspace_settings = self
            .preset_settings
            .as_ref()
            .map(|overlay| overlay.settings.clone());
        WorkspacePlugin::from_config(WorkspaceConfig {
            workspace: Some(self.spec),
            confine_to_roots: self.confine_to_roots,
            lazy_root_context_files: true,
            register_command: true,
            active_workspace_name: self.active_workspace_name,
            active_workspace_description: self.active_workspace_description,
            workspace_instructions: self.workspace_instructions,
            active_workspace_settings,
            workspaces_file: self.workspaces_file,
            configured_workspaces: self.configured_workspaces,
            ..WorkspaceConfig::default()
        })
    }

    /// Builds the generation [`pi_settings::SettingsContext`] including any inline preset `settings`.
    pub fn settings_context(&self, project_trusted: bool) -> pi_settings::SettingsContext {
        pi_settings::SettingsContext::new(self.spec.cwd(), project_trusted)
            .with_optional_workspace_overlay(self.preset_settings.clone())
    }

    /// Returns session header metadata recording the selected workspace preset, when active.
    pub fn session_metadata(&self) -> Option<serde_json::Map<String, serde_json::Value>> {
        let name = self.active_workspace_name.as_deref()?;
        Some(workspace_preset_metadata(
            name,
            self.preset_confine_to_roots,
        ))
    }
}

/// Loads `<agent_dir>/workspaces.json`, saved session roots,
/// and CLI `--add-dir` paths into a pure [`ResolvedCodingWorkspace`].
pub fn load_coding_workspace(config: &Config) -> Result<ResolvedCodingWorkspace, String> {
    load_coding_workspace_for_generation(config, true, false)
}

pub(crate) fn load_coding_workspace_for_generation(
    config: &Config,
    strict_preset: bool,
    saved_confine: bool,
) -> Result<ResolvedCodingWorkspace, String> {
    let mut diagnostics = Vec::new();
    let mut entries = Vec::new();
    let mut confine_to_roots = false;
    let mut preset_confine_to_roots = false;
    let mut preset_settings = None;
    let mut active_workspace_name = None;
    let mut active_workspace_description = None;
    let mut workspace_instructions = None;
    let mut workspaces_file = None;
    let mut configured_workspaces = Vec::new();

    if let Some(saved) = &config.workspace {
        for root in saved.roots() {
            if root.id != *saved.spec().primary_root_id() {
                let mut entry = WorkspaceRootEntry::new(root.name.clone(), root.path.clone());
                if let Some(description) = &root.description {
                    entry = entry.with_description(description.clone());
                }
                entries.push(entry);
            }
        }
    }

    if config.load_workspace_config {
        let global_path = config.agent_dir.join(WORKSPACES_FILE_NAME);
        workspaces_file = Some(global_path.clone());
        let requested_preset = config
            .workspace_preset
            .as_deref()
            .map(str::trim)
            .filter(|name| !name.is_empty());

        match WorkspacesDocument::load_file(&global_path) {
            Ok(Some(doc)) => {
                configured_workspaces = doc.workspaces().to_vec();
                if let Some(preset_name) = requested_preset {
                    match doc.resolve(preset_name) {
                        Ok(preset) => {
                            active_workspace_name = Some(preset.name.clone());
                            active_workspace_description = preset.description.clone();
                            let (resolved_instructions, instructions_warning) =
                                resolve_preset_instructions(preset, &config.agent_dir);
                            workspace_instructions = resolved_instructions;
                            if let Some((path, message)) = instructions_warning {
                                diagnostics.push(ResourceDiagnostic::for_path(
                                    DiagnosticKind::Warning,
                                    path,
                                    format!("failed to read workspace instructionsFile: {message}"),
                                ));
                            }
                            let preset_base = {
                                let expanded = expand_tilde_path(&preset.cwd.to_string_lossy());
                                if expanded.is_absolute() {
                                    expanded
                                } else {
                                    config.agent_dir.join(expanded)
                                }
                            };
                            preset_confine_to_roots = preset.confine_to_roots;
                            confine_to_roots |= preset.confine_to_roots;
                            preset_settings = Some(pi_settings::WorkspaceSettingsOverlay::new(
                                global_path.clone(),
                                preset.settings.clone().unwrap_or_default(),
                            ));
                            for root in &preset.roots {
                                let expanded = expand_tilde_path(&root.path.to_string_lossy());
                                let resolved = if expanded.is_absolute() {
                                    expanded
                                } else {
                                    preset_base.join(expanded)
                                };
                                entries.push(WorkspaceRootEntry {
                                    name: root.name.clone(),
                                    path: resolved,
                                    description: root.description.clone(),
                                });
                            }
                        }
                        Err(error) => {
                            if strict_preset {
                                return Err(format!("{} ({error})", global_path.display()));
                            }
                            preset_confine_to_roots = saved_confine;
                            confine_to_roots |= saved_confine;
                            preset_settings = Some(pi_settings::WorkspaceSettingsOverlay::new(
                                global_path.clone(),
                                serde_json::Map::new(),
                            ));
                            diagnostics.push(ResourceDiagnostic::for_path(
                                DiagnosticKind::Warning,
                                global_path.clone(),
                                error.to_string(),
                            ));
                        }
                    }
                }
            }
            Ok(None) => {
                if let Some(preset_name) = requested_preset {
                    if strict_preset {
                        return Err(format!(
                            "workspace '{preset_name}' requested, but {} does not exist",
                            global_path.display()
                        ));
                    }
                    preset_confine_to_roots = saved_confine;
                    confine_to_roots |= saved_confine;
                    preset_settings = Some(pi_settings::WorkspaceSettingsOverlay::new(
                        global_path.clone(),
                        serde_json::Map::new(),
                    ));
                    diagnostics.push(ResourceDiagnostic::for_path(
                        DiagnosticKind::Warning,
                        global_path.clone(),
                        format!(
                            "workspace '{preset_name}' not found because {} does not exist; retaining saved workspace",
                            global_path.display()
                        ),
                    ));
                }
            }
            Err(error) => {
                if requested_preset.is_some() && strict_preset {
                    return Err(format!("{} ({error})", global_path.display()));
                }
                if requested_preset.is_some() {
                    preset_confine_to_roots = saved_confine;
                    confine_to_roots |= saved_confine;
                    preset_settings = Some(pi_settings::WorkspaceSettingsOverlay::new(
                        global_path.clone(),
                        serde_json::Map::new(),
                    ));
                }
                diagnostics.push(ResourceDiagnostic::for_path(
                    DiagnosticKind::Warning,
                    global_path.clone(),
                    error.to_string(),
                ));
            }
        }
    }

    for additional in &config.additional_dirs {
        let expanded = expand_tilde_path(&additional.to_string_lossy());
        let resolved = if expanded.is_absolute() {
            expanded
        } else {
            config.cwd.join(expanded)
        };
        entries.push(WorkspaceRootEntry::from_path(resolved));
    }

    let spec = build_workspace_spec(&config.cwd, &entries).map_err(|error| error.to_string())?;
    Ok(ResolvedCodingWorkspace {
        spec,
        confine_to_roots,
        preset_confine_to_roots,
        preset_settings,
        active_workspace_name,
        active_workspace_description,
        workspace_instructions,
        workspaces_file,
        configured_workspaces,
        diagnostics,
    })
}

/// One available chat model discovered in the offline local catalog snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OfflineModelCatalogEntry {
    pub provider: String,
    pub id: String,
    pub name: String,
    pub context_window: u64,
    pub reasoning: bool,
}

impl OfflineModelCatalogEntry {
    pub fn full_id(&self) -> String {
        format!("{}/{}", self.provider, self.id)
    }
}

/// Lightweight, zero-network, zero-MCP model catalog snapshot loaded from local disk state.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OfflineModelCatalogSnapshot {
    pub entries: Vec<OfflineModelCatalogEntry>,
    pub scoped_models: Vec<String>,
    pub default_provider: Option<String>,
    pub default_model: Option<String>,
    pub diagnostics: Vec<String>,
}

/// Full offline `ModelSpec` catalog + resolved settings defaults for zero-agent `model/list`.
#[derive(Debug, Clone, Default)]
pub(crate) struct OfflineModelCatalogSpecs {
    pub models: Vec<pi_core::ModelSpec>,
    pub scoped_models: Vec<String>,
    pub default_provider: Option<String>,
    pub default_model: Option<String>,
    pub default_thinking_level: Option<String>,
    pub default_permission_mode: Option<String>,
    pub diagnostics: Vec<String>,
}

impl OfflineModelCatalogSnapshot {
    pub fn contains_model(&self, provider: &str, model_id: &str) -> bool {
        self.entries
            .iter()
            .any(|entry| entry.provider == provider && entry.id == model_id)
    }
}

/// Loads available models, resolved `enabledModels` (`scoped_models`), and default model
/// selection purely offline without starting MCP servers or making HTTP catalog requests.
pub fn load_offline_model_catalog(config: &Config) -> OfflineModelCatalogSnapshot {
    let specs = load_offline_model_catalog_specs(config);
    let entries = specs
        .models
        .into_iter()
        .map(|spec| OfflineModelCatalogEntry {
            provider: spec.provider.to_string(),
            id: spec.id.to_string(),
            name: spec.name,
            context_window: spec.context_window,
            reasoning: spec.reasoning,
        })
        .collect();
    OfflineModelCatalogSnapshot {
        entries,
        scoped_models: specs.scoped_models,
        default_provider: specs.default_provider,
        default_model: specs.default_model,
        diagnostics: specs.diagnostics,
    }
}

/// Loads full offline [`pi_core::ModelSpec`] entries and resolved default settings without
/// starting any Agent session, MCP servers, or HTTP catalog requests.
pub(crate) fn load_offline_model_catalog_specs(config: &Config) -> OfflineModelCatalogSpecs {
    let manager = pi_settings::SettingsManager::new(&config.agent_dir);
    let snapshot = manager.load(&config.settings_context(false));
    load_offline_model_catalog_specs_from_snapshot(config, &snapshot)
}

/// Loads full offline [`pi_core::ModelSpec`] entries reusing a pool-cached [`pi_settings::SettingsSnapshot`].
pub(crate) fn load_offline_model_catalog_specs_from_snapshot(
    config: &Config,
    snapshot: &pi_settings::SettingsSnapshot,
) -> OfflineModelCatalogSpecs {
    let settings = crate::host::settings::GenerationSettings::from_snapshot(config, snapshot);
    let mut diagnostics: Vec<String> = settings
        .diagnostics
        .iter()
        .map(|diag| diag.message.clone())
        .collect();
    let default_thinking_level = settings.values.default_thinking_level.map(|level| {
        format!(
            "{:?}",
            crate::host::settings::settings_thinking_level(None, Some(level))
        )
        .to_lowercase()
    });
    let default_permission_mode = settings.values.permissions.default_mode.clone();

    let catalog_config =
        load_provider_catalog_config(config, &settings.values, None).with_offline(true);
    if let Some(error) = &catalog_config.models_read_error {
        diagnostics.push(error.clone());
    }

    let offline_transport: Arc<dyn pi::provider::HttpTransport> = Arc::new(OfflineNoopTransport);
    let providers = match BuiltinProviderSet::prepare_with_overrides(
        &catalog_config,
        None,
        Some(Arc::clone(&offline_transport)),
    ) {
        Ok(providers) => providers,
        Err(error) => {
            diagnostics.push(error.to_string());
            return OfflineModelCatalogSpecs {
                default_provider: settings.values.default_provider.clone(),
                default_model: settings.values.default_model.clone(),
                default_thinking_level,
                default_permission_mode,
                diagnostics,
                ..OfflineModelCatalogSpecs::default()
            };
        }
    };

    let models_plugin = match pi_provider_catalog::models::ModelsPlugin::load_with_transport(
        providers.model_options(&catalog_config),
        offline_transport,
    ) {
        Ok(models_plugin) => Some(models_plugin),
        Err(error) => {
            diagnostics.push(error.to_string());
            None
        }
    };

    struct OfflineProviderSink(Vec<Arc<dyn pi_provider_core::ProviderPlugin>>);

    impl pi::providers::catalog::ProviderPluginSink for OfflineProviderSink {
        fn register_provider<F, P>(mut self, factory: F) -> Self
        where
            F: Fn() -> P + Send + Sync + 'static,
            P: pi_provider_core::ProviderPlugin + 'static,
        {
            self.0.push(Arc::new(factory()));
            self
        }

        fn try_register_provider<F, P, E>(mut self, factory: F) -> Self
        where
            F: Fn() -> Result<P, E> + Send + Sync + 'static,
            P: pi_provider_core::ProviderPlugin + 'static,
            E: std::fmt::Display,
        {
            if let Ok(plugin) = factory() {
                self.0.push(Arc::new(plugin));
            }
            self
        }
    }

    let mut sink = providers.register_providers(OfflineProviderSink(Vec::new()), &catalog_config);
    if let Some(models_plugin) = models_plugin {
        sink.0.push(Arc::new(models_plugin));
    }

    let frozen = match pi_plugin::RegistriesBuilder::new().register_plugin_sets(Vec::new(), sink.0)
    {
        Ok((_, _, frozen)) => frozen,
        Err(error) => {
            diagnostics.push(error.to_string());
            return OfflineModelCatalogSpecs {
                default_provider: settings.values.default_provider.clone(),
                default_model: settings.values.default_model.clone(),
                default_thinking_level,
                default_permission_mode,
                diagnostics,
                ..OfflineModelCatalogSpecs::default()
            };
        }
    };

    let available = frozen.model_runtime().available_models();
    let scope_patterns = settings.values.enabled_models.clone().unwrap_or_default();
    let scoped_models = pi::session::resolve_model_scope(&scope_patterns, &available)
        .into_iter()
        .map(|scoped| format!("{}/{}", scoped.model.provider, scoped.model.id))
        .collect();

    let (default_provider, default_model) =
        resolve_offline_default_model(config, &settings.values, &available, &mut diagnostics);

    OfflineModelCatalogSpecs {
        models: available,
        scoped_models,
        default_provider,
        default_model,
        default_thinking_level,
        default_permission_mode,
        diagnostics,
    }
}

fn resolve_offline_default_model(
    config: &Config,
    settings: &SettingsValues,
    available: &[pi_core::ModelSpec],
    diagnostics: &mut Vec<String>,
) -> (Option<String>, Option<String>) {
    if available.is_empty() {
        if let (Some(dp), Some(dm)) = (
            settings.default_provider.as_deref(),
            settings.default_model.as_deref(),
        ) {
            diagnostics.push(format!(
                "Settings model {dp}/{dm} is unavailable because no offline models have credentials"
            ));
        }
        return (None, None);
    }

    if let Some(requested_model) = config
        .model
        .as_deref()
        .map(str::trim)
        .filter(|m| !m.is_empty())
    {
        if let Some(requested_provider) = config.requested_provider.as_deref() {
            let model_id = requested_model
                .strip_prefix(&format!("{requested_provider}/"))
                .unwrap_or(requested_model);
            if let Some(found) = available.iter().find(|spec| {
                spec.provider
                    .as_str()
                    .eq_ignore_ascii_case(requested_provider)
                    && (spec.id.as_str().eq_ignore_ascii_case(model_id)
                        || spec.name.eq_ignore_ascii_case(model_id))
            }) {
                return (Some(found.provider.to_string()), Some(found.id.to_string()));
            }
            return (
                Some(requested_provider.to_owned()),
                Some(model_id.to_owned()),
            );
        }
        let matches: Vec<&pi_core::ModelSpec> = available
            .iter()
            .filter(|spec| {
                spec.id.as_str().eq_ignore_ascii_case(requested_model)
                    || spec.name.eq_ignore_ascii_case(requested_model)
                    || format!("{}/{}", spec.provider, spec.id)
                        .eq_ignore_ascii_case(requested_model)
            })
            .collect();
        if let [found] = matches.as_slice() {
            return (Some(found.provider.to_string()), Some(found.id.to_string()));
        }
    }

    if let (Some(dp), Some(dm)) = (
        settings.default_provider.as_deref(),
        settings.default_model.as_deref(),
    ) {
        if let Some(found) = available
            .iter()
            .find(|spec| spec.provider.as_str() == dp && spec.id.as_str() == dm.trim())
        {
            return (Some(found.provider.to_string()), Some(found.id.to_string()));
        }
        diagnostics.push(format!(
            "Settings model {dp}/{dm} is not in the registered model catalog"
        ));
    }

    available.first().map_or((None, None), |first| {
        (Some(first.provider.to_string()), Some(first.id.to_string()))
    })
}

#[cfg(test)]
mod tests {
    use pi::StoredCredential;
    use pi_plugin_mcp::McpCredentialSnapshot;

    use super::*;
    use crate::modify_credentials;

    #[test]
    fn disk_credential_revisions_ignore_unrelated_names_and_distinguish_unreadable_stores() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(
            directory.path().join("mcp.json"),
            serde_json::json!({
                "mcpServers":{"server":{"url":"https://example.invalid/mcp", "auth":{"provider":"watched"}}}
            })
            .to_string(),
        )
        .unwrap();
        let watch = pi_plugin_mcp::McpLibrary::new(directory.path(), None, false)
            .supervised_credential_watch()
            .unwrap();
        let repo = FileCredentialRepository::new(directory.path());
        let initial =
            McpCredentialSnapshot::capture(repo.clone(), watch.clone()).provider_revisions();
        modify_credentials(directory.path(), |credentials| {
            credentials.insert("unrelated".into(), StoredCredential::api_key("unrelated"));
        })
        .unwrap();
        assert_eq!(
            McpCredentialSnapshot::capture(repo.clone(), watch.clone()).provider_revisions(),
            initial
        );
        modify_credentials(directory.path(), |credentials| {
            credentials.insert("watched".into(), StoredCredential::api_key("watched-key"));
        })
        .unwrap();
        let signed_in =
            McpCredentialSnapshot::capture(repo.clone(), watch.clone()).provider_revisions();
        assert_ne!(signed_in, initial);
        std::fs::write(directory.path().join("auth.json"), "not JSON").unwrap();
        let unavailable =
            McpCredentialSnapshot::capture(repo.clone(), watch.clone()).provider_revisions();
        assert!(unavailable != initial && unavailable != signed_in);
        std::fs::write(directory.path().join("auth.json"), "{}").unwrap();
        assert_eq!(
            McpCredentialSnapshot::capture(repo, watch).provider_revisions(),
            initial
        );
        assert!(!directory.path().join("mcp-auth.json").exists());
    }

    #[test]
    fn workspaces_json_resolves_global_presets_and_ignores_project_pi_directory() {
        let root = tempfile::tempdir().unwrap();
        let root_canonical = std::fs::canonicalize(root.path()).unwrap();
        let agent_dir = root_canonical.join("agent");
        let service_dir = root_canonical.join("order-service");
        let proto_dir = root_canonical.join("shared-proto");
        let web_dir = root_canonical.join("order-web");
        std::fs::create_dir_all(&agent_dir).unwrap();
        std::fs::create_dir_all(service_dir.join(".pi")).unwrap();
        std::fs::create_dir_all(&proto_dir).unwrap();
        std::fs::create_dir_all(&web_dir).unwrap();

        std::fs::write(
            agent_dir.join("workspaces.json"),
            serde_json::json!([
                {
                    "name": "order-fullstack",
                    "primaryRoot": service_dir,
                    "roots": [
                        { "name": "proto", "path": "../shared-proto" }
                    ],
                    "confineToRoots": false,
                    "default": true,
                    "description": "Order service + shared proto"
                }
            ])
            .to_string(),
        )
        .unwrap();

        // Any `<cwd>/.pi/workspace.json` file is ignored; workspace roots come solely from
        // `<agent_dir>/workspaces.json` and explicit CLI `--add-dir` paths.
        std::fs::write(
            service_dir.join(".pi/workspace.json"),
            r#"{"roots":["../order-web"],"confineToRoots":true}"#,
        )
        .unwrap();

        assert_eq!(
            resolve_workspace_preset_cwd(&agent_dir, "default").unwrap(),
            service_dir
        );

        let mut config = Config::new(service_dir.clone(), agent_dir);
        config.workspace_preset = Some("order-fullstack".into());
        config.additional_dirs = vec![web_dir.clone()];

        let resolved = load_coding_workspace(&config).unwrap();
        assert_eq!(resolved.spec.roots().len(), 3);
        assert_eq!(
            resolved.active_workspace_name.as_deref(),
            Some("order-fullstack")
        );
        assert_eq!(resolved.configured_workspaces.len(), 1);
        assert!(!resolved.confine_to_roots);
        assert!(
            resolved
                .spec
                .roots()
                .iter()
                .any(|entry| entry.path == web_dir)
        );
    }

    #[test]
    fn sync_agent_schemas_writes_linked_settings_and_workspace_schemas_idempotently() {
        let root = tempfile::tempdir().unwrap();
        let agent_dir = root.path().join("agent");
        let service_dir = root.path().join("service");
        std::fs::create_dir_all(&service_dir).unwrap();

        sync_agent_schemas(&agent_dir).unwrap();
        let schemas_dir = agent_dir.join(AGENT_SCHEMAS_DIR_NAME);
        let settings_schema_path = schemas_dir.join("settings.schema.json");
        let workspaces_schema_path = schemas_dir.join("workspaces.schema.json");
        assert!(settings_schema_path.is_file());
        assert!(workspaces_schema_path.is_file());
        assert!(!schemas_dir.join("workspace.schema.json").exists());

        let workspaces_schema: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&workspaces_schema_path).unwrap())
                .unwrap();
        assert_eq!(
            workspaces_schema["$defs"]["WorkspacePreset"]["properties"]["settings"]["$ref"],
            "./settings.schema.json"
        );

        // Idempotent repeat sync leaves identical contents.
        let before = std::fs::read_to_string(&settings_schema_path).unwrap();
        sync_agent_schemas(&agent_dir).unwrap();
        assert_eq!(
            std::fs::read_to_string(&settings_schema_path).unwrap(),
            before
        );

        // Object-wrapped workspaces.json with $schema resolves presets and inline settings cleanly.
        let canonical_service = std::fs::canonicalize(&service_dir).unwrap();
        std::fs::write(
            agent_dir.join("workspaces.json"),
            serde_json::json!({
                "$schema": "./schemas/workspaces.schema.json",
                "workspaces": [
                    {
                        "name": "fast",
                        "primaryRoot": canonical_service,
                        "default": true,
                        "settings": {
                            "defaultModel": "claude-haiku-4-5"
                        }
                    }
                ]
            })
            .to_string(),
        )
        .unwrap();
        let (name, cwd) = resolve_workspace_preset(&agent_dir, "default").unwrap();
        assert_eq!(name, "fast");
        assert_eq!(cwd, canonical_service);
    }

    #[test]
    fn load_coding_workspace_propagates_descriptions_and_instructions_with_missing_file_warning() {
        let root = tempfile::tempdir().unwrap();
        let agent_dir = root.path().join("agent");
        let web_dir = root.path().join("ad_web");
        let idl_dir = root.path().join("oe_idl");
        std::fs::create_dir_all(&agent_dir).unwrap();
        std::fs::create_dir_all(&web_dir).unwrap();
        std::fs::create_dir_all(&idl_dir).unwrap();

        let canonical_web = std::fs::canonicalize(&web_dir).unwrap();
        let canonical_idl = std::fs::canonicalize(&idl_dir).unwrap();

        std::fs::write(
            agent_dir.join("workspaces.json"),
            serde_json::json!([
                {
                    "name": "ad-stack",
                    "primaryRoot": canonical_web,
                    "description": "Ad web + IDL",
                    "instructions": "Always update IDL before backend.",
                    "instructionsFile": "missing-overview.md",
                    "roots": [
                        {
                            "name": "idl",
                            "path": canonical_idl,
                            "description": "Shared Thrift IDL"
                        }
                    ]
                }
            ])
            .to_string(),
        )
        .unwrap();

        let mut config = Config::new(canonical_web, agent_dir);
        config.workspace_preset = Some("ad-stack".into());
        let resolved = load_coding_workspace(&config).unwrap();

        assert_eq!(
            resolved.active_workspace_description.as_deref(),
            Some("Ad web + IDL")
        );
        assert_eq!(
            resolved
                .workspace_instructions
                .as_ref()
                .map(|file| file.content.as_str()),
            Some("Always update IDL before backend.")
        );
        let idl_root = resolved
            .spec
            .roots()
            .iter()
            .find(|entry| entry.name == "idl")
            .expect("idl root");
        assert_eq!(idl_root.description.as_deref(), Some("Shared Thrift IDL"));
        assert!(
            resolved
                .diagnostics
                .iter()
                .any(|diag| diag.message.contains("instructionsFile"))
        );

        let plugin = resolved.into_plugin();
        assert!(plugin.config().lazy_root_context_files);
    }

    #[test]
    fn load_offline_model_catalog_reads_models_json_without_network_or_mcp() {
        let root = tempfile::tempdir().unwrap();
        let agent_dir = root.path().join("agent");
        let cwd = root.path().join("project");
        std::fs::create_dir_all(&agent_dir).unwrap();
        std::fs::create_dir_all(&cwd).unwrap();

        std::fs::write(
            agent_dir.join("models.json"),
            serde_json::json!({
                "providers": {
                    "offline-fixture": {
                        "baseUrl": "http://127.0.0.1:9/v1",
                        "api": "openai-completions",
                        "apiKey": "fixture-secret",
                        "models": [
                            { "id": "alpha-1", "name": "Alpha One", "contextWindow": 128000 },
                            { "id": "beta-2", "name": "Beta Two", "reasoning": true }
                        ]
                    }
                }
            })
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            agent_dir.join("settings.json"),
            serde_json::json!({
                "defaultProvider": "offline-fixture",
                "defaultModel": "beta-2",
                "enabledModels": ["offline-fixture/beta-2", "offline-fixture/alpha-1"]
            })
            .to_string(),
        )
        .unwrap();
        // Even if an unreachable MCP server is configured, offline catalog must never start MCP.
        std::fs::write(
            agent_dir.join("mcp.json"),
            serde_json::json!({
                "mcpServers": {
                    "unreachable": {
                        "command": "/nonexistent/mcp-binary-that-must-not-spawn"
                    }
                }
            })
            .to_string(),
        )
        .unwrap();

        let mut config = Config::new(cwd, agent_dir);
        config.offline = false;
        config.load_mcp_config = true;

        let started = std::time::Instant::now();
        let snapshot = load_offline_model_catalog(&config);
        let elapsed = started.elapsed();

        let budget = if cfg!(debug_assertions) {
            std::time::Duration::from_millis(250)
        } else {
            std::time::Duration::from_millis(50)
        };
        assert!(
            elapsed < budget,
            "offline catalog took too long ({elapsed:?}, budget {budget:?})"
        );
        assert!(snapshot.contains_model("offline-fixture", "alpha-1"));
        assert!(snapshot.contains_model("offline-fixture", "beta-2"));
        assert_eq!(
            snapshot.scoped_models,
            vec![
                "offline-fixture/beta-2".to_owned(),
                "offline-fixture/alpha-1".to_owned()
            ]
        );
        assert_eq!(
            snapshot.default_provider.as_deref(),
            Some("offline-fixture")
        );
        assert_eq!(snapshot.default_model.as_deref(), Some("beta-2"));
        assert!(
            snapshot.diagnostics.is_empty(),
            "unexpected diagnostics: {:?}",
            snapshot.diagnostics
        );
    }

    #[tokio::test]
    async fn prepare_coding_mcp_loads_ephemeral_servers_without_disk_config() {
        let dir = tempfile::tempdir().unwrap();
        let cwd = dir.path().join("workspace");
        let agent_dir = dir.path().join("agent");
        std::fs::create_dir_all(&cwd).unwrap();
        std::fs::create_dir_all(&agent_dir).unwrap();

        let mut config = Config::new(cwd, agent_dir.clone());
        config.load_mcp_config = false;
        config
            .ephemeral_mcp_servers
            .push(crate::EphemeralMcpServer::new(
                "pie_browser",
                r#"{"url":"http://127.0.0.1:9/mcp","headers":{"Authorization":"Bearer test-tok"},"exposure":"direct"}"#,
            ));

        let overlay = pi_session::SessionGenerationOverlay::default();
        let cache = pi_plugin_mcp::McpSessionCache::default();
        let client_auth = mcp_client_auth(&agent_dir);
        let prepared = prepare_coding_mcp(CodingMcpInput {
            config: &config,
            project_trusted: false,
            has_js_host: false,
            runtime_scope: pi_session::LiveRuntimeScopeId::new(),
            generation_overlay: &overlay,
            restored_configuration: None,
            extension_servers: Vec::new(),
            client_auth: &client_auth,
            oauth_host: None,
            session_cache: &cache,
        })
        .await
        .unwrap();

        assert!(
            prepared.plugin.is_some(),
            "ephemeral MCP server must initialize MCP plugin even with load_mcp_config = false"
        );
        assert!(
            !agent_dir.join("mcp.json").exists(),
            "ephemeral MCP server must never persist mcp.json to disk"
        );
    }
}
