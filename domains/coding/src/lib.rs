#![forbid(unsafe_code)]
#![warn(unreachable_pub)]

//! Coding product composition for the shared Pi runtime and session framework.

mod auth;
mod cache;
pub mod doctor;
pub mod dreaming;
mod generation;
mod host;
pub mod mcp_cli;
pub mod memory_cli;
pub mod mux;
pub mod plugins;
mod prompt;
mod raw_json;
mod session;
mod session_workspace;
pub mod skills;

#[cfg(test)]
mod test_support;

pub use auth::{
    AuthPrompter, AuthProviderInfo, NativeMcpOAuthHost, check_auth, is_oauth_authenticated,
    login_provider_catalog, logout_provider_catalog, modify_credentials, oauth_supported,
    oauth_supported_in, open_browser, provider_catalog, radius_oauth_gateway, read_credentials,
    read_stored_credential, run_amazon_bedrock_auth_with, run_cloudflare_auth_with,
    run_google_vertex_auth_with, run_login_with_prompter, run_logout, run_provider_oauth_with,
    validate_environment_value, validate_provider_id,
};
pub use dreaming::{
    CodingDreamHostFactory, CodingDreamSessionHost, DreamWarningSink, build_coding_dream_service,
    run_coding_wiki_dream,
};
pub use generation::ProductSessionFactory;
pub use host::expand_tilde_path;
pub use host::{
    AGENT_SCHEMAS_DIR_NAME, Config, EPHEMERAL_MCP_SERVERS_ENV, EphemeralMcpServer, Features,
    OfflineModelCatalogEntry, OfflineModelCatalogSnapshot, Pi, PiBuilder, ProjectTrustError,
    ProjectTrustEvaluation, ProjectTrustOption, ProjectTrustPromptRequest, ProjectTrustService,
    ResolvedCodingWorkspace, SettingsPermissionRuleStore, default_agent_dir, load_coding_workspace,
    load_offline_model_catalog, mcp_client_auth, parse_ephemeral_mcp_env, parse_ephemeral_mcp_spec,
    resolve_configured_session_dir, resolve_workspace_preset, resolve_workspace_preset_cwd,
    resolve_workspace_preset_name, spawn_sync_agent_schemas, sync_agent_schemas,
    workspace_settings_context,
};
pub use pi::provider::{StoredCredential, pkce_s256_challenge};
pub use pi::providers::catalog::{AuthCheckOptions, AuthCheckResult, AuthCheckStatus};
pub use pi_coding_tools::support::resolve_read_path;
pub use pi_plugin_memory::hermes::curator;
pub use pi_plugin_workspace::{
    WorkspacePlugin, parse_workspace_preset_metadata, workspace_session_directory_name,
};
pub use pi_provider_catalog::gateways::{gateway_definitions, kimi_oauth, meta_oauth, radius};
pub use pi_provider_catalog::{
    ModelsPlugin, ModelsPluginOptions, auth_catalog_builtin_provider_ids, builtin_oauth_flow,
    builtin_provider_supports_oauth, catalog_credential_environment_variables,
};
pub use pi_session_store as session_store;
pub use pi_session_store::jsonl as session_jsonl;
pub use pi_session_store::sqlite as session_sqlite;
pub use pi_session_store::{
    ExactSessionIdResolution, JsonlJournal, JsonlSessionMetadata, JsonlSessionRepo,
    LeaseHolderKind, NewSessionTarget, SessionLease, SessionLeaseInfo, SqliteJournal,
    SqliteSessionRepo, SyncPolicy, stage_session_import,
};
pub use pi_workspace::{
    AGENT_DIR_ENV_KEY, CodingContextExt, CodingHostContext, MissingWorkspaceError,
    PROJECT_TRUSTED_ENV_KEY, SessionHeaderWorkspaceExt, WORKSPACE_METADATA_KEY,
    WORKSPACE_WIRE_CWD_KEY, WorkspaceError, WorkspaceRoot, WorkspaceRootId, WorkspaceRootOwnership,
    WorkspaceSnapshot, WorkspaceSpec, attach_coding_environment, coding_environment,
    coding_prepare_context, workspace_environment,
};
pub use session::{
    CODING_LEGACY_LABEL_TYPE, CODING_LEGACY_METADATA_PREFIX, CODING_LEGACY_SESSION_INFO_TYPE,
    CODING_PARENT_SESSION_METADATA_KEY, get_coding_parent_session, set_coding_parent_session,
};
pub use session::{CodingCompactionPolicy, CodingShellExecutor};
pub use session_workspace::CreateSessionOptionsWorkspaceExt;

/// Scrubbed process-handoff environment variable carrying an explicit `--api-key` override
/// across `pi daemon start`, `pi attach --takeover`, and JS-host re-exec without exposing
/// secrets in process `argv` or coercing non-OpenAI providers into `OPENAI_API_KEY`.
pub const PI_API_KEY_OVERRIDE_ENV: &str = "PI_API_KEY_OVERRIDE";

/// Returns [`pi::CreateSessionOptions`] configured for deferred local JSONL persistence at `path`
/// using [`SyncPolicy::Boundary`].
pub fn jsonl_session_options(
    path: impl Into<std::path::PathBuf>,
) -> Result<pi::CreateSessionOptions, pi::HistoryError> {
    jsonl_session_options_with_sync_policy(path, SyncPolicy::Boundary)
}

/// Returns [`pi::CreateSessionOptions`] configured for deferred local JSONL persistence at `path`
/// with an explicit [`SyncPolicy`].
pub fn jsonl_session_options_with_sync_policy(
    path: impl Into<std::path::PathBuf>,
    sync_policy: SyncPolicy,
) -> Result<pi::CreateSessionOptions, pi::HistoryError> {
    Ok(pi::CreateSessionOptions::journal(Box::new(
        pi_session_store::JsonlJournal::deferred_with_sync_policy(path, sync_policy)?,
    )))
}

/// Returns an immutable [`pi::plugin::PresentationRegistry`] populated with all first-party
/// built-in coding and feature tool presenters (`read`, `write`, `edit`, `hashline_edit`, `bash`,
/// `powershell`, `grep`, `find`, `ls`, `codemode`, `tool_search`, and Hermes memory/skill tools).
///
/// Live runtime generations register these automatically via each tool plugin; this helper
/// lets standalone frontends, history viewers, benchmarks, and tests render coding tool cards
/// through the exact same plugin presenters without booting a full generation.
pub fn builtin_tool_presenters() -> pi::plugin::PresentationRegistry {
    use std::sync::Arc;

    use pi::plugin::{PluginId, PresentationRegistry, ToolPresenter};

    let mut presenters = pi_coding_tools::coding_tool_presenters();
    presenters.extend([
        (
            PluginId::new("codemode"),
            Arc::new(pi_plugin_codemode::CodemodePresenter) as Arc<dyn ToolPresenter>,
        ),
        (
            PluginId::new("memory-hermes"),
            Arc::new(pi_plugin_memory::hermes::HermesMemoryPresenter),
        ),
        (
            PluginId::new("session-search"),
            Arc::new(pi_plugin_session_search::SessionSearchPresenter),
        ),
        (
            PluginId::new("skills"),
            Arc::new(pi::skills::SkillsToolPresenter),
        ),
        (
            PluginId::new("tool-search"),
            Arc::new(pi_plugin_tool_search::ToolSearchPresenter),
        ),
    ]);
    PresentationRegistry::from_registered(presenters, Vec::new())
}

/// Returns a frozen registry catalog populated with the built-in [`pi_coding_tools::CodingToolset`]
/// (including `hashline_edit` and `powershell`) for standalone preview/inspection callers.
pub fn builtin_tool_registries() -> std::sync::Arc<pi_plugin::FrozenRegistries> {
    let toolset = pi_coding_tools::CodingToolset::new()
        .with_hashline(true)
        .with_powershell(true);
    let (_driver, registries) = pi_plugin::RegistriesBuilder::new()
        .register_plugins(vec![std::sync::Arc::new(toolset)])
        .expect("builtin CodingToolset registers without conflicts");
    std::sync::Arc::new(registries)
}

/// Returns a frozen registry catalog populated with [`pi_coding_tools::CodingToolset`] plus
/// the configured built-in Ratatui TUI plugins (`Tidy` and `Starline`) so `pi attach` renders
/// with full feature parity alongside local interactive sessions.
#[cfg(feature = "ratatui")]
pub fn builtin_tui_registries(
    agent_dir: &std::path::Path,
    cwd: &std::path::Path,
    project_trusted: bool,
) -> std::sync::Arc<pi_plugin::FrozenRegistries> {
    use std::sync::Arc;

    let toolset = pi_coding_tools::CodingToolset::new()
        .with_hashline(true)
        .with_powershell(true);
    let tidy_global = agent_dir.join("tidy.json");
    let tidy_project = cwd.join(".pi").join("tidy.json");
    let starline_global = agent_dir.join("starline.json");
    let starline_project = cwd.join(".pi").join("starline.json");

    let builder = pi_agent::PiRuntime::builder()
        .plugin(toolset)
        .prepare_tui_plugin_with(move |_| {
            let store = Arc::new(pi_plugin_tidy::FileTidySettingsStore::new(
                Some(tidy_global.clone()),
                Some(tidy_project.clone()),
                project_trusted,
            ));
            let plugin = Arc::new(pi_plugin_tidy::TidyPlugin::from_store(store)?);
            let core: Arc<dyn pi_plugin::Plugin> = plugin.clone();
            let tui: Arc<dyn pi_tui_sdk::TuiPlugin> = plugin;
            Ok::<_, String>(Some((core, tui)))
        })
        .prepare_tui_plugin_with(move |_| {
            let store = Arc::new(pi_plugin_starline::FileStarlineSettingsStore::new(
                Some(starline_global.clone()),
                Some(starline_project.clone()),
                project_trusted,
            ));
            let plugin = Arc::new(pi_plugin_starline::StarlinePlugin::from_store(store)?);
            let core: Arc<dyn pi_plugin::Plugin> = plugin.clone();
            let tui: Arc<dyn pi_tui_sdk::TuiPlugin> = plugin;
            Ok::<_, String>(Some((core, tui)))
        });

    match builder.build() {
        Ok(runtime) => runtime.registries(),
        Err(_) => builtin_tool_registries(),
    }
}

/// Executes a built-in coding tool (`read`, `write`, `edit`, `bash`, `powershell`, `grep`, `find`,
/// `ls`) directly through [`pi_coding_tools::CodingToolset`] on behalf of the slimmed Node/NAPI
/// compatibility shim.
pub async fn execute_compat_tool(
    cwd: &std::path::Path,
    tool_name: &str,
    input_json: &str,
) -> Result<String, String> {
    let registries = builtin_tool_registries();
    let tool = registries
        .tool(tool_name)
        .ok_or_else(|| format!("unknown coding tool: {tool_name}"))?;
    let args = pi_core::json::parse_raw_value(input_json.as_bytes())
        .map_err(|error| format!("invalid tool input JSON: {error}"))?;
    let spec = WorkspaceSpec::from_cwd(cwd.to_path_buf());
    let (_abort, signal) = pi_core::AbortHandle::new();
    let ctx = pi_plugin::ToolContext::standalone(signal).with_env(workspace_environment(spec));
    let (updates, _rx) = pi_plugin::ToolUpdateSink::channel();
    let result = tool
        .execute(ctx, pi_core::ToolCallId::new("compat"), args, updates)
        .await
        .map_err(|error| error.to_string())?;
    let mut payload = serde_json::json!({
        "content": result.content,
        "isError": result.is_error,
    });
    if let Some(details) = result.details {
        payload["details"] = serde_json::from_str(details.get()).unwrap_or(serde_json::Value::Null);
    }
    if let Some(structured) = result.structured_content {
        payload["structuredContent"] =
            serde_json::from_str(structured.get()).unwrap_or(serde_json::Value::Null);
    }
    serde_json::to_string(&payload).map_err(|error| error.to_string())
}
