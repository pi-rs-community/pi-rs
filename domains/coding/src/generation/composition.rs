//! First-party runtime composition and cross-plugin wiring for one candidate generation.

use std::collections::HashSet;
use std::path::Path;
use std::sync::{Arc, Mutex};

use pi::core::{ModelId, ProviderId};
use pi::plugin::{
    CommandSourceInfo, CommandSourceOrigin, CommandSourceScope, Plugin, PluginContext, PrepareError,
};
use pi::prompts::{
    PromptPathEntry, PromptTemplateDiagnosticCode, PromptTemplateLoaderOptions,
    PromptTemplateSourceKind, PromptTemplatesPlugin,
};
use pi::providers::catalog::{BuiltinProviderSet, DynamicProviderCandidate, ProviderCatalogConfig};
use pi::runtime::{CompletionRetryPolicy, PiRuntime, RuntimeError};
use pi::session::{SessionGenerationOverlay, StartupResourceDiagnostic, StartupResourceEntry};
use pi::skills::{SkillDiagnostic, SkillsPlugin};
use pi::subagents::{
    SubagentLoaderOptions, SubagentRuntime, SubagentSkillPromptProjector, SubagentsPlugin,
};
use pi::tool_images::ToolResultImageNormalizer;
use pi::{GenerationBuilder, ModelSelection};
use pi_js_plugin::JsPluginGeneration;
use pi_plugin_bash::{BashToolOptions, ConfiguredBashPlugin};
use pi_plugin_codemode::{CodemodeMode, CodemodeOptions, ConfiguredCodemodePlugin};
use pi_plugin_edit::EditPlugin;
use pi_plugin_find::FindPlugin;
use pi_plugin_grep::ConfiguredGrepPlugin;
use pi_plugin_hashline_edit::HashlineEditPlugin;
use pi_plugin_ls::LsPlugin;
#[cfg(feature = "ratatui")]
use pi_plugin_manager::loader::NativePluginDescriptor;
use pi_plugin_manager::loader::NativePlugins;
use pi_plugin_memory::{
    HERMES_MEMORY_PROVIDER_ID, WIKI_MEMORY_PROVIDER_ID, WIKI_NOTE_SAVE_TOOL_NAME, WikiMemoryPlugin,
    WikiMemoryStore, load_memory_profile,
};
use pi_plugin_memory_hermes::{HermesMemoryPlugin, managed_skill_roots};
use pi_plugin_models::ModelsPlugin;
use pi_plugin_powershell::{ConfiguredPowerShellPlugin, PowerShellToolOptions};
use pi_plugin_read::ConfiguredReadPlugin;
use pi_plugin_schedule::{ScheduleOptions, SchedulePlugin};
use pi_plugin_session_transfer::SessionTransferPlugin;
use pi_plugin_tool_search::ToolSearchPlugin;
use pi_plugin_workspace::WorkspacePlugin;
use pi_plugin_write::WritePlugin;
use pi_tool_support::background::{BackgroundTaskRegistry, BackgroundTasksPlugin};
use pi_workspace::{CodingHostContext, WorkspaceSpec, coding_environment, coding_prepare_context};

use super::activation::ScopedBaseToolLease;
use crate::host::FeaturesPlugin;
use crate::host::settings::{
    GenerationSettings, initial_model_request, settings_cache_retention, settings_queue_mode,
    settings_thinking_budgets, settings_thinking_level,
};
use crate::prompt::{CodingSystemPrompt, ResourceLoaderOptions};
use crate::{Config, Features, expand_tilde_path};

const CODING_IMAGE_NORMALIZER_ID: &str = "coding-tool-result-image-normalizer";

const DEFAULT_BASE_TOOLS: [&str; 4] = ["read", "bash", "edit", "write"];

const OPTIONAL_BASE_TOOLS: [&str; 6] = [
    "powershell",
    "codemode",
    "tool_search",
    "grep",
    "find",
    "ls",
];

const BACKGROUND_TASK_TOOL_NAME: &str = "bg_task";
const BACKGROUND_CAPABLE_TOOLS: [&str; 3] = ["bash", "powershell", "codemode"];

#[derive(Clone, Copy)]
enum FeatureToolActivation {
    Hashline,
    Subagents,
    HermesMemory,
    WikiMemory,
    Schedule,
}

#[derive(Clone, Copy, Default)]
pub(super) struct ActiveMemoryFlags {
    pub(super) hermes: bool,
    pub(super) wiki_note_save: bool,
}

impl FeatureToolActivation {
    fn is_active(self, features: Features, memory: ActiveMemoryFlags) -> bool {
        match self {
            Self::Hashline => features.hashline,
            Self::Subagents => features.subagents,
            Self::HermesMemory => memory.hermes,
            Self::WikiMemory => memory.wiki_note_save,
            Self::Schedule => features.schedule,
        }
    }
}

const FEATURE_DEFAULT_TOOLS: [(&str, FeatureToolActivation); 17] = [
    ("hashline_edit", FeatureToolActivation::Hashline),
    ("spawn_agent", FeatureToolActivation::Subagents),
    ("send_message", FeatureToolActivation::Subagents),
    ("followup_task", FeatureToolActivation::Subagents),
    ("wait_agent", FeatureToolActivation::Subagents),
    ("pause_agent", FeatureToolActivation::Subagents),
    ("resume_agent", FeatureToolActivation::Subagents),
    ("interrupt_agent", FeatureToolActivation::Subagents),
    ("list_agents", FeatureToolActivation::Subagents),
    ("memory", FeatureToolActivation::HermesMemory),
    ("memory_search", FeatureToolActivation::HermesMemory),
    ("session_search", FeatureToolActivation::HermesMemory),
    ("skill_view", FeatureToolActivation::HermesMemory),
    ("skills_list", FeatureToolActivation::HermesMemory),
    ("skill_manage", FeatureToolActivation::HermesMemory),
    (WIKI_NOTE_SAVE_TOOL_NAME, FeatureToolActivation::WikiMemory),
    ("schedule", FeatureToolActivation::Schedule),
];

fn is_ordinary_builtin_tool(name: &str, background_tasks_enabled: bool) -> bool {
    DEFAULT_BASE_TOOLS.contains(&name)
        || OPTIONAL_BASE_TOOLS.contains(&name)
        || (background_tasks_enabled && name == BACKGROUND_TASK_TOOL_NAME)
}

fn is_feature_tool_name(name: &str) -> bool {
    FEATURE_DEFAULT_TOOLS.iter().any(|(tool, _)| *tool == name)
}

/// Selected first-party memory plugin for a Coding candidate generation.
pub(super) enum ActiveMemoryPlugin {
    Hermes(Arc<HermesMemoryPlugin>),
    Wiki(Arc<WikiMemoryPlugin>),
}

impl ActiveMemoryPlugin {
    pub(super) fn as_plugin_arc(&self) -> Arc<dyn Plugin> {
        match self {
            Self::Hermes(plugin) => Arc::clone(plugin) as Arc<dyn Plugin>,
            Self::Wiki(plugin) => Arc::clone(plugin) as Arc<dyn Plugin>,
        }
    }

    pub(super) fn flags(&self) -> ActiveMemoryFlags {
        match self {
            Self::Hermes(_) => ActiveMemoryFlags {
                hermes: true,
                wiki_note_save: false,
            },
            Self::Wiki(plugin) => ActiveMemoryFlags {
                hermes: false,
                wiki_note_save: plugin.store().config().allow_online_inbox_notes,
            },
        }
    }
}

#[cfg(feature = "ratatui")]
pub(super) fn should_register_builtin_tui_plugin(
    descriptors: &[NativePluginDescriptor],
    plugin_id: &str,
) -> bool {
    !descriptors
        .iter()
        .any(|descriptor| descriptor.id == plugin_id)
}

/// Borrowed, already-prepared components for unified runtime registration.
/// Configuration, runtime capabilities and activation guards are deliberately separate.
pub(super) struct GenerationComponents<'a> {
    pub features: FeaturesPlugin,
    pub workspace_plugin: WorkspacePlugin,
    pub native: &'a NativePlugins,
    pub javascript: Option<&'a JsPluginGeneration>,
    pub mcp: Option<&'a Arc<dyn Plugin>>,
    pub memory: Option<&'a ActiveMemoryPlugin>,
    pub subagents: &'a SubagentRuntime,
    pub background_tasks: Option<&'a Arc<BackgroundTaskRegistry>>,
    pub budget_service: Option<&'a Arc<pi_plugin_budget::BudgetService>>,
    pub budget_origin_override: Option<&'a str>,
    pub permission_controller: Option<&'a Arc<pi_permissions::InteractivePermissionController>>,
    pub is_subagent: bool,
}

pub(super) struct RuntimeBuildInput<'a> {
    pub config: &'a Config,
    pub settings: &'a GenerationSettings,
    pub catalog_config: &'a ProviderCatalogConfig,
    pub project_trusted: bool,
    pub context: Arc<dyn PluginContext>,
    pub overlay: &'a SessionGenerationOverlay,
    pub dynamic_providers: Option<&'a DynamicProviderCandidate>,
    pub builtin_providers: BuiltinProviderSet,
    pub telemetry: pi_telemetry::TelemetryContext,
    pub base_tool_lease: Option<ScopedBaseToolLease>,
    #[cfg(feature = "ratatui")]
    pub tui_overlay_launcher: pi_plugin::ratatui::TuiOverlayLauncher,
}

pub(super) struct RuntimeBuildOutcome {
    pub runtime: PiRuntime,
    pub resolved_base_tools: Option<Vec<String>>,
    pub initial_model_fallback_message: Option<String>,
    pub context_files: Vec<StartupResourceEntry>,
    pub skills: Vec<StartupResourceEntry>,
    pub prompts: Vec<StartupResourceEntry>,
    pub diagnostics: Vec<StartupResourceDiagnostic>,
}

fn infer_resource_scope(path: &Path, cwd: &Path, agent_dir: &Path) -> String {
    if path.starts_with(agent_dir) {
        "user".to_string()
    } else if path.starts_with(cwd) {
        "project".to_string()
    } else {
        "path".to_string()
    }
}

fn compact_file_label(path: &Path, cwd: &Path) -> String {
    if let Ok(rel) = path.strip_prefix(cwd) {
        return rel.display().to_string();
    }
    path.file_name()
        .and_then(|name| name.to_str())
        .map(ToString::to_string)
        .unwrap_or_else(|| path.display().to_string())
}

impl GenerationComponents<'_> {
    pub(super) fn build_runtime(
        &self,
        input: RuntimeBuildInput<'_>,
    ) -> Result<RuntimeBuildOutcome, RuntimeError> {
        let RuntimeBuildInput {
            config,
            settings,
            catalog_config,
            project_trusted,
            context,
            overlay,
            dynamic_providers,
            builtin_providers,
            telemetry,
            base_tool_lease,
            #[cfg(feature = "ratatui")]
            tui_overlay_launcher,
        } = input;

        let features = config.effective_features(&settings.values);
        let memory_flags = self
            .memory
            .map(ActiveMemoryPlugin::flags)
            .unwrap_or_default();
        let hermes_enabled = memory_flags.hermes;
        let mut skill_activity_observer = None;
        let models_snapshot = builtin_providers.models_snapshot();
        let transport = builtin_providers.transport();
        let skill_options =
            crate::skills::runtime_skill_options(config, settings, project_trusted, hermes_enabled);
        if features.skills && hermes_enabled {
            skill_activity_observer = Some(pi_plugin_memory_hermes::curator::activity_observer(
                managed_skill_roots(&config.agent_dir, &config.cwd, project_trusted),
            ));
        }
        let prompt_template_options =
            build_prompt_template_loader_options(config, settings, project_trusted);
        let mut subagent_options = SubagentLoaderOptions::new(&config.cwd, &config.agent_dir);
        subagent_options.project_trusted = project_trusted;

        let model_options = models_snapshot.is_none().then(|| {
            let mut model_options = builtin_providers.model_options(catalog_config);
            if let Some(dynamic_providers) = dynamic_providers {
                for (provider, provider_config) in dynamic_providers.provider_configs() {
                    model_options =
                        model_options.extension_provider_config(provider, provider_config);
                }
                for (provider, (source, available)) in dynamic_providers.oauth_sources() {
                    model_options = model_options.credential_source(
                        provider.clone(),
                        Arc::clone(source),
                        *available,
                    );
                }
            }
            model_options
        });
        let mut bash_options = BashToolOptions::new(
            settings.values.shell_path.as_deref().map(expand_tilde_path),
            settings.values.shell_command_prefix.clone(),
        );
        let mut powershell_options = PowerShellToolOptions::default();
        if let Some(bg_registry) = self.background_tasks {
            bash_options = bash_options.with_background_tasks(true, Arc::clone(bg_registry));
            powershell_options =
                powershell_options.with_background_tasks(true, Arc::clone(bg_registry));
        }

        let initial_selection = ModelSelection::new(
            ProviderId::new(config.provider.clone()),
            ModelId::new(config.model.as_deref().unwrap_or(&config.fallback_model)),
        );
        let builder = GenerationBuilder::new(initial_selection)
            .plugin_factory(|| ToolSearchPlugin)
            .plugin_factory({
                let mut options = CodemodeOptions {
                    mode: match settings.values.codemode.mode {
                        pi_settings::CodemodeModeSetting::On => CodemodeMode::On,
                        pi_settings::CodemodeModeSetting::Only => CodemodeMode::Only,
                    },
                    inline_budget: settings.values.codemode.inline_budget,
                    docs_path: crate::prompt::documentation_root().join("docs/codemode.md"),
                    models: true,
                    background_tasks: false,
                    background_registry: None,
                };
                if let Some(bg_registry) = self.background_tasks {
                    options = options.with_background_tasks(true, Arc::clone(bg_registry));
                }
                move || ConfiguredCodemodePlugin::new(options.clone())
            })
            .plugin(self.features.clone())
            .supplemental_diagnostics(settings.diagnostics.clone())
            .completion_retry_policy(CompletionRetryPolicy {
                enabled: settings.values.retry.enabled,
                max_retries: settings.values.retry.max_retries,
                base_delay_ms: settings.values.retry.base_delay_ms,
            })
            .plugin_context(context);
        let builder = builtin_providers.register_providers(builder, catalog_config);
        let skill_prompt_projector = features
            .subagents
            .then(|| Arc::new(SubagentSkillPromptProjector::new(self.subagents.clone())));
        let mut builder = if let Some(snapshot) = models_snapshot {
            builder.provider_factory(move || snapshot.clone())
        } else {
            let model_options = model_options.expect("model options prepared when snapshot absent");
            builder.try_provider({
                let transport = Arc::clone(&transport);
                move || {
                    ModelsPlugin::load_with_transport(model_options.clone(), Arc::clone(&transport))
                }
            })
        };
        let captured_prompts: Arc<
            Mutex<(Vec<StartupResourceEntry>, Vec<StartupResourceDiagnostic>)>,
        > = Arc::new(Mutex::new((Vec::new(), Vec::new())));
        if features.prompt_templates {
            builder = builder.plugin_factory({
                let prompt_template_options = prompt_template_options.clone();
                let captured_prompts = Arc::clone(&captured_prompts);
                move || {
                    let plugin = PromptTemplatesPlugin::load(prompt_template_options.clone());
                    let entries = plugin
                        .templates()
                        .iter()
                        .map(|template| {
                            let (scope, source) = match &template.source_info {
                                Some(info) => {
                                    let scope = match info.scope {
                                        CommandSourceScope::Project => "project",
                                        CommandSourceScope::User => "user",
                                        CommandSourceScope::Temporary => "path",
                                    }
                                    .to_string();
                                    let source = match info.source.as_str() {
                                        "auto" | "local" | "inline" => None,
                                        other => Some(other.to_string()),
                                    };
                                    (scope, source)
                                }
                                None => (
                                    match template.source().map(|source| source.kind) {
                                        Some(PromptTemplateSourceKind::Project) => {
                                            "project".to_string()
                                        }
                                        Some(PromptTemplateSourceKind::User) => "user".to_string(),
                                        Some(PromptTemplateSourceKind::Additional) | None => {
                                            "path".to_string()
                                        }
                                    },
                                    None,
                                ),
                            };
                            StartupResourceEntry {
                                scope,
                                source,
                                name: format!("/{}", template.name),
                                path: template
                                    .file_path()
                                    .map(|path| path.display().to_string())
                                    .unwrap_or_default(),
                            }
                        })
                        .collect();
                    let diagnostics = plugin
                        .diagnostics()
                        .iter()
                        .map(|diag| StartupResourceDiagnostic {
                            category: if diag.code == PromptTemplateDiagnosticCode::Collision {
                                "Prompt conflicts".to_string()
                            } else {
                                "Prompt warnings".to_string()
                            },
                            message: diag.message.clone(),
                            winner: diag
                                .winner_path
                                .as_ref()
                                .map(|path| path.display().to_string()),
                            loser: Some(diag.path.display().to_string()),
                        })
                        .collect();
                    if let Ok(mut guard) = captured_prompts.lock() {
                        *guard = (entries, diagnostics);
                    }
                    plugin
                }
            });
        }
        let captured_skills: Arc<
            Mutex<(Vec<StartupResourceEntry>, Vec<StartupResourceDiagnostic>)>,
        > = Arc::new(Mutex::new((Vec::new(), Vec::new())));
        let prepared_skills: crate::prompt::SkillCatalogHandoff = Arc::new(Mutex::new(None));
        if features.skills {
            builder = builder.plugin_factory({
                let skill_options = skill_options.clone();
                let skill_activity_observer = skill_activity_observer.clone();
                let captured_skills = Arc::clone(&captured_skills);
                let prepared_skills = Arc::clone(&prepared_skills);
                move || {
                    let reused_catalog = prepared_skills
                        .lock()
                        .ok()
                        .and_then(|mut guard| guard.take())
                        .and_then(|(prepared_cwd, catalog)| {
                            (prepared_cwd == skill_options.cwd).then_some(catalog)
                        });
                    let plugin = match (reused_catalog, &skill_prompt_projector) {
                        (Some(catalog), Some(projector)) => {
                            SkillsPlugin::from_catalog(catalog, skill_options.enable_commands)
                                .with_prompt_projector(projector.clone())
                        }
                        (Some(catalog), None) => {
                            SkillsPlugin::from_catalog(catalog, skill_options.enable_commands)
                        }
                        (None, Some(projector)) => SkillsPlugin::load_with_prompt_projector(
                            skill_options.clone(),
                            projector.clone(),
                        ),
                        (None, None) => SkillsPlugin::load(skill_options.clone()),
                    };
                    let entries = plugin
                        .skills()
                        .iter()
                        .map(|skill| {
                            let info = plugin.source_info(skill);
                            let scope = match info.scope {
                                CommandSourceScope::Project => "project",
                                CommandSourceScope::User => "user",
                                CommandSourceScope::Temporary => "path",
                            }
                            .to_string();
                            let source = match info.source.as_str() {
                                "auto" | "local" | "inline" | "cli" => None,
                                other => Some(other.to_string()),
                            };
                            StartupResourceEntry {
                                scope,
                                source,
                                name: skill.name.clone(),
                                path: skill
                                    .file_path()
                                    .map(|path| path.display().to_string())
                                    .unwrap_or_default(),
                            }
                        })
                        .collect();
                    let diagnostics = plugin
                        .diagnostics()
                        .iter()
                        .map(skill_startup_diagnostic)
                        .collect();
                    if let Ok(mut guard) = captured_skills.lock() {
                        *guard = (entries, diagnostics);
                    }
                    plugin.with_activity_observer(skill_activity_observer.clone())
                }
            });
        }
        let builder = match self.memory {
            Some(memory) => {
                let plugin: Arc<dyn Plugin> = memory.as_plugin_arc();
                builder.try_plugin_arc(move || Ok::<_, String>(Arc::clone(&plugin)))
            }
            None => builder,
        };
        let mut builder = builder;
        if features.subagents {
            builder = builder.try_plugin({
                let subagents = self.subagents.clone();
                let subagent_options = subagent_options.clone();
                move || SubagentsPlugin::load(subagents.clone(), subagent_options.clone())
            });
        }
        if features.session_transfer {
            builder = builder.plugin_factory(SessionTransferPlugin::default);
        }
        if features.schedule {
            builder = builder.plugin_factory({
                let options = ScheduleOptions::new(&config.cwd, &config.agent_dir, project_trusted)
                    .with_daemon_socket_probe(config.agent_dir.join("daemon").join("daemon.sock"));
                move || SchedulePlugin::new(options.clone())
            });
        }
        let builder = builder
            .plugin_factory({
                let auto_resize_images = settings.values.images.auto_resize;
                move || {
                    ConfiguredReadPlugin::new(auto_resize_images).with_hashline(features.hashline)
                }
            })
            .plugin_factory(move || ConfiguredGrepPlugin::new(features.hashline))
            .plugin_factory(|| FindPlugin)
            .plugin_factory(|| LsPlugin)
            .plugin_factory(|| WritePlugin)
            .plugin_factory(|| EditPlugin)
            .plugin_factory(move || ConfiguredBashPlugin::new(bash_options.clone()))
            .plugin_factory(move || ConfiguredPowerShellPlugin::new(powershell_options.clone()));
        let builder = if let Some(bg_registry) = self.background_tasks {
            let bg_registry = Arc::clone(bg_registry);
            builder.plugin_factory(move || BackgroundTasksPlugin::new(Arc::clone(&bg_registry)))
        } else {
            builder
        };
        let builder = if features.hashline {
            builder.plugin_factory(|| HashlineEditPlugin)
        } else {
            builder
        };
        let native_descriptors = self.native.descriptors();
        let captured_native_init_diagnostics: Arc<
            Mutex<Vec<pi_plugin_manager::NativePluginDiagnostic>>,
        > = Arc::new(Mutex::new(Vec::new()));
        let workspace = config
            .workspace
            .clone()
            .unwrap_or_else(|| WorkspaceSpec::from_cwd(&config.cwd).snapshot());
        let mut builder = builder.map_runtime_builder(|inner| {
            #[cfg(feature = "ratatui")]
            let inner = inner.with_tui_overlay_launcher(tui_overlay_launcher.clone());
            self.native
                .apply_runtime_resilient(inner, Arc::clone(&captured_native_init_diagnostics))
        });
        #[cfg(feature = "ratatui")]
        {
            let agent_dir = config.agent_dir.clone();
            let execution_dir = workspace.cwd().to_path_buf();
            if should_register_builtin_tui_plugin(
                &native_descriptors,
                pi_plugin_tidy::TIDY_PLUGIN_ID,
            ) {
                let js_claims_tidy = self.javascript.is_some_and(|js| js.has_command("tidy"));
                let global_path = agent_dir.join("tidy.json");
                let project_path = execution_dir.join(".pi").join("tidy.json");
                builder = builder.map_runtime_builder(move |inner| {
                    inner.prepare_tui_plugin_with(move |_| {
                        let store = Arc::new(pi_plugin_tidy::FileTidySettingsStore::new(
                            Some(global_path.clone()),
                            Some(project_path.clone()),
                            project_trusted,
                        ));
                        let plugin = pi_plugin_tidy::TidyPlugin::from_store(store)?;
                        if js_claims_tidy && !plugin.config().enabled {
                            return Ok::<_, String>(None);
                        }
                        let plugin = Arc::new(plugin);
                        let core: Arc<dyn Plugin> = plugin.clone();
                        let tui: Arc<dyn pi::plugin::ratatui::TuiPlugin> = plugin;
                        Ok::<_, String>(Some((core, tui)))
                    })
                });
            }
            if should_register_builtin_tui_plugin(
                &native_descriptors,
                pi_plugin_starline::STARLINE_PLUGIN_ID,
            ) {
                let js_claims_starline =
                    self.javascript.is_some_and(|js| js.has_command("starline"));
                let global_path = agent_dir.join("starline.json");
                let project_path = execution_dir.join(".pi").join("starline.json");
                builder = builder.map_runtime_builder(move |inner| {
                    inner.prepare_tui_plugin_with(move |_| {
                        let store = Arc::new(pi_plugin_starline::FileStarlineSettingsStore::new(
                            Some(global_path.clone()),
                            Some(project_path.clone()),
                            project_trusted,
                        ));
                        let plugin = pi_plugin_starline::StarlinePlugin::from_store(store)?;
                        if js_claims_starline && !plugin.config().enabled {
                            return Ok::<_, String>(None);
                        }
                        let plugin = Arc::new(plugin);
                        let core: Arc<dyn Plugin> = plugin.clone();
                        let tui: Arc<dyn pi::plugin::ratatui::TuiPlugin> = plugin;
                        Ok::<_, String>(Some((core, tui)))
                    })
                });
            }
        }
        if let Some(controller) = self.permission_controller {
            let controller = Arc::clone(controller);
            let is_subagent = self.is_subagent;
            builder = builder.plugin_factory(move || {
                pi_permissions::InteractivePermissionGate::new(Arc::clone(&controller), is_subagent)
            });
        }
        if let Some(budget_service) = self.budget_service
            && !native_descriptors
                .iter()
                .any(|descriptor| descriptor.id == pi_plugin_budget::BUDGET_PLUGIN_ID)
        {
            let service = Arc::clone(budget_service);
            let origin_override = self.budget_origin_override.map(str::to_owned);
            builder = builder.plugin_factory(move || {
                let plugin = pi_plugin_budget::BudgetPlugin::new(Arc::clone(&service));
                match &origin_override {
                    Some(origin) => plugin.with_origin_override(origin.clone()),
                    None => plugin,
                }
            });
        }
        if let Some(plugin) = self.mcp {
            let plugin = Arc::clone(plugin);
            builder = builder.try_plugin_arc(move || Ok::<_, String>(Arc::clone(&plugin)));
        }
        if let Some(js_generation) = self.javascript {
            for plugin in js_generation.plugins() {
                builder = builder.try_plugin_arc({
                    let plugin = Arc::clone(&plugin);
                    move || Ok::<_, String>(Arc::clone(&plugin))
                });
            }
            for plugin in js_generation.provider_plugins() {
                builder = builder.try_provider_arc({
                    let plugin = Arc::clone(&plugin);
                    move || Ok::<_, String>(Arc::clone(&plugin))
                });
            }
        }
        builder = builder.apply_overlay(overlay);
        let mut env = coding_environment(
            workspace,
            Some(CodingHostContext::new(&config.agent_dir, project_trusted)),
        );
        if let Some(lease) = base_tool_lease {
            env = env.with_extension(lease);
        }
        builder = builder
            .env(env)
            .plugin(self.workspace_plugin.clone())
            // Tool images are product policy, and normalization must observe the final result
            // after native, MCP, JavaScript, session-overlay, and workspace hooks have run.
            .plugin_factory({
                let auto_resize = settings.values.images.auto_resize;
                move || {
                    ToolResultImageNormalizer::new(auto_resize)
                        .with_plugin_id(CODING_IMAGE_NORMALIZER_ID)
                }
            });

        let mut resources = ResourceLoaderOptions::new(&config.cwd, &config.agent_dir);
        resources.project_trusted = project_trusted && config.discover_prompt_resources;
        resources.load_context_files = config.discover_prompt_resources;
        resources.discover_prompt_files = config.discover_prompt_resources;

        let background_tasks_enabled = self.background_tasks.is_some();
        let active_tools = initial_configured_tools(
            config,
            settings,
            features,
            memory_flags,
            background_tasks_enabled,
        );

        let captured_context_files: crate::prompt::ContextFilesCapture = Arc::new(Mutex::new(None));

        let runtime = builder
            .thinking_level(settings_thinking_level(
                config.thinking,
                settings.values.default_thinking_level,
            ))
            .thinking_budgets(settings_thinking_budgets(&settings.values))
            .cache_retention(settings_cache_retention(settings.values.cache_retention))
            .block_images(settings.values.images.block_images)
            .active_tools(active_tools)
            .max_tool_iterations(None)
            .queue_modes(
                settings_queue_mode(settings.values.steering_mode),
                settings_queue_mode(settings.values.follow_up_mode),
            )
            .telemetry(telemetry)
            .system_prompt(
                CodingSystemPrompt::new(Default::default())
                    .resources(resources.clone())
                    .skill_options(features.skills.then(|| skill_options.clone()))
                    .skill_handoff(features.skills.then(|| Arc::clone(&prepared_skills)))
                    .captured_context_files(Arc::clone(&captured_context_files))
                    .into(),
            )
            .build()?;

        let resolved_base_tools = resolve_active_tools(
            &runtime,
            config,
            settings,
            features,
            memory_flags,
            background_tasks_enabled,
        )?;

        let selection = initial_model_request(
            config.requested_provider.as_deref(),
            config.model.as_deref(),
            &settings.values,
        )
        .select(&runtime)
        .map_err(|error| RuntimeError::Build(error.to_string()))?;

        let context_files = captured_context_files
            .lock()
            .ok()
            .and_then(|mut guard| guard.take())
            .unwrap_or_else(|| crate::prompt::resources::load_resources(&resources).context_files)
            .into_iter()
            .map(|file| StartupResourceEntry {
                scope: infer_resource_scope(&file.path, &config.cwd, &config.agent_dir),
                source: None,
                name: compact_file_label(&file.path, &config.cwd),
                path: file.path.display().to_string(),
            })
            .collect();
        let (prompts, mut diagnostics) = captured_prompts
            .lock()
            .map(|guard| guard.clone())
            .unwrap_or_default();
        let (skills, skill_diagnostics) = captured_skills
            .lock()
            .map(|guard| guard.clone())
            .unwrap_or_default();
        diagnostics.extend(skill_diagnostics);
        if let Ok(mut native_init_diagnostics) = captured_native_init_diagnostics.lock() {
            for diag in native_init_diagnostics.drain(..) {
                diagnostics.push(StartupResourceDiagnostic {
                    category: "Native plugin issues".to_string(),
                    message: diag.message,
                    winner: None,
                    loser: Some(diag.path.display().to_string()),
                });
            }
        }
        for diag in runtime.resource_diagnostics() {
            let category = match diag.source.as_deref() {
                Some("extension") => "Extension issues",
                Some("native_plugin") => "Native plugin issues",
                _ => "Resource warnings",
            };
            let loser = diag.display_source();
            diagnostics.push(StartupResourceDiagnostic {
                category: category.to_string(),
                message: diag.message,
                winner: None,
                loser,
            });
        }

        Ok(RuntimeBuildOutcome {
            runtime,
            resolved_base_tools,
            initial_model_fallback_message: selection.fallback_message,
            context_files,
            skills,
            prompts,
            diagnostics,
        })
    }
}

fn resolve_base_tool_selection(
    settings: &GenerationSettings,
    background_tasks_enabled: bool,
    registered_tools: Option<&HashSet<String>>,
) -> Vec<String> {
    let mut seen = HashSet::new();
    let candidates: Box<dyn Iterator<Item = &str>> = match &settings.values.default_tools {
        Some(configured) => Box::new(
            configured
                .iter()
                .map(String::as_str)
                .filter(|name| !is_feature_tool_name(name)),
        ),
        None => Box::new(DEFAULT_BASE_TOOLS.into_iter()),
    };
    let mut base: Vec<String> = candidates
        .filter(|name| {
            registered_tools.is_none_or(|registered| registered.contains(*name))
                && seen.insert((*name).to_string())
        })
        .map(str::to_string)
        .collect();
    // Companion management tool `bg_task` follows active detachable tools (`bash`,
    // `powershell`, `codemode`) rather than leaking into restricted presets (e.g. read-only).
    if background_tasks_enabled
        && base
            .iter()
            .any(|name| BACKGROUND_CAPABLE_TOOLS.contains(&name.as_str()))
        && registered_tools.is_none_or(|registered| registered.contains(BACKGROUND_TASK_TOOL_NAME))
        && seen.insert(BACKGROUND_TASK_TOOL_NAME.to_string())
    {
        base.push(BACKGROUND_TASK_TOOL_NAME.to_string());
    }
    base
}

fn append_enabled_feature_tools(
    active_tools: &mut Vec<String>,
    seen: &mut HashSet<String>,
    features: Features,
    memory: ActiveMemoryFlags,
    registered_tools: Option<&HashSet<String>>,
) {
    for (name, activation) in FEATURE_DEFAULT_TOOLS {
        if activation.is_active(features, memory)
            && registered_tools.is_none_or(|registered| registered.contains(name))
            && seen.insert(name.to_string())
        {
            active_tools.push(name.to_string());
        }
    }
}

fn is_known_registered_first_party_tool(
    name: &str,
    features: Features,
    memory: ActiveMemoryFlags,
    background_tasks_enabled: bool,
) -> bool {
    is_ordinary_builtin_tool(name, background_tasks_enabled)
        || FEATURE_DEFAULT_TOOLS
            .iter()
            .any(|(tool, activation)| *tool == name && activation.is_active(features, memory))
}

fn initial_configured_tools(
    config: &Config,
    settings: &GenerationSettings,
    features: Features,
    memory: ActiveMemoryFlags,
    background_tasks_enabled: bool,
) -> Vec<String> {
    if config.disable_tools {
        return Vec::new();
    }
    if let Some(selected) = &config.selected_tools {
        let mut seen = HashSet::new();
        return selected
            .iter()
            .filter(|name| {
                is_known_registered_first_party_tool(
                    name,
                    features,
                    memory,
                    background_tasks_enabled,
                ) && seen.insert((*name).clone())
            })
            .cloned()
            .collect();
    }
    let mut active_tools = resolve_base_tool_selection(settings, background_tasks_enabled, None)
        .into_iter()
        .filter(|name| is_ordinary_builtin_tool(name, background_tasks_enabled))
        .collect::<Vec<_>>();
    let mut seen = active_tools.iter().cloned().collect::<HashSet<_>>();
    append_enabled_feature_tools(&mut active_tools, &mut seen, features, memory, None);
    active_tools
}

fn resolve_active_tools(
    runtime: &PiRuntime,
    config: &Config,
    settings: &GenerationSettings,
    features: Features,
    memory: ActiveMemoryFlags,
    background_tasks_enabled: bool,
) -> Result<Option<Vec<String>>, RuntimeError> {
    let registered_tools = runtime
        .tool_specs()
        .into_iter()
        .map(|spec| spec.name)
        .collect::<HashSet<_>>();
    let (active_tools, resolved_base_tools) = if config.disable_tools {
        (Vec::new(), None)
    } else if let Some(selected) = &config.selected_tools {
        let mut seen = HashSet::new();
        let explicit = selected
            .iter()
            .filter(|tool| registered_tools.contains(*tool) && seen.insert((*tool).clone()))
            .cloned()
            .collect();
        (explicit, None)
    } else {
        let base_tools = resolve_base_tool_selection(
            settings,
            background_tasks_enabled,
            Some(&registered_tools),
        );
        let mut active_tools = base_tools.clone();
        let mut seen = active_tools.iter().cloned().collect::<HashSet<_>>();
        append_enabled_feature_tools(
            &mut active_tools,
            &mut seen,
            features,
            memory,
            Some(&registered_tools),
        );
        for spec in runtime.default_tool_specs() {
            if !is_known_registered_first_party_tool(
                &spec.name,
                features,
                memory,
                background_tasks_enabled,
            ) && seen.insert(spec.name.clone())
            {
                active_tools.push(spec.name);
            }
        }
        (active_tools, Some(base_tools))
    };
    if runtime.active_tools() != active_tools {
        runtime.set_active_tools(active_tools)?;
    }
    Ok(resolved_base_tools)
}

/// Product extension activation policy; managed children retain their tool ceiling.
pub(super) fn additional_active_tools(
    runtime: &PiRuntime,
    features: Features,
    memory: ActiveMemoryFlags,
    background_tasks_enabled: bool,
    reload_registered_tools: Option<&[String]>,
    reload_added_base_tools: &[String],
) -> Vec<String> {
    if runtime.execution_origin() != pi_plugin::SessionExecutionOrigin::User {
        return Vec::new();
    }
    runtime
        .active_tools()
        .into_iter()
        .filter(|name| {
            !is_known_registered_first_party_tool(name, features, memory, background_tasks_enabled)
                || reload_registered_tools.is_some_and(|previous| !previous.contains(name))
                || reload_added_base_tools.contains(name)
        })
        .collect()
}

/// Prepare once before cross-plugin wiring so memory and Skills share one
/// candidate's enablement decision. ProductSessionFactory calls this on every reload.
pub(super) fn prepare_memory(
    config: &Config,
    settings: &GenerationSettings,
    project_trusted: bool,
    project_trust: Option<&crate::ProjectTrustService>,
    auto_dream_enabled: bool,
) -> Result<Option<ActiveMemoryPlugin>, String> {
    if !config.effective_features(&settings.values).memory {
        return Ok(None);
    }
    let profile = load_memory_profile(&config.agent_dir).map_err(|e| e.to_string())?;
    if !profile.enabled {
        return Ok(None);
    }
    match profile.provider.as_str() {
        HERMES_MEMORY_PROVIDER_ID => {
            let workspace = config
                .workspace
                .clone()
                .unwrap_or_else(|| WorkspaceSpec::from_cwd(&config.cwd).snapshot());
            let context = coding_prepare_context(workspace, &config.agent_dir, project_trusted);
            HermesMemoryPlugin::prepare(&context, Default::default())
                .map(|plugin| plugin.map(|p| ActiveMemoryPlugin::Hermes(Arc::new(p))))
                // Keep the product's existing memory diagnostics when adapting the
                // ordinary factory error, which otherwise adds a generic plugin prefix.
                .map_err(|error| match error {
                    PrepareError::InvalidOptions(message)
                    | PrepareError::Initialization(message) => message,
                })
        }
        WIKI_MEMORY_PROVIDER_ID => {
            let wiki_cfg = profile.wiki.ok_or_else(|| {
                "memory.json selects provider wiki without a resolved WikiMemoryConfig".to_owned()
            })?;
            let store = Arc::new(WikiMemoryStore::open(wiki_cfg).map_err(|err| err.to_string())?);
            let dream_service = crate::build_coding_dream_service(
                config.clone(),
                project_trust.cloned(),
                Arc::clone(&store),
            );
            Ok(Some(ActiveMemoryPlugin::Wiki(Arc::new(
                WikiMemoryPlugin::new(store).with_dream_service(dream_service, auto_dream_enabled),
            ))))
        }
        unknown => Err(format!(
            "memory.json selects unknown provider {unknown}; registered providers: {HERMES_MEMORY_PROVIDER_ID}, {WIKI_MEMORY_PROVIDER_ID}"
        )),
    }
}

fn build_prompt_template_loader_options(
    config: &Config,
    settings: &GenerationSettings,
    project_trusted: bool,
) -> PromptTemplateLoaderOptions {
    let mut options = PromptTemplateLoaderOptions::new(&config.cwd, &config.agent_dir);
    options.include_defaults = false;
    options.project_trusted = project_trusted;

    // 1. Explicit CLI `-e` package prompts survive `--no-prompt-templates`.
    for resource in settings
        .js_prompt_resources
        .iter()
        .filter(|resource| resource.explicit_cli)
    {
        options.sourced_paths.push(package_prompt_entry(resource));
    }

    // 2. Automatic discovery, settings.prompts, and configured packages.
    if config.discover_prompt_templates {
        let scoped = &settings.prompt_settings;
        let workspace_base_str = scoped.workspace_base.to_string_lossy().into_owned();
        for path in &scoped.workspace_plain_paths {
            options.sourced_paths.push(
                PromptPathEntry::new(path, PromptTemplateSourceKind::Project)
                    .recursive(true)
                    .with_patterns(scoped.workspace_patterns.clone(), &scoped.workspace_base)
                    .with_source_info(CommandSourceInfo {
                        path: String::new(),
                        source: "local".to_string(),
                        scope: CommandSourceScope::Project,
                        origin: CommandSourceOrigin::TopLevel,
                        base_dir: Some(workspace_base_str.clone()),
                        changelog_path: None,
                    }),
            );
        }

        let project_base_str = scoped.project_base.to_string_lossy().into_owned();
        for path in &scoped.project_plain_paths {
            options.sourced_paths.push(
                PromptPathEntry::new(path, PromptTemplateSourceKind::Project)
                    .recursive(true)
                    .with_patterns(scoped.project_patterns.clone(), &scoped.project_base)
                    .with_source_info(CommandSourceInfo {
                        path: String::new(),
                        source: "local".to_string(),
                        scope: CommandSourceScope::Project,
                        origin: CommandSourceOrigin::TopLevel,
                        base_dir: Some(project_base_str.clone()),
                        changelog_path: None,
                    }),
            );
        }

        if project_trusted {
            options.sourced_paths.push(
                PromptPathEntry::new(
                    config.cwd.join(".pi").join("prompts"),
                    PromptTemplateSourceKind::Project,
                )
                .with_patterns(scoped.project_patterns.clone(), &scoped.project_base)
                .overrides_only(true)
                .with_source_info(CommandSourceInfo {
                    path: String::new(),
                    source: "auto".to_string(),
                    scope: CommandSourceScope::Project,
                    origin: CommandSourceOrigin::TopLevel,
                    base_dir: Some(project_base_str),
                    changelog_path: None,
                }),
            );
        }

        let user_base_str = scoped.user_base.to_string_lossy().into_owned();
        for path in &scoped.user_plain_paths {
            options.sourced_paths.push(
                PromptPathEntry::new(path, PromptTemplateSourceKind::User)
                    .recursive(true)
                    .with_patterns(scoped.user_patterns.clone(), &scoped.user_base)
                    .with_source_info(CommandSourceInfo {
                        path: String::new(),
                        source: "local".to_string(),
                        scope: CommandSourceScope::User,
                        origin: CommandSourceOrigin::TopLevel,
                        base_dir: Some(user_base_str.clone()),
                        changelog_path: None,
                    }),
            );
        }

        options.sourced_paths.push(
            PromptPathEntry::new(
                config.agent_dir.join("prompts"),
                PromptTemplateSourceKind::User,
            )
            .with_patterns(scoped.user_patterns.clone(), &scoped.user_base)
            .overrides_only(true)
            .with_source_info(CommandSourceInfo {
                path: String::new(),
                source: "auto".to_string(),
                scope: CommandSourceScope::User,
                origin: CommandSourceOrigin::TopLevel,
                base_dir: Some(user_base_str),
                changelog_path: None,
            }),
        );

        for resource in settings
            .js_prompt_resources
            .iter()
            .filter(|resource| !resource.explicit_cli)
        {
            options.sourced_paths.push(package_prompt_entry(resource));
        }
    }

    // 3. Extension `resources_discover` prompts survive `--no-prompt-templates`.
    for path in &settings.extension_prompt_paths {
        options.sourced_paths.push(
            PromptPathEntry::new(path, PromptTemplateSourceKind::Additional).with_source_info(
                CommandSourceInfo {
                    path: String::new(),
                    source: "local".to_string(),
                    scope: CommandSourceScope::Temporary,
                    origin: CommandSourceOrigin::TopLevel,
                    base_dir: None,
                    changelog_path: None,
                },
            ),
        );
    }

    // 4. Explicit CLI `--prompt-template` paths survive `--no-prompt-templates` and report missing paths.
    for path in &config.explicit_prompt_paths {
        options.sourced_paths.push(
            PromptPathEntry::new(path, PromptTemplateSourceKind::Additional)
                .report_missing(true)
                .with_source_info(CommandSourceInfo {
                    path: String::new(),
                    source: "cli".to_string(),
                    scope: CommandSourceScope::Temporary,
                    origin: CommandSourceOrigin::TopLevel,
                    base_dir: None,
                    changelog_path: None,
                }),
        );
    }

    options
}

pub(super) fn skill_startup_diagnostic(diag: &SkillDiagnostic) -> StartupResourceDiagnostic {
    if let Some(collision) = &diag.collision {
        StartupResourceDiagnostic {
            category: "Skill warnings".to_string(),
            message: format!("\"{}\" collision:", collision.name),
            winner: Some(collision.winner_path.display().to_string()),
            loser: Some(diag.path.display().to_string()),
        }
    } else {
        StartupResourceDiagnostic {
            category: "Skill warnings".to_string(),
            message: diag.message.clone(),
            winner: None,
            loser: Some(diag.path.display().to_string()),
        }
    }
}

fn package_prompt_entry(
    resource: &pi_js_package_manager::ResolvedPromptResource,
) -> PromptPathEntry {
    let (kind, scope) = match resource.scope {
        pi_js_package_manager::ResolvedResourceScope::Workspace
        | pi_js_package_manager::ResolvedResourceScope::Project => (
            PromptTemplateSourceKind::Project,
            CommandSourceScope::Project,
        ),
        pi_js_package_manager::ResolvedResourceScope::User => {
            (PromptTemplateSourceKind::User, CommandSourceScope::User)
        }
        pi_js_package_manager::ResolvedResourceScope::Temporary => (
            PromptTemplateSourceKind::Additional,
            CommandSourceScope::Temporary,
        ),
    };
    let origin = match resource.origin {
        pi_js_package_manager::ResolvedResourceOrigin::Package => CommandSourceOrigin::Package,
        pi_js_package_manager::ResolvedResourceOrigin::TopLevel => CommandSourceOrigin::TopLevel,
    };
    PromptPathEntry::new(&resource.path, kind).with_source_info(CommandSourceInfo {
        path: String::new(),
        source: resource.source.clone(),
        scope,
        origin,
        base_dir: Some(resource.base_dir.to_string_lossy().into_owned()),
        changelog_path: None,
    })
}
