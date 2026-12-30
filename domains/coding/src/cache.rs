//! Stamp-validated generation resource cache (`WorkspaceGenerationCache`) shared across
//! `ProductSessionFactory` generations, reloads, and spawned subagents.
//!
//! Each resource category (providers, skills, prompt templates, project context resources,
//! native plugin discovery, and settings) stores its own `(dev, ino, mtime_ns, size)` stamps
//! so mutating a single file (e.g. `SKILL.md`, `AGENTS.md`, or `models.json`) invalidates only
//! that category while unchanged resources hit cache in sub-millisecond time.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::UNIX_EPOCH;

use pi::prompts::{PromptTemplateLoaderOptions, PromptTemplatesPlugin};
use pi::providers::catalog::BuiltinProviderSet;
use pi::runtime::ResourceDiagnostic;
use pi::skills::{SkillCatalog, SkillLoaderOptions};
use pi_plugin_manager::{
    NativePluginDiagnostic, NativePluginLoader, NativePluginLoaderOptions, NativePlugins,
};
use pi_settings::{SettingsContext, SettingsManager, SettingsSnapshot};
use pi_wire_openai::CodexCredentials;

use crate::prompt::{LoadedResources, ResourceLoaderOptions, load_resources};

/// Cross-platform filesystem stamp capturing `(dev, ino, mtime_ns, size)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileStamp {
    pub(crate) dev: u64,
    pub(crate) ino: u64,
    pub(crate) mtime_ns: u128,
    pub(crate) size: u64,
}

impl FileStamp {
    pub(crate) fn of(path: &Path) -> Option<Self> {
        let meta = std::fs::metadata(path).ok()?;
        let mtime_ns = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map_or(0, |d| d.as_nanos());
        #[cfg(unix)]
        let (dev, ino) = {
            use std::os::unix::fs::MetadataExt;
            (meta.dev(), meta.ino())
        };
        #[cfg(not(unix))]
        let (dev, ino) = (0, 0);
        Some(Self {
            dev,
            ino,
            mtime_ns,
            size: meta.len(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct WatchedPath {
    path: PathBuf,
    stamp: Option<FileStamp>,
}

impl WatchedPath {
    fn capture(path: PathBuf) -> Self {
        let stamp = FileStamp::of(&path);
        Self { path, stamp }
    }

    fn is_unchanged(&self) -> bool {
        FileStamp::of(&self.path) == self.stamp
    }
}

fn all_unchanged(watched: &[WatchedPath]) -> bool {
    watched.iter().all(WatchedPath::is_unchanged)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct BuiltinProvidersCacheKey {
    pub(crate) agent_dir: PathBuf,
    pub(crate) offline: bool,
    pub(crate) primary_provider: String,
    pub(crate) primary_base_url: String,
    pub(crate) primary_api_key: Option<String>,
}

struct CachedBuiltinProviders {
    key: BuiltinProvidersCacheKey,
    watched: Vec<WatchedPath>,
    providers: BuiltinProviderSet,
    diagnostics: Vec<ResourceDiagnostic>,
    model_runtime: Option<Arc<pi_provider_core::ModelRuntime>>,
}

/// Zero-copy [`pi_provider_core::ProviderPlugin`] installing a cached immutable
/// [`pi_provider_core::ModelRuntime`] into a subagent or repeat generation.
#[derive(Clone)]
pub(crate) struct PrebuiltModelRuntimePlugin(pub(crate) Arc<pi_provider_core::ModelRuntime>);

#[pi_provider_core::provider_plugin]
impl pi_provider_core::ProviderPlugin for PrebuiltModelRuntimePlugin {
    fn id(&self) -> pi_core::PluginId {
        pi_core::PluginId::new("cached-builtin-model-runtime")
    }

    fn register(
        &self,
        context: &mut pi_provider_core::ProviderRegisterContext<'_>,
    ) -> pi_provider_core::Result<()> {
        context.install_prebuilt_model_runtime(Arc::clone(&self.0))
    }
}

struct CachedSkills {
    options: SkillLoaderOptions,
    watched: Vec<WatchedPath>,
    catalog: SkillCatalog,
    prompt_entries: Arc<Vec<pi::skills::SkillPromptEntry>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RenderedPromptKey {
    pub(crate) cwd: PathBuf,
    pub(crate) skill_catalog_revision: Option<u64>,
    pub(crate) selected_tools: Vec<String>,
    pub(crate) hidden_tools: Vec<String>,
    pub(crate) custom_prompt: Option<String>,
    pub(crate) force_system_prompt: Option<String>,
    pub(crate) append_system_prompt: String,
    pub(crate) context_files: Vec<crate::prompt::ContextFile>,
    pub(crate) tool_snippets: std::collections::BTreeMap<String, String>,
    pub(crate) tool_guidelines: std::collections::BTreeMap<String, Vec<String>>,
    pub(crate) prompt_guidelines: Vec<String>,
    pub(crate) sections: Vec<(String, String)>,
}

struct CachedRenderedPrompt {
    key: RenderedPromptKey,
    output: pi::PromptOutput,
}

struct CachedPrompts {
    options: PromptTemplateLoaderOptions,
    watched: Vec<WatchedPath>,
    plugin: PromptTemplatesPlugin,
}

struct CachedResources {
    options: ResourceLoaderOptions,
    watched: Vec<WatchedPath>,
    resources: LoadedResources,
}

struct CachedNativePlugins {
    options: NativePluginLoaderOptions,
    watched: Vec<WatchedPath>,
    plugins: NativePlugins,
    diagnostics: Vec<NativePluginDiagnostic>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SettingsCacheKey {
    agent_dir: PathBuf,
    cwd: PathBuf,
    project_trusted: bool,
    workspace_overlay_json: Option<String>,
}

struct CachedSettings {
    key: SettingsCacheKey,
    watched: Vec<WatchedPath>,
    snapshot: SettingsSnapshot,
}

struct CachedCodexCredentials {
    watched: Vec<WatchedPath>,
    credentials: CodexCredentials,
}

struct CachedWikiStore {
    agent_dir: PathBuf,
    watched: Vec<WatchedPath>,
    store: Arc<pi_plugin_memory::WikiMemoryStore>,
}

const WORKSPACE_CACHE_LRU_CAP: usize = 8;

/// Shared stamp-validated generation cache owned by [`crate::ProductSessionFactory`]
/// and shared across [`crate::mux::CodingSessionPool`] sessions.
#[derive(Default)]
pub(crate) struct WorkspaceGenerationCache {
    builtin_providers: Mutex<Option<CachedBuiltinProviders>>,
    skills: Mutex<Vec<CachedSkills>>,
    prompts: Mutex<Vec<CachedPrompts>>,
    resources: Mutex<Option<CachedResources>>,
    native_plugins: Mutex<Option<CachedNativePlugins>>,
    settings: Mutex<Vec<CachedSettings>>,
    codex_credentials: Mutex<Option<CachedCodexCredentials>>,
    wiki_store: Mutex<Option<CachedWikiStore>>,
    rendered_prompt: Mutex<Vec<CachedRenderedPrompt>>,
}

impl WorkspaceGenerationCache {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn get_builtin_providers(
        &self,
        key: &BuiltinProvidersCacheKey,
    ) -> Option<(
        BuiltinProviderSet,
        Vec<ResourceDiagnostic>,
        Option<Arc<pi_provider_core::ModelRuntime>>,
    )> {
        let guard = self
            .builtin_providers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let entry = guard.as_ref()?;
        if entry.key == *key && all_unchanged(&entry.watched) {
            Some((
                entry.providers.clone(),
                entry.diagnostics.clone(),
                entry.model_runtime.clone(),
            ))
        } else {
            None
        }
    }

    pub(crate) fn put_builtin_providers(
        &self,
        key: BuiltinProvidersCacheKey,
        providers: BuiltinProviderSet,
        diagnostics: Vec<ResourceDiagnostic>,
    ) {
        let watched = provider_watched_paths(&key.agent_dir);
        *self
            .builtin_providers
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(CachedBuiltinProviders {
            key,
            watched,
            providers,
            diagnostics,
            model_runtime: None,
        });
    }

    pub(crate) fn put_model_runtime(
        &self,
        key: &BuiltinProvidersCacheKey,
        runtime: Arc<pi_provider_core::ModelRuntime>,
    ) {
        let mut guard = self
            .builtin_providers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = guard.as_mut()
            && entry.key == *key
        {
            entry.model_runtime = Some(runtime);
        }
    }

    pub(crate) fn load_codex_credentials(&self) -> CodexCredentials {
        {
            let guard = self
                .codex_credentials
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = guard.as_ref()
                && all_unchanged(&entry.watched)
            {
                return entry.credentials.clone();
            }
        }
        let watched = codex_watched_paths();
        let credentials = CodexCredentials::discover();
        *self
            .codex_credentials
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(CachedCodexCredentials {
            watched,
            credentials: credentials.clone(),
        });
        credentials
    }

    pub(crate) fn invalidate_models(&self) {
        *self
            .builtin_providers
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
        *self
            .codex_credentials
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
    }

    pub(crate) fn invalidate_commands(&self, cwd: Option<&Path>) {
        let target_canon =
            cwd.map(|p| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf()));
        let matches_cwd = |entry_cwd: &Path| -> bool {
            let Some(ref target) = target_canon else {
                return true;
            };
            let entry_canon =
                std::fs::canonicalize(entry_cwd).unwrap_or_else(|_| entry_cwd.to_path_buf());
            entry_canon == *target
        };
        self.skills
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|entry| !matches_cwd(&entry.options.cwd));
        self.prompts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|entry| !matches_cwd(&entry.options.cwd));
    }

    pub(crate) fn invalidate_settings(&self, cwd: Option<&Path>) {
        let target_canon =
            cwd.map(|p| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf()));
        let matches_cwd = |entry_cwd: &Path| -> bool {
            let Some(ref target) = target_canon else {
                return true;
            };
            let entry_canon =
                std::fs::canonicalize(entry_cwd).unwrap_or_else(|_| entry_cwd.to_path_buf());
            entry_canon == *target
        };
        self.settings
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|entry| !matches_cwd(&entry.key.cwd));
    }

    pub(crate) fn watched_command_roots_for(&self, cwd: &Path) -> Vec<PathBuf> {
        let target_canon = std::fs::canonicalize(cwd).unwrap_or_else(|_| cwd.to_path_buf());
        let mut seen = std::collections::HashSet::new();
        let mut dirs = Vec::new();
        let mut push_dir = |path: &Path| {
            let dir = if path.is_dir() {
                path
            } else if path.is_file() {
                match path.parent() {
                    Some(parent) => parent,
                    None => return,
                }
            } else {
                return;
            };
            if seen.insert(dir.to_path_buf()) {
                dirs.push(dir.to_path_buf());
            }
        };
        {
            let guard = self.skills.lock().unwrap_or_else(|e| e.into_inner());
            for entry in guard.iter() {
                let entry_canon = std::fs::canonicalize(&entry.options.cwd)
                    .unwrap_or_else(|_| entry.options.cwd.clone());
                if entry_canon == target_canon {
                    for watched in &entry.watched {
                        push_dir(&watched.path);
                    }
                }
            }
        }
        {
            let guard = self.prompts.lock().unwrap_or_else(|e| e.into_inner());
            for entry in guard.iter() {
                let entry_canon = std::fs::canonicalize(&entry.options.cwd)
                    .unwrap_or_else(|_| entry.options.cwd.clone());
                if entry_canon == target_canon {
                    for watched in &entry.watched {
                        push_dir(&watched.path);
                    }
                }
            }
        }
        dirs
    }

    pub(crate) fn load_settings(
        &self,
        manager: &SettingsManager,
        agent_dir: &Path,
        context: &SettingsContext,
    ) -> SettingsSnapshot {
        let key = SettingsCacheKey {
            agent_dir: agent_dir.to_path_buf(),
            cwd: context.cwd.clone(),
            project_trusted: context.project_trusted,
            workspace_overlay_json: context.workspace_overlay.as_ref().map(|v| format!("{v:?}")),
        };
        {
            let mut guard = self.settings.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(pos) = guard.iter().position(|entry| entry.key == key) {
                if all_unchanged(&guard[pos].watched) {
                    let hit = guard.remove(pos);
                    let snap = hit.snapshot.clone();
                    guard.push(hit);
                    return snap;
                }
                guard.remove(pos);
            }
        }
        let watched = vec![
            WatchedPath::capture(agent_dir.join("settings.json")),
            WatchedPath::capture(agent_dir.join("workspaces.json")),
            WatchedPath::capture(context.cwd.join(".pi").join("settings.json")),
        ];
        let snapshot = manager.load(context);
        let mut guard = self.settings.lock().unwrap_or_else(|e| e.into_inner());
        guard.retain(|entry| entry.key != key);
        if guard.len() >= WORKSPACE_CACHE_LRU_CAP {
            guard.remove(0);
        }
        guard.push(CachedSettings {
            key,
            watched,
            snapshot: snapshot.clone(),
        });
        snapshot
    }

    /// Returns cached [`SkillCatalog`] and precomputed [`pi::skills::SkillPromptEntry`] list.
    pub(crate) fn load_skills_with_entries(
        &self,
        options: &SkillLoaderOptions,
    ) -> (SkillCatalog, Arc<Vec<pi::skills::SkillPromptEntry>>) {
        {
            let mut guard = self.skills.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(pos) = guard.iter().position(|entry| entry.options == *options) {
                if all_unchanged(&guard[pos].watched) {
                    let hit = guard.remove(pos);
                    let out = (hit.catalog.clone(), Arc::clone(&hit.prompt_entries));
                    guard.push(hit);
                    return out;
                }
                guard.remove(pos);
            }
        }
        let (catalog, skill_watched) = SkillCatalog::load_with_watched_paths(options);
        let prompt_entries = Arc::new(
            catalog
                .skills()
                .iter()
                .filter(|skill| !skill.is_inline())
                .map(|skill| catalog.prompt_entry(skill))
                .collect::<Vec<_>>(),
        );
        let watched = skill_watched
            .into_iter()
            .map(|item| WatchedPath {
                path: item.path,
                stamp: item.stamp.map(|s| FileStamp {
                    dev: s.dev,
                    ino: s.ino,
                    mtime_ns: s.mtime_ns,
                    size: s.size,
                }),
            })
            .collect();
        let mut guard = self.skills.lock().unwrap_or_else(|e| e.into_inner());
        guard.retain(|entry| entry.options != *options);
        if guard.len() >= WORKSPACE_CACHE_LRU_CAP {
            guard.remove(0);
        }
        guard.push(CachedSkills {
            options: options.clone(),
            watched,
            catalog: catalog.clone(),
            prompt_entries: Arc::clone(&prompt_entries),
        });
        (catalog, prompt_entries)
    }

    pub(crate) fn load_skills(&self, options: &SkillLoaderOptions) -> SkillCatalog {
        self.load_skills_with_entries(options).0
    }

    pub(crate) fn get_rendered_prompt(&self, key: &RenderedPromptKey) -> Option<pi::PromptOutput> {
        let guard = self
            .rendered_prompt
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard
            .iter()
            .find(|entry| entry.key == *key)
            .map(|entry| clone_prompt_output(&entry.output))
    }

    pub(crate) fn put_rendered_prompt(&self, key: RenderedPromptKey, output: &pi::PromptOutput) {
        let mut guard = self
            .rendered_prompt
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = guard.iter_mut().find(|entry| entry.key == key) {
            existing.output = clone_prompt_output(output);
            return;
        }
        if guard.len() >= 8 {
            guard.remove(0);
        }
        guard.push(CachedRenderedPrompt {
            key,
            output: clone_prompt_output(output),
        });
    }

    pub(crate) fn load_prompts(
        &self,
        options: &PromptTemplateLoaderOptions,
    ) -> PromptTemplatesPlugin {
        {
            let mut guard = self.prompts.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(pos) = guard.iter().position(|entry| entry.options == *options) {
                if all_unchanged(&guard[pos].watched) {
                    let hit = guard.remove(pos);
                    let plugin = hit.plugin.clone();
                    guard.push(hit);
                    return plugin;
                }
                guard.remove(pos);
            }
        }
        let plugin = PromptTemplatesPlugin::load(options.clone());
        let watched = prompt_watched_paths(options, &plugin);
        let mut guard = self.prompts.lock().unwrap_or_else(|e| e.into_inner());
        guard.retain(|entry| entry.options != *options);
        if guard.len() >= WORKSPACE_CACHE_LRU_CAP {
            guard.remove(0);
        }
        guard.push(CachedPrompts {
            options: options.clone(),
            watched,
            plugin: plugin.clone(),
        });
        plugin
    }

    pub(crate) fn load_resources(&self, options: &ResourceLoaderOptions) -> LoadedResources {
        {
            let guard = self.resources.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = guard.as_ref()
                && entry.options == *options
                && all_unchanged(&entry.watched)
            {
                return entry.resources.clone();
            }
        }
        let resources = load_resources(options);
        let watched = resource_watched_paths(options, &resources);
        *self.resources.lock().unwrap_or_else(|e| e.into_inner()) = Some(CachedResources {
            options: options.clone(),
            watched,
            resources: resources.clone(),
        });
        resources
    }

    pub(crate) fn discover_native_plugins(
        &self,
        options: &NativePluginLoaderOptions,
    ) -> (NativePlugins, Vec<NativePluginDiagnostic>) {
        {
            let guard = self
                .native_plugins
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = guard.as_ref()
                && entry.options == *options
                && all_unchanged(&entry.watched)
            {
                return (entry.plugins.clone(), entry.diagnostics.clone());
            }
        }
        let discovery = NativePluginLoader::new(options.clone()).discover_with_diagnostics();
        let watched = native_plugin_watched_paths(options, &discovery.plugins);
        let plugins = discovery.plugins.clone();
        let diagnostics = discovery.diagnostics.clone();
        *self
            .native_plugins
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(CachedNativePlugins {
            options: options.clone(),
            watched,
            plugins: discovery.plugins,
            diagnostics: discovery.diagnostics,
        });
        (plugins, diagnostics)
    }

    pub(crate) fn open_wiki_store(
        &self,
        agent_dir: &Path,
        config: pi_plugin_memory::WikiMemoryConfig,
    ) -> Result<Arc<pi_plugin_memory::WikiMemoryStore>, String> {
        {
            let guard = self.wiki_store.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(entry) = guard.as_ref()
                && entry.agent_dir == agent_dir
                && all_unchanged(&entry.watched)
            {
                return Ok(Arc::clone(&entry.store));
            }
        }
        let watched = vec![
            WatchedPath::capture(agent_dir.join("memory.json")),
            WatchedPath::capture(config.store_dir.clone()),
        ];
        let store = Arc::new(
            pi_plugin_memory::WikiMemoryStore::open(config).map_err(|err| err.to_string())?,
        );
        *self.wiki_store.lock().unwrap_or_else(|e| e.into_inner()) = Some(CachedWikiStore {
            agent_dir: agent_dir.to_path_buf(),
            watched,
            store: Arc::clone(&store),
        });
        Ok(store)
    }
}

fn clone_prompt_output(output: &pi::PromptOutput) -> pi::PromptOutput {
    pi::PromptOutput {
        system_prompt: output.system_prompt.clone(),
        sections: output.sections.clone(),
        transcript_sections: output.transcript_sections.clone(),
        active_tools: output.active_tools.clone(),
        forced: output.forced,
        contributions: output.contributions.clone(),
        options: output.options.clone(),
    }
}

fn provider_watched_paths(agent_dir: &Path) -> Vec<WatchedPath> {
    vec![
        WatchedPath::capture(agent_dir.join("models.json")),
        WatchedPath::capture(agent_dir.join("auth.json")),
        WatchedPath::capture(agent_dir.join("models-store.json")),
        WatchedPath::capture(agent_dir.join("cache").join("openrouter-models.json")),
        WatchedPath::capture(agent_dir.join("cache").join("radius-models.json")),
    ]
}

fn codex_watched_paths() -> Vec<WatchedPath> {
    let mut paths = Vec::new();
    if let Some(home) = std::env::var_os("CODEX_HOME")
        .map(PathBuf::from)
        .or_else(|| pi_core::path::user_home_dir().map(|h| h.join(".codex")))
    {
        paths.push(WatchedPath::capture(home.join("auth.json")));
    }
    paths
}

fn collect_watched_dirs(root: &Path, max_depth: usize, watched: &mut Vec<WatchedPath>) {
    watched.push(WatchedPath::capture(root.to_path_buf()));
    if max_depth == 0 || !root.is_dir() {
        return;
    }
    let Ok(entries) = std::fs::read_dir(root) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_watched_dirs(&path, max_depth - 1, watched);
        }
    }
}

fn prompt_watched_paths(
    options: &PromptTemplateLoaderOptions,
    plugin: &PromptTemplatesPlugin,
) -> Vec<WatchedPath> {
    let mut watched = Vec::with_capacity(plugin.templates().len() + 16);
    if options.include_defaults {
        collect_watched_dirs(&options.agent_dir.join("prompts"), 4, &mut watched);
        collect_watched_dirs(&options.cwd.join(".pi").join("prompts"), 4, &mut watched);
    }
    for entry in &options.sourced_paths {
        collect_watched_dirs(&entry.path, 4, &mut watched);
    }
    for path in &options.additional_paths {
        collect_watched_dirs(path, 4, &mut watched);
    }
    for template in plugin.templates() {
        if let Some(path) = template.file_path() {
            watched.push(WatchedPath::capture(path.to_path_buf()));
        }
    }
    watched
}

fn resource_watched_paths(
    options: &ResourceLoaderOptions,
    loaded: &LoadedResources,
) -> Vec<WatchedPath> {
    let mut watched = Vec::with_capacity(loaded.context_files.len() + 24);
    if options.discover_prompt_files {
        watched.push(WatchedPath::capture(options.agent_dir.join("SYSTEM.md")));
        watched.push(WatchedPath::capture(
            options.agent_dir.join("APPEND_SYSTEM.md"),
        ));
        if options.project_trusted {
            watched.push(WatchedPath::capture(
                options.cwd.join(".pi").join("SYSTEM.md"),
            ));
            watched.push(WatchedPath::capture(
                options.cwd.join(".pi").join("APPEND_SYSTEM.md"),
            ));
        }
    }
    if options.load_context_files {
        watched.push(WatchedPath::capture(options.agent_dir.clone()));
        for dir in options.cwd.ancestors() {
            watched.push(WatchedPath::capture(dir.to_path_buf()));
            watched.push(WatchedPath::capture(dir.join(".pi")));
        }
        for file in &loaded.context_files {
            watched.push(WatchedPath::capture(file.path.clone()));
        }
    }
    watched
}

fn native_plugin_watched_paths(
    options: &NativePluginLoaderOptions,
    plugins: &NativePlugins,
) -> Vec<WatchedPath> {
    let mut watched = Vec::with_capacity(plugins.descriptors().len() * 2 + 16);
    collect_watched_dirs(&options.agent_dir.join("plugins"), 4, &mut watched);
    collect_watched_dirs(&options.cwd.join(".pi").join("plugins"), 4, &mut watched);
    for path in &options.explicit_paths {
        collect_watched_dirs(path, 4, &mut watched);
    }
    for desc in plugins.descriptors() {
        watched.push(WatchedPath::capture(desc.artifact.clone()));
        if let Some(parent) = desc.artifact.parent() {
            watched.push(WatchedPath::capture(parent.join("pi-plugin.toml")));
        }
    }
    watched
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selective_invalidation_only_reloads_mutated_resource() {
        let tmp = tempfile::tempdir().unwrap();
        let cwd = tmp.path().join("project");
        let agent = tmp.path().join("agent");
        std::fs::create_dir_all(agent.join("skills/alpha")).unwrap();
        std::fs::create_dir_all(&cwd).unwrap();

        let skill_path = agent.join("skills/alpha/SKILL.md");
        std::fs::write(
            &skill_path,
            "---\nname: alpha\ndescription: v1 description\n---\nbody v1\n",
        )
        .unwrap();
        let agents_path = cwd.join("AGENTS.md");
        std::fs::write(&agents_path, "v1 agents instructions").unwrap();

        let cache = WorkspaceGenerationCache::new();
        let skill_opts = SkillLoaderOptions::new(&cwd, &agent);
        let res_opts = ResourceLoaderOptions::new(&cwd, &agent);

        let skills_1 = cache.load_skills(&skill_opts);
        let res_1 = cache.load_resources(&res_opts);
        assert_eq!(skills_1.skills()[0].description, "v1 description");
        assert_eq!(
            res_1.context_files.last().unwrap().content,
            "v1 agents instructions"
        );

        // Second call hits cache: same SkillCatalog revision!
        let skills_2 = cache.load_skills(&skill_opts);
        assert_eq!(skills_1.revision(), skills_2.revision());

        // Mutate AGENTS.md ONLY (different size guarantees distinct stamp even on coarse fs).
        std::fs::write(
            &agents_path,
            "v2 updated agents instructions with more text",
        )
        .unwrap();
        let skills_3 = cache.load_skills(&skill_opts);
        let res_2 = cache.load_resources(&res_opts);
        assert_eq!(
            skills_1.revision(),
            skills_3.revision(),
            "mutating AGENTS.md must NOT invalidate cached SkillCatalog"
        );
        assert_eq!(
            res_2.context_files.last().unwrap().content,
            "v2 updated agents instructions with more text"
        );

        // Now mutate SKILL.md ONLY: SkillCatalog must invalidate and advance revision.
        std::fs::write(
            &skill_path,
            "---\nname: alpha\ndescription: v2 refreshed description\n---\nbody v2\n",
        )
        .unwrap();
        let skills_4 = cache.load_skills(&skill_opts);
        assert_ne!(
            skills_1.revision(),
            skills_4.revision(),
            "mutating SKILL.md must invalidate cached SkillCatalog"
        );
        assert_eq!(skills_4.skills()[0].description, "v2 refreshed description");
    }

    #[test]
    fn nested_dot_pi_agents_and_nested_skill_subdir_invalidate_cache() {
        let tmp = tempfile::tempdir().unwrap();
        let cwd = tmp.path().join("project");
        let agent = tmp.path().join("agent");
        std::fs::create_dir_all(cwd.join(".pi")).unwrap();
        std::fs::create_dir_all(agent.join("skills/group")).unwrap();

        let cache = WorkspaceGenerationCache::new();
        let mut skill_opts = SkillLoaderOptions::new(&cwd, &agent);
        skill_opts.include_defaults = false;
        skill_opts.user_additional_paths.push(agent.join("skills"));
        let mut res_opts = ResourceLoaderOptions::new(&cwd, &agent);
        res_opts.project_trusted = true;

        let skills_1 = cache.load_skills(&skill_opts);
        let res_1 = cache.load_resources(&res_opts);
        assert!(skills_1.skills().is_empty());
        assert!(res_1.system_prompt.is_none());

        // Add SYSTEM.md inside pre-existing cwd/.pi/ (cwd mtime does NOT change)
        std::fs::write(cwd.join(".pi/SYSTEM.md"), "nested dot-pi system prompt").unwrap();
        // Add nested skill inside pre-existing agent/skills/group/ (agent/skills mtime does NOT change)
        std::fs::create_dir_all(agent.join("skills/group/beta")).unwrap();
        std::fs::write(
            agent.join("skills/group/beta/SKILL.md"),
            "---\nname: beta\ndescription: nested beta skill\n---\nbody\n",
        )
        .unwrap();

        let res_2 = cache.load_resources(&res_opts);
        assert_eq!(
            res_2.system_prompt.as_deref(),
            Some("nested dot-pi system prompt"),
            "creating cwd/.pi/SYSTEM.md inside existing .pi/ must invalidate resource cache"
        );
        let skills_2 = cache.load_skills(&skill_opts);
        assert!(
            skills_2.skills().iter().any(|s| s.name == "beta"),
            "creating a skill inside existing nested skill subdir must invalidate skill cache"
        );
    }

    #[test]
    fn deep_nested_skill_subdir_beyond_depth_four_invalidates_cache() {
        let tmp = tempfile::tempdir().unwrap();
        let cwd = tmp.path().join("project");
        let agent = tmp.path().join("agent");
        let deep_parent = agent.join("skills/a/b/c/d/e");
        std::fs::create_dir_all(&cwd).unwrap();
        std::fs::create_dir_all(&deep_parent).unwrap();

        let cache = WorkspaceGenerationCache::new();
        let mut skill_opts = SkillLoaderOptions::new(&cwd, &agent);
        skill_opts.include_defaults = false;
        skill_opts.user_additional_paths.push(agent.join("skills"));

        let skills_1 = cache.load_skills(&skill_opts);
        assert!(skills_1.skills().is_empty());

        // Add a skill at depth 6 under existing depth-5 directory `a/b/c/d/e`.
        let leaf = deep_parent.join("deep-skill");
        std::fs::create_dir_all(&leaf).unwrap();
        std::fs::write(
            leaf.join("SKILL.md"),
            "---\nname: deep-skill\ndescription: deep nested skill\n---\nbody\n",
        )
        .unwrap();

        let skills_2 = cache.load_skills(&skill_opts);
        assert!(
            skills_2.skills().iter().any(|s| s.name == "deep-skill"),
            "creating a skill inside a depth-5+ traversed subdir must invalidate skill cache"
        );
    }

    #[test]
    fn multi_cwd_lru_preserves_distinct_projects_and_invalidates_selectively() {
        let tmp = tempfile::tempdir().unwrap();
        let agent = tmp.path().join("agent");
        let proj_a = tmp.path().join("proj-a");
        let proj_b = tmp.path().join("proj-b");
        std::fs::create_dir_all(proj_a.join(".pi/skills/skill-a")).unwrap();
        std::fs::create_dir_all(proj_b.join(".pi/skills/skill-b")).unwrap();
        std::fs::create_dir_all(&agent).unwrap();

        std::fs::write(
            proj_a.join(".pi/skills/skill-a/SKILL.md"),
            "---\nname: skill-a\ndescription: A skill\n---\nbody a\n",
        )
        .unwrap();
        std::fs::write(
            proj_b.join(".pi/skills/skill-b/SKILL.md"),
            "---\nname: skill-b\ndescription: B skill\n---\nbody b\n",
        )
        .unwrap();

        let cache = WorkspaceGenerationCache::new();
        let mut opts_a = SkillLoaderOptions::new(&proj_a, &agent);
        opts_a.project_trusted = true;
        let mut opts_b = SkillLoaderOptions::new(&proj_b, &agent);
        opts_b.project_trusted = true;

        let skills_a_1 = cache.load_skills(&opts_a);
        let skills_b_1 = cache.load_skills(&opts_b);
        // Loading B must not evict A in the bounded multi-cwd LRU.
        let skills_a_2 = cache.load_skills(&opts_a);
        assert_eq!(skills_a_1.revision(), skills_a_2.revision());

        // Selectively invalidating proj_a reloads proj_a while keeping proj_b cached.
        cache.invalidate_commands(Some(&proj_a));
        let skills_a_3 = cache.load_skills(&opts_a);
        let skills_b_2 = cache.load_skills(&opts_b);
        assert_ne!(skills_a_1.revision(), skills_a_3.revision());
        assert_eq!(skills_b_1.revision(), skills_b_2.revision());

        // `watched_command_roots_for` returns discovered roots for proj_a.
        let roots = cache.watched_command_roots_for(&proj_a);
        assert!(
            roots
                .iter()
                .any(|p| p.ends_with("skill-a") || p.ends_with("skills")),
            "expected watched command roots for proj_a, got {roots:?}"
        );

        // `invalidate_models` clears provider cache entry.
        let provider_key = BuiltinProvidersCacheKey {
            agent_dir: agent.clone(),
            offline: true,
            primary_provider: "openai".to_owned(),
            primary_base_url: String::new(),
            primary_api_key: None,
        };
        let mut cfg = crate::Config::new(proj_a.clone(), agent.clone());
        cfg.offline = true;
        let catalog_cfg = crate::host::disk_bridge::load_provider_catalog_config(
            &cfg,
            &pi_settings::SettingsValues::default(),
            None,
        );
        let providers = BuiltinProviderSet::prepare(&catalog_cfg).unwrap();
        cache.put_builtin_providers(provider_key.clone(), providers, Vec::new());
        assert!(cache.get_builtin_providers(&provider_key).is_some());
        cache.invalidate_models();
        assert!(cache.get_builtin_providers(&provider_key).is_none());

        // `invalidate_settings` clears only the matching cwd entry.
        let mgr = SettingsManager::new(&agent);
        let ctx_a = SettingsContext {
            cwd: proj_a.clone(),
            project_trusted: true,
            workspace_overlay: None,
        };
        let _ = cache.load_settings(&mgr, &agent, &ctx_a);
        cache.invalidate_settings(Some(&proj_a));
        assert!(cache.settings.lock().unwrap().is_empty());
    }
}
