//! Coding system-prompt rendering, project resource discovery, and workspace prompt hooks.

mod render;
pub(crate) mod resources;

#[cfg(test)]
mod oracle_tests;
#[cfg(test)]
mod tests;

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use pi::{
    PreparedSystemPrompt, PromptContext, PromptOutput, SystemPrompt, SystemPromptFactory,
    SystemPromptRenderer,
};
use pi_core::Environment;
use pi_workspace::CodingContextExt;
use serde_json::value::RawValue;

use crate::raw_json::{encode_raw_json, parse_raw_json};

pub(crate) use render::BuildSystemPromptOptions;
pub(crate) use render::ContextFile;
#[cfg(test)]
pub(crate) use render::build_system_prompt;
use render::{build_system_prompt_sections_with_contributions, join_sections};
pub(crate) use resources::{LoadedResources, ResourceLoaderOptions, load_resources};

pub(crate) fn documentation_root() -> PathBuf {
    static DEFAULT_DOC_ROOT: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
    if let Some(override_root) = std::env::var_os("PI_DOCUMENTATION_ROOT") {
        let root = PathBuf::from(override_root);
        return std::fs::canonicalize(&root)
            .unwrap_or_else(|_| pi_core::path::absolute_from_current_dir(&root));
    }
    DEFAULT_DOC_ROOT
        .get_or_init(|| {
            let source_root =
                std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../packages/pi");
            let installed = std::env::current_exe().ok().and_then(|executable| {
                executable.parent().and_then(|directory| {
                    [
                        directory.join("share/pi-rs"),
                        directory.join("../share/pi-rs"),
                    ]
                    .into_iter()
                    .find(|path| path.join("README.md").is_file())
                })
            });
            let root = installed.unwrap_or(source_root);
            std::fs::canonicalize(&root)
                .unwrap_or_else(|_| pi_core::path::absolute_from_current_dir(&root))
        })
        .clone()
}

pub(crate) type SkillCatalogHandoff = Arc<Mutex<Option<(PathBuf, pi::skills::SkillCatalog)>>>;
pub(crate) type ContextFilesCapture = Arc<Mutex<Option<Vec<ContextFile>>>>;

/// Coding product adapter for Pi prompt assembly and project resource discovery.
/// The runtime only sees the prepared renderer and its serialized inspection data.
#[derive(Clone, Default)]
pub(crate) struct CodingSystemPrompt {
    options: BuildSystemPromptOptions,
    resources: Option<ResourceLoaderOptions>,
    skills: Option<pi::skills::SkillLoaderOptions>,
    skill_handoff: Option<SkillCatalogHandoff>,
    captured_context_files: Option<ContextFilesCapture>,
    workspace_cache: Option<Arc<crate::cache::WorkspaceGenerationCache>>,
}

impl CodingSystemPrompt {
    pub(crate) fn new(options: BuildSystemPromptOptions) -> Self {
        Self {
            options,
            resources: None,
            skills: None,
            skill_handoff: None,
            captured_context_files: None,
            workspace_cache: None,
        }
    }

    pub(crate) fn resources(mut self, resources: ResourceLoaderOptions) -> Self {
        self.resources = Some(resources);
        self
    }

    pub(crate) fn skill_options(mut self, skills: Option<pi::skills::SkillLoaderOptions>) -> Self {
        self.skills = skills;
        self
    }

    pub(crate) fn skill_handoff(mut self, handoff: Option<SkillCatalogHandoff>) -> Self {
        self.skill_handoff = handoff;
        self
    }

    pub(crate) fn captured_context_files(mut self, capture: ContextFilesCapture) -> Self {
        self.captured_context_files = Some(capture);
        self
    }

    pub(crate) fn workspace_cache(
        mut self,
        cache: Option<Arc<crate::cache::WorkspaceGenerationCache>>,
    ) -> Self {
        self.workspace_cache = cache;
        self
    }
}

impl From<CodingSystemPrompt> for SystemPrompt {
    fn from(prompt: CodingSystemPrompt) -> Self {
        Self::dynamic(prompt)
    }
}

impl SystemPromptFactory for CodingSystemPrompt {
    fn prepare(&self, env: &Environment) -> Result<PreparedSystemPrompt, String> {
        let workspace = env.require_workspace().map_err(|error| error.to_string())?;
        let mut options = self.options.clone();
        options.cwd = workspace.cwd().to_path_buf();
        let documentation = documentation_root();
        options
            .readme_path
            .get_or_insert_with(|| documentation.join("README.md"));
        options
            .docs_path
            .get_or_insert_with(|| documentation.join("docs"));
        options
            .examples_path
            .get_or_insert_with(|| documentation.join("examples"));
        let mut diagnostics = Vec::new();
        let resource_options = if let Some(mut resources) = self.resources.clone() {
            resources.cwd = workspace.cwd().to_path_buf();
            let loaded = match &self.workspace_cache {
                Some(cache) => cache.load_resources(&resources),
                None => load_resources(&resources),
            };
            if let Some(capture) = &self.captured_context_files
                && let Ok(mut guard) = capture.lock()
            {
                *guard = Some(loaded.context_files.clone());
            }
            diagnostics.extend(loaded.diagnostics.clone());
            loaded.apply_to_prompt(&mut options);
            Some(encode_raw_json(&resources)?)
        } else {
            None
        };
        let mut shared_skill_entries: Option<Arc<Vec<pi::skills::SkillPromptEntry>>> = None;
        if let Some(mut skill_options) = self.skills.clone() {
            skill_options.cwd = workspace.cwd().to_path_buf();
            let catalog = match &self.workspace_cache {
                Some(cache) => {
                    let (catalog, entries) = cache.load_skills_with_entries(&skill_options);
                    options.skill_catalog_revision = Some(catalog.revision());
                    shared_skill_entries = Some(entries);
                    catalog
                }
                None => {
                    let catalog = pi::skills::SkillCatalog::load(&skill_options);
                    options.skill_catalog_revision = Some(catalog.revision());
                    options.skills = catalog
                        .skills()
                        .iter()
                        .filter(|skill| !skill.is_inline())
                        .map(|skill| catalog.prompt_entry(skill))
                        .collect();
                    catalog
                }
            };
            if let Some(handoff) = &self.skill_handoff
                && let Ok(mut guard) = handoff.lock()
            {
                *guard = Some((skill_options.cwd, catalog));
            }
        }
        let contributions = options
            .context_files
            .iter()
            .map(|file| {
                let path = file.path.to_string_lossy();
                pi_core::PromptContribution {
                    category: pi_core::ContextCategory::MemoryFiles,
                    name: path.as_ref().to_owned(),
                    text: format!(
                        "<project_instructions path=\"{path}\">\n{}\n</project_instructions>",
                        file.content
                    ),
                }
            })
            .collect();
        let mut prepared = PreparedSystemPrompt::new(CodingPromptRenderer {
            options,
            shared_skill_entries,
            workspace_cache: self.workspace_cache.clone(),
        });
        prepared.prompt_contributions = contributions;
        prepared.resource_options = resource_options;
        prepared.diagnostics = diagnostics;
        Ok(prepared)
    }
}

struct CodingPromptRenderer {
    options: BuildSystemPromptOptions,
    shared_skill_entries: Option<Arc<Vec<pi::skills::SkillPromptEntry>>>,
    workspace_cache: Option<Arc<crate::cache::WorkspaceGenerationCache>>,
}

impl SystemPromptRenderer for CodingPromptRenderer {
    fn render(&self, context: PromptContext<'_>) -> Result<PromptOutput, String> {
        let mut options = self.options.clone();
        options.cwd = context
            .env
            .require_cwd()
            .map_err(|error| error.to_string())?;
        options.selected_tools = context.selected_tools.to_vec();
        options.hidden_tools = context.hidden_tools.to_vec();
        options.tool_snippets.clear();
        options.tool_guidelines.clear();
        for spec in context.available_tools {
            if let Some(snippet) = &spec.prompt_snippet {
                let snippet = snippet.split_whitespace().collect::<Vec<_>>().join(" ");
                if !snippet.is_empty() {
                    options.tool_snippets.insert(spec.name.clone(), snippet);
                }
            }
            options
                .tool_guidelines
                .insert(spec.name.clone(), spec.prompt_guidelines.clone());
        }
        if let Some(cache) = &self.workspace_cache {
            let key = crate::cache::RenderedPromptKey {
                cwd: options.cwd.clone(),
                skill_catalog_revision: options.skill_catalog_revision,
                selected_tools: options.selected_tools.clone(),
                hidden_tools: options.hidden_tools.clone(),
                custom_prompt: options.custom_prompt.clone(),
                force_system_prompt: options.force_system_prompt.clone(),
                append_system_prompt: options.append_system_prompt.clone(),
                context_files: options.context_files.clone(),
                tool_snippets: options.tool_snippets.clone(),
                tool_guidelines: options.tool_guidelines.clone(),
                prompt_guidelines: options.prompt_guidelines.clone(),
                sections: options.sections.clone(),
            };
            if let Some(cached) = cache.get_rendered_prompt(&key) {
                return Ok(cached);
            }
            if let Some(entries) = &self.shared_skill_entries {
                options.skills = (**entries).clone();
            }
            let output = render_options(options)?;
            cache.put_rendered_prompt(key, &output);
            return Ok(output);
        }
        if let Some(entries) = &self.shared_skill_entries {
            options.skills = (**entries).clone();
        }
        render_options(options)
    }

    fn render_options(
        &self,
        context: PromptContext<'_>,
        options: &Arc<RawValue>,
    ) -> Result<PromptOutput, String> {
        let mut options: BuildSystemPromptOptions = parse_raw_json(options)?;
        options.hidden_tools = context.hidden_tools.to_vec();
        render_options(options)
    }

    fn render_selected_options(
        &self,
        context: PromptContext<'_>,
        options: &Arc<RawValue>,
    ) -> Result<PromptOutput, String> {
        let mut options: BuildSystemPromptOptions = parse_raw_json(options)?;
        options.selected_tools = context.selected_tools.to_vec();
        options.hidden_tools = context.hidden_tools.to_vec();
        render_options(options)
    }

    fn force_options(&self, options: &Arc<RawValue>, text: &str) -> Option<Arc<RawValue>> {
        let mut options = parse_raw_json::<serde_json::Value>(options).ok()?;
        options.as_object_mut()?.insert(
            "forceSystemPrompt".into(),
            serde_json::Value::String(text.into()),
        );
        encode_raw_json(&options).ok()
    }
}

pub(crate) fn render_options(options: BuildSystemPromptOptions) -> Result<PromptOutput, String> {
    let (system_prompt, sections, transcript_sections, contributions) =
        if let Some(forced) = options.force_system_prompt.clone() {
            match build_system_prompt_sections_with_contributions(&options) {
                Ok((built, contributions)) => (forced, None, Some(built), contributions),
                Err(_) => {
                    let skills = pi::skills::render_skill_prompt_options(
                        &options.skills,
                        &options.selected_tools,
                        &options.hidden_tools,
                    );
                    (forced, None, None, skills.contributions)
                }
            }
        } else {
            let (built, contributions) = build_system_prompt_sections_with_contributions(&options)?;
            let prompt = join_sections(&built);
            (prompt, Some(built.clone()), Some(built), contributions)
        };
    Ok(PromptOutput {
        system_prompt,
        sections,
        transcript_sections,
        active_tools: Some(options.selected_tools.clone()),
        forced: options.force_system_prompt.is_some(),
        contributions,
        options: Some(encode_raw_json(&options)?),
    })
}
