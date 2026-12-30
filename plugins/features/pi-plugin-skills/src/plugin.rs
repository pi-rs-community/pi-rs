//! `SkillsPlugin`: registers `/skill:<name>` slash commands, optional `skills_list` /
//! `skill_view` / `skill_manage` tools, and `O(1)` revision-cached prompt projection.

use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use pi_core::{PluginId, xml::escape_xml};
use pi_plugin::{
    AgentPluginContext, BeforeAgentStartEvent, BeforeAgentStartPatch, Command, CommandContext,
    CommandError, CommandOutcome, CommandSpec, Plugin, PluginError, RegisterContext,
};

use crate::catalog::{
    FormattedSkillPrompt, SkillActivityObserver, SkillCatalog, SkillDiagnostic, SkillFileReadTool,
    SkillInfo, SkillLoaderOptions, SkillOrigin, SkillPromptEntry, SkillPromptProjector,
    format_skills_for_prompt,
};
use crate::tools::{
    SkillContentValidator, SkillManageTool, SkillToolRoots, SkillViewTool, SkillsListTool,
};

/// A generation-local, immutable catalog of skills.
///
/// Construct this plugin through `PiRuntimeBuilder::plugin_factory` so every
/// runtime reload rescans the configured roots and publishes a new catalog as
/// part of the next runtime generation.
pub struct SkillsPlugin {
    catalog: SkillCatalog,
    enable_commands: bool,
    tool_roots: Option<SkillToolRoots>,
    prompt_projector: Option<Arc<dyn SkillPromptProjector>>,
    activity_observer: Option<Arc<dyn SkillActivityObserver>>,
    cached_prompt_entries: OnceLock<serde_json::Value>,
    cached_direct_prompts: [OnceLock<FormattedSkillPrompt>; 3],
}

impl SkillsPlugin {
    pub fn new(options: SkillLoaderOptions) -> Self {
        Self::load(options)
    }

    pub fn load(options: SkillLoaderOptions) -> Self {
        let enable_commands = options.enable_commands;
        Self {
            catalog: SkillCatalog::load(&options),
            enable_commands,
            tool_roots: None,
            prompt_projector: None,
            activity_observer: None,
            cached_prompt_entries: OnceLock::new(),
            cached_direct_prompts: [OnceLock::new(), OnceLock::new(), OnceLock::new()],
        }
    }

    pub fn load_with_prompt_projector(
        options: SkillLoaderOptions,
        prompt_projector: Arc<dyn SkillPromptProjector>,
    ) -> Self {
        let mut plugin = Self::load(options);
        plugin.prompt_projector = Some(prompt_projector);
        plugin
    }

    pub fn from_catalog(catalog: SkillCatalog, enable_commands: bool) -> Self {
        Self {
            catalog,
            enable_commands,
            tool_roots: None,
            prompt_projector: None,
            activity_observer: None,
            cached_prompt_entries: OnceLock::new(),
            cached_direct_prompts: [OnceLock::new(), OnceLock::new(), OnceLock::new()],
        }
    }

    pub fn from_skills(skills: impl IntoIterator<Item = SkillInfo>) -> Self {
        Self {
            catalog: SkillCatalog::from_skills(skills),
            enable_commands: true,
            tool_roots: None,
            prompt_projector: None,
            activity_observer: None,
            cached_prompt_entries: OnceLock::new(),
            cached_direct_prompts: [OnceLock::new(), OnceLock::new(), OnceLock::new()],
        }
    }

    pub fn with_commands(mut self, enable_commands: bool) -> Self {
        self.enable_commands = enable_commands;
        self
    }

    /// Enables the first-party `skills_list`, `skill_view`, and `skill_manage` tools backed by
    /// `user_root` and optional trusted `project_root`.
    pub fn with_tools(
        mut self,
        user_root: impl Into<PathBuf>,
        project_root: Option<PathBuf>,
    ) -> Self {
        let mut roots = SkillToolRoots::new(user_root, project_root);
        roots.activity_observer = self.activity_observer.clone();
        self.tool_roots = Some(roots);
        self
    }

    /// Attaches an optional content validator (such as `MemorySecurityScanner::scan_content`)
    /// enforced on every `skill_manage` write.
    pub fn with_content_validator(mut self, validator: SkillContentValidator) -> Self {
        if let Some(roots) = &mut self.tool_roots {
            roots.content_validator = Some(validator);
        }
        self
    }

    pub fn with_prompt_projector(
        mut self,
        prompt_projector: Arc<dyn SkillPromptProjector>,
    ) -> Self {
        self.prompt_projector = Some(prompt_projector);
        self
    }

    pub fn with_activity_observer(
        mut self,
        observer: Option<Arc<dyn SkillActivityObserver>>,
    ) -> Self {
        if let Some(roots) = &mut self.tool_roots {
            roots.activity_observer = observer.clone();
        }
        self.activity_observer = observer;
        self
    }

    pub fn catalog(&self) -> &SkillCatalog {
        &self.catalog
    }

    pub fn revision(&self) -> u64 {
        self.catalog.revision()
    }

    pub fn skills(&self) -> &[SkillInfo] {
        self.catalog.skills()
    }

    pub fn diagnostics(&self) -> &[SkillDiagnostic] {
        self.catalog.diagnostics()
    }

    pub fn source_info(&self, skill: &SkillInfo) -> pi_plugin::CommandSourceInfo {
        self.catalog.source_info(skill)
    }

    pub fn prompt_entry(&self, skill: &SkillInfo) -> SkillPromptEntry {
        self.catalog.prompt_entry(skill)
    }

    fn cached_entries_json(&self) -> &serde_json::Value {
        self.cached_prompt_entries.get_or_init(|| {
            let entries = self
                .catalog
                .skills()
                .iter()
                .map(|skill| self.prompt_entry(skill))
                .collect::<Vec<_>>();
            serde_json::to_value(entries).unwrap_or(serde_json::Value::Array(Vec::new()))
        })
    }
}

struct SkillCommand {
    catalog: SkillCatalog,
    skill_index: usize,
    activity_observer: Option<Arc<dyn SkillActivityObserver>>,
}

impl SkillCommand {
    fn skill(&self) -> &SkillInfo {
        &self.catalog.skills()[self.skill_index]
    }
}

#[async_trait]
impl Command for SkillCommand {
    fn metadata(&self) -> Option<pi_plugin::CommandMetadata> {
        Some(pi_plugin::CommandMetadata {
            source: pi_plugin::CommandSource::Skill,
            source_info: self.catalog.source_info(self.skill()),
        })
    }

    fn spec(&self) -> CommandSpec {
        let skill = self.skill();
        CommandSpec {
            name: format!("skill:{}", skill.name),
            description: skill.description.clone(),
            argument_hint: Some("[task]".to_string()),
        }
    }

    async fn execute(
        &self,
        context: CommandContext,
        arguments: String,
    ) -> Result<CommandOutcome, CommandError> {
        if context.signal().is_aborted() {
            return Err(CommandError::Aborted);
        }
        let skill = self.skill();
        let body = self
            .catalog
            .load_body_cached(self.skill_index)
            .map_err(|err| {
                CommandError::Execution(format!("failed to load skill `{}`: {err}", skill.name))
            })?;
        if let Some(observer) = &self.activity_observer {
            observer.used(skill);
        }
        Ok(CommandOutcome::TransformInput(
            render_skill_invocation_with_body(skill, body, &arguments),
        ))
    }
}

#[cfg(test)]
pub(crate) fn render_skill_invocation(skill: &SkillInfo, arguments: &str) -> String {
    let body = skill.load_body().unwrap_or_default();
    render_skill_invocation_with_body(skill, body.as_ref(), arguments)
}

fn render_skill_invocation_with_body(skill: &SkillInfo, body: &str, arguments: &str) -> String {
    let block = match &skill.origin {
        SkillOrigin::Inline => format!(
            "<skill name=\"{}\">\n{}\n</skill>",
            escape_xml(&skill.name),
            body
        ),
        SkillOrigin::File { path } => {
            let base_dir = path
                .parent()
                .filter(|parent| !parent.as_os_str().is_empty())
                .unwrap_or_else(|| std::path::Path::new("."));
            format!(
                "<skill name=\"{}\" location=\"{}\">\nReferences are relative to {}.\n\n{}\n</skill>",
                skill.name,
                path.display(),
                base_dir.display(),
                body
            )
        }
    };
    if arguments.is_empty() {
        block
    } else {
        format!("{block}\n\n{arguments}")
    }
}

fn options_match_skill_revision(raw_json: &str, revision: u64) -> bool {
    let needle = format!("\"skillCatalogRevision\":{revision}");
    if let Some(pos) = raw_json.find(&needle) {
        let after = raw_json.as_bytes().get(pos + needle.len()).copied();
        if matches!(
            after,
            None | Some(b',' | b'}' | b' ' | b'\n' | b'\r' | b'\t')
        ) {
            return true;
        }
    }
    false
}

#[pi_plugin::plugin]
impl Plugin for SkillsPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("skills")
    }

    fn register(&self, context: &mut RegisterContext<'_>) -> pi_plugin::Result<()> {
        if let Some(roots) = &self.tool_roots {
            context.register_tool(Arc::new(SkillsListTool::new(
                self.catalog.clone(),
                roots.clone(),
            )))?;
            context.register_tool(Arc::new(SkillViewTool::new(
                self.catalog.clone(),
                roots.clone(),
            )))?;
            context.register_tool(Arc::new(SkillManageTool::new(
                self.catalog.clone(),
                roots.clone(),
            )))?;
        }
        if !self.enable_commands {
            return Ok(());
        }
        for skill_index in 0..self.catalog.skills().len() {
            context.register_command(Arc::new(SkillCommand {
                catalog: self.catalog.clone(),
                skill_index,
                activity_observer: self.activity_observer.clone(),
            }))?;
        }
        Ok(())
    }

    async fn before_agent_start(
        &self,
        context: AgentPluginContext,
        event: BeforeAgentStartEvent,
    ) -> Result<BeforeAgentStartPatch, PluginError> {
        // O(1) revision short-circuit when prompt_state already holds this exact catalog revision
        // and no custom per-run projector is attached.
        if self.prompt_projector.is_none()
            && let Some(state) = &event.prompt_state
            && options_match_skill_revision(state.options().get(), self.catalog.revision())
        {
            return Ok(BeforeAgentStartPatch::default());
        }

        let projected;
        let skills: &[SkillInfo] = match &self.prompt_projector {
            Some(projector) => {
                projected = projector.project(&context, &event, &self.catalog);
                projected.skills()
            }
            None => self.catalog.skills(),
        };
        if let Some(state) = &event.prompt_state {
            let mut options: pi_core::json::StackSafeValue =
                pi_core::json::deserialize_unbounded_str(state.options().get())
                    .map_err(|error| PluginError::Failure(error.to_string()))?;
            if options.get("skills").is_some() {
                if self.prompt_projector.is_none() {
                    options["skills"] = self.cached_entries_json().clone();
                    options["skillCatalogRevision"] =
                        serde_json::Value::from(self.catalog.revision());
                } else {
                    let entries = skills
                        .iter()
                        .map(|skill| self.prompt_entry(skill))
                        .collect::<Vec<_>>();
                    options["skills"] = serde_json::to_value(entries)
                        .map_err(|error| PluginError::Failure(error.to_string()))?;
                    if let Some(obj) = options.as_object_mut() {
                        obj.remove("skillCatalogRevision");
                    }
                }
                let raw_options = options
                    .to_arc_raw_value()
                    .map_err(|error| PluginError::Failure(error.to_string()))?;
                return Ok(BeforeAgentStartPatch {
                    prompt_state: Some(
                        state
                            .with_options(raw_options)
                            .map_err(PluginError::Failure)?,
                    ),
                    ..Default::default()
                });
            }
        }
        let hidden = event
            .prompt_state
            .as_ref()
            .map_or(&[][..], |state| state.hidden_tools());
        let inline_skills = skills
            .iter()
            .filter(|skill| skill.is_inline() && !skill.disable_model_invocation)
            .collect::<Vec<_>>();

        let mut prompt_suffix = String::new();
        let mut contributions = Vec::new();
        if let Some(reader) = SkillFileReadTool::from_selection(&event.active_tools, hidden) {
            if self.prompt_projector.is_none() {
                let cached = self.cached_direct_prompts[reader.slot_index()].get_or_init(|| {
                    let file_skills = self.catalog.skills().iter().filter(|s| !s.is_inline());
                    format_skills_for_prompt(file_skills, reader)
                });
                prompt_suffix.push_str(&cached.prompt);
                contributions.extend(cached.contributions.iter().cloned());
            } else {
                let file_skills = skills.iter().filter(|skill| !skill.is_inline());
                let catalog = format_skills_for_prompt(file_skills, reader);
                prompt_suffix.push_str(&catalog.prompt);
                contributions.extend(catalog.contributions);
            }
        }
        if !inline_skills.is_empty() {
            prompt_suffix.push_str("\n\n<skills>\n");
            for skill in inline_skills {
                let entry = format!(
                    "  <skill name=\"{}\" description=\"{}\">\n{}\n  </skill>\n",
                    escape_xml(&skill.name),
                    escape_xml(&skill.description),
                    skill.content
                );
                prompt_suffix.push_str(&entry);
                contributions.push(pi_core::PromptContribution {
                    category: pi_core::ContextCategory::Skills,
                    name: skill.name.clone(),
                    text: entry,
                });
            }
            prompt_suffix.push_str("</skills>");
        }
        if prompt_suffix.is_empty() {
            return Ok(BeforeAgentStartPatch::default());
        }
        Ok(BeforeAgentStartPatch {
            prompt_contributions: contributions,
            system_prompt: Some(format!("{}{prompt_suffix}", event.system_prompt)),
            messages: Vec::new(),
            prompt_state: None,
        })
    }
}

#[cfg(test)]
mod stack_safety_tests {
    use super::*;
    use pi_core::{AbortHandle, ModelId, ProviderId, RunId, json::parse_raw_value};
    use pi_plugin::{RenderedSystemPrompt, RunSystemPrompt, SystemPromptResolver};
    use serde_json::value::RawValue;

    struct DeepPromptResolver {
        initial_options: Arc<RawValue>,
        fail_on_update: bool,
    }

    impl SystemPromptResolver for DeepPromptResolver {
        fn render(
            &self,
            active_tools: &[String],
            options: Option<&Arc<RawValue>>,
        ) -> Result<RenderedSystemPrompt, String> {
            if options.is_some() && self.fail_on_update {
                return Err("simulated with_options failure".to_string());
            }
            Ok(RenderedSystemPrompt {
                text: "base".to_string(),
                options: options
                    .cloned()
                    .unwrap_or_else(|| Arc::clone(&self.initial_options)),
                sections: None,
                transcript_sections: None,
                forced: false,
                active_tools: active_tools.to_vec(),
                hidden_tools: Vec::new(),
                contributions: Vec::new(),
            })
        }
    }

    #[test]
    fn before_agent_start_handles_25k_deep_prompt_options_and_error_drop_on_2mib_stack() {
        std::thread::Builder::new()
            .name("skills-options-25k".into())
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .build()
                    .unwrap();
                rt.block_on(async {
                    let deep = format!("{}0{}", "[".repeat(25_000), "]".repeat(25_000));
                    let raw_options =
                        parse_raw_value(format!("{{\"skills\":[],\"deep\":{deep}}}").as_bytes())
                            .unwrap();
                    let plugin =
                        SkillsPlugin::from_catalog(SkillCatalog::from_skills(Vec::new()), false);

                    // 1. Success path: updates `skills`, re-serializes 25k-deep `options`, and drops it.
                    let ok_state = RunSystemPrompt::new(
                        Arc::new(DeepPromptResolver {
                            initial_options: Arc::clone(&raw_options),
                            fail_on_update: false,
                        }),
                        &[],
                    )
                    .unwrap();
                    let (_, signal) = AbortHandle::new();
                    let patch = plugin
                        .before_agent_start(
                            AgentPluginContext::unavailable_for_testing(
                                PluginId::new("skills"),
                                RunId::new("run-ok"),
                                signal,
                            ),
                            BeforeAgentStartEvent {
                                prompt_state: Some(ok_state),
                                system_prompt: "base".into(),
                                input_messages: Vec::new(),
                                active_tools: Vec::new(),
                                provider_id: ProviderId::new("provider"),
                                model_id: ModelId::new("model"),
                            },
                        )
                        .await
                        .unwrap();
                    assert!(patch.prompt_state.is_some());

                    // 2. Early-`?` error path: `with_options` fails while `options` is alive, exercising RAII `StackSafeValue::drop`.
                    let err_state = RunSystemPrompt::new(
                        Arc::new(DeepPromptResolver {
                            initial_options: raw_options,
                            fail_on_update: true,
                        }),
                        &[],
                    )
                    .unwrap();
                    let (_, signal) = AbortHandle::new();
                    let err = plugin
                        .before_agent_start(
                            AgentPluginContext::unavailable_for_testing(
                                PluginId::new("skills"),
                                RunId::new("run-err"),
                                signal,
                            ),
                            BeforeAgentStartEvent {
                                prompt_state: Some(err_state),
                                system_prompt: "base".into(),
                                input_messages: Vec::new(),
                                active_tools: Vec::new(),
                                provider_id: ProviderId::new("provider"),
                                model_id: ModelId::new("model"),
                            },
                        )
                        .await
                        .unwrap_err();
                    assert!(err.to_string().contains("simulated with_options failure"));
                });
            })
            .unwrap()
            .join()
            .unwrap();
    }
}
