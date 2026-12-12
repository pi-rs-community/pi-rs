use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use pi_core::{Environment, PluginId, ToolCallId, ToolExecutionMode, ToolResult, ToolSpec};
use pi_plugin::{
    AgentPluginContext, BeforeAgentStartEvent, BeforeAgentStartPatch, Plugin, PluginError,
    PrepareError, RegisterContext, Tool, ToolCallBlock, ToolCallEvent, ToolCallPatch, ToolContext,
    ToolError, ToolUpdateSink,
};
use serde::Deserialize;
use serde_json::{Value, json, value::RawValue};

use crate::config::{WIKI_MEMORY_PROVIDER_ID, load_memory_profile_for_terminal};
use crate::inbox_notes::save_inbox_note;
use crate::store::WikiMemoryStore;

pub const WIKI_MEMORY_PLUGIN_ID: &str = "pi-plugin-memory-wiki";
pub const WIKI_NOTE_SAVE_TOOL_NAME: &str = "wiki_note_save";

const WORKSPACE_METADATA_KEY: &str = "pi-rs.workspace";
const WORKSPACE_CWD_KEY: &str = "cwd";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct WikiNoteSaveArgs {
    topic: String,
    content: String,
    #[serde(default)]
    tags: Vec<String>,
}

impl WikiNoteSaveArgs {
    fn parse(raw: &RawValue) -> Result<Self, ToolError> {
        let parsed: Self = serde_json::from_str(raw.get())
            .map_err(|err| ToolError::InvalidArguments(err.to_string()))?;
        if parsed.topic.trim().is_empty() {
            return Err(ToolError::InvalidArguments(
                "`topic` must not be empty".to_owned(),
            ));
        }
        if parsed.topic.chars().count() > 120 {
            return Err(ToolError::InvalidArguments(
                "`topic` must be <= 120 characters".to_owned(),
            ));
        }
        if parsed.content.trim().is_empty() {
            return Err(ToolError::InvalidArguments(
                "`content` must not be empty".to_owned(),
            ));
        }
        if parsed.content.len() > 8_192 {
            return Err(ToolError::InvalidArguments(
                "`content` must be <= 8192 UTF-8 bytes".to_owned(),
            ));
        }
        Ok(parsed)
    }
}

/// Lightweight online tool saving staging notes into `<wiki-store>/inbox-notes/` (`0600`).
#[derive(Clone)]
pub struct WikiNoteSaveTool {
    store: Arc<WikiMemoryStore>,
}

impl WikiNoteSaveTool {
    pub fn new(store: Arc<WikiMemoryStore>) -> Self {
        Self { store }
    }

    pub fn store(&self) -> &Arc<WikiMemoryStore> {
        &self.store
    }
}

#[async_trait]
impl Tool for WikiNoteSaveTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            output_schema: None,
            constrained_sampling: None,
            name: WIKI_NOTE_SAVE_TOOL_NAME.into(),
            label: "Save Wiki Inbox Note".into(),
            description: "Save a durable note into `inbox-notes/` for immediate wakeup recall and automatic consolidation into the read-only Wiki during the next Dreaming pass. Never write secrets or credentials.".into(),
            parameters: pi_core::json::parse_raw_value(
                &serde_json::to_vec(&json!({
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["topic", "content"],
                    "properties": {
                        "topic": {
                            "type": "string",
                            "description": "Short topic label (<= 120 chars), e.g. `pulse-triage` or `rust-build-quirks`."
                        },
                        "content": {
                            "type": "string",
                            "description": "Concise durable fact, decision, preference, or runbook note (<= 8192 UTF-8 bytes; use absolute YYYY-MM-DD dates)."
                        },
                        "tags": {
                            "type": "array",
                            "items": { "type": "string" },
                            "description": "Optional short tags for organizing the note during Dreaming."
                        }
                    }
                }))
                .expect("serialize wiki_note_save schema"),
            )
            .expect("parse wiki_note_save schema"),
            execution_mode: ToolExecutionMode::Sequential,
            prompt_snippet: Some(
                "Record a durable user preference, architectural decision, or verified runbook note into `inbox-notes/` without modifying the read-only Wiki"
                    .into(),
            ),
            prompt_guidelines: vec![
                "Published Wiki revisions are strictly read-only. Call `wiki_note_save` when the user explicitly asks you to remember something or when capturing a durable verified finding; never include API keys or tokens.".into(),
            ],
        }
    }

    fn validate_arguments(&self, input: &Arc<RawValue>) -> Result<(), ToolError> {
        WikiNoteSaveArgs::parse(input).map(|_| ())
    }

    async fn execute(
        &self,
        context: ToolContext,
        _tool_call_id: ToolCallId,
        input: Arc<RawValue>,
        _updates: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        context.signal().check().map_err(|_| ToolError::Aborted)?;
        if !self.store.config().allow_online_inbox_notes {
            return Err(ToolError::Execution(
                "Online inbox note writes are disabled by `providers.wiki.allowOnlineInboxNotes: false`."
                    .to_owned(),
            ));
        }

        let args = WikiNoteSaveArgs::parse(&input)?;
        let now_ms = pi_utils::time::unix_timestamp_ms();
        let session_id = context.session.id().ok();
        let saved_path = save_inbox_note(
            &self.store,
            &args.topic,
            &args.content,
            &args.tags,
            session_id.as_deref(),
            now_ms,
        )
        .map_err(|err| ToolError::Execution(format!("failed saving wiki inbox note: {err}")))?;

        Ok(ToolResult::text(format!(
            "Saved inbox note for topic `{}` to `{}`. It will be visible immediately on future wakeups and consolidated into the read-only Wiki on the next Dreaming pass.",
            args.topic.trim(),
            saved_path.display()
        )))
    }
}

/// Unified read-only Wiki memory plugin for interactive `pi` sessions (and shared store helper).
#[derive(Clone)]
pub struct WikiMemoryPlugin {
    store: Arc<WikiMemoryStore>,
}

impl WikiMemoryPlugin {
    pub fn new(store: Arc<WikiMemoryStore>) -> Self {
        Self { store }
    }

    pub fn store(&self) -> &Arc<WikiMemoryStore> {
        &self.store
    }

    /// Loads `<agent_dir>/memory.json` and builds a [`WikiMemoryPlugin`] when enabled and
    /// selecting `"provider": "wiki"`.
    pub fn prepare_from_agent_dir(agent_dir: &Path) -> Result<Option<Self>, PrepareError> {
        let profile = load_memory_profile_for_terminal(agent_dir)
            .map_err(|err| PrepareError::InvalidOptions(err.to_string()))?;
        if !profile.terminal_enabled || profile.provider != WIKI_MEMORY_PROVIDER_ID {
            return Ok(None);
        }
        let wiki_cfg = profile.wiki.ok_or_else(|| {
            PrepareError::initialization("wiki provider selected without resolved WikiMemoryConfig")
        })?;
        let store = WikiMemoryStore::open(wiki_cfg)
            .map_err(|err| PrepareError::initialization(err.to_string()))?;
        Ok(Some(Self::new(Arc::new(store))))
    }
}

#[pi_plugin::plugin]
impl Plugin for WikiMemoryPlugin {
    fn id(&self) -> PluginId {
        PluginId::new(WIKI_MEMORY_PLUGIN_ID)
    }

    fn register(&self, context: &mut RegisterContext<'_>) -> pi_plugin::Result<()> {
        if self.store.config().allow_online_inbox_notes {
            context.register_tool(Arc::new(WikiNoteSaveTool::new(Arc::clone(&self.store))))?;
        }
        Ok(())
    }

    async fn before_agent_start(
        &self,
        _context: AgentPluginContext,
        event: BeforeAgentStartEvent,
    ) -> Result<BeforeAgentStartPatch, PluginError> {
        let section = self
            .store
            .render_wakeup_prompt_sections()
            .map_err(|err| PluginError::Failure(err.to_string()))?;
        if section.trim().is_empty() {
            return Ok(BeforeAgentStartPatch::default());
        }

        if let Some(state) = event.prompt_state {
            let next = state.with_transient_transform(
                "memory-wiki:context",
                true,
                Arc::new(move |base: &str| {
                    if base.is_empty() {
                        section.clone()
                    } else {
                        format!("{base}\n\n{section}")
                    }
                }),
            );
            return Ok(BeforeAgentStartPatch {
                prompt_state: Some(next),
                ..BeforeAgentStartPatch::default()
            });
        }

        let combined = if event.system_prompt.is_empty() {
            section
        } else {
            format!("{}\n\n{section}", event.system_prompt)
        };
        Ok(BeforeAgentStartPatch {
            system_prompt: Some(combined),
            ..BeforeAgentStartPatch::default()
        })
    }

    async fn tool_call(
        &self,
        context: AgentPluginContext,
        event: ToolCallEvent,
    ) -> Result<ToolCallPatch, PluginError> {
        let tool_name = event.tool_call.name.as_str();
        if !matches!(
            tool_name,
            "write" | "edit" | "hashline_edit" | "apply_patch"
        ) {
            return Ok(ToolCallPatch::default());
        }
        let Ok(parsed) = serde_json::from_str::<Value>(event.validated_args.get()) else {
            return Ok(ToolCallPatch::default());
        };
        let cwd = resolve_env_cwd(context.env());
        let candidate_paths = extract_mutating_paths(tool_name, &parsed);
        for candidate in candidate_paths {
            let kind = self.store.classify_tool_path(&cwd, &candidate);
            if kind.is_online_write_protected() {
                return Ok(ToolCallPatch {
                    arguments: None,
                    block: Some(ToolCallBlock {
                        reason: format!(
                            "已发布 Wiki 存储路径（`{candidate}`）为只读挂载，禁止使用 `{tool_name}` 直接修改；请使用 `wiki_note_save` 记录待归并便签，由离线 Dreaming 统一整理发布。"
                        ),
                        terminate: false,
                    }),
                });
            }
        }
        Ok(ToolCallPatch::default())
    }
}

fn resolve_env_cwd(env: &Environment) -> PathBuf {
    if let Some(raw) = env.metadata_raw(WORKSPACE_METADATA_KEY)
        && let Ok(val) = serde_json::from_str::<Value>(raw.get())
        && let Some(cwd) = val.get("cwd").and_then(Value::as_str)
        && !cwd.trim().is_empty()
    {
        return PathBuf::from(cwd);
    }
    if let Some(raw) = env.metadata_raw(WORKSPACE_CWD_KEY)
        && let Ok(cwd) = serde_json::from_str::<String>(raw.get())
        && !cwd.trim().is_empty()
    {
        return PathBuf::from(cwd);
    }
    std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}

pub(crate) fn extract_mutating_paths(tool_name: &str, parsed: &Value) -> Vec<String> {
    let mut paths = Vec::new();
    if let Some(p) = parsed
        .get("path")
        .or_else(|| parsed.get("file_path"))
        .and_then(Value::as_str)
    {
        paths.push(p.to_owned());
    }
    if tool_name == "apply_patch"
        && let Some(patch_text) = parsed
            .get("patch")
            .or_else(|| parsed.get("input"))
            .and_then(Value::as_str)
    {
        for line in patch_text.lines() {
            for prefix in [
                "*** Update File: ",
                "*** Add File: ",
                "*** Delete File: ",
                "*** Move to: ",
            ] {
                if let Some(rest) = line.trim().strip_prefix(prefix) {
                    let trimmed = rest.trim();
                    if !trimmed.is_empty() {
                        paths.push(trimmed.to_owned());
                    }
                }
            }
        }
    }
    paths
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::WikiMemoryConfig;
    use crate::inbox_notes::save_inbox_note;
    use pi_core::{
        AgentContext, AssistantMessage, Environment, ModelId, ProviderId, RunId, ToolCall,
    };
    use pi_plugin::{
        AbortHandle, RegistriesBuilder, RenderedSystemPrompt, RunSystemPrompt, SystemPromptResolver,
    };
    use serde_json::json;

    struct StaticPrompt(String);

    impl SystemPromptResolver for StaticPrompt {
        fn render(
            &self,
            active_tools: &[String],
            _options: Option<&Arc<RawValue>>,
        ) -> Result<RenderedSystemPrompt, String> {
            Ok(RenderedSystemPrompt {
                text: self.0.clone(),
                options: Arc::from(RawValue::from_string("{}".to_owned()).unwrap()),
                sections: None,
                transcript_sections: None,
                forced: false,
                active_tools: active_tools.to_vec(),
                hidden_tools: Vec::new(),
                contributions: Vec::new(),
            })
        }
    }

    fn test_env_with_cwd(cwd: &Path) -> Environment {
        let raw = serde_json::value::to_raw_value(&json!({ "cwd": cwd })).unwrap();
        Environment::builder()
            .metadata_raw("pi-rs.workspace", Arc::from(raw))
            .build()
    }

    fn test_agent_ctx(cwd: &Path) -> AgentPluginContext {
        let (_handle, signal) = AbortHandle::new();
        AgentPluginContext::unavailable_for_testing(
            PluginId::new(WIKI_MEMORY_PLUGIN_ID),
            RunId::new("run-test"),
            signal,
        )
        .with_env(test_env_with_cwd(cwd))
    }

    fn dummy_assistant() -> AssistantMessage {
        serde_json::from_value(json!({
            "role": "assistant",
            "content": [],
            "api": "openai-completions",
            "provider": "test",
            "model": "test-model",
            "usage": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0, "cost": { "input": 0.0, "output": 0.0, "cacheRead": 0.0, "cacheWrite": 0.0, "total": 0.0 } },
            "stopReason": "toolUse",
            "timestamp": 0
        }))
        .unwrap()
    }

    fn dummy_agent_context() -> Arc<AgentContext> {
        Arc::new(AgentContext {
            system_prompt: String::new(),
            messages: Vec::new(),
            active_tools: Vec::new(),
        })
    }

    #[tokio::test]
    async fn test_wiki_plugin_injects_readonly_index_and_inbox_via_transient_prompt_overlay() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = WikiMemoryConfig::default_for_agent_dir(dir.path()).unwrap();
        let store = Arc::new(WikiMemoryStore::open(cfg).unwrap());

        let (base, ws, snap) = store.prepare_staging_workspace("r1").unwrap();
        std::fs::write(ws.join("index.md"), "# Wiki\n- [Pulse](pages/pulse.md)\n").unwrap();
        std::fs::write(ws.join("pages").join("pulse.md"), "# Pulse\ncheck p99\n").unwrap();
        store
            .publish_staging_workspace("r1", base, &snap, 1_000)
            .unwrap();
        save_inbox_note(&store, "build-note", "use cargo nextest", &[], None, 2_000).unwrap();

        let plugin = WikiMemoryPlugin::new(Arc::clone(&store));
        let base_prompt = "BASE PROMPT".to_owned();
        let prompt_state =
            RunSystemPrompt::new(Arc::new(StaticPrompt(base_prompt.clone())), &[]).unwrap();
        let event = BeforeAgentStartEvent {
            system_prompt: base_prompt,
            prompt_state: Some(prompt_state),
            input_messages: Vec::new(),
            active_tools: Vec::new(),
            provider_id: ProviderId::new("test"),
            model_id: ModelId::new("test-model"),
        };

        let patch = plugin
            .before_agent_start(test_agent_ctx(dir.path()), event)
            .await
            .unwrap();
        let rendered = patch.prompt_state.unwrap().text().to_owned();
        assert!(rendered.contains("BASE PROMPT"));
        assert!(rendered.contains("Pulse"));
        assert!(rendered.contains("use cargo nextest"));
        assert!(rendered.contains("read-only"));
    }

    #[tokio::test]
    async fn test_wiki_plugin_blocks_mutating_tools_via_relative_and_at_prefixed_paths() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = WikiMemoryConfig::default_for_agent_dir(dir.path()).unwrap();
        let store = Arc::new(WikiMemoryStore::open(cfg).unwrap());
        let plugin = WikiMemoryPlugin::new(Arc::clone(&store));

        let store_dir = store.store_dir();
        let sub_cwd = dir.path().join("memory").join("other");
        std::fs::create_dir_all(&sub_cwd).unwrap();

        let blocked_cases = [
            (
                "write",
                json!({ "path": store_dir.join("revisions/rev-000001/index.md").to_string_lossy() }),
            ),
            (
                "edit",
                json!({ "path": format!("@{}", store_dir.join("current-revision.json").display()) }),
            ),
            (
                "hashline_edit",
                json!({ "path": format!("file://{}", store_dir.join("staging/run1/diff.md").display()) }),
            ),
            (
                "write",
                json!({ "file_path": "../wiki-store/cursors.json" }),
            ),
            (
                "apply_patch",
                json!({ "patch": format!("*** Begin Patch\n*** Update File: {}\n*** End Patch", store_dir.join("revisions/rev-000001/index.md").display()) }),
            ),
        ];

        for (tool_name, args_val) in blocked_cases {
            let raw = serde_json::value::to_raw_value(&args_val).unwrap();
            let raw_arc: Arc<RawValue> = Arc::from(raw);
            let event = ToolCallEvent {
                assistant_message: dummy_assistant(),
                tool_call: ToolCall {
                    id: ToolCallId::new("tc-1"),
                    name: tool_name.to_owned(),
                    arguments: Arc::clone(&raw_arc),
                    namespace: None,
                    thought_signature: None,
                },
                validated_args: raw_arc,
                context: dummy_agent_context(),
                parent_tool_call_id: None,
            };
            let patch = plugin
                .tool_call(test_agent_ctx(&sub_cwd), event)
                .await
                .unwrap();
            let block = patch
                .block
                .unwrap_or_else(|| panic!("expected tool {tool_name} ({args_val}) to be blocked"));
            assert!(block.reason.contains("wiki_note_save"));
        }

        // Reading published revisions MUST remain allowed
        let read_args = serde_json::value::to_raw_value(&json!({
            "path": store_dir.join("revisions/rev-000001/pages/a.md").to_string_lossy()
        }))
        .unwrap();
        let read_arc: Arc<RawValue> = Arc::from(read_args);
        let read_event = ToolCallEvent {
            assistant_message: dummy_assistant(),
            tool_call: ToolCall {
                id: ToolCallId::new("tc-read"),
                name: "read".to_owned(),
                arguments: Arc::clone(&read_arc),
                namespace: None,
                thought_signature: None,
            },
            validated_args: read_arc,
            context: dummy_agent_context(),
            parent_tool_call_id: None,
        };
        let read_patch = plugin
            .tool_call(test_agent_ctx(&sub_cwd), read_event)
            .await
            .unwrap();
        assert!(read_patch.block.is_none());
    }

    #[tokio::test]
    async fn test_wiki_note_save_writes_0600_note_and_respects_allow_online_inbox_notes() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = WikiMemoryConfig::default_for_agent_dir(dir.path()).unwrap();
        let store = Arc::new(WikiMemoryStore::open(cfg.clone()).unwrap());
        let plugin = Arc::new(WikiMemoryPlugin::new(Arc::clone(&store)));

        let (_driver, regs) = RegistriesBuilder::new()
            .register_plugins(vec![plugin as Arc<dyn Plugin>])
            .unwrap();
        let tool = regs
            .tool(WIKI_NOTE_SAVE_TOOL_NAME)
            .expect("wiki_note_save should be registered when allow_online_inbox_notes=true");

        let input = serde_json::value::to_raw_value(&json!({
            "topic": "ci-flake",
            "content": "Set RUST_TEST_THREADS=1 for port reuse tests",
            "tags": ["ci", "rust"]
        }))
        .unwrap();
        let (_handle, signal) = AbortHandle::new();
        let ctx = ToolContext::standalone(signal).with_env(test_env_with_cwd(dir.path()));
        let (sink, _rx) = ToolUpdateSink::channel();
        let res = tool
            .execute(ctx, ToolCallId::new("call-save"), Arc::from(input), sink)
            .await
            .unwrap();
        assert!(!res.content.is_empty());
        assert_eq!(
            crate::inbox_notes::count_inbox_notes(store.store_dir()).unwrap(),
            1
        );

        // Disabled allow_online_inbox_notes must omit wiki_note_save registration
        cfg.allow_online_inbox_notes = false;
        let ro_store = Arc::new(WikiMemoryStore::open(cfg).unwrap());
        let ro_plugin = Arc::new(WikiMemoryPlugin::new(ro_store));
        let (_driver2, regs2) = RegistriesBuilder::new()
            .register_plugins(vec![ro_plugin as Arc<dyn Plugin>])
            .unwrap();
        assert!(regs2.tool(WIKI_NOTE_SAVE_TOOL_NAME).is_none());
    }
}
