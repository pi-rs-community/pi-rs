use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use pi_core::{Environment, PluginId, ToolCallId, ToolExecutionMode, ToolResult, ToolSpec};
use pi_plugin::{
    AgentPluginContext, AgentSettledEvent, AgentStartEvent, BeforeAgentStartEvent,
    BeforeAgentStartPatch, InputContext, InputEvent, InputPatch, NoticeLevel, Plugin, PluginError,
    PrepareError, RegisterContext, SessionCompactEvent, SessionExecutionOrigin,
    SessionPluginContext, SessionShutdownEvent, SessionStartEvent, Tool, ToolCallBlock,
    ToolCallEvent, ToolCallPatch, ToolContext, ToolError, ToolUpdateSink,
};
use serde::Deserialize;
use serde_json::{Value, json, value::RawValue};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::command::{
    DreamCommand, dream_command_completions, extract_execution_hint_from_env,
    format_auto_dream_notice,
};
use crate::config::{WIKI_MEMORY_PROVIDER_ID, load_memory_profile};
use crate::dreaming::DreamService;
use crate::inbox_notes::save_inbox_note;
use crate::store::WikiMemoryStore;

pub const WIKI_MEMORY_PLUGIN_ID: &str = "pi-plugin-memory";
pub const WIKI_NOTE_SAVE_TOOL_NAME: &str = "wiki_note_save";
pub const AUTO_DREAM_POLL_INTERVAL: Duration = Duration::from_secs(30);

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
    fn permission_profile(&self, _args: &RawValue) -> pi_plugin::ToolPermissionProfile {
        pi_plugin::ToolPermissionProfile::owner_preauthorized_state().with_rule_name("WikiNoteSave")
    }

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
        let now_ms = pi_core::time::unix_timestamp_ms();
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

struct AutoDreamTask {
    stop: CancellationToken,
    handle: JoinHandle<()>,
}

struct AutoDreamRuntime {
    last_activity_ms: AtomicI64,
    agent_running: AtomicBool,
    poll_interval: Duration,
    task: Mutex<Option<AutoDreamTask>>,
}

impl AutoDreamRuntime {
    fn new(poll_interval: Duration) -> Self {
        Self {
            last_activity_ms: AtomicI64::new(pi_core::time::unix_timestamp_ms()),
            agent_running: AtomicBool::new(false),
            poll_interval,
            task: Mutex::new(None),
        }
    }

    fn touch_activity(&self) {
        self.last_activity_ms
            .store(pi_core::time::unix_timestamp_ms(), Ordering::Release);
    }

    fn set_agent_running(&self, running: bool) {
        self.agent_running.store(running, Ordering::Release);
        self.touch_activity();
    }

    fn start(self: &Arc<Self>, service: Arc<DreamService>, context: SessionPluginContext) {
        let mut guard = self
            .task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.is_some() {
            return;
        }
        let stop = CancellationToken::new();
        let stop_child = stop.clone();
        let runtime = Arc::clone(self);
        let poll_interval = self.poll_interval;
        let handle = tokio::spawn(async move {
            let mut tick = tokio::time::interval_at(
                tokio::time::Instant::now() + poll_interval,
                poll_interval,
            );
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = stop_child.cancelled() => break,
                    _ = tick.tick() => {
                        if runtime.agent_running.load(Ordering::Acquire) || service.is_run_in_progress() {
                            continue;
                        }
                        let now_ms = pi_core::time::unix_timestamp_ms();
                        let last_ms = runtime.last_activity_ms.load(Ordering::Acquire);
                        let idle_elapsed = Duration::from_millis(
                            u64::try_from(now_ms.saturating_sub(last_ms).max(0)).unwrap_or(0),
                        );
                        let mut active_extra = BTreeSet::new();
                        if let Ok(sid) = context.session.id()
                            && !sid.trim().is_empty()
                        {
                            active_extra.insert(sid);
                        }
                        let model = context.models.current().ok().flatten();
                        let hint = extract_execution_hint_from_env(context.env(), model);
                        if let Ok(Some(outcome)) = service
                            .poll_auto_dream(idle_elapsed, &active_extra, &hint, now_ms)
                            .await
                            && let Some(notice) = format_auto_dream_notice(&outcome.output)
                        {
                            let _ = context.ui.notify(NoticeLevel::Info, notice);
                        }
                    }
                }
            }
        });
        *guard = Some(AutoDreamTask { stop, handle });
    }

    async fn shutdown(&self) {
        let task = self
            .task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(task) = task {
            task.stop.cancel();
            let _ = task.handle.await;
        }
    }
}

impl Drop for AutoDreamRuntime {
    fn drop(&mut self) {
        if let Some(task) = self
            .task
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            task.stop.cancel();
            task.handle.abort();
        }
    }
}

/// Unified domain-neutral Wiki memory plugin owning read-only prompt injection, `wiki_note_save`,
/// optional `/dream` slash command + completions, and lifecycle-managed background Auto-Dream.
#[derive(Clone)]
pub struct WikiMemoryPlugin {
    store: Arc<WikiMemoryStore>,
    dream_service: Option<Arc<DreamService>>,
    auto_dream_enabled: bool,
    auto_dream: Arc<AutoDreamRuntime>,
    /// Per-session frozen wakeup `<memory>` snapshot so mid-session `wiki_note_save`
    /// writes or background updates never churn `system` and bust prompt prefix caches.
    /// Invalidated on session start, compaction, shutdown, `/reload`, and `/dream` apply/rollback.
    frozen_sections: Arc<Mutex<HashMap<String, String>>>,
}

impl WikiMemoryPlugin {
    pub fn new(store: Arc<WikiMemoryStore>) -> Self {
        Self {
            store,
            dream_service: None,
            auto_dream_enabled: false,
            auto_dream: Arc::new(AutoDreamRuntime::new(AUTO_DREAM_POLL_INTERVAL)),
            frozen_sections: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Clears all session-frozen `<memory>` snapshots so subsequent runs render fresh Wiki state.
    pub fn invalidate_frozen_sections(&self) {
        self.frozen_sections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
    }

    fn invalidate_session_section(&self, session_id: &str) {
        self.frozen_sections
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(session_id);
    }

    fn render_section_for_session(&self, session_id: Option<&str>) -> Result<String, PluginError> {
        if let Some(id) = session_id.filter(|id| !id.is_empty()) {
            let guard = self
                .frozen_sections
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(cached) = guard.get(id) {
                return Ok(cached.clone());
            }
            drop(guard);
            let rendered = self
                .store
                .render_wakeup_prompt_sections()
                .map_err(|err| PluginError::Failure(err.to_string()))?;
            let mut guard = self
                .frozen_sections
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let entry = guard
                .entry(id.to_owned())
                .or_insert_with(|| rendered.clone());
            return Ok(entry.clone());
        }
        self.store
            .render_wakeup_prompt_sections()
            .map_err(|err| PluginError::Failure(err.to_string()))
    }

    /// Attaches a [`DreamService`] to register `/dream` (with subcommand completions) and, when
    /// `auto_dream_enabled` is `true`, run idle Three-Gate Auto-Dream for user sessions.
    pub fn with_dream_service(
        mut self,
        service: Arc<DreamService>,
        auto_dream_enabled: bool,
    ) -> Self {
        self.dream_service = Some(service);
        self.auto_dream_enabled = auto_dream_enabled;
        self
    }

    pub fn store(&self) -> &Arc<WikiMemoryStore> {
        &self.store
    }

    pub fn dream_service(&self) -> Option<&Arc<DreamService>> {
        self.dream_service.as_ref()
    }

    /// Loads `<agent_dir>/memory.json` and builds a [`WikiMemoryPlugin`] when enabled and
    /// selecting `"provider": "wiki"`.
    pub fn prepare_from_agent_dir(agent_dir: &Path) -> Result<Option<Self>, PrepareError> {
        let profile = load_memory_profile(agent_dir)
            .map_err(|err| PrepareError::InvalidOptions(err.to_string()))?;
        if !profile.enabled || profile.provider != WIKI_MEMORY_PROVIDER_ID {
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
        if let Some(service) = &self.dream_service {
            let frozen = Arc::clone(&self.frozen_sections);
            context.register_command_with_completions(
                Arc::new(
                    DreamCommand::new(Arc::clone(service), self.auto_dream_enabled)
                        .with_on_wiki_changed(Arc::new(move || {
                            frozen
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                .clear();
                        })),
                ),
                dream_command_completions(),
            )?;
        }
        Ok(())
    }

    async fn input(
        &self,
        _context: InputContext,
        _event: InputEvent,
    ) -> Result<InputPatch, PluginError> {
        self.auto_dream.touch_activity();
        Ok(InputPatch::Continue)
    }

    async fn agent_start(
        &self,
        _context: AgentPluginContext,
        _event: AgentStartEvent,
    ) -> Result<(), PluginError> {
        self.auto_dream.set_agent_running(true);
        Ok(())
    }

    async fn agent_settled(
        &self,
        _context: AgentPluginContext,
        _event: AgentSettledEvent,
    ) -> Result<(), PluginError> {
        self.auto_dream.set_agent_running(false);
        Ok(())
    }

    async fn session_start(
        &self,
        context: &SessionPluginContext,
        _event: &SessionStartEvent,
    ) -> Result<(), PluginError> {
        self.invalidate_session_section(&context.identity().id);
        if !self.auto_dream_enabled {
            return Ok(());
        }
        let Some(service) = &self.dream_service else {
            return Ok(());
        };
        if context.session.execution_origin()? != SessionExecutionOrigin::User {
            return Ok(());
        }
        self.auto_dream.touch_activity();
        self.auto_dream.start(Arc::clone(service), context.clone());
        Ok(())
    }

    async fn session_compact(
        &self,
        context: &SessionPluginContext,
        _event: &SessionCompactEvent,
    ) -> Result<(), PluginError> {
        self.invalidate_session_section(&context.identity().id);
        Ok(())
    }

    async fn session_shutdown(
        &self,
        context: &SessionPluginContext,
        _event: &SessionShutdownEvent,
    ) -> Result<(), PluginError> {
        self.invalidate_session_section(&context.identity().id);
        self.auto_dream.shutdown().await;
        Ok(())
    }

    async fn before_agent_start(
        &self,
        context: AgentPluginContext,
        event: BeforeAgentStartEvent,
    ) -> Result<BeforeAgentStartPatch, PluginError> {
        let session_id = context.session.id().ok();
        let section = self.render_section_for_session(session_id.as_deref())?;
        let trimmed = section.trim();
        let non_empty = (!trimmed.is_empty()).then_some(trimmed);

        if let Some(state) = event.prompt_state {
            if let Some(next) = state
                .set_section("memory", non_empty)
                .map_err(PluginError::Failure)?
            {
                return Ok(BeforeAgentStartPatch {
                    prompt_state: Some(next),
                    ..BeforeAgentStartPatch::default()
                });
            }
            if state.is_explicitly_forced() {
                return Ok(BeforeAgentStartPatch::default());
            }
            let Some(text) = non_empty else {
                return Ok(BeforeAgentStartPatch::default());
            };
            return Ok(BeforeAgentStartPatch {
                prompt_state: Some(state.with_transient_suffix(text)),
                ..BeforeAgentStartPatch::default()
            });
        }

        let Some(text) = non_empty else {
            return Ok(BeforeAgentStartPatch::default());
        };
        let combined = if event.system_prompt.is_empty() {
            text.to_owned()
        } else {
            format!("{}\n\n{text}", event.system_prompt)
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
                    ..ToolCallPatch::default()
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
    async fn test_wiki_plugin_uses_named_memory_section_without_forcing_prompt() {
        struct SectionPrompt;
        impl SystemPromptResolver for SectionPrompt {
            fn render(
                &self,
                active_tools: &[String],
                options: Option<&Arc<RawValue>>,
            ) -> Result<RenderedSystemPrompt, String> {
                let raw = options.cloned().unwrap_or_else(|| {
                    Arc::from(serde_json::value::to_raw_value(&json!({ "sections": {} })).unwrap())
                });
                let parsed: serde_json::Value =
                    serde_json::from_str(raw.get()).map_err(|e| e.to_string())?;
                let mut sections = vec![("preamble".to_owned(), "BASE PROMPT".to_owned())];
                if let Some(map) = parsed
                    .get("sections")
                    .and_then(serde_json::Value::as_object)
                {
                    for (name, value) in map {
                        if let Some(content) = value.as_str()
                            && !content.is_empty()
                        {
                            sections
                                .push((name.clone(), format!("<{name}>\n{content}\n</{name}>")));
                        }
                    }
                }
                let text = sections
                    .iter()
                    .map(|(_, content)| content.as_str())
                    .collect::<Vec<_>>()
                    .join("\n\n");
                Ok(RenderedSystemPrompt {
                    text,
                    options: raw,
                    sections: Some(sections.clone()),
                    transcript_sections: Some(sections),
                    forced: false,
                    active_tools: active_tools.to_vec(),
                    hidden_tools: Vec::new(),
                    contributions: Vec::new(),
                })
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let cfg = WikiMemoryConfig::default_for_agent_dir(dir.path()).unwrap();
        let store = Arc::new(WikiMemoryStore::open(cfg).unwrap());
        let plugin = WikiMemoryPlugin::new(Arc::clone(&store));

        let prompt_state = RunSystemPrompt::new(Arc::new(SectionPrompt), &[]).unwrap();
        let event = BeforeAgentStartEvent {
            system_prompt: prompt_state.text().to_owned(),
            prompt_state: Some(prompt_state),
            input_messages: Vec::new(),
            active_tools: Vec::new(),
            provider_id: ProviderId::new("test"),
            model_id: ModelId::new("test-model"),
        };

        let patch1 = plugin
            .before_agent_start(test_agent_ctx(dir.path()), event)
            .await
            .unwrap();
        let state1 = patch1.prompt_state.expect("section prompt state");
        assert!(
            !state1.is_forced(),
            "WikiMemoryPlugin must not force the prompt on section-capable resolvers"
        );
        assert!(state1.text().contains("<memory>\n## Memory Wiki"));

        let initial_sys = state1.section_update(&[], 1).expect("initial sections");
        assert!(
            initial_sys
                .sections
                .iter()
                .any(|(name, val)| name == "memory" && val.is_some())
        );

        // Saving an inbox note updates ONLY the `"memory"` section delta on the next turn.
        save_inbox_note(&store, "cache-note", "keep prefix stable", &[], None, 2_000).unwrap();
        let state2_input = RunSystemPrompt::new(Arc::new(SectionPrompt), &[]).unwrap();
        let event2 = BeforeAgentStartEvent {
            system_prompt: state2_input.text().to_owned(),
            prompt_state: Some(state2_input),
            input_messages: Vec::new(),
            active_tools: Vec::new(),
            provider_id: ProviderId::new("test"),
            model_id: ModelId::new("test-model"),
        };
        let patch2 = plugin
            .before_agent_start(test_agent_ctx(dir.path()), event2)
            .await
            .unwrap();
        let state2 = patch2.prompt_state.expect("turn 2 section prompt state");
        assert!(!state2.is_forced());
        let delta = state2
            .section_update(&[pi_core::Message::system(initial_sys)], 2)
            .expect("memory delta emitted after inbox note");
        assert_eq!(delta.sections.len(), 1);
        assert_eq!(delta.sections[0].0, "memory");
        assert!(
            delta.sections[0]
                .1
                .as_deref()
                .is_some_and(|s| s.contains("keep prefix stable"))
        );

        // With a bound session id, `<memory>` stays frozen across mid-session inbox writes
        // until invalidated (e.g. by compaction, `/reload`, or `/dream apply`).
        let frozen_first = plugin
            .render_section_for_session(Some("session-freeze"))
            .unwrap();
        assert!(frozen_first.contains("keep prefix stable"));
        save_inbox_note(
            &store,
            "mid-session-note",
            "must not bust active session prefix",
            &[],
            None,
            3_000,
        )
        .unwrap();
        let frozen_second = plugin
            .render_section_for_session(Some("session-freeze"))
            .unwrap();
        assert_eq!(
            frozen_first, frozen_second,
            "active session must keep its frozen <memory> snapshot across wiki_note_save"
        );
        assert!(!frozen_second.contains("must not bust active session prefix"));

        plugin.invalidate_session_section("session-freeze");
        let refreshed = plugin
            .render_section_for_session(Some("session-freeze"))
            .unwrap();
        assert!(refreshed.contains("must not bust active session prefix"));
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
                assistant_message: Arc::new(dummy_assistant()),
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
            assistant_message: Arc::new(dummy_assistant()),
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

    #[test]
    fn test_wiki_plugin_registers_dream_command_and_completions_only_with_dream_service() {
        use crate::dreaming::{DreamSessionHost, StaticDreamHostFactory};
        use pi_session::{Session, SessionGenerationOverlay};

        struct DummyHost;
        #[async_trait]
        impl DreamSessionHost for DummyHost {
            async fn create_ephemeral_session(
                &self,
                _overlay: SessionGenerationOverlay,
                _workspace_dir: &Path,
            ) -> Result<Session, crate::WikiMemoryError> {
                Err(crate::WikiMemoryError::InvalidConfig("dummy".to_owned()))
            }
            async fn close_session(&self, _session: &Session) {}
            async fn apply_optional_model(
                &self,
                _session: &Session,
                _configured_model: &str,
                _role_label: &str,
            ) {
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let cfg = WikiMemoryConfig::default_for_agent_dir(dir.path()).unwrap();
        let store = Arc::new(WikiMemoryStore::open(cfg).unwrap());

        // Without DreamService: no `/dream` command registered.
        let bare = Arc::new(WikiMemoryPlugin::new(Arc::clone(&store)));
        let (_d1, regs1) = RegistriesBuilder::new()
            .register_plugins(vec![bare as Arc<dyn Plugin>])
            .unwrap();
        assert!(regs1.command("dream").is_none());

        // With DreamService: `/dream` command and subcommand completions registered.
        let svc = Arc::new(DreamService::new(
            dir.path(),
            Arc::clone(&store),
            Arc::new(StaticDreamHostFactory(Arc::new(DummyHost))),
        ));
        let full = Arc::new(WikiMemoryPlugin::new(store).with_dream_service(svc, true));
        let (_d2, regs2) = RegistriesBuilder::new()
            .register_plugins(vec![full as Arc<dyn Plugin>])
            .unwrap();
        assert!(regs2.command("dream").is_some());
        let completions = regs2
            .command_completions()
            .into_iter()
            .find(|c| c.name == "dream")
            .expect("expected /dream completions");
        assert!(completions.items.iter().any(|c| c.value == "dry-run"));
        assert!(completions.items.iter().any(|c| c.value == "status"));
    }
}
