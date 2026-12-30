#![forbid(unsafe_code)]

//! JavaScript and TypeScript tool composition in a fresh, resource-bounded deterministic `djs` VM.
//! The host owns every tool invocation; scripts receive only JSON/string values.

mod catalog;
mod declarations;
mod djs_engine;
mod models;
mod output;
mod presentation;
mod prompt;
#[allow(dead_code)]
mod raw_bridge;
pub mod replay;
mod source;
mod store;
mod vm;
mod workers;

use std::collections::{BTreeMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::FutureExt;
use futures::stream::{FuturesUnordered, StreamExt};
use pi_coding_tools::support::background::{
    BackgroundTaskHandle, BackgroundTaskOutcome, BackgroundTaskRegistry, BackgroundTaskSpec,
    INITIAL_TAIL_MAX_BYTES, INITIAL_TAIL_MAX_LINES, PREVIEW_TAIL_MAX_BYTES, PREVIEW_TAIL_MAX_LINES,
    SETTLED_TAIL_MAX_BYTES, SETTLED_TAIL_MAX_LINES, bound_tail, truncate_single_line, unix_now_ms,
};
use pi_core::time::unix_timestamp_ms as now_ms;
use pi_core::{
    AbortHandle, AbortSignal, ConstrainedSampling, ContentBlock, DetachHandle, DetachSignal,
    GrammarFormat, PluginId, ToolCallId, ToolExecutionMode, ToolReplay, ToolResult, ToolSpec,
    ToolUpdate, Usage,
};
use pi_plugin::{
    ActivityStatus, AgentPluginContext, AgentSettledEvent, DetachedNestedGuard, ModelsContext,
    NestedToolExecutor, NestedToolResult, NoticeLevel, Plugin, PluginError, RegisterContext,
    ScopeContext, SessionContext, SessionExecutionOrigin, Tool, ToolContext, ToolError,
    ToolLoadout, ToolLoadoutChanges, ToolUpdateSink,
};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::{Value, json};

use catalog::Catalog;
use djs_engine::{ReplyValue, VmStep};
use models::{ModelCalls, ModelRequest};
use output::{Output, preview};
use raw_bridge::RawBridge;
use source::Source;
use store::transaction::CodemodeStore;
use vm::{BlockingVm, ExecutionLimit, Outcome};

pub const CODEMODE_TOOL_NAME: &str = "codemode";
pub const DEFAULT_MAX_BACKGROUND_TIMEOUT_SECS: u64 = 3_600;
pub use presentation::CodemodePresenter;
pub use prompt::{CodemodeMode, CodemodeOptions, DEFAULT_CODEMODE_INLINE_BUDGET};
pub use replay::{
    CodemodeReplayKey, CodemodeReplayLog, CodemodeReplayStore, FileCodemodeReplayStore,
};

pub const CODEMODE_SOURCE_GRAMMAR: &str = r#"
start: options_source | plain_source
options_source: OPTIONS_LINE NEWLINE SOURCE
plain_source: SOURCE

OPTIONS_LINE: /[ \t]*\/\/ @options:[^\r\n]*/
NEWLINE: /\r?\n/
SOURCE: /[\s\S]+/
"#;

const MAX_ORPHAN_PRUNE_SESSIONS: usize = 1_024;

#[derive(Debug, Default)]
struct OrphanPruneState {
    set: HashSet<String>,
    order: std::collections::VecDeque<String>,
}

/// Tracks sessions whose replay directory has already been verified clean on settlement,
/// avoiding redundant filesystem checks on every subsequent turn when codemode was not invoked.
#[derive(Debug, Default, Clone)]
struct OrphanPruneTracker {
    clean_sessions: Arc<Mutex<OrphanPruneState>>,
}

impl OrphanPruneTracker {
    fn mark_dirty(&self, session_id: &str) {
        if !session_id.is_empty() {
            let mut guard = self
                .clean_sessions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.set.remove(session_id) {
                guard.order.retain(|existing| existing != session_id);
            }
        }
    }

    fn should_prune_and_mark_clean(&self, session_id: &str) -> bool {
        let mut guard = self
            .clean_sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.set.contains(session_id) {
            guard.order.retain(|existing| existing != session_id);
            guard.order.push_back(session_id.to_owned());
            return false;
        }
        while guard.set.len() >= MAX_ORPHAN_PRUNE_SESSIONS {
            if let Some(evicted) = guard.order.pop_front() {
                guard.set.remove(&evicted);
            } else {
                break;
            }
        }
        guard.set.insert(session_id.to_owned());
        guard.order.push_back(session_id.to_owned());
        true
    }
}

static ORPHAN_PRUNE_TRACKER: std::sync::LazyLock<OrphanPruneTracker> =
    std::sync::LazyLock::new(OrphanPruneTracker::default);

/// Independently reusable feature. A new VM is created for every tool call;
/// only successful explicit `store()` writes survive through session entries.
#[derive(Debug, Default)]
pub struct CodemodePlugin;

#[pi_plugin::plugin]
impl Plugin for CodemodePlugin {
    fn id(&self) -> PluginId {
        PluginId::new("codemode")
    }

    fn register(&self, context: &mut RegisterContext<'_>) -> pi_plugin::Result<()> {
        context.register_tool(codemode_tool())?;
        context.register_tool_presenter(Arc::new(CodemodePresenter));
        Ok(())
    }

    async fn agent_settled(
        &self,
        context: AgentPluginContext,
        _event: AgentSettledEvent,
    ) -> std::result::Result<(), PluginError> {
        prune_settled_session_orphans(None, &context);
        Ok(())
    }
}

/// Factory-friendly configured codemode presentation; execution uses the same scoped VM.
#[derive(Debug, Clone, Default)]
pub struct ConfiguredCodemodePlugin {
    options: CodemodeOptions,
    replay_store: Option<Arc<dyn CodemodeReplayStore>>,
}

impl ConfiguredCodemodePlugin {
    pub fn new(options: CodemodeOptions) -> Self {
        Self {
            options,
            replay_store: None,
        }
    }

    pub fn with_replay_store(
        options: CodemodeOptions,
        replay_store: Arc<dyn CodemodeReplayStore>,
    ) -> Self {
        Self {
            options,
            replay_store: Some(replay_store),
        }
    }
}

#[pi_plugin::plugin]
impl Plugin for ConfiguredCodemodePlugin {
    fn id(&self) -> PluginId {
        PluginId::new("codemode")
    }

    fn register(&self, context: &mut RegisterContext<'_>) -> pi_plugin::Result<()> {
        context.register_tool(Arc::new(CodemodeTool::new(
            self.options.clone(),
            self.replay_store.clone(),
        )))?;
        context.register_tool_presenter(Arc::new(CodemodePresenter));
        Ok(())
    }

    async fn agent_settled(
        &self,
        context: AgentPluginContext,
        _event: AgentSettledEvent,
    ) -> std::result::Result<(), PluginError> {
        prune_settled_session_orphans(self.replay_store.as_deref(), &context);
        Ok(())
    }
}

fn prune_settled_session_orphans(
    explicit_store: Option<&dyn CodemodeReplayStore>,
    context: &AgentPluginContext,
) {
    let Ok(session_id) = context.session.id() else {
        return;
    };
    if session_id.is_empty() {
        return;
    }
    if explicit_store.is_none() && !ORPHAN_PRUNE_TRACKER.should_prune_and_mark_clean(&session_id) {
        return;
    }
    if let Some(store) = explicit_store {
        store.prune_session_orphans(&session_id);
        return;
    }
    if let Ok(Some(session_file)) = context.session.file()
        && let Some(dir) = session_file.parent()
        && !dir.as_os_str().is_empty()
    {
        FileCodemodeReplayStore::new(dir).prune_session_orphans(&session_id);
    }
}

pub fn codemode_tool() -> Arc<dyn Tool> {
    Arc::new(CodemodeTool::new(CodemodeOptions::default(), None))
}

pub fn codemode_tool_with_replay_store(
    options: CodemodeOptions,
    replay_store: Arc<dyn CodemodeReplayStore>,
) -> Arc<dyn Tool> {
    Arc::new(CodemodeTool::new(options, Some(replay_store)))
}

struct CodemodeTool {
    options: CodemodeOptions,
    #[allow(dead_code)]
    replay_store: Option<Arc<dyn CodemodeReplayStore>>,
    loadout_cache: Mutex<Option<(u64, ToolLoadoutChanges)>>,
    catalog_cache: Mutex<Option<(u64, Arc<Catalog>)>>,
}

impl CodemodeTool {
    fn new(options: CodemodeOptions, replay_store: Option<Arc<dyn CodemodeReplayStore>>) -> Self {
        Self {
            options,
            replay_store,
            loadout_cache: Mutex::new(None),
            catalog_cache: Mutex::new(None),
        }
    }

    fn cached_catalog(&self, tools: &[pi_plugin::ToolInfo]) -> Result<Arc<Catalog>, ToolError> {
        let fingerprint = tool_infos_fingerprint(tools);
        if let Some((cached_fp, cached)) = self
            .catalog_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            && *cached_fp == fingerprint
        {
            return Ok(Arc::clone(cached));
        }
        let built = Arc::new(Catalog::new(tools).map_err(ToolError::Execution)?);
        *self
            .catalog_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            Some((fingerprint, Arc::clone(&built)));
        Ok(built)
    }
}

fn hash_tool_infos(infos: &[pi_plugin::ToolInfo], hasher: &mut std::hash::DefaultHasher) {
    infos.len().hash(hasher);
    for info in infos {
        info.spec.name.hash(hasher);
        info.spec.description.hash(hasher);
        info.spec.parameters.get().hash(hasher);
        info.spec
            .output_schema
            .as_deref()
            .map(RawValue::get)
            .hash(hasher);
        info.spec.prompt_guidelines.hash(hasher);
        (info.discovery.exposure as u8).hash(hasher);
        (info.replay as u8).hash(hasher);
        if let Some(ns) = &info.discovery.namespace {
            true.hash(hasher);
            ns.name.hash(hasher);
            ns.aliases.hash(hasher);
            ns.description.hash(hasher);
            ns.instructions.hash(hasher);
        } else {
            false.hash(hasher);
        }
    }
}

fn tool_infos_fingerprint(infos: &[pi_plugin::ToolInfo]) -> u64 {
    let mut hasher = std::hash::DefaultHasher::new();
    hash_tool_infos(infos, &mut hasher);
    hasher.finish()
}

fn loadout_fingerprint(loadout: &ToolLoadout) -> u64 {
    let mut hasher = std::hash::DefaultHasher::new();
    hash_tool_infos(&loadout.declared, &mut hasher);
    hash_tool_infos(&loadout.callable, &mut hasher);
    hasher.finish()
}

#[async_trait]
impl Tool for CodemodeTool {
    fn permission_profile(&self, _args: &RawValue) -> pi_plugin::ToolPermissionProfile {
        pi_plugin::ToolPermissionProfile::external_side_effect().with_rule_name("Codemode")
    }

    fn spec(&self) -> ToolSpec {
        let mut parameters = json!({
            "type": "object",
            "properties": {
                "code": {"type": "string", "description": "Raw JavaScript or TypeScript source."}
            },
            "required": ["code"]
        });
        let mut prompt_guidelines = vec![prompt::PROMPT_GUIDELINE.into()];
        if self.options.background_tasks {
            if let Some(props) = parameters
                .get_mut("properties")
                .and_then(Value::as_object_mut)
            {
                props.insert(
                    "background".into(),
                    json!({
                        "type": "boolean",
                        "description": "Run this script in the background when it is long-running (CI watchers, builds, large multi-step batches). After a brief startup check, returns a task ID and log file path immediately without blocking the conversation. You will be notified automatically when it finishes—do not poll in a sleep loop."
                    }),
                );
            }
            prompt_guidelines.push(prompt::BACKGROUND_PROMPT_GUIDELINE.into());
        }
        ToolSpec {
            name: CODEMODE_TOOL_NAME.into(),
            label: CODEMODE_TOOL_NAME.into(),
            description: prompt::description(&[], &self.options),
            parameters: raw(&parameters),
            output_schema: None,
            constrained_sampling: Some(ConstrainedSampling::Grammar {
                variants: [(GrammarFormat::OpenAiLark, CODEMODE_SOURCE_GRAMMAR.into())].into(),
            }),
            execution_mode: ToolExecutionMode::Sequential,
            prompt_snippet: Some(prompt::PROMPT_SNIPPET.into()),
            prompt_guidelines,
        }
    }

    fn prepare_loadout(&self, loadout: &ToolLoadout) -> ToolLoadoutChanges {
        let fingerprint = loadout_fingerprint(loadout);
        if let Some((cached_fp, cached)) = self
            .loadout_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            && *cached_fp == fingerprint
        {
            return cached.clone();
        }
        let (descriptions, hidden_declarations) =
            prompt::prepare_descriptions(&loadout.declared, &loadout.callable, &self.options);
        let changes = ToolLoadoutChanges {
            descriptions,
            hidden_declarations,
        };
        *self
            .loadout_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            Some((fingerprint, changes.clone()));
        changes
    }

    fn model_only(&self) -> bool {
        true
    }

    fn reaches_tools(&self) -> bool {
        true
    }

    fn replay_policy(&self) -> ToolReplay {
        ToolReplay::Safe
    }

    fn validate_arguments(&self, input: &Arc<RawValue>) -> Result<(), ToolError> {
        parse_input_with_options(input, self.options.background_tasks).map(|_| ())
    }

    async fn execute(
        &self,
        context: ToolContext,
        id: ToolCallId,
        input: Arc<RawValue>,
        updates: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        let source = parse_input_with_options(&input, self.options.background_tasks)?;
        let catalog = self.cached_catalog(context.nested_tools())?;
        let store = store::read(&context)?;
        if let Ok(session_id) = context.session.id() {
            ORPHAN_PRUNE_TRACKER.mark_dirty(&session_id);
        }
        let replay_binding = resolve_replay_binding(self.replay_store.as_ref(), &context, &id);
        run(
            context,
            id,
            source,
            catalog,
            store,
            updates,
            RunOptions {
                models: self.options.models,
                docs_path: self.options.docs_path.clone(),
                workers: workers::WORKERS.clone(),
                background_workers: workers::BACKGROUND_WORKERS.clone(),
                background_tasks: self.options.background_tasks,
                background_registry: self.options.background_registry.clone(),
                max_background_timeout: max_background_timeout(),
                replay: replay_binding,
            },
        )
        .await
    }
}

fn max_background_timeout() -> Duration {
    std::env::var("PI_CODEMODE_MAX_BACKGROUND_TIMEOUT_SECS")
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .filter(|&secs| secs > 0)
        .map(Duration::from_secs)
        .unwrap_or_else(|| Duration::from_secs(DEFAULT_MAX_BACKGROUND_TIMEOUT_SECS))
}

#[allow(dead_code)]
fn parse_input(input: &RawValue) -> Result<Source, ToolError> {
    parse_input_with_options(input, false)
}

#[derive(Clone, Copy, Default)]
enum BackgroundField {
    #[default]
    NullOrAbsent,
    Bool(bool),
    InvalidType,
}

impl<'de> Deserialize<'de> for BackgroundField {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct BackgroundVisitor;

        impl<'de> serde::de::Visitor<'de> for BackgroundVisitor {
            type Value = BackgroundField;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a boolean or null")
            }

            fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> {
                Ok(BackgroundField::Bool(v))
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(BackgroundField::NullOrAbsent)
            }

            fn visit_none<E>(self) -> Result<Self::Value, E> {
                Ok(BackgroundField::NullOrAbsent)
            }

            fn visit_some<D2: serde::Deserializer<'de>>(
                self,
                deserializer: D2,
            ) -> Result<Self::Value, D2::Error> {
                deserializer.deserialize_any(self)
            }

            fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
                Ok(BackgroundField::InvalidType)
            }

            fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
                Ok(BackgroundField::InvalidType)
            }

            fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
                Ok(BackgroundField::InvalidType)
            }

            fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> {
                Ok(BackgroundField::InvalidType)
            }

            fn visit_string<E>(self, _: String) -> Result<Self::Value, E> {
                Ok(BackgroundField::InvalidType)
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(BackgroundField::InvalidType)
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                while map
                    .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                    .is_some()
                {}
                Ok(BackgroundField::InvalidType)
            }
        }

        deserializer.deserialize_any(BackgroundVisitor)
    }
}

fn parse_input_with_options(input: &RawValue, allow_background: bool) -> Result<Source, ToolError> {
    #[derive(Deserialize)]
    struct Input {
        code: String,
        #[serde(default)]
        background: BackgroundField,
    }
    let input: Input = pi_core::json::deserialize_unbounded_str(input.get())
        .map_err(|_| ToolError::InvalidArguments("expected {code: string}".into()))?;
    let json_background = match input.background {
        BackgroundField::NullOrAbsent => false,
        BackgroundField::Bool(flag) => flag,
        BackgroundField::InvalidType => {
            return Err(ToolError::InvalidArguments(
                "Invalid background: must be a boolean".into(),
            ));
        }
    };
    let mut source = Source::parse_with_background(&input.code, allow_background)
        .map_err(ToolError::InvalidArguments)?;
    source.background |= json_background;
    if source.background && !allow_background {
        return Err(ToolError::InvalidArguments(
            "Background execution is not enabled in this session".into(),
        ));
    }
    Ok(source)
}

fn deserialize_json<T>(bytes: &[u8]) -> Result<T, serde_json::Error>
where
    T: for<'de> Deserialize<'de>,
{
    pi_core::json::deserialize_unbounded_slice(bytes)
}

struct CancelOnDrop(AbortHandle);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Unpolled host calls follow the current deadline and caller across detachment.
#[derive(Clone)]
struct HostAdmission(Arc<Mutex<ExecutionLimit>>);

impl HostAdmission {
    fn limit(&self) -> ExecutionLimit {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn stopped(&self) -> bool {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .stopped()
    }

    fn set_limit(&self, limit: ExecutionLimit) {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = limit;
    }
}

enum StepControl {
    Continue,
    Break(Outcome),
}

struct AbortOnDrop(Option<tokio::task::JoinHandle<()>>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

struct ReplayBinding {
    store: Arc<dyn CodemodeReplayStore>,
    key: CodemodeReplayKey,
}

fn resolve_replay_binding(
    explicit_store: Option<&Arc<dyn CodemodeReplayStore>>,
    context: &ToolContext,
    tool_call_id: &ToolCallId,
) -> Option<ReplayBinding> {
    let session_id = context.session.id().ok().filter(|id| !id.is_empty())?;
    let store: Arc<dyn CodemodeReplayStore> = if let Some(explicit) = explicit_store {
        Arc::clone(explicit)
    } else if let Ok(Some(session_file)) = context.session.file()
        && let Some(dir) = session_file.parent()
        && !dir.as_os_str().is_empty()
    {
        Arc::new(FileCodemodeReplayStore::new(dir))
    } else {
        return None;
    };
    let run_id = context
        .run_id()
        .map_or_else(|| "standalone".to_owned(), |r| r.as_str().to_owned());
    Some(ReplayBinding {
        store,
        key: CodemodeReplayKey {
            session_id,
            run_id,
            tool_call_id: tool_call_id.as_str().to_owned(),
        },
    })
}

struct RunOptions {
    models: bool,
    docs_path: std::path::PathBuf,
    workers: Arc<workers::Workers>,
    background_workers: Arc<workers::Workers>,
    background_tasks: bool,
    background_registry: Option<Arc<BackgroundTaskRegistry>>,
    max_background_timeout: Duration,
    replay: Option<ReplayBinding>,
}

fn divergence_tool_result(started: Instant, message: &str, calls: &[Value]) -> ToolResult {
    let summary = if calls.is_empty() {
        "No tool calls were made.".to_owned()
    } else {
        format!(
            "Tool calls made before the failure (they are not undone): {}",
            calls
                .iter()
                .map(|call| format!(
                    "{} ({})",
                    call["name"].as_str().unwrap_or_default(),
                    call["status"].as_str().unwrap_or_default()
                ))
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    ToolResult {
        content: vec![
            ContentBlock::Text(pi_core::TextContent::new(format!(
                "Script failed\nWall time {:.1} seconds\nOutput:\n",
                started.elapsed().as_secs_f64()
            ))),
            ContentBlock::Text(pi_core::TextContent::new(format!(
                "Script error:\n{message}\n\n{summary}"
            ))),
        ],
        details: Some(raw(&json!({"calls": calls}))),
        is_error: true,
        ..ToolResult::text("")
    }
}

async fn run(
    context: ToolContext,
    id: ToolCallId,
    source: Source,
    live_catalog: Arc<Catalog>,
    live_store: CodemodeStore,
    updates: ToolUpdateSink,
    options: RunOptions,
) -> Result<ToolResult, ToolError> {
    let started = Instant::now();
    let started_wall_ms = unix_now_ms();
    let script_summary = script_summary_text(&source.code);
    let request_background = source.background;
    let timeout = source.timeout;
    let mut deadline = timeout.map(|timeout| started + timeout);
    let output_chars = source.output_chars;

    // Validate and atomically reserve background resources up front for explicit `background: true`,
    // or capture the eligible session/registry for mid-execution `Ctrl+B` (`DetachSignal`).
    let (bg_eligible, mut reserved_slot, mut reserved_bg_permit) = if request_background {
        if !options.background_tasks {
            return Err(ToolError::InvalidArguments(
                "Background execution is not enabled in this session".into(),
            ));
        }
        if context.is_nested() {
            return Err(ToolError::InvalidArguments(
                "Background execution is not supported inside nested tool calls".into(),
            ));
        }
        if context.session.execution_origin().ok() != Some(SessionExecutionOrigin::User) {
            return Err(ToolError::InvalidArguments(
                "Background execution is only supported in interactive user sessions".into(),
            ));
        }
        let registry = options.background_registry.as_ref().ok_or_else(|| {
            ToolError::Execution("Background task registry is not configured".into())
        })?;
        let session_id = context.session.id().map_err(|error| {
            ToolError::Execution(format!("session unavailable for background task: {error}"))
        })?;
        let slot = registry
            .try_reserve_slot(&session_id)
            .map_err(ToolError::Execution)?;
        let bg_permit = options.background_workers.try_reserve().ok_or_else(|| {
            ToolError::Execution(format!(
                "Background codemode worker pool is full ({} active background scripts). Stop an existing task with bg_task before starting another.",
                options.background_workers.limit()
            ))
        })?;
        (
            Some((session_id, Arc::clone(registry))),
            Some(slot),
            Some(bg_permit),
        )
    } else if options.background_tasks
        && !context.is_nested()
        && context.session.execution_origin().ok() == Some(SessionExecutionOrigin::User)
        && let Some(registry) = options.background_registry.as_ref()
        && let Ok(session_id) = context.session.id()
    {
        (Some((session_id, Arc::clone(registry))), None, None)
    } else {
        (None, None, None)
    };

    publish(&updates, &[]);

    // Prepare replay journal (if bound to a persisted session or explicit replay store) BEFORE
    // acquiring a VM worker so header/fingerprint divergence aborts with zero VM or host activity.
    let mut active_log: Option<(ReplayBinding, Box<dyn CodemodeReplayLog>)> = None;
    let mut replay_state: Option<Box<replay::LoadedReplayJournal>> = None;
    let mut vm_catalog = Arc::clone(&live_catalog);
    let mut vm_store = live_store;
    let mut vm_globals_override: Option<Vec<Value>> = None;
    let mut vm_deterministic: Option<vm::DeterministicVmConfig> = None;

    if let Some(binding) = options.replay {
        let mut log = binding.store.open_or_create(&binding.key)?;
        let code_sha256 = replay::sha256_hex(source.code.as_bytes());
        let fingerprint = vm::sandbox_fingerprint(options.models);
        match replay::inspect_journal(log.as_ref(), &code_sha256, &fingerprint) {
            replay::JournalLoadOutcome::Diverged(reason) => {
                let _ = binding.store.remove(&binding.key);
                return Ok(divergence_tool_result(started, &reason, &[]));
            }
            replay::JournalLoadOutcome::Fresh => {
                if !log.records().is_empty() {
                    log.reset()?;
                }
                let seed = vm::seed_from_key(&format!(
                    "{}:{}",
                    binding.key.session_id, binding.key.tool_call_id
                ));
                let started_at_ms = now_ms();
                let (tools_snapshot, namespaces_snapshot) = vm_catalog.freeze();
                let globals_snapshot = vm::default_globals(options.models);
                let store_snapshot = replay::HeaderRecord::encode_store(&vm_store);
                let header = replay::HeaderRecord {
                    version: 1,
                    run_id: binding.key.run_id.clone(),
                    code_sha256,
                    fingerprint,
                    seed,
                    started_at_ms,
                    timeout_ms: timeout.map(|d| d.as_millis() as u64),
                    tools_snapshot,
                    namespaces_snapshot,
                    globals_snapshot: globals_snapshot.clone(),
                    store_snapshot,
                };
                log.append(&replay::ReplayRecord::Header(header))?;
                vm_globals_override = Some(globals_snapshot);
                vm_deterministic = Some(vm::DeterministicVmConfig {
                    seed,
                    started_at_ms,
                });
                active_log = Some((binding, log));
            }
            replay::JournalLoadOutcome::Replay(loaded) => {
                let frozen_catalog = match Catalog::from_frozen(
                    &loaded.header.tools_snapshot,
                    &loaded.header.namespaces_snapshot,
                ) {
                    Ok(cat) => Arc::new(cat),
                    Err(err) => {
                        let _ = binding.store.remove(&binding.key);
                        return Ok(divergence_tool_result(
                            started,
                            &format!("ReplayDivergence: invalid frozen catalog snapshot: {err}"),
                            &[],
                        ));
                    }
                };
                let frozen_store = match loaded.header.decode_store() {
                    Ok(st) => st,
                    Err(err) => {
                        let _ = binding.store.remove(&binding.key);
                        return Ok(divergence_tool_result(
                            started,
                            &format!("ReplayDivergence: invalid frozen store snapshot: {err}"),
                            &[],
                        ));
                    }
                };
                vm_catalog = frozen_catalog;
                vm_store = frozen_store;
                vm_globals_override = Some(loaded.header.globals_snapshot.clone());
                vm_deterministic = Some(vm::DeterministicVmConfig {
                    seed: loaded.header.seed,
                    started_at_ms: loaded.header.started_at_ms,
                });
                replay_state = Some(loaded);
                active_log = Some((binding, log));
            }
        }
    }

    let admission_cap = Duration::from_secs(60);
    let remaining = deadline.map(|at| at.saturating_duration_since(Instant::now()));
    let wait = remaining.map_or(admission_cap, |remaining| remaining.min(admission_cap));
    let permit = if wait.is_zero() {
        None
    } else {
        tokio::select! {
            biased;
            _ = context.signal().wait() => None,
            permit = tokio::time::timeout(wait, options.workers.reserve()) => permit.ok(),
        }
    };
    let Some(permit) = permit else {
        let error = if context.signal().is_aborted() {
            "Script aborted: Execution aborted".into()
        } else if remaining.is_some_and(|remaining| remaining <= admission_cap) {
            format!(
                "Script timed out: Execution timed out after {} ms while waiting for a free codemode worker",
                timeout.unwrap().as_millis()
            )
        } else {
            format!(
                "No codemode worker became free within 60 seconds. All {} workers, shared by every session in this process, are held by other scripts. Retry after they finish.",
                workers::max_workers()
            )
        };
        if let Some((binding, _)) = &active_log {
            let _ = binding.store.remove(&binding.key);
        }
        return Ok(ToolResult {
            content: vec![
                ContentBlock::Text(pi_core::TextContent::new(format!(
                    "Script failed\nWall time {:.1} seconds\nOutput:\n",
                    started.elapsed().as_secs_f64()
                ))),
                ContentBlock::Text(pi_core::TextContent::new(format!(
                    "Script error:\n{error}\n\nThe script did not start."
                ))),
            ],
            details: Some(raw(&json!({"calls":[]}))),
            is_error: true,
            ..ToolResult::text("")
        });
    };
    // Keep the exact admission-inclusive deadline and the existing rounded
    // remaining-time diagnostic once a worker has been acquired.
    let mut timeout = deadline.map(|at| {
        let remaining = at.saturating_duration_since(Instant::now());
        Duration::from_millis((remaining.as_secs_f64() * 1000.0).round().max(1.0) as u64)
    });
    let (vm_abort, vm_signal) = AbortHandle::new();
    let cancel = CancelOnDrop(vm_abort);
    let admission = HostAdmission(Arc::new(Mutex::new(ExecutionLimit {
        signal: vm_signal.clone(),
        caller_signal: context.signal().clone(),
        deadline,
        timeout,
    })));
    let output = Arc::new(Mutex::new(Output::default()));
    let vm_globals = vm_globals_override.unwrap_or_else(|| vm::default_globals(options.models));

    // Arm the cooperative detachment trigger (startup probe for `background: true`, or
    // foreground `DetachSignal` for `Ctrl+B`).
    let (detach_trigger, _detach_watcher_guard) = if let Some((_, ref registry)) = bg_eligible {
        let (combined_handle, combined_signal) = DetachHandle::new();
        let parent_detach = context.detach_signal().clone();
        let probe = request_background.then(|| registry.startup_probe_duration());
        let watcher = tokio::spawn(async move {
            match probe {
                Some(duration) => {
                    tokio::select! {
                        () = parent_detach.wait() => {
                            combined_handle.detach();
                        }
                        () = tokio::time::sleep(duration) => {
                            combined_handle.detach();
                        }
                    }
                }
                None => {
                    parent_detach.wait().await;
                    combined_handle.detach();
                }
            }
        });
        (combined_signal, AbortOnDrop(Some(watcher)))
    } else {
        (DetachSignal::none(), AbortOnDrop(None))
    };
    let mut djs_vm_init = BlockingVm::new(
        permit,
        admission.limit(),
        source.code,
        vm_catalog.clone(),
        vm_store,
        output.clone(),
        vm_globals,
        vm_deterministic,
    )
    .await;

    let mut pending: FuturesUnordered<PendingCallFuture> = FuturesUnordered::new();
    let mut calls = Vec::<Value>::new();
    let mut usage = None;
    let model_calls = Arc::new(ModelCalls::default());
    let generated_images = Arc::new(AtomicUsize::new(0));
    let mut model_call_count = 0_usize;
    let mut issued_count = 0_u32;
    let mut next_delivery_seq = replay_state
        .as_ref()
        .map_or(0_u32, |r| r.settled.len() as u32);
    let mut replaying = replay_state
        .as_ref()
        .is_some_and(|r| !r.admitted.is_empty());
    let mut detach_declined = false;
    let mut matched_admitted: HashSet<u32> = HashSet::new();
    let mut inflight_requests: BTreeMap<u32, vm::Request> = BTreeMap::new();

    let mut outcome = match &mut djs_vm_init {
        Err(early_outcome) => {
            if replaying && !admission.stopped() {
                replay_exited_early()
            } else {
                std::mem::take(early_outcome)
            }
        }
        Ok(djs_vm) => {
            let mut vm_needs_step = true;
            'event_loop: loop {
                if let Some(stopped) = admission.limit().stop_outcome() {
                    break 'event_loop stopped;
                }

                let detach_ready = !replaying
                    && !detach_declined
                    && bg_eligible.is_some()
                    && detach_trigger.is_detached();

                let mut vm_yielded = false;
                if vm_needs_step && !detach_ready {
                    vm_needs_step = false;
                    let (requests, finished) = match djs_vm.step_slice(admission.limit()).await {
                        Err(outcome) => {
                            break 'event_loop if replaying && !admission.stopped() {
                                replay_exited_early()
                            } else {
                                outcome
                            };
                        }
                        Ok(VmStep::Yield(requests)) => {
                            vm_yielded = true;
                            (requests, None)
                        }
                        Ok(VmStep::Waiting(requests)) => (requests, None),
                        Ok(VmStep::Finished {
                            outcome,
                            trailing_requests,
                        }) => (trailing_requests, Some(outcome)),
                    };
                    for request in requests {
                        if let Some(stopped) = admission.limit().stop_outcome() {
                            break 'event_loop stopped;
                        }
                        if let StepControl::Break(early_outcome) = process_foreground_request(
                            request,
                            finished.is_none().then_some(&mut *djs_vm),
                            &mut vm_needs_step,
                            &mut issued_count,
                            &mut replaying,
                            &mut replay_state,
                            &mut matched_admitted,
                            &mut inflight_requests,
                            &live_catalog,
                            &vm_catalog,
                            &id,
                            &context,
                            &options.docs_path,
                            &admission,
                            &model_calls,
                            &generated_images,
                            &mut model_call_count,
                            &mut calls,
                            &mut usage,
                            &updates,
                            &mut pending,
                            &mut active_log,
                            &mut next_delivery_seq,
                        )
                        .await?
                        {
                            break 'event_loop early_outcome;
                        }
                    }
                    if let Some(outcome) = finished {
                        break 'event_loop if replaying {
                            replay_exited_early()
                        } else {
                            outcome
                        };
                    }
                    if vm_needs_step && !vm_yielded {
                        continue 'event_loop;
                    }
                }

                if !vm_yielded && !vm_needs_step && pending.is_empty() && !detach_ready {
                    if replaying {
                        break 'event_loop replay_exited_early();
                    }
                    vm_needs_step = true;
                    continue 'event_loop;
                }

                tokio::select! {
                    biased;
                    _ = context.signal().wait() => break 'event_loop Outcome { error: Some("Script aborted: Execution aborted".into()), writes: None },
                    _ = wait_until(deadline) => break 'event_loop Outcome { error: Some(vm::timeout_error(timeout)), writes: None },
                    () = detach_trigger.wait(), if !replaying && !detach_declined && bg_eligible.is_some() => {
                        let (session_id, registry) = bg_eligible.as_ref().expect("checked bg_eligible");
                        let slot = match reserved_slot.take() {
                            Some(slot) => slot,
                            None => match registry.try_reserve_slot(session_id) {
                                Ok(slot) => slot,
                                Err(message) => {
                                    let _ = context.ui.notify(NoticeLevel::Warning, message);
                                    detach_declined = true;
                                    if vm_yielded {
                                        vm_needs_step = true;
                                    }
                                    continue;
                                }
                            },
                        };
                        let bg_permit = match reserved_bg_permit.take() {
                            Some(permit) => permit,
                            None => match options.background_workers.try_reserve() {
                                Some(permit) => permit,
                                None => {
                                    let _ = context.ui.notify(
                                        NoticeLevel::Warning,
                                        format!(
                                            "Background codemode worker pool is full ({} active background scripts). Stop an existing task with bg_task before moving another script to background.",
                                            options.background_workers.limit()
                                        ),
                                    );
                                    drop(slot);
                                    detach_declined = true;
                                    if vm_yielded {
                                        vm_needs_step = true;
                                    }
                                    continue;
                                }
                            },
                        };
                        if let Some(stopped) = admission.limit().stop_outcome() {
                            break 'event_loop stopped;
                        }
                        // Swap only while the caller owns the idle VM between jobs.
                        djs_vm.replace_permit(bg_permit);
                        context.detach_signal().acknowledge_detached();
                        // The parent ToolResultMessage is about to settle; close its journal.
                        if let Some((binding, log)) = active_log.take() {
                            drop(log);
                            let _ = binding.store.remove(&binding.key);
                        }
                        // Detach nested lifetime onto vm_signal and extract reload-rebindable executor.
                        let nested_executor = context.nested_executor();
                        let detached_guard = context.detach_nested_lifetime(vm_signal.clone());
                        // Upgrade to LiveRuntimeScope (fallback to static parts only in scope-less tests).
                        let scope_ctx = context.session.upgrade_to_scope().ok();
                        let fallback_parts = scope_ctx
                            .is_none()
                            .then(|| (context.session.clone(), context.models.clone()));
                        // Enforce the default background timeout cap when the script specified no timeout.
                        if deadline.is_none() {
                            let cap = options.max_background_timeout;
                            timeout = Some(cap);
                            deadline = Some(Instant::now() + cap);
                        }
                        // Create and attach the real-time log file.
                        let temp_scope = context.temp_artifact_scope();
                        let (log_file, log_path) =
                            output::create_background_log_file_in_scope(temp_scope.as_ref())
                                .map_err(|error| {
                                    ToolError::Execution(format!(
                                        "failed to create codemode log file: {error}"
                                    ))
                                })?;
                        let preamble = format_calls_log_preamble(&calls);
                        let initial_text = {
                            let mut out = output
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            out.attach_log_file(log_file, &preamble);
                            out.plain_text_snapshot()
                        };
                        let initial_tail = bound_tail(
                            &initial_text,
                            INITIAL_TAIL_MAX_LINES,
                            INITIAL_TAIL_MAX_BYTES,
                        );
                        let preview_tail = bound_tail(
                            &initial_text,
                            PREVIEW_TAIL_MAX_LINES,
                            PREVIEW_TAIL_MAX_BYTES,
                        );
                        let extra_detail = codemode_extra_detail(&calls);
                        // Register in the unified BackgroundTaskRegistry.
                        let registered = registry.register_task(
                            session_id,
                            &context.session,
                            BackgroundTaskSpec {
                                linked_tool_call_id: id.clone(),
                                kind: "codemode".to_string(),
                                subkind: "codemode".to_string(),
                                summary: script_summary.clone(),
                                started_at_ms: started_wall_ms,
                                output_path: log_path.clone(),
                                initial_tail: initial_tail.clone(),
                                preview_tail,
                                extra_detail: Some(extra_detail),
                            },
                            slot,
                        );
                        let bg_cancel_signal = registered.cancel_signal.clone();
                        admission.set_limit(ExecutionLimit {
                            signal: vm_signal.clone(),
                            caller_signal: bg_cancel_signal.clone(),
                            deadline,
                            timeout,
                        });
                        // Started nested pipelines must see a background stop even while
                        // the event loop is joining a blocking VM job.
                        let bg_cancel_relay = AbortOnDrop(Some(tokio::spawn({
                            let stop = bg_cancel_signal.clone();
                            let abort = cancel.0.clone();
                            async move {
                                stop.wait().await;
                                abort.abort();
                            }
                        })));
                        let task_id = registered.task_id.clone();
                        let initial_calls = calls.clone();
                        let fg_usage = usage.take();
                        let bg_handle = registered.handle.clone();
                        // Do not retain the foreground ToolContext beyond the pending calls that use it.
                        drop(context);
                        let Ok(djs_vm) = djs_vm_init else { unreachable!("initialized VM") };
                        let bg_worker = tokio::spawn(run_background_loop(BackgroundLoopState {
                            task_handle: bg_handle.clone(),
                            outer_id: id,
                            scope_ctx,
                            fallback_parts,
                            nested_executor,
                            detached_guard,
                            bg_cancel_signal,
                            _bg_cancel_relay: bg_cancel_relay,
                            cancel,
                            djs_vm,
                            vm_needs_step: vm_needs_step || vm_yielded,
                            pending,
                            deadline,
                            timeout,
                            output,
                            calls,
                            vm_catalog,
                            docs_path: options.docs_path,
                            admission,
                            model_calls,
                            generated_images,
                            model_call_count,
                            vm_deterministic,
                            started,
                        }));
                        bg_handle.attach_worker(bg_worker);
                        return Ok(format_detached_codemode_result(
                            &task_id,
                            &log_path,
                            &initial_tail,
                            &initial_calls,
                            fg_usage,
                        ));
                    }
                    Some((index, request_id, elapsed, model, images_before, result)) = pending.next(), if !pending.is_empty() => {
                        let images_after = generated_images.load(Ordering::Relaxed);
                        let images_delta = images_after.saturating_sub(images_before);
                        let step_usage = result
                            .as_ref()
                            .ok()
                            .and_then(|nested| nested.result.usage.as_deref().cloned());
                        record_completion(&mut calls, &mut usage, index, elapsed, &result, false, model);
                        let fallback_name = index
                            .and_then(|i| calls[i]["name"].as_str())
                            .unwrap_or_default()
                            .to_owned();
                        let need_replay_json = active_log.is_some();
                        let (projected_for_log, reply_val) =
                            project_tool_completion(result, &fallback_name, model, need_replay_json);
                        if let Some(index) = index && let Err(error) = &reply_val {
                            calls[index]["status"] = json!("error");
                            calls[index]["error"] = json!(preview(error, 500));
                        }
                        publish(&updates, &calls);
                        let settled_now = now_ms();
                        if let Some((_, log)) = &mut active_log {
                            log.append(&replay::ReplayRecord::Settled(replay::SettledRecord {
                                delivery_seq: next_delivery_seq,
                                request_id,
                                issued_before_delivery: issued_count,
                                now_ms: settled_now,
                                reply: replay::SettledReply::from_projected(&projected_for_log),
                                call_record: index.map(|i| calls[i].clone()),
                                usage: step_usage,
                                generated_images_delta: images_delta,
                            }))?;
                            next_delivery_seq = next_delivery_seq.saturating_add(1);
                        }
                        djs_vm.queue_reply(
                            request_id,
                            reply_val,
                            vm_deterministic.map(|_| settled_now),
                        );
                        vm_needs_step = true;
                    }
                    () = tokio::task::yield_now(), if vm_yielded => {}
                }
                if vm_yielded {
                    vm_needs_step = true;
                }
            }
        }
    };
    // Only ordinary settlement flushes unawaited calls. After an external stop,
    // drain only started pipelines; each pending future also checks at first poll.
    while !admission.stopped()
        && let Some(Some((index, _, elapsed, model, _, result))) = pending.next().now_or_never()
    {
        record_completion(
            &mut calls, &mut usage, index, elapsed, &result, false, model,
        );
    }
    // Started pipelines must observe cancellation and finish tool_result hooks.
    // The generic executor owns cancellation cleanup if this future is dropped
    // by the parent scheduler; on normal VM settlement we explicitly drain it.
    drop(cancel);
    let _ = tokio::time::timeout(Duration::from_secs(1), async {
        while let Some((index, _, elapsed, model, _, result)) = pending.next().await {
            record_completion(&mut calls, &mut usage, index, elapsed, &result, true, model);
        }
    })
    .await;
    drop(pending);
    for call in &mut calls {
        if call["status"] == "running" {
            call["status"] = json!("cancelled");
        }
    }
    publish(&updates, &calls);
    if outcome.error.is_none() {
        if context.signal().is_aborted() {
            outcome.error = Some("Script aborted: Execution aborted".into());
        } else if let Some(writes) = outcome.writes.take()
            && let Err(error) = store::persist(&context, writes).await
        {
            outcome.error = Some(error.to_string());
        }
    }
    if let Some((binding, log)) = active_log.take() {
        drop(log);
        let _ = binding.store.remove(&binding.key);
    }
    let error = outcome.error.as_ref().map(|error| {
        let summary = if calls.is_empty() {
            "No tool calls were made.".into()
        } else {
            format!(
                "Tool calls made before the failure (they are not undone): {}",
                calls
                    .iter()
                    .map(|call| format!(
                        "{} ({})",
                        call["name"].as_str().unwrap_or_default(),
                        call["status"].as_str().unwrap_or_default()
                    ))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        };
        format!("{error}\n\n{summary}")
    });
    let temp_scope = context.temp_artifact_scope();
    let output = output
        .lock()
        .map_err(|_| ToolError::Execution("Output state unavailable".into()))?;
    let (content, full_output_path) = output.content_in_scope(
        error.as_deref(),
        generated_images.load(Ordering::Relaxed),
        output_chars,
        started.elapsed().as_secs_f64(),
        temp_scope.as_ref(),
    );
    let mut details = json!({"calls":calls});
    if let Some(path) = full_output_path {
        details["fullOutputPath"] = json!(path);
    }
    Ok(ToolResult {
        structured_content: None,
        content,
        details: Some(raw(&details)),
        usage: usage.map(Box::new),
        added_tool_names: None,
        is_error: outcome.error.is_some(),
        terminate: false,
    })
}

type PendingCallOutcome = (
    Option<usize>,
    u32,
    u128,
    bool,
    usize,
    Result<NestedToolResult, ToolError>,
);
type PendingCallFuture =
    std::pin::Pin<Box<dyn std::future::Future<Output = PendingCallOutcome> + Send>>;

fn replay_exited_early() -> Outcome {
    Outcome {
        error: Some(
            "ReplayDivergence: script exited before consuming recorded replay journal".into(),
        ),
        writes: None,
    }
}

#[allow(clippy::too_many_arguments)]
async fn process_foreground_request(
    request: vm::Request,
    mut djs_vm: Option<&mut BlockingVm>,
    vm_needs_step: &mut bool,
    issued_count: &mut u32,
    replaying: &mut bool,
    replay_state: &mut Option<Box<replay::LoadedReplayJournal>>,
    matched_admitted: &mut HashSet<u32>,
    inflight_requests: &mut BTreeMap<u32, vm::Request>,
    live_catalog: &Arc<Catalog>,
    vm_catalog: &Arc<Catalog>,
    outer_id: &ToolCallId,
    context: &ToolContext,
    docs_path: &std::path::Path,
    admission: &HostAdmission,
    model_calls: &Arc<ModelCalls>,
    generated_images: &Arc<AtomicUsize>,
    model_call_count: &mut usize,
    calls: &mut Vec<Value>,
    usage: &mut Option<Usage>,
    updates: &ToolUpdateSink,
    pending: &mut FuturesUnordered<PendingCallFuture>,
    active_log: &mut Option<(ReplayBinding, Box<dyn CodemodeReplayLog>)>,
    next_delivery_seq: &mut u32,
) -> Result<StepControl, ToolError> {
    *issued_count = issued_count.saturating_add(1);
    let call_kind = if request.discovery || request.model_operation.is_some() {
        "global"
    } else {
        "call"
    };
    let args_sha256 = replay::sha256_hex(
        request
            .arguments_json
            .as_deref()
            .unwrap_or("undefined")
            .as_bytes(),
    );

    if *replaying {
        let loaded = replay_state
            .as_mut()
            .expect("replaying implies replay_state");
        let Some(admitted) = loaded.admitted.get(&request.id).cloned() else {
            return Ok(StepControl::Break(Outcome {
                error: Some(format!(
                    "ReplayDivergence: unexpected nested request id {} (\"{}\") during replay",
                    request.id, request.name
                )),
                writes: None,
            }));
        };
        if admitted.call_kind != call_kind
            || admitted.name != request.name
            || admitted.args_sha256 != args_sha256
        {
            return Ok(StepControl::Break(Outcome {
                error: Some(format!(
                    "ReplayDivergence: nested request {} (\"{}\") diverged from recorded replay journal",
                    request.id, request.name
                )),
                writes: None,
            }));
        }
        matched_admitted.insert(request.id);
        if !loaded.settled_ids.contains(&request.id) {
            inflight_requests.insert(request.id, request);
        }

        // Deliver all settled records whose high-water mark has been reached.
        while let Some(front) = loaded.settled.front() {
            if *issued_count < front.issued_before_delivery {
                break;
            }
            if !matched_admitted.contains(&front.request_id) {
                return Ok(StepControl::Break(Outcome {
                    error: Some(format!(
                        "ReplayDivergence: settled requestId {} ready before VM emitted it",
                        front.request_id
                    )),
                    writes: None,
                }));
            }
            let settled = loaded.settled.pop_front().unwrap();
            if settled.call_record.as_ref().is_some_and(|rec| {
                rec["name"]
                    .as_str()
                    .is_some_and(|n| n.starts_with("models."))
            }) {
                *model_call_count += 1;
            }
            if let Some(call_rec) = settled.call_record {
                calls.push(call_rec);
                publish(updates, calls);
            }
            // Add recorded usage once to final ToolResult without calling context.record_usage.
            add_usage(usage, settled.usage.as_ref());
            if settled.generated_images_delta > 0 {
                generated_images.fetch_add(settled.generated_images_delta, Ordering::Relaxed);
            }
            if let Some(vm) = djs_vm.as_deref_mut() {
                let result = vm
                    .job(admission.limit(), move |vm| {
                        let projected = settled.reply.into_projected();
                        let reply = projected_to_reply_value(settled.request_id, projected);
                        vm.deliver_reply(settled.request_id, reply, Some(settled.now_ms))
                    })
                    .await;
                if let Err(outcome) = result {
                    return Ok(StepControl::Break(outcome));
                }
                *vm_needs_step = true;
            }
        }

        // Once all settled records are drained, resolve any already-emitted mid-flight Admitted calls.
        if loaded.settled.is_empty() {
            let ready_ids: Vec<u32> = inflight_requests.keys().copied().collect();
            for req_id in ready_ids {
                let inflight_req = inflight_requests.remove(&req_id).unwrap();
                let admitted = &loaded.admitted[&req_id];
                let live_safe = if inflight_req.discovery {
                    true
                } else if let Some(op) = inflight_req.model_operation {
                    !op.is_inference()
                } else {
                    live_catalog.tool_replay(&inflight_req.name) == Some(ToolReplay::Safe)
                };
                if admitted.replay == ToolReplay::Safe && live_safe {
                    if let StepControl::Break(err_outcome) = dispatch_live_request(
                        inflight_req,
                        outer_id,
                        context,
                        vm_catalog,
                        docs_path,
                        admission,
                        model_calls,
                        generated_images,
                        model_call_count,
                        calls,
                        updates,
                        djs_vm.as_deref_mut(),
                        vm_needs_step,
                        pending,
                        active_log,
                        next_delivery_seq,
                        *issued_count,
                    )
                    .await?
                    {
                        return Ok(StepControl::Break(err_outcome));
                    }
                } else {
                    let err_msg = format!(
                        "Nested tool \"{}\" was interrupted by process termination and may have partially run",
                        admitted.name
                    );
                    let (display_name, display_args) = match inflight_req.model_operation {
                        Some(op) => (
                            format!("models.{}", op.name()),
                            models::reference_summary(&inflight_req.arguments),
                        ),
                        None => (
                            inflight_req.name.clone(),
                            inflight_req.arguments_json.clone().unwrap_or_default(),
                        ),
                    };
                    let call_rec = json!({
                        "id": ToolCallId::new(format!("{outer_id}/?")),
                        "name": display_name,
                        "args": preview(&display_args, 200),
                        "status": "error",
                        "error": preview(&err_msg, 500),
                    });
                    calls.push(call_rec.clone());
                    publish(updates, calls);
                    let settled_now = now_ms();
                    if let Some((_, log)) = active_log {
                        log.append(&replay::ReplayRecord::Settled(replay::SettledRecord {
                            delivery_seq: *next_delivery_seq,
                            request_id: req_id,
                            issued_before_delivery: *issued_count,
                            now_ms: settled_now,
                            reply: replay::SettledReply {
                                ok: false,
                                payload: Some(err_msg.clone()),
                            },
                            call_record: Some(call_rec),
                            usage: None,
                            generated_images_delta: 0,
                        }))?;
                        *next_delivery_seq = next_delivery_seq.saturating_add(1);
                    }
                    if let Some(vm) = djs_vm.as_deref_mut() {
                        if let Err(outcome) = vm
                            .deliver_reply(
                                admission.limit(),
                                req_id,
                                Err(err_msg),
                                Some(settled_now),
                            )
                            .await
                        {
                            return Ok(StepControl::Break(outcome));
                        }
                        *vm_needs_step = true;
                    }
                }
            }
        }

        if loaded.settled.is_empty()
            && matched_admitted.len() == loaded.admitted.len()
            && inflight_requests.is_empty()
        {
            *replaying = false;
        }
        return Ok(StepControl::Continue);
    }

    // Live Mode: persist Admitted BEFORE executing the nested call.
    let replay_policy = if request.discovery {
        ToolReplay::Safe
    } else if let Some(op) = request.model_operation {
        if op.is_inference() {
            ToolReplay::Never
        } else {
            ToolReplay::Safe
        }
    } else {
        live_catalog
            .tool_replay(&request.name)
            .unwrap_or(ToolReplay::Never)
    };
    if let Some((_, log)) = active_log {
        log.append(&replay::ReplayRecord::Admitted(replay::AdmittedRecord {
            request_id: request.id,
            call_kind: call_kind.to_owned(),
            name: request.name.clone(),
            args_sha256,
            replay: replay_policy,
        }))?;
    }
    dispatch_live_request(
        request,
        outer_id,
        context,
        vm_catalog,
        docs_path,
        admission,
        model_calls,
        generated_images,
        model_call_count,
        calls,
        updates,
        djs_vm,
        vm_needs_step,
        pending,
        active_log,
        next_delivery_seq,
        *issued_count,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_live_request(
    request: vm::Request,
    outer_id: &ToolCallId,
    context: &ToolContext,
    catalog: &Arc<Catalog>,
    docs_path: &std::path::Path,
    admission: &HostAdmission,
    model_calls: &Arc<ModelCalls>,
    generated_images: &Arc<AtomicUsize>,
    model_call_count: &mut usize,
    calls: &mut Vec<Value>,
    updates: &ToolUpdateSink,
    djs_vm: Option<&mut BlockingVm>,
    vm_needs_step: &mut bool,
    pending: &mut FuturesUnordered<PendingCallFuture>,
    active_log: &mut Option<(ReplayBinding, Box<dyn CodemodeReplayLog>)>,
    next_delivery_seq: &mut u32,
    issued_count: u32,
) -> Result<StepControl, ToolError> {
    if request.discovery {
        let Some(djs_vm) = djs_vm else {
            // Discovery has no side effects; a terminal VM has no reply recipient.
            return Ok(StepControl::Continue);
        };
        let catalog = Arc::clone(catalog);
        let request_id = request.id;
        let (projected, reply_val) = match djs_vm
            .job(admission.limit(), move |_| {
                let projected = project_discovery(&catalog, &request);
                let reply = projected_to_reply_value(request.id, projected.clone());
                Ok((projected, reply))
            })
            .await
        {
            Ok(projection) => projection,
            Err(outcome) => return Ok(StepControl::Break(outcome)),
        };
        let settled_now = now_ms();
        if let Some((_, log)) = active_log {
            log.append(&replay::ReplayRecord::Settled(replay::SettledRecord {
                delivery_seq: *next_delivery_seq,
                request_id,
                issued_before_delivery: issued_count,
                now_ms: settled_now,
                reply: replay::SettledReply::from_projected(&projected),
                call_record: None,
                usage: None,
                generated_images_delta: 0,
            }))?;
            *next_delivery_seq = next_delivery_seq.saturating_add(1);
        }
        if let Err(err_outcome) = djs_vm
            .deliver_reply(
                admission.limit(),
                request_id,
                reply_val,
                active_log.as_ref().map(|_| settled_now),
            )
            .await
        {
            return Ok(StepControl::Break(err_outcome));
        }
        *vm_needs_step = true;
        return Ok(StepControl::Continue);
    }

    let model_request = request
        .model_operation
        .map(|operation| ModelRequest::prepare(context, operation, &request.arguments, docs_path));
    let call_id = request.model_operation.map_or_else(
        || ToolCallId::new(format!("{outer_id}/?")),
        |operation| {
            if operation.is_inference() && model_request.as_ref().is_some_and(Result::is_ok) {
                *model_call_count += 1;
            }
            ToolCallId::new(format!(
                "{outer_id}/models.{}/{}",
                operation.name(),
                *model_call_count
            ))
        },
    );
    let index = if request
        .model_operation
        .is_none_or(|operation| operation.is_inference())
        && model_request.as_ref().is_none_or(Result::is_ok)
    {
        let index = calls.len();
        let (name, args) = match request.model_operation {
            Some(operation) => (
                format!("models.{}", operation.name()),
                models::reference_summary(&request.arguments),
            ),
            None => (
                request.name.clone(),
                request.arguments_json.clone().unwrap_or_default(),
            ),
        };
        calls.push(json!({
            "id": call_id,
            "name": name,
            "args": preview(&args, 200),
            "status": "running",
        }));
        publish(updates, calls);
        Some(index)
    } else {
        None
    };

    let context = context.clone();
    let signal = admission.limit().signal;
    let admission = admission.clone();
    let model_calls = Arc::clone(model_calls);
    let generated_images = Arc::clone(generated_images);
    let started = Instant::now();
    pending.push(Box::pin(async move {
        let model = request.model_operation.is_some();
        let images_before = generated_images.load(Ordering::Relaxed);
        if admission.stopped() {
            return (
                index,
                request.id,
                0,
                model,
                images_before,
                Err(ToolError::Aborted),
            );
        }
        let result = match model_request {
            Some(Ok(req)) => {
                model_calls
                    .execute(
                        &context,
                        &signal,
                        call_id,
                        req,
                        signal.clone(),
                        &generated_images,
                    )
                    .await
            }
            Some(Err(error)) => Err(error),
            // Use the same scoped executor as ToolContext::execute_tool, but the
            // start gate above follows the current caller rather than a retired one.
            None => match context.nested_executor() {
                Some(executor) => {
                    executor
                        .execute(&request.name, request.raw_arguments, signal)
                        .await
                }
                None => Err(ToolError::Execution(
                    "nested tool execution is unavailable in this context".into(),
                )),
            },
        };
        (
            index,
            request.id,
            started.elapsed().as_millis(),
            model,
            images_before,
            result,
        )
    }));
    Ok(StepControl::Continue)
}

fn record_completion(
    calls: &mut [Value],
    usage: &mut Option<Usage>,
    index: Option<usize>,
    elapsed: u128,
    result: &Result<NestedToolResult, ToolError>,
    cancelling: bool,
    model: bool,
) {
    let Some(index) = index else {
        return;
    };
    let call = &mut calls[index];
    call["durationMs"] = json!(elapsed);
    match result {
        Ok(nested) => {
            call["id"] = json!(nested.call_id);
            add_usage(usage, nested.result.usage.as_deref());
            let model_result = model
                .then_some(&nested.structured_content)
                .and_then(Option::as_ref)
                .and_then(|payload| deserialize_json::<Value>(payload.get().as_bytes()).ok())
                .and_then(|payload| payload.get("value").cloned());
            if let Some(message) = model_result
                .as_ref()
                .and_then(|value| value["errorMessage"].as_str())
            {
                call["error"] = json!(preview(message, 500));
            }
            if model {
                if let Some(value) = &nested.result.usage {
                    call["cost"] = json!(value.cost.total);
                }
            } else if nested.result.is_error {
                let message = text_of(&nested.result);
                call["error"] = json!(preview(
                    &if message.is_empty() {
                        format!(
                            "Tool \"{}\" failed",
                            call["name"].as_str().unwrap_or_default()
                        )
                    } else {
                        message
                    },
                    500
                ));
            }
            call["status"] = json!(if !nested.result.is_error {
                "ok"
            } else if cancelling
                || model_result.is_some_and(|value| value["stopReason"] == "aborted")
            {
                "cancelled"
            } else {
                "error"
            });
        }
        Err(error) => {
            call["status"] = json!(if matches!(error, ToolError::Aborted) {
                "cancelled"
            } else {
                "error"
            });
            call["error"] = json!(preview(&error.to_string(), 500));
        }
    }
}

fn publish(updates: &ToolUpdateSink, calls: &[Value]) {
    let _ = updates.send(ToolUpdate {
        content: Vec::new(),
        details: Some(raw(&json!({"calls":calls}))),
    });
}

async fn wait_until(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await,
        None => std::future::pending::<()>().await,
    }
}

fn text_of(result: &ToolResult) -> String {
    result
        .content
        .iter()
        .filter_map(|block| match block {
            ContentBlock::Text(block) => Some(block.text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn project_discovery(catalog: &Catalog, request: &vm::Request) -> Result<Option<String>, String> {
    catalog
        .query(
            &request.name,
            request.arguments_json.as_deref().unwrap_or("[]"),
        )
        .and_then(|json| serde_json::from_str::<Value>(&json).map_err(|error| error.to_string()))
        .map(|envelope| (envelope["found"] == true).then(|| envelope["value"].to_string()))
}

fn capture_reply_result(
    id: u32,
    result: Result<Option<String>, String>,
) -> Result<Option<Arc<serde_json::value::RawValue>>, String> {
    result.and_then(|value| {
        RawBridge::current()
            .capture_reply(id, value.as_deref())
            .map(|reply| reply.value)
            .map_err(|error| error.to_string())
    })
}

fn projected_to_reply_value(
    id: u32,
    result: Result<Option<String>, String>,
) -> Result<ReplyValue, String> {
    capture_reply_result(id, result).map(|opt| match opt {
        Some(raw) => ReplyValue::Json(raw),
        None => ReplyValue::Undefined,
    })
}

fn project_tool_completion(
    nested: Result<NestedToolResult, ToolError>,
    fallback_tool_name: &str,
    model: bool,
    need_replay_json: bool,
) -> (Result<Option<String>, String>, Result<ReplyValue, String>) {
    let nested = match nested {
        Ok(nested) => nested,
        Err(error) => {
            let mut message = match error {
                ToolError::InvalidArguments(msg) | ToolError::Execution(msg) => msg,
                other => other.to_string(),
            };
            if message.is_empty() {
                message = format!("Tool \"{fallback_tool_name}\" failed");
            }
            return (Err(message.clone()), Err(message));
        }
    };
    if let Some(structured) = nested.structured_content {
        if model {
            let envelope: Value = serde_json::from_str(structured.get()).unwrap_or_default();
            if envelope["found"] == true {
                let json_str = envelope["value"].to_string();
                let reply_val = RawBridge::current()
                    .capture_value(&json_str)
                    .map(ReplyValue::Json)
                    .map_err(|e| e.to_string());
                let log_res = match &reply_val {
                    Ok(_) => Ok(need_replay_json.then_some(json_str)),
                    Err(e) => Err(e.clone()),
                };
                return (log_res, reply_val);
            }
            return (Ok(None), Ok(ReplyValue::Undefined));
        }
        let log_json = need_replay_json.then(|| structured.get().to_owned());
        return (Ok(log_json), Ok(ReplyValue::Json(structured)));
    }
    let text = text_of(&nested.result);
    if nested.result.is_error {
        let message = if text.is_empty() {
            format!("Tool \"{fallback_tool_name}\" failed")
        } else {
            text
        };
        return (Err(message.clone()), Err(message));
    }
    if model {
        return (Ok(None), Ok(ReplyValue::Undefined));
    }
    let log_res = if need_replay_json {
        match serde_json::to_string(&Value::String(text.clone())) {
            Ok(encoded) => Ok(Some(encoded)),
            Err(err) => {
                let msg = err.to_string();
                return (Err(msg.clone()), Err(msg));
            }
        }
    } else {
        Ok(None)
    };
    (log_res, Ok(ReplyValue::Text(text)))
}

fn raw(value: &impl Serialize) -> Arc<RawValue> {
    let bytes = serde_json::to_vec(value).expect("codemode JSON serialization");
    pi_core::json::parse_raw_value(&bytes).expect("serialized codemode JSON is valid")
}

fn add_usage(total: &mut Option<Usage>, next: Option<&Usage>) {
    let Some(next) = next else {
        return;
    };
    total
        .get_or_insert_with(Usage::default)
        .saturating_add_assign(next);
}

struct BackgroundLoopState {
    task_handle: BackgroundTaskHandle,
    outer_id: ToolCallId,
    scope_ctx: Option<ScopeContext>,
    fallback_parts: Option<(SessionContext, ModelsContext)>,
    nested_executor: Option<Arc<dyn NestedToolExecutor>>,
    detached_guard: Option<DetachedNestedGuard>,
    bg_cancel_signal: AbortSignal,
    _bg_cancel_relay: AbortOnDrop,
    cancel: CancelOnDrop,
    djs_vm: BlockingVm,
    vm_needs_step: bool,
    pending: FuturesUnordered<PendingCallFuture>,
    deadline: Option<Instant>,
    timeout: Option<Duration>,
    output: Arc<Mutex<Output>>,
    calls: Vec<Value>,
    vm_catalog: Arc<Catalog>,
    docs_path: std::path::PathBuf,
    admission: HostAdmission,
    model_calls: Arc<ModelCalls>,
    generated_images: Arc<AtomicUsize>,
    model_call_count: usize,
    vm_deterministic: Option<vm::DeterministicVmConfig>,
    started: Instant,
}

async fn resolve_live_context_parts(
    scope_ctx: Option<&ScopeContext>,
    fallback_parts: Option<&(SessionContext, ModelsContext)>,
) -> Result<(SessionContext, ModelsContext), ToolError> {
    if let Some(scope) = scope_ctx {
        let parts = scope.resolve_live().await.map_err(|error| match error {
            pi_plugin::PluginContextError::Retired => ToolError::Aborted,
            other => ToolError::Execution(other.to_string()),
        })?;
        return Ok((parts.session, parts.models));
    }
    fallback_parts
        .cloned()
        .ok_or_else(|| ToolError::Execution("live session context is unavailable".into()))
}

async fn run_background_loop(mut state: BackgroundLoopState) {
    let mut bg_usage: Option<Usage> = None;
    let mut timed_out = false;
    let mut progress_tick = tokio::time::interval(Duration::from_millis(400));
    progress_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let mut outcome = 'bg_loop: loop {
        if state.bg_cancel_signal.is_aborted() {
            break 'bg_loop Outcome {
                error: Some("Script aborted: Execution aborted".into()),
                writes: None,
            };
        }
        if vm::expired(state.deadline) {
            timed_out = true;
            break 'bg_loop Outcome {
                error: Some(vm::timeout_error(state.timeout)),
                writes: None,
            };
        }

        let mut vm_yielded = false;
        if state.vm_needs_step {
            state.vm_needs_step = false;
            let (requests, finished) = match state.djs_vm.step_slice(state.admission.limit()).await
            {
                Err(outcome) => {
                    timed_out = vm::expired(state.deadline);
                    break 'bg_loop outcome;
                }
                Ok(VmStep::Yield(requests)) => {
                    vm_yielded = true;
                    (requests, None)
                }
                Ok(VmStep::Waiting(requests)) => (requests, None),
                Ok(VmStep::Finished {
                    outcome,
                    trailing_requests,
                }) => (trailing_requests, Some(outcome)),
            };
            for request in requests {
                if let Some(stopped) = state.admission.limit().stop_outcome() {
                    timed_out = vm::expired(state.deadline);
                    break 'bg_loop stopped;
                }
                if let Err(outcome) =
                    dispatch_background_request(request, &mut state, finished.is_some()).await
                {
                    timed_out = vm::expired(state.deadline);
                    break 'bg_loop outcome;
                }
            }
            if let Some(outcome) = finished {
                break 'bg_loop outcome;
            }
            if state.vm_needs_step && !vm_yielded {
                continue 'bg_loop;
            }
        }

        if !vm_yielded && !state.vm_needs_step && state.pending.is_empty() {
            state.vm_needs_step = true;
            continue 'bg_loop;
        }

        tokio::select! {
            biased;
            () = state.bg_cancel_signal.wait() => {
                break 'bg_loop Outcome {
                    error: Some("Script aborted: Execution aborted".into()),
                    writes: None,
                };
            }
            () = wait_until(state.deadline) => {
                timed_out = true;
                break 'bg_loop Outcome {
                    error: Some(vm::timeout_error(state.timeout)),
                    writes: None,
                };
            }
            Some((index, request_id, elapsed, model, _images_before, result)) = state.pending.next(), if !state.pending.is_empty() => {
                record_completion(
                    &mut state.calls,
                    &mut bg_usage,
                    index,
                    elapsed,
                    &result,
                    false,
                    model,
                );
                let fallback_name = index
                    .and_then(|idx| state.calls[idx]["name"].as_str())
                    .unwrap_or_default()
                    .to_owned();
                let reply_val = project_tool_completion(result, &fallback_name, model, false).1;
                if let Some(idx) = index {
                    if let Err(error) = &reply_val {
                        state.calls[idx]["status"] = json!("error");
                        state.calls[idx]["error"] = json!(preview(error, 500));
                    }
                    let call_name = state.calls[idx]["name"].as_str().unwrap_or("tool");
                    let call_status = state.calls[idx]["status"].as_str().unwrap_or("ok");
                    let log_line = format!("[call] {call_status} {call_name} ({elapsed}ms)");
                    let preview_tail = {
                        let mut out = state
                            .output
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        out.append_host_log(&log_line);
                        bound_tail(
                            &out.plain_text_snapshot(),
                            PREVIEW_TAIL_MAX_LINES,
                            PREVIEW_TAIL_MAX_BYTES,
                        )
                    };
                    state
                        .task_handle
                        .update_progress(
                            Some(preview_tail),
                            Some(codemode_extra_detail(&state.calls)),
                        )
                        .await;
                }
                let settled_now = now_ms();
                state.djs_vm.queue_reply(
                    request_id,
                    reply_val,
                    state.vm_deterministic.map(|_| settled_now),
                );
                state.vm_needs_step = true;
            }
            _ = progress_tick.tick() => {
                let preview_tail = {
                    let out = state
                        .output
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    bound_tail(
                        &out.plain_text_snapshot(),
                        PREVIEW_TAIL_MAX_LINES,
                        PREVIEW_TAIL_MAX_BYTES,
                    )
                };
                state
                    .task_handle
                    .update_progress(Some(preview_tail), None)
                    .await;
            }
            () = tokio::task::yield_now(), if vm_yielded => {}
        }
        if vm_yielded {
            state.vm_needs_step = true;
        }
    };

    while !state.admission.stopped()
        && let Some(Some((index, _, elapsed, model, _, result))) =
            state.pending.next().now_or_never()
    {
        record_completion(
            &mut state.calls,
            &mut bg_usage,
            index,
            elapsed,
            &result,
            false,
            model,
        );
    }
    drop(state.cancel);
    let _ = tokio::time::timeout(Duration::from_secs(1), async {
        while let Some((index, _, elapsed, model, _, result)) = state.pending.next().await {
            record_completion(
                &mut state.calls,
                &mut bg_usage,
                index,
                elapsed,
                &result,
                true,
                model,
            );
        }
    })
    .await;
    drop(state.pending);
    for call in &mut state.calls {
        if call["status"] == "running" {
            call["status"] = json!("cancelled");
        }
    }
    if let Some(guard) = state.detached_guard.take() {
        let _ = guard.settle().await;
    }

    if outcome.error.is_none() {
        if state.bg_cancel_signal.is_aborted() {
            outcome.error = Some("Script aborted: Execution aborted".into());
        } else if let Some(writes) = outcome.writes.take()
            && !writes.is_empty()
        {
            match resolve_live_context_parts(
                state.scope_ctx.as_ref(),
                state.fallback_parts.as_ref(),
            )
            .await
            {
                Ok((live_session, _)) => {
                    if let Err(error) = store::persist_with_session(&live_session, writes).await {
                        outcome.error = Some(error.to_string());
                    }
                }
                Err(error) => {
                    outcome.error = Some(error.to_string());
                }
            }
        }
    }

    if let Some(usage) = bg_usage
        && let Ok((live_session, _)) =
            resolve_live_context_parts(state.scope_ctx.as_ref(), state.fallback_parts.as_ref())
                .await
    {
        let _ = live_session
            .record_usage(
                usage,
                Some(raw(&json!({
                    "source": "codemode",
                    "taskId": state.task_handle.task_id(),
                }))),
            )
            .await;
    }

    let final_status = if state.bg_cancel_signal.is_aborted() {
        ActivityStatus::Interrupted
    } else if timed_out {
        ActivityStatus::TimedOut
    } else if outcome.error.is_some() {
        ActivityStatus::Failed
    } else {
        ActivityStatus::Completed
    };

    let raw_output = {
        let mut out = state
            .output
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(err) = &outcome.error {
            out.append_host_log(&format!("[error] {err}"));
        }
        out.append_host_log(&format!(
            "[done] status={:?} wall_secs={:.1}",
            final_status,
            state.started.elapsed().as_secs_f64()
        ));
        let mut snap = out.plain_text_snapshot();
        if let Some(err) = &outcome.error {
            if !snap.is_empty() {
                snap.push('\n');
            }
            snap.push_str("Script error: ");
            snap.push_str(err);
        }
        snap
    };

    let preview_tail = bound_tail(&raw_output, PREVIEW_TAIL_MAX_LINES, PREVIEW_TAIL_MAX_BYTES);
    let settled_tail = bound_tail(&raw_output, SETTLED_TAIL_MAX_LINES, SETTLED_TAIL_MAX_BYTES);
    let summary_lines = format_settled_calls_summary(&state.calls, outcome.error.as_deref());
    let extra_detail = codemode_extra_detail(&state.calls);

    state
        .task_handle
        .finish(BackgroundTaskOutcome {
            status: final_status,
            exit_code: None,
            timed_out,
            preview_tail,
            settled_tail,
            extra_detail: Some(extra_detail),
            settled_summary_lines: summary_lines,
        })
        .await;
}

async fn dispatch_background_request(
    request: vm::Request,
    state: &mut BackgroundLoopState,
    vm_finished: bool,
) -> Result<(), Outcome> {
    if request.discovery {
        if !vm_finished {
            let catalog = Arc::clone(&state.vm_catalog);
            let deterministic = state.vm_deterministic.is_some();
            state
                .djs_vm
                .job(state.admission.limit(), move |vm| {
                    let projected = project_discovery(&catalog, &request);
                    let settled_now = deterministic.then(now_ms);
                    let reply_val = projected_to_reply_value(request.id, projected);
                    vm.deliver_reply(request.id, reply_val, settled_now)
                })
                .await?;
            state.vm_needs_step = true;
        }
        return Ok(());
    }

    let model_op = request.model_operation;
    let call_id = model_op.map_or_else(
        || ToolCallId::new(format!("{}/?", state.outer_id)),
        |operation| {
            if operation.is_inference() {
                state.model_call_count += 1;
            }
            ToolCallId::new(format!(
                "{}/models.{}/{}",
                state.outer_id,
                operation.name(),
                state.model_call_count
            ))
        },
    );
    let index = if model_op.is_none_or(|operation| operation.is_inference()) {
        let index = state.calls.len();
        let (name, args) = match model_op {
            Some(operation) => (
                format!("models.{}", operation.name()),
                models::reference_summary(&request.arguments),
            ),
            None => (
                request.name.clone(),
                request.arguments_json.clone().unwrap_or_default(),
            ),
        };
        let preview_args = preview(&args, 200);
        state.calls.push(json!({
            "id": call_id,
            "name": name,
            "args": preview_args,
            "status": "running",
        }));
        let log_line = format!("[call] start {name}: {}", truncate_single_line(&args, 120));
        let preview_tail = {
            let mut out = state
                .output
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            out.append_host_log(&log_line);
            bound_tail(
                &out.plain_text_snapshot(),
                PREVIEW_TAIL_MAX_LINES,
                PREVIEW_TAIL_MAX_BYTES,
            )
        };
        state
            .task_handle
            .update_progress(
                Some(preview_tail),
                Some(codemode_extra_detail(&state.calls)),
            )
            .await;
        Some(index)
    } else {
        None
    };

    let nested_executor = state.nested_executor.clone();
    let scope_ctx = state.scope_ctx.clone();
    let fallback_parts = state.fallback_parts.clone();
    let docs_path = state.docs_path.clone();
    let signal = state.admission.limit().signal;
    let admission = state.admission.clone();
    let model_calls = Arc::clone(&state.model_calls);
    let generated_images = Arc::clone(&state.generated_images);
    let started = Instant::now();
    state.pending.push(Box::pin(async move {
        let model = model_op.is_some();
        let images_before = generated_images.load(Ordering::Relaxed);
        if admission.stopped() {
            return (
                index,
                request.id,
                0,
                model,
                images_before,
                Err(ToolError::Aborted),
            );
        }
        let result = match model_op {
            Some(operation) => {
                match resolve_live_context_parts(scope_ctx.as_ref(), fallback_parts.as_ref()).await
                {
                    Ok(_) if admission.stopped() => Err(ToolError::Aborted),
                    Ok((live_session, live_models)) => {
                        match ModelRequest::prepare_with_models(
                            &live_models,
                            operation,
                            &request.arguments,
                            &docs_path,
                        ) {
                            Ok(req) => {
                                model_calls
                                    .execute_with(
                                        &live_models,
                                        &live_session,
                                        &signal,
                                        call_id,
                                        req,
                                        signal.clone(),
                                        &generated_images,
                                    )
                                    .await
                            }
                            Err(error) => Err(error),
                        }
                    }
                    Err(error) => Err(error),
                }
            }
            None => match nested_executor {
                Some(executor) => {
                    executor
                        .execute(&request.name, request.raw_arguments, signal)
                        .await
                }
                None => Err(ToolError::Execution(
                    "nested tool execution is unavailable in this context".into(),
                )),
            },
        };
        (
            index,
            request.id,
            started.elapsed().as_millis(),
            model,
            images_before,
            result,
        )
    }));
    Ok(())
}

fn script_summary_text(code: &str) -> String {
    let first_meaningful = code
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty() && !line.starts_with("// @options:"))
        .unwrap_or("codemode script");
    truncate_single_line(first_meaningful, 120)
}

fn codemode_extra_detail(calls: &[Value]) -> Value {
    let running_calls: Vec<&str> = calls
        .iter()
        .filter(|call| call["status"].as_str() == Some("running"))
        .filter_map(|call| call["name"].as_str())
        .collect();
    let total_calls = calls.len();
    let completed_calls = total_calls.saturating_sub(running_calls.len());
    let recent_calls: Vec<&Value> = calls.iter().rev().take(10).rev().collect();
    json!({
        "runningCalls": running_calls,
        "completedCalls": completed_calls,
        "totalCalls": total_calls,
        "calls": recent_calls,
    })
}

fn format_calls_log_preamble(calls: &[Value]) -> Vec<String> {
    calls
        .iter()
        .map(|call| {
            let name = call["name"].as_str().unwrap_or("tool");
            let status = call["status"].as_str().unwrap_or("running");
            format!("[call] {status} {name}")
        })
        .collect()
}

fn format_settled_calls_summary(calls: &[Value], error: Option<&str>) -> Option<String> {
    let mut lines = Vec::new();
    if !calls.is_empty() {
        let summary = calls
            .iter()
            .take(15)
            .map(|call| {
                format!(
                    "{} ({})",
                    call["name"].as_str().unwrap_or("tool"),
                    call["status"].as_str().unwrap_or("ok")
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        let suffix = if calls.len() > 15 {
            format!(" (+{} more)", calls.len() - 15)
        } else {
            String::new()
        };
        lines.push(format!("Nested calls ({}): {summary}{suffix}", calls.len()));
    }
    if let Some(error) = error {
        lines.push(format!("Error: {}", truncate_single_line(error, 300)));
    }
    (!lines.is_empty()).then(|| lines.join("\n"))
}

fn format_detached_codemode_result(
    task_id: &str,
    output_path: &std::path::Path,
    initial_tail: &str,
    calls: &[Value],
    fg_usage: Option<Usage>,
) -> ToolResult {
    let running: Vec<&str> = calls
        .iter()
        .filter(|call| call["status"].as_str() == Some("running"))
        .filter_map(|call| call["name"].as_str())
        .collect();
    let active_clause = if running.is_empty() {
        "still running".to_string()
    } else {
        format!("still running; active nested calls: {}", running.join(", "))
    };
    let mut text = format!(
        "Script moved to background as {task_id} ({active_clause}).\nLog file: {}",
        output_path.display()
    );
    if !initial_tail.trim().is_empty() {
        text.push_str("\n\nRecent output:\n");
        text.push_str(initial_tail.trim_end());
    }
    text.push_str(&format!(
        "\n\nAvoid editing the same files concurrently until {task_id} finishes. You will be notified automatically when {task_id} finishes. Do not poll with sleep; inspect the log file with read or use bg_task if the user asks for status or wants to stop it."
    ));
    let mut result = ToolResult::text(text);
    result.usage = fg_usage.map(Box::new);
    result.details = Some(raw(&json!({
        "background": true,
        "taskId": task_id,
        "kind": "codemode",
        "status": "running",
        "outputPath": output_path,
        "calls": calls,
    })));
    result
}

#[cfg(test)]
use std::sync::mpsc;
#[cfg(test)]
use vm::{Reply, VmInput};

#[cfg(test)]
mod tests;

#[cfg(test)]
mod stack_safety_tests {
    use super::*;

    #[test]
    fn parse_input_rejects_25k_deep_invalid_background_on_2mib_stack() {
        std::thread::Builder::new()
            .name("codemode-bg-depth".into())
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let deep = format!("{}0{}", "[".repeat(25_000), "]".repeat(25_000));
                let raw_with_code = pi_core::json::parse_raw_value(
                    format!("{{\"code\":\"1\",\"background\":{deep}}}").as_bytes(),
                )
                .unwrap();
                let err = parse_input_with_options(&raw_with_code, true).unwrap_err();
                assert!(
                    err.to_string()
                        .contains("Invalid background: must be a boolean"),
                    "unexpected error: {err}"
                );

                let raw_missing_code =
                    pi_core::json::parse_raw_value(format!("{{\"background\":{deep}}}").as_bytes())
                        .unwrap();
                let missing_err = parse_input_with_options(&raw_missing_code, true).unwrap_err();
                assert!(
                    missing_err.to_string().contains("expected {code: string}"),
                    "unexpected error: {missing_err}"
                );
            })
            .unwrap()
            .join()
            .unwrap();
    }
}
