#![forbid(unsafe_code)]

//! JavaScript tool composition in a fresh, resource-bounded native QuickJS VM.
//! The host owns every tool invocation; JavaScript receives only JSON values.

mod catalog;
mod declarations;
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
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::FutureExt;
use futures::stream::{FuturesUnordered, StreamExt};
use pi_core::{
    AbortHandle, ConstrainedSampling, ContentBlock, GrammarFormat, PluginId, ToolCallId,
    ToolExecutionMode, ToolReplay, ToolResult, ToolSpec, ToolUpdate, Usage,
};
use pi_plugin::{
    AgentPluginContext, AgentSettledEvent, NestedToolResult, Plugin, PluginError, RegisterContext,
    Tool, ToolContext, ToolError, ToolLoadout, ToolLoadoutChanges, ToolUpdateSink,
};
use pi_utils::time::unix_timestamp_ms as now_ms;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::{Value, json};

use catalog::Catalog;
use models::{ModelCalls, ModelRequest};
use output::{Output, preview};
use raw_bridge::RawBridge;
use source::Source;
use store::transaction::CodemodeStore;
use vm::{Outcome, Reply, VmInput, VmMessage};

pub const CODEMODE_TOOL_NAME: &str = "codemode";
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

/// Tracks sessions whose replay directory has already been verified clean on settlement,
/// avoiding redundant filesystem checks on every subsequent turn when codemode was not invoked.
#[derive(Debug, Default, Clone)]
struct OrphanPruneTracker {
    clean_sessions: Arc<Mutex<HashSet<String>>>,
}

impl OrphanPruneTracker {
    fn mark_dirty(&self, session_id: &str) {
        if !session_id.is_empty() {
            self.clean_sessions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(session_id);
        }
    }

    fn should_prune_and_mark_clean(&self, session_id: &str) -> bool {
        self.clean_sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(session_id.to_owned())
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
}

impl CodemodeTool {
    fn new(options: CodemodeOptions, replay_store: Option<Arc<dyn CodemodeReplayStore>>) -> Self {
        Self {
            options,
            replay_store,
            loadout_cache: Mutex::new(None),
        }
    }
}

fn loadout_fingerprint(loadout: &ToolLoadout) -> u64 {
    let mut hasher = std::hash::DefaultHasher::new();
    let hash_infos = |infos: &[pi_plugin::ToolInfo], hasher: &mut std::hash::DefaultHasher| {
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
            if let Some(ns) = &info.discovery.namespace {
                true.hash(hasher);
                ns.name.hash(hasher);
                ns.description.hash(hasher);
                ns.instructions.hash(hasher);
            } else {
                false.hash(hasher);
            }
        }
    };
    hash_infos(&loadout.declared, &mut hasher);
    hash_infos(&loadout.callable, &mut hasher);
    hasher.finish()
}

#[async_trait]
impl Tool for CodemodeTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: CODEMODE_TOOL_NAME.into(),
            label: CODEMODE_TOOL_NAME.into(),
            description: prompt::description(&[], &self.options),
            parameters: raw(
                &json!({"type":"object","properties":{"code":{"type":"string","description":"Raw JavaScript source."}},"required":["code"]}),
            ),
            output_schema: None,
            constrained_sampling: Some(ConstrainedSampling::Grammar {
                variants: [(GrammarFormat::OpenAiLark, CODEMODE_SOURCE_GRAMMAR.into())].into(),
            }),
            execution_mode: ToolExecutionMode::Sequential,
            prompt_snippet: Some(prompt::PROMPT_SNIPPET.into()),
            prompt_guidelines: vec![prompt::PROMPT_GUIDELINE.into()],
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
        parse_input(input).map(|_| ())
    }

    async fn execute(
        &self,
        context: ToolContext,
        id: ToolCallId,
        input: Arc<RawValue>,
        updates: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        let source = parse_input(&input)?;
        let catalog = Arc::new(Catalog::new(context.nested_tools()).map_err(ToolError::Execution)?);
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
                replay: replay_binding,
            },
        )
        .await
    }
}

fn parse_input(input: &RawValue) -> Result<Source, ToolError> {
    #[derive(Deserialize)]
    struct Input {
        code: String,
    }
    let mut deserializer = serde_json::Deserializer::from_str(input.get());
    deserializer.disable_recursion_limit();
    let input = Input::deserialize(&mut deserializer)
        .map_err(|_| ToolError::InvalidArguments("expected {code: string}".into()))?;
    deserializer
        .end()
        .map_err(|_| ToolError::InvalidArguments("expected {code: string}".into()))?;
    Source::parse(&input.code).map_err(ToolError::InvalidArguments)
}

fn deserialize_json<T>(bytes: &[u8]) -> Result<T, serde_json::Error>
where
    T: for<'de> Deserialize<'de>,
{
    let mut deserializer = serde_json::Deserializer::from_slice(bytes);
    deserializer.disable_recursion_limit();
    let value = T::deserialize(serde_stacker::Deserializer::new(&mut deserializer))?;
    deserializer.end()?;
    Ok(value)
}

struct CancelOnDrop {
    abort: AbortHandle,
    wake_tx: mpsc::Sender<VmMessage>,
    wake_task: tokio::task::JoinHandle<()>,
}
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.abort.abort();
        let _ = self.wake_tx.send(VmMessage::Wake);
        self.wake_task.abort();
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
    mut source: Source,
    live_catalog: Arc<Catalog>,
    live_store: CodemodeStore,
    updates: ToolUpdateSink,
    options: RunOptions,
) -> Result<ToolResult, ToolError> {
    let started = Instant::now();
    let timeout = source.timeout;
    let output_chars = source.output_chars;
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

    let wait = timeout
        .unwrap_or(Duration::from_secs(60))
        .min(Duration::from_secs(60));
    let permit = tokio::select! {
        biased;
        _ = context.signal().wait() => None,
        permit = tokio::time::timeout(wait, options.workers.reserve()) => permit.ok(),
    };
    let Some(permit) = permit else {
        let error = if context.signal().is_aborted() {
            "Script aborted: Execution aborted".into()
        } else if timeout.is_some_and(|timeout| timeout <= Duration::from_secs(60)) {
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
    // The coding-agent deadline includes admission. Match its rounded remaining
    // timeout when reporting a timeout after a worker was acquired.
    source.timeout = timeout.map(|timeout| {
        Duration::from_millis(
            ((timeout.as_secs_f64() - started.elapsed().as_secs_f64()) * 1000.0)
                .round()
                .max(1.0) as u64,
        )
    });
    let timeout = source.timeout;
    let deadline = timeout.map(|timeout| Instant::now() + timeout);
    let (abort, signal) = AbortHandle::new();
    let (requests_tx, mut requests) = tokio::sync::mpsc::unbounded_channel();
    let (replies_tx, replies) = mpsc::channel();
    let wake_task = {
        let wake_tx = replies_tx.clone();
        let wake_signal = signal.clone();
        let wake_parent = context.signal().clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = wake_signal.wait() => {}
                _ = wake_parent.wait() => {}
            }
            let _ = wake_tx.send(VmMessage::Wake);
        })
    };
    let cancel = CancelOnDrop {
        abort,
        wake_tx: replies_tx.clone(),
        wake_task,
    };
    let output = Arc::new(Mutex::new(Output::default()));
    let input = VmInput {
        source,
        catalog: vm_catalog.clone(),
        store: vm_store,
        signal: signal.clone(),
        parent_signal: context.signal().clone(),
        output: output.clone(),
        requests: requests_tx,
        replies,
        deadline,
        memory_limit: vm::MEMORY_LIMIT,
        models: options.models,
        deterministic: vm_deterministic,
        globals_override: vm_globals_override,
    };
    // QuickJS checks native-stack distance itself, so run it on a single explicitly-sized
    // OS thread delivering its Outcome over a oneshot channel (avoiding a double-hop
    // Tokio blocking thread wrapping std::thread::spawn). The OS thread owns `_permit`,
    // so dropping this future cannot release admission while native execution is active.
    let (worker_tx, mut worker) = tokio::sync::oneshot::channel();
    if let Err(error) = std::thread::Builder::new()
        .name("pi-codemode-vm".into())
        .stack_size(vm::WORKER_STACK_SIZE)
        .spawn(move || {
            let _permit = permit;
            let outcome =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| vm::execute(input)))
                    .unwrap_or_else(|_| Outcome {
                        error: Some("Script sandbox failed: Script worker panicked".into()),
                        writes: None,
                    });
            let _ = worker_tx.send(outcome);
        })
    {
        let (err_tx, err_rx) = tokio::sync::oneshot::channel();
        let _ = err_tx.send(Outcome {
            error: Some(format!(
                "Script sandbox failed: Script worker failed: {error}"
            )),
            writes: None,
        });
        worker = err_rx;
    }
    let mut pending: FuturesUnordered<PendingCallFuture> = FuturesUnordered::new();
    let closing = Arc::new(AtomicBool::new(false));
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
    let mut matched_admitted: HashSet<u32> = HashSet::new();
    let mut inflight_requests: BTreeMap<u32, vm::Request> = BTreeMap::new();

    let mut outcome = 'event_loop: loop {
        tokio::select! {
            biased;
            _ = context.signal().wait() => break Outcome { error: Some("Script aborted: Execution aborted".into()), writes: None },
            _ = wait_until(deadline) => break Outcome { error: Some(vm::timeout_error(timeout)), writes: None },
            Some(request) = requests.recv() => {
                issued_count = issued_count.saturating_add(1);
                let call_kind = if request.discovery || request.model_operation.is_some() {
                    "global"
                } else {
                    "call"
                };
                let args_sha256 = replay::sha256_hex(
                    request.arguments_json.as_deref().unwrap_or("undefined").as_bytes(),
                );

                if replaying {
                    let loaded = replay_state.as_mut().expect("replaying implies replay_state");
                    let Some(admitted) = loaded.admitted.get(&request.id).cloned() else {
                        break 'event_loop Outcome {
                            error: Some(format!(
                                "ReplayDivergence: unexpected nested request id {} (\"{}\") during replay",
                                request.id, request.name
                            )),
                            writes: None,
                        };
                    };
                    if admitted.call_kind != call_kind
                        || admitted.name != request.name
                        || admitted.args_sha256 != args_sha256
                    {
                        break 'event_loop Outcome {
                            error: Some(format!(
                                "ReplayDivergence: nested request {} (\"{}\") diverged from recorded replay journal",
                                request.id, request.name
                            )),
                            writes: None,
                        };
                    }
                    matched_admitted.insert(request.id);
                    if !loaded.settled_ids.contains(&request.id) {
                        inflight_requests.insert(request.id, request);
                    }

                    // Deliver all settled records whose high-water mark has been reached.
                    while let Some(front) = loaded.settled.front() {
                        if issued_count < front.issued_before_delivery {
                            break;
                        }
                        if !matched_admitted.contains(&front.request_id) {
                            break 'event_loop Outcome {
                                error: Some(format!(
                                    "ReplayDivergence: settled requestId {} ready before VM emitted it",
                                    front.request_id
                                )),
                                writes: None,
                            };
                        }
                        let settled = loaded.settled.pop_front().unwrap();
                        if settled.call_record.as_ref().is_some_and(|rec| {
                            rec["name"]
                                .as_str()
                                .is_some_and(|n| n.starts_with("models."))
                        }) {
                            model_call_count += 1;
                        }
                        if let Some(call_rec) = settled.call_record {
                            calls.push(call_rec);
                            publish(&updates, &calls);
                        }
                        // Add recorded usage once to final ToolResult without calling context.record_usage.
                        add_usage(&mut usage, settled.usage.as_ref());
                        if settled.generated_images_delta > 0 {
                            generated_images
                                .fetch_add(settled.generated_images_delta, Ordering::Relaxed);
                        }
                        let projected = settled.reply.into_projected();
                        let reply_res = capture_reply_result(settled.request_id, projected);
                        let _ = replies_tx.send(VmMessage::Reply(Reply {
                            id: settled.request_id,
                            result: reply_res,
                            settled_at_ms: Some(settled.now_ms),
                        }));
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
                                live_catalog.tool_replay(&inflight_req.name)
                                    == Some(ToolReplay::Safe)
                            };
                            if admitted.replay == ToolReplay::Safe && live_safe {
                                dispatch_live_request(
                                    inflight_req,
                                    &id,
                                    &context,
                                    &vm_catalog,
                                    &options.docs_path,
                                    &signal,
                                    &closing,
                                    &model_calls,
                                    &generated_images,
                                    &mut model_call_count,
                                    &mut calls,
                                    &updates,
                                    &replies_tx,
                                    &mut pending,
                                    &mut active_log,
                                    &mut next_delivery_seq,
                                    issued_count,
                                )?;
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
                                    "id": ToolCallId::new(format!("{id}/?")),
                                    "name": display_name,
                                    "args": preview(&display_args, 200),
                                    "status": "error",
                                    "error": preview(&err_msg, 500),
                                });
                                calls.push(call_rec.clone());
                                publish(&updates, &calls);
                                let settled_now = now_ms();
                                if let Some((_, log)) = &mut active_log {
                                    log.append(&replay::ReplayRecord::Settled(
                                        replay::SettledRecord {
                                            delivery_seq: next_delivery_seq,
                                            request_id: req_id,
                                            issued_before_delivery: issued_count,
                                            now_ms: settled_now,
                                            reply: replay::SettledReply {
                                                ok: false,
                                                payload: Some(err_msg.clone()),
                                            },
                                            call_record: Some(call_rec),
                                            usage: None,
                                            generated_images_delta: 0,
                                        },
                                    ))?;
                                    next_delivery_seq = next_delivery_seq.saturating_add(1);
                                }
                                let _ = replies_tx.send(VmMessage::Reply(Reply {
                                    id: req_id,
                                    result: Err(err_msg),
                                    settled_at_ms: Some(settled_now),
                                }));
                            }
                        }
                    }

                    if loaded.settled.is_empty()
                        && matched_admitted.len() == loaded.admitted.len()
                        && inflight_requests.is_empty()
                    {
                        replaying = false;
                    }
                    continue;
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
                if let Some((_, log)) = &mut active_log {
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
                    &id,
                    &context,
                    &vm_catalog,
                    &options.docs_path,
                    &signal,
                    &closing,
                    &model_calls,
                    &generated_images,
                    &mut model_call_count,
                    &mut calls,
                    &updates,
                    &replies_tx,
                    &mut pending,
                    &mut active_log,
                    &mut next_delivery_seq,
                    issued_count,
                )?;
            }
            Some((index, request_id, elapsed, model, images_before, result)) = pending.next(), if !pending.is_empty() => {
                let images_after = generated_images.load(Ordering::Relaxed);
                let images_delta = images_after.saturating_sub(images_before);
                let step_usage = result
                    .as_ref()
                    .ok()
                    .and_then(|nested| nested.result.usage.as_deref().cloned());
                record_completion(&mut calls, &mut usage, index, elapsed, &result, false, model);
                let projected = project(result).map_err(|error| {
                    if error.is_empty() {
                        format!("Tool \"{}\" failed", index.and_then(|index| calls[index]["name"].as_str()).unwrap_or_default())
                    } else { error }
                }).map(|value| {
                    if model {
                        let envelope: Value = serde_json::from_str(&value).unwrap_or_default();
                        (envelope["found"] == true).then(|| envelope["value"].to_string())
                    } else { Some(value) }
                });
                if let Some(index) = index && let Err(error) = &projected {
                    calls[index]["status"] = json!("error");
                    calls[index]["error"] = json!(preview(error,500));
                }
                publish(&updates, &calls);
                let settled_now = now_ms();
                if let Some((_, log)) = &mut active_log {
                    log.append(&replay::ReplayRecord::Settled(replay::SettledRecord {
                        delivery_seq: next_delivery_seq,
                        request_id,
                        issued_before_delivery: issued_count,
                        now_ms: settled_now,
                        reply: replay::SettledReply::from_projected(&projected),
                        call_record: index.map(|i| calls[i].clone()),
                        usage: step_usage,
                        generated_images_delta: images_delta,
                    }))?;
                    next_delivery_seq = next_delivery_seq.saturating_add(1);
                }
                let result = capture_reply_result(request_id, projected);
                let _ = replies_tx.send(VmMessage::Reply(Reply {
                    id: request_id,
                    result,
                    settled_at_ms: vm_deterministic.map(|_| settled_now),
                }));
            }
            finished = &mut worker => {
                let vm_outcome = finished.unwrap_or_else(|error| Outcome {
                    error: Some(format!("Script sandbox failed: Script worker failed: {error}")),
                    writes: None,
                });
                if replaying {
                    break Outcome {
                        error: Some(
                            "ReplayDivergence: script exited before consuming recorded replay journal"
                                .into(),
                        ),
                        writes: None,
                    };
                }
                break vm_outcome;
            }
        }
    };
    // The select drains queued requests and polls their pipelines before VM
    // completion, so even an unawaited call starts and observes cancellation.
    // Drain already-ready completions before cancellation so their hooks and
    // usage are not lost merely because worker completion won the select.
    closing.store(true, Ordering::Relaxed);
    while let Some(Some((index, _, elapsed, model, _, result))) = pending.next().now_or_never() {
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
    let output = output
        .lock()
        .map_err(|_| ToolError::Execution("Output state unavailable".into()))?;
    let (content, full_output_path) = output.content(
        error.as_deref(),
        generated_images.load(Ordering::Relaxed),
        output_chars,
        started.elapsed().as_secs_f64(),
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

#[allow(clippy::too_many_arguments)]
fn dispatch_live_request(
    request: vm::Request,
    outer_id: &ToolCallId,
    context: &ToolContext,
    catalog: &Catalog,
    docs_path: &std::path::Path,
    signal: &pi_core::AbortSignal,
    closing: &Arc<AtomicBool>,
    model_calls: &Arc<ModelCalls>,
    generated_images: &Arc<AtomicUsize>,
    model_call_count: &mut usize,
    calls: &mut Vec<Value>,
    updates: &ToolUpdateSink,
    replies_tx: &mpsc::Sender<VmMessage>,
    pending: &mut FuturesUnordered<PendingCallFuture>,
    active_log: &mut Option<(ReplayBinding, Box<dyn CodemodeReplayLog>)>,
    next_delivery_seq: &mut u32,
    issued_count: u32,
) -> Result<(), ToolError> {
    if request.discovery {
        let projected = catalog
            .query(
                &request.name,
                request.arguments_json.as_deref().unwrap_or("[]"),
            )
            .and_then(|json| {
                serde_json::from_str::<Value>(&json).map_err(|error| error.to_string())
            })
            .map(|envelope| (envelope["found"] == true).then(|| envelope["value"].to_string()));
        let settled_now = now_ms();
        if let Some((_, log)) = active_log {
            log.append(&replay::ReplayRecord::Settled(replay::SettledRecord {
                delivery_seq: *next_delivery_seq,
                request_id: request.id,
                issued_before_delivery: issued_count,
                now_ms: settled_now,
                reply: replay::SettledReply::from_projected(&projected),
                call_record: None,
                usage: None,
                generated_images_delta: 0,
            }))?;
            *next_delivery_seq = next_delivery_seq.saturating_add(1);
        }
        let result = capture_reply_result(request.id, projected);
        let _ = replies_tx.send(VmMessage::Reply(Reply {
            id: request.id,
            result,
            settled_at_ms: active_log.as_ref().map(|_| settled_now),
        }));
        return Ok(());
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
    let signal = signal.clone();
    let closing = Arc::clone(closing);
    let model_calls = Arc::clone(model_calls);
    let generated_images = Arc::clone(generated_images);
    let started = Instant::now();
    pending.push(Box::pin(async move {
        let model = request.model_operation.is_some();
        let images_before = generated_images.load(Ordering::Relaxed);
        if closing.load(Ordering::Relaxed) {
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
                    .execute(&context, call_id, req, signal, &generated_images)
                    .await
            }
            Some(Err(error)) => Err(error),
            None => {
                context
                    .execute_tool(&request.name, request.raw_arguments, signal)
                    .await
            }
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

fn project(nested: Result<NestedToolResult, ToolError>) -> Result<String, String> {
    let nested = nested.map_err(|error| match error {
        ToolError::InvalidArguments(message) | ToolError::Execution(message) => message,
        other => other.to_string(),
    })?;
    if let Some(structured) = nested.structured_content {
        return Ok(structured.get().to_owned());
    }
    let value = {
        let text = text_of(&nested.result);
        if nested.result.is_error {
            return Err(text);
        }
        Value::String(text)
    };
    serde_json::to_string(&value).map_err(|error| error.to_string())
}

fn raw(value: &impl Serialize) -> Arc<RawValue> {
    let bytes = serde_json::to_vec(value).expect("codemode JSON serialization");
    pi_core::json::parse_raw_value(&bytes).expect("serialized codemode JSON is valid")
}

fn add_usage(total: &mut Option<Usage>, next: Option<&Usage>) {
    let Some(next) = next else {
        return;
    };
    let total = total.get_or_insert_with(Usage::default);
    total.input = total.input.saturating_add(next.input);
    total.output = total.output.saturating_add(next.output);
    total.cache_read = total.cache_read.saturating_add(next.cache_read);
    total.cache_write = total.cache_write.saturating_add(next.cache_write);
    total.total_tokens = total.total_tokens.saturating_add(next.total_tokens);
    if let Some(value) = next.cache_write_1h {
        total.cache_write_1h = Some(
            total
                .cache_write_1h
                .unwrap_or_default()
                .saturating_add(value),
        );
    }
    if let Some(value) = next.reasoning {
        total.reasoning = Some(total.reasoning.unwrap_or_default().saturating_add(value));
    }
    total.cost.input += next.cost.input;
    total.cost.output += next.cost.output;
    total.cost.cache_read += next.cost.cache_read;
    total.cost.cache_write += next.cost.cache_write;
    total.cost.total += next.cost.total;
}

#[cfg(test)]
mod tests;
