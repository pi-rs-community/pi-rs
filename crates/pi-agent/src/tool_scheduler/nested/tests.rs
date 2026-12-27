use pi_provider_core::ProviderRegistriesBuilderExt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use pi_contract::{
    AgentPluginContext, NestedToolResult, Plugin, PluginError, RegistriesBuilder, Tool,
    ToolContext, ToolDiscovery, ToolError, ToolExposure, ToolResultEvent, ToolResultPatch,
    ToolUpdateSink,
};
use pi_core::{
    AbortHandle, AgentContext, AgentEvent, Message, PluginId, RunId, ToolCall, ToolCallId,
    ToolExecutionMode, ToolResult, ToolSpec,
};
use pi_test_support::{RawValueExt, raw_json, raw_json_value};
use serde_json::value::RawValue;

use super::{AgentEventSink, EventError, ToolScheduler};
use crate::tool_scheduler::tests::assistant;

fn value_details(value: &str) -> Arc<RawValue> {
    raw_json_value(&serde_json::json!({ "value": value }))
}

fn spec(name: &str, mode: ToolExecutionMode) -> ToolSpec {
    ToolSpec {
        output_schema: None,
        constrained_sampling: None,
        name: name.to_owned(),
        label: name.to_owned(),
        description: name.to_owned(),
        parameters: raw_json(r#"{"type":"object"}"#),
        execution_mode: mode,
        prompt_snippet: None,
        prompt_guidelines: Vec::new(),
    }
}

#[derive(Default)]
struct Observed {
    retained: Mutex<Option<ToolContext>>,
    results: Mutex<Vec<Result<NestedToolResult, String>>>,
    events: Mutex<Vec<AgentEvent>>,
    prepared: AtomicUsize,
    running: AtomicUsize,
    maximum: AtomicUsize,
}

#[async_trait]
impl AgentEventSink for Observed {
    async fn emit(
        &self,
        event: AgentEvent,
        _: pi_core::AbortSignal,
    ) -> Result<AgentEvent, EventError> {
        self.events.lock().unwrap().push(event.clone());
        Ok(event)
    }
}

struct Invoker {
    names: Vec<String>,
    observed: Arc<Observed>,
}

#[async_trait]
impl Tool for Invoker {
    fn spec(&self) -> ToolSpec {
        spec("invoke", ToolExecutionMode::Parallel)
    }

    fn model_only(&self) -> bool {
        true
    }

    async fn execute(
        &self,
        context: ToolContext,
        _: ToolCallId,
        _: Arc<RawValue>,
        _: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        *self.observed.retained.lock().unwrap() = Some(context.clone());
        let results = futures::future::join_all(
            self.names
                .iter()
                .map(|name| context.execute_tool(name, raw_json("{}"), context.signal().clone())),
        )
        .await;
        *self.observed.results.lock().unwrap() = results
            .into_iter()
            .map(|result| result.map_err(|error| error.to_string()))
            .collect();
        Ok(ToolResult::text("outer only"))
    }
}

struct Child {
    name: &'static str,
    mode: ToolExecutionMode,
    model_only: bool,
    structured: bool,
    observed: Arc<Observed>,
}

#[async_trait]
impl Tool for Child {
    fn spec(&self) -> ToolSpec {
        spec(self.name, self.mode)
    }

    fn model_only(&self) -> bool {
        self.model_only
    }

    fn structured_output(&self, result: &ToolResult) -> Option<Arc<RawValue>> {
        self.structured.then(|| result.details.clone()).flatten()
    }

    async fn prepare_arguments(
        &self,
        _: &ToolContext,
        input: Arc<RawValue>,
    ) -> Result<Arc<RawValue>, ToolError> {
        self.observed.prepared.fetch_add(1, Ordering::SeqCst);
        Ok(input)
    }

    async fn execute(
        &self,
        context: ToolContext,
        _: ToolCallId,
        _: Arc<RawValue>,
        _: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        // This first slice intentionally does not allow lock-upgrading recursive
        // compositors. Ordinary nested tools receive no descendant capability.
        assert!(context.nested_tools().is_empty());
        assert!(
            context
                .execute_tool("active", raw_json("{}"), context.signal().clone(),)
                .await
                .is_err()
        );
        let running = self.observed.running.fetch_add(1, Ordering::SeqCst) + 1;
        self.observed.maximum.fetch_max(running, Ordering::SeqCst);
        if self.mode == ToolExecutionMode::Sequential {
            assert_eq!(running, 1, "sequential call overlapped another call");
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
        self.observed.running.fetch_sub(1, Ordering::SeqCst);
        let mut result = ToolResult::text(self.name);
        result.details = Some(value_details(self.name));
        Ok(result)
    }
}

async fn run(
    scheduler: ToolScheduler,
    observed: Arc<Observed>,
    active: &[&str],
    mode: ToolExecutionMode,
) -> super::super::ExecutedToolBatch {
    let (_handle, signal) = AbortHandle::new();
    scheduler
        .execute_batch(
            &RunId::new("nested-run"),
            &assistant(),
            Arc::new(AgentContext {
                system_prompt: String::new(),
                messages: vec![Message::assistant(assistant())],
                active_tools: active.iter().map(|name| (*name).to_owned()).collect(),
            }),
            vec![ToolCall::new("outer", "invoke", raw_json("{}"))],
            mode,
            signal,
            observed,
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn nested_scope_filters_and_enforces_names_and_retires_with_parent() {
    let observed = Arc::new(Observed::default());
    let mut builder = RegistriesBuilder::new();
    builder
        .register_tool(
            PluginId::new("test"),
            Arc::new(Invoker {
                names: ["active", "deferred", "inactive", "model-only", "denied"]
                    .into_iter()
                    .map(String::from)
                    .collect(),
                observed: Arc::clone(&observed),
            }),
        )
        .unwrap();
    for (name, exposure, model_only, structured) in [
        ("active", ToolExposure::Direct, false, false),
        ("deferred", ToolExposure::Deferred, false, true),
        ("inactive", ToolExposure::Direct, false, false),
        ("model-only", ToolExposure::Deferred, true, false),
        ("denied", ToolExposure::Deferred, false, false),
    ] {
        builder
            .register_tool_with_discovery(
                PluginId::new("test"),
                Arc::new(Child {
                    name,
                    mode: ToolExecutionMode::Parallel,
                    model_only,
                    structured,
                    observed: Arc::clone(&observed),
                }),
                ToolDiscovery {
                    origin: Default::default(),
                    exposure,
                    namespace: None,
                },
            )
            .unwrap();
    }
    let (plugins, registries) = builder.register_plugins(Vec::new()).unwrap();
    let registries = registries.scope_tool_execution(
        &["invoke", "active", "deferred", "inactive", "model-only"].map(String::from),
        "test scope",
    );
    let scheduler = ToolScheduler::new(Arc::new(registries), Arc::new(plugins), 2);
    let batch = run(
        scheduler,
        Arc::clone(&observed),
        &["invoke", "active", "model-only"],
        ToolExecutionMode::Parallel,
    )
    .await;
    assert_eq!(batch.messages.len(), 1);
    assert_eq!(batch.messages[0].tool_call_id.as_str(), "outer");
    assert_eq!(observed.prepared.load(Ordering::SeqCst), 2);
    {
        let results = observed.results.lock().unwrap();
        assert_eq!(results[0].as_ref().unwrap().call_id.as_str(), "outer/1");
        assert_eq!(results[1].as_ref().unwrap().call_id.as_str(), "outer/2");
        assert!(results[0].as_ref().unwrap().structured_content.is_none());
        assert!(
            results[1]
                .as_ref()
                .unwrap()
                .structured_content
                .as_ref()
                .is_some_and(|content| content.wire_eq(&value_details("deferred")))
        );
        assert!(results[2..].iter().all(Result::is_err));
    }
    let retained = observed.retained.lock().unwrap().clone().unwrap();
    assert_eq!(
        retained
            .nested_tools()
            .iter()
            .map(|tool| tool.spec.name.as_str())
            .collect::<Vec<_>>(),
        ["active", "deferred"]
    );
    let (_handle, signal) = AbortHandle::new();
    assert!(matches!(
        retained
            .execute_tool("active", raw_json("{}"), signal)
            .await,
        Err(ToolError::Aborted)
    ));
    assert_eq!(observed.prepared.load(Ordering::SeqCst), 2);
    let events = observed.events.lock().unwrap();
    assert!(events.iter().all(|event| match event {
        AgentEvent::MessageStart {
            message: Message::ToolResult(message),
        }
        | AgentEvent::MessageEnd {
            message: Message::ToolResult(message),
        } => message.tool_call_id.as_str() == "outer",
        AgentEvent::ToolExecutionStart { tool_call_id, .. }
        | AgentEvent::ToolExecutionUpdate { tool_call_id, .. }
        | AgentEvent::ToolExecutionEnd { tool_call_id, .. } => tool_call_id.as_str() == "outer",
        _ => true,
    }));
}

#[tokio::test]
async fn nested_parallelism_is_bounded_and_sequential_calls_are_exclusive() {
    for (mode, names, expected_max) in [
        (ToolExecutionMode::Parallel, vec!["read"; 8], 2),
        (ToolExecutionMode::Sequential, vec!["read"; 8], 1),
        (ToolExecutionMode::Parallel, vec!["write"; 8], 1),
        (
            ToolExecutionMode::Parallel,
            vec!["read", "read", "write", "read", "write"],
            2,
        ),
    ] {
        let observed = Arc::new(Observed::default());
        let mut builder = RegistriesBuilder::new();
        builder
            .register_tool(
                PluginId::new("test"),
                Arc::new(Invoker {
                    names: names.into_iter().map(String::from).collect(),
                    observed: Arc::clone(&observed),
                }),
            )
            .unwrap();
        for (name, mode) in [
            ("read", ToolExecutionMode::Parallel),
            ("write", ToolExecutionMode::Sequential),
        ] {
            builder
                .register_tool(
                    PluginId::new("test"),
                    Arc::new(Child {
                        name,
                        mode,
                        model_only: false,
                        structured: false,
                        observed: Arc::clone(&observed),
                    }),
                )
                .unwrap();
        }
        let (plugins, registries) = builder.register_plugins(Vec::new()).unwrap();
        let scheduler = ToolScheduler::new(Arc::new(registries), Arc::new(plugins), 2);
        let batch = run(
            scheduler,
            Arc::clone(&observed),
            &["invoke", "read", "write"],
            mode,
        )
        .await;
        assert!(!batch.messages[0].is_error);
        assert!(
            observed
                .results
                .lock()
                .unwrap()
                .iter()
                .all(|result| result.as_ref().is_ok_and(|result| !result.result.is_error))
        );
        assert_eq!(observed.maximum.load(Ordering::SeqCst), expected_max);
    }
}

struct WaitingChild {
    started: Arc<tokio::sync::Notify>,
    cancelled_on_drop: Arc<AtomicBool>,
}

struct ChildGuard {
    signal: pi_core::AbortSignal,
    cancelled_on_drop: Arc<AtomicBool>,
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.cancelled_on_drop
            .store(self.signal.is_aborted(), Ordering::SeqCst);
    }
}

#[async_trait]
impl Tool for WaitingChild {
    fn spec(&self) -> ToolSpec {
        spec("wait", ToolExecutionMode::Sequential)
    }

    async fn execute(
        &self,
        context: ToolContext,
        _: ToolCallId,
        _: Arc<RawValue>,
        _: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        let _guard = ChildGuard {
            signal: context.signal().clone(),
            cancelled_on_drop: Arc::clone(&self.cancelled_on_drop),
        };
        self.started.notify_one();
        std::future::pending().await
    }
}

type DetachedCall = tokio::task::JoinHandle<Result<NestedToolResult, ToolError>>;

struct CancellationInvoker {
    started: Arc<tokio::sync::Notify>,
    detached: Arc<Mutex<Option<DetachedCall>>>,
    cancel_inside: bool,
}

#[async_trait]
impl Tool for CancellationInvoker {
    fn spec(&self) -> ToolSpec {
        spec("invoke", ToolExecutionMode::Parallel)
    }

    fn model_only(&self) -> bool {
        true
    }

    async fn execute(
        &self,
        context: ToolContext,
        _: ToolCallId,
        _: Arc<RawValue>,
        _: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        let (handle, signal) = AbortHandle::new();
        let child_context = context.clone();
        let task = tokio::spawn(async move {
            child_context
                .execute_tool("wait", raw_json("{}"), signal)
                .await
        });
        self.started.notified().await;
        if self.cancel_inside {
            handle.abort();
            let outcome = task.await.unwrap().unwrap();
            assert!(outcome.result.is_error);
            assert!(!context.signal().is_aborted());
            // Cancellation must release the exclusive gate and leave the
            // parent able to execute another tool.
            let next = context
                .execute_tool("active", raw_json("{}"), context.signal().clone())
                .await?;
            assert!(!next.result.is_error);
        } else {
            *self.detached.lock().unwrap() = Some(task);
        }
        Ok(ToolResult::text("outer finished"))
    }
}

#[tokio::test]
async fn nested_cancellation_releases_gate_and_parent_settlement_cancels_unawaited_work() {
    for cancel_inside in [true, false] {
        let observed = Arc::new(Observed::default());
        let started = Arc::new(tokio::sync::Notify::new());
        let cancelled_on_drop = Arc::new(AtomicBool::new(false));
        let detached = Arc::new(Mutex::new(None));
        let mut builder = RegistriesBuilder::new();
        builder
            .register_tool(
                PluginId::new("test"),
                Arc::new(CancellationInvoker {
                    started: Arc::clone(&started),
                    detached: Arc::clone(&detached),
                    cancel_inside,
                }),
            )
            .unwrap();
        builder
            .register_tool(
                PluginId::new("test"),
                Arc::new(WaitingChild {
                    started,
                    cancelled_on_drop: Arc::clone(&cancelled_on_drop),
                }),
            )
            .unwrap();
        builder
            .register_tool(
                PluginId::new("test"),
                Arc::new(Child {
                    name: "active",
                    mode: ToolExecutionMode::Parallel,
                    model_only: false,
                    structured: false,
                    observed: Arc::clone(&observed),
                }),
            )
            .unwrap();
        let (plugins, registries) = builder.register_plugins(Vec::new()).unwrap();
        let scheduler = ToolScheduler::new(Arc::new(registries), Arc::new(plugins), 1);
        let batch = tokio::time::timeout(
            Duration::from_secs(1),
            run(
                scheduler,
                Arc::clone(&observed),
                &["invoke", "wait", "active"],
                ToolExecutionMode::Parallel,
            ),
        )
        .await
        .expect("nested cancellation did not settle");
        assert!(!batch.messages[0].is_error);
        let task = detached.lock().unwrap().take();
        if let Some(task) = task {
            let result = tokio::time::timeout(Duration::from_secs(1), task)
                .await
                .unwrap()
                .unwrap();
            assert!(result.is_err() || result.is_ok_and(|result| result.result.is_error));
        }
        assert!(cancelled_on_drop.load(Ordering::SeqCst));
        let events = observed.events.lock().unwrap();
        let ended = events
            .iter()
            .position(|event| matches!(event, AgentEvent::ToolExecutionEnd { .. }))
            .unwrap();
        assert!(
            !events[ended + 1..]
                .iter()
                .any(|event| matches!(event, AgentEvent::ToolExecutionUpdate { .. }))
        );
    }
}

struct AwaitingInvoker;

#[async_trait]
impl Tool for AwaitingInvoker {
    fn spec(&self) -> ToolSpec {
        spec("invoke", ToolExecutionMode::Parallel)
    }

    fn model_only(&self) -> bool {
        true
    }

    async fn execute(
        &self,
        context: ToolContext,
        _: ToolCallId,
        _: Arc<RawValue>,
        _: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        context.record_usage(&pi_core::Usage {
            input: 11,
            total_tokens: 11,
            ..Default::default()
        });
        context
            .execute_tool("wait", raw_json("{}"), context.signal().clone())
            .await?;
        Ok(ToolResult::text("finished"))
    }
}

type InterruptedCalls = Arc<Mutex<Vec<(String, Option<String>, bool)>>>;

struct CancellationHooks {
    calls: InterruptedCalls,
    alive: Arc<AtomicUsize>,
    stall: bool,
}

struct HookGuard(Arc<AtomicUsize>);

impl Drop for HookGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[pi_contract::plugin]
impl Plugin for CancellationHooks {
    fn id(&self) -> PluginId {
        PluginId::new("cancellation-hooks")
    }

    async fn tool_result(
        &self,
        _: AgentPluginContext,
        event: ToolResultEvent,
    ) -> Result<ToolResultPatch, PluginError> {
        self.calls.lock().unwrap().push((
            event.tool_call.id.to_string(),
            event.parent_tool_call_id.map(|id| id.to_string()),
            event.interrupted,
        ));
        if event.tool_call.name == "wait" {
            self.alive.fetch_add(1, Ordering::SeqCst);
            let _guard = HookGuard(Arc::clone(&self.alive));
            if self.stall {
                std::future::pending::<()>().await;
            }
            // Force the finalization to survive beyond the dropped parent
            // execution future rather than completing in the cancelling poll.
            tokio::time::sleep(Duration::from_millis(10)).await;
            return Ok(ToolResultPatch {
                usage: Some(pi_core::Usage {
                    output: 7,
                    total_tokens: 7,
                    ..Default::default()
                }),
                ..Default::default()
            });
        }
        Ok(ToolResultPatch::default())
    }
}

#[tokio::test]
async fn external_parent_abort_finalizes_nested_hook_once_and_bounds_stalled_cleanup() {
    for stall in [false, true] {
        let observed = Arc::new(Observed::default());
        let started = Arc::new(tokio::sync::Notify::new());
        let cancelled = Arc::new(AtomicBool::new(false));
        let calls = Arc::new(Mutex::new(Vec::new()));
        let alive = Arc::new(AtomicUsize::new(0));
        let mut builder = RegistriesBuilder::new();
        builder
            .register_tool(PluginId::new("test"), Arc::new(AwaitingInvoker))
            .unwrap();
        builder
            .register_tool(
                PluginId::new("test"),
                Arc::new(WaitingChild {
                    started: Arc::clone(&started),
                    cancelled_on_drop: Arc::clone(&cancelled),
                }),
            )
            .unwrap();
        let (plugins, registries) = builder
            .register_plugins(vec![Arc::new(CancellationHooks {
                calls: Arc::clone(&calls),
                alive: Arc::clone(&alive),
                stall,
            })])
            .unwrap();
        let scheduler = ToolScheduler::new(Arc::new(registries), Arc::new(plugins), 1);
        let (abort, signal) = AbortHandle::new();
        let run_id = RunId::new("external-cancel");
        let assistant = assistant();
        let execution = scheduler.execute_batch(
            &run_id,
            &assistant,
            Arc::new(AgentContext {
                system_prompt: String::new(),
                messages: vec![Message::assistant(assistant.clone())],
                active_tools: vec!["invoke".into(), "wait".into()],
            }),
            vec![ToolCall::new("outer", "invoke", raw_json("{}"))],
            ToolExecutionMode::Parallel,
            signal,
            observed.clone(),
        );
        let (batch, ()) = tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(execution, async {
                started.notified().await;
                abort.abort();
            })
        })
        .await
        .expect("parent retained a stalled nested pipeline");
        let batch = batch.unwrap();
        assert_eq!(batch.messages.len(), 1);
        assert!(batch.messages[0].is_error);
        if !stall {
            let usage = batch.messages[0].usage.as_ref().unwrap();
            assert_eq!(usage.input, 11);
            assert_eq!(usage.output, 7);
            assert_eq!(usage.total_tokens, 18);
        } else {
            let usage = batch.messages[0].usage.as_ref().unwrap();
            assert_eq!(usage.input, 11);
            assert_eq!(usage.total_tokens, 11);
        }
        assert!(cancelled.load(Ordering::SeqCst));
        assert_eq!(alive.load(Ordering::SeqCst), 0);
        assert_eq!(
            *calls.lock().unwrap(),
            [
                ("outer/1".into(), Some("outer".into()), true),
                ("outer".into(), None, true),
            ]
        );
        let events = observed.events.lock().unwrap();
        let ended = events
            .iter()
            .position(|event| matches!(event, AgentEvent::ToolExecutionEnd { .. }))
            .unwrap();
        assert!(
            !events[ended + 1..]
                .iter()
                .any(|event| matches!(event, AgentEvent::ToolExecutionUpdate { .. }))
        );
    }
}

#[derive(Debug, Clone)]
struct TestEnvTag(&'static str);

struct EnvTagTool {
    name: &'static str,
    tag: &'static str,
}

#[async_trait]
impl Tool for EnvTagTool {
    fn spec(&self) -> ToolSpec {
        spec(self.name, ToolExecutionMode::Parallel)
    }

    async fn execute(
        &self,
        context: ToolContext,
        _tool_call_id: ToolCallId,
        _arguments: Arc<RawValue>,
        _updates: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        let env_tag = context
            .env()
            .get::<TestEnvTag>()
            .map(|t| t.0)
            .unwrap_or("none");
        Ok(ToolResult::text(format!("{}:{env_tag}", self.tag)))
    }
}

struct DetachedPayload {
    guard: pi_contract::DetachedNestedGuard,
    executor: Arc<dyn pi_contract::NestedToolExecutor>,
}

struct DetachingParent {
    bg_signal: pi_core::AbortSignal,
    out: Arc<Mutex<Option<DetachedPayload>>>,
}

#[async_trait]
impl Tool for DetachingParent {
    fn spec(&self) -> ToolSpec {
        spec("detacher", ToolExecutionMode::Parallel)
    }

    async fn execute(
        &self,
        context: ToolContext,
        _tool_call_id: ToolCallId,
        _arguments: Arc<RawValue>,
        _updates: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        let guard = context
            .detach_nested_lifetime(self.bg_signal.clone())
            .expect("scheduler provides detachable nested lifetime");
        let executor = context
            .nested_executor()
            .expect("scheduler provides nested executor");
        *self.out.lock().unwrap() = Some(DetachedPayload { guard, executor });
        Ok(ToolResult::text("detached"))
    }
}

struct SwitchableResolver {
    target: tokio::sync::watch::Receiver<Option<crate::LiveSchedulerTarget>>,
}

#[async_trait]
impl crate::LiveTargetResolver for SwitchableResolver {
    async fn resolve_live(&self) -> Result<crate::LiveSchedulerTarget, crate::LiveTargetError> {
        self.target
            .borrow()
            .clone()
            .ok_or(crate::LiveTargetError::Closed)
    }
}

#[tokio::test]
async fn detached_nested_executor_rebinds_generation_drops_g1_and_pins_env_and_whitelist() {
    let observed = Arc::new(Observed::default());
    let (bg_abort, bg_signal) = AbortHandle::new();
    let detached_out = Arc::new(Mutex::new(None));

    let g1_env = pi_core::Environment::builder()
        .extension(TestEnvTag("g1-workspace"))
        .build();
    let g2_env = pi_core::Environment::builder()
        .extension(TestEnvTag("g2-workspace"))
        .build();

    let mut g1_builder = RegistriesBuilder::new();
    g1_builder
        .register_tool(
            PluginId::new("test"),
            Arc::new(DetachingParent {
                bg_signal: bg_signal.clone(),
                out: Arc::clone(&detached_out),
            }),
        )
        .unwrap();
    g1_builder
        .register_tool(
            PluginId::new("test"),
            Arc::new(EnvTagTool {
                name: "echo",
                tag: "g1",
            }),
        )
        .unwrap();
    g1_builder
        .register_tool(
            PluginId::new("test"),
            Arc::new(EnvTagTool {
                name: "removed_later",
                tag: "g1",
            }),
        )
        .unwrap();
    let (g1_plugins, _, g1_registries) = g1_builder
        .register_plugin_sets_with_context(
            Vec::new(),
            Vec::new(),
            pi_contract::PluginContextEpoch::with_env(
                Arc::new(pi_contract::UnavailablePluginContext),
                g1_env.clone(),
            ),
        )
        .unwrap();
    let g1_registries = Arc::new(g1_registries);
    let g1_plugins = Arc::new(g1_plugins);
    let g1_weak = Arc::downgrade(&g1_registries);

    let mut g2_builder = RegistriesBuilder::new();
    g2_builder
        .register_tool(
            PluginId::new("test"),
            Arc::new(EnvTagTool {
                name: "echo",
                tag: "g2",
            }),
        )
        .unwrap();
    g2_builder
        .register_tool(
            PluginId::new("test"),
            Arc::new(EnvTagTool {
                name: "new_tool",
                tag: "g2",
            }),
        )
        .unwrap();
    let (g2_plugins, _, g2_registries) = g2_builder
        .register_plugin_sets_with_context(
            Vec::new(),
            Vec::new(),
            pi_contract::PluginContextEpoch::with_env(
                Arc::new(pi_contract::UnavailablePluginContext),
                g2_env,
            ),
        )
        .unwrap();
    let g2_registries = Arc::new(g2_registries);
    let g2_plugins = Arc::new(g2_plugins);

    let (target_tx, target_rx) = tokio::sync::watch::channel(Some(crate::LiveSchedulerTarget {
        registries: Arc::clone(&g1_registries),
        plugins: Arc::clone(&g1_plugins),
        context_parts: g1_plugins.context_parts(),
    }));
    let resolver: Arc<dyn crate::LiveTargetResolver> =
        Arc::new(SwitchableResolver { target: target_rx });

    let (run_abort, run_signal) = AbortHandle::new();
    let assistant = assistant();
    {
        let scheduler = ToolScheduler::new(Arc::clone(&g1_registries), Arc::clone(&g1_plugins), 2)
            .with_live_target_resolver(Some(Arc::clone(&resolver)));
        let batch = scheduler
            .execute_batch(
                &RunId::new("detach-run"),
                &assistant,
                Arc::new(AgentContext {
                    system_prompt: String::new(),
                    messages: vec![Message::assistant(assistant.clone())],
                    active_tools: vec!["detacher".into(), "echo".into(), "removed_later".into()],
                }),
                vec![ToolCall::new("outer", "detacher", raw_json("{}"))],
                ToolExecutionMode::Parallel,
                run_signal,
                observed.clone(),
            )
            .await
            .unwrap();
        assert_eq!(batch.messages.len(), 1);
        assert!(!batch.messages[0].is_error);
    }

    // Switch live generation to G2 and drop all local G1 strong references.
    target_tx.send_replace(Some(crate::LiveSchedulerTarget {
        registries: Arc::clone(&g2_registries),
        plugins: Arc::clone(&g2_plugins),
        context_parts: g2_plugins.context_parts(),
    }));
    drop(g1_registries);
    drop(g1_plugins);

    // G1's FrozenRegistries must already be reclaimed even while the detached executor lives.
    assert!(
        g1_weak.upgrade().is_none(),
        "detached nested executor must not retain G1 registries after detach"
    );

    // Aborting the foreground turn must not affect the detached nested executor.
    run_abort.abort();

    let payload = detached_out.lock().unwrap().take().unwrap();
    let nested = payload
        .executor
        .execute("echo", raw_json("{}"), AbortHandle::new().1)
        .await
        .expect("detached nested call resolves through G2");
    let text = nested
        .result
        .content
        .iter()
        .filter_map(|block| match block {
            pi_core::ContentBlock::Text(text) => Some(text.text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("");
    assert_eq!(
        text, "g2:g1-workspace",
        "detached nested call must execute G2's tool with G1's pinned launch Environment"
    );

    // A tool introduced only in G2 must stay blocked by the launch whitelist.
    let err = payload
        .executor
        .execute("new_tool", raw_json("{}"), AbortHandle::new().1)
        .await
        .expect_err("new G2 tool must not bypass launch whitelist");
    assert!(
        err.to_string()
            .contains("not available for nested execution")
    );

    // A tool removed in G2 must report a clear reload-removal error.
    let err = payload
        .executor
        .execute("removed_later", raw_json("{}"), AbortHandle::new().1)
        .await
        .expect_err("removed tool should fail clearly after reload");
    assert!(
        err.to_string()
            .contains("Tool 'removed_later' is no longer available after reload"),
        "unexpected error: {err}"
    );

    // Foreground event sink must have received no nested updates after parent ToolExecutionEnd.
    {
        let events = observed.events.lock().unwrap();
        let ended = events
            .iter()
            .position(|event| matches!(event, AgentEvent::ToolExecutionEnd { .. }))
            .unwrap();
        assert!(
            !events[ended + 1..]
                .iter()
                .any(|event| matches!(event, AgentEvent::ToolExecutionUpdate { .. }))
        );
    }

    // Closing the scope turns subsequent calls into ToolError::Aborted.
    target_tx.send_replace(None);
    let err = payload
        .executor
        .execute("echo", raw_json("{}"), AbortHandle::new().1)
        .await
        .expect_err("closed scope must abort nested call");
    assert!(matches!(err, ToolError::Aborted));

    // Settling the guard closes the detached lifetime cleanly.
    let _ = payload.guard.settle().await;
    drop(bg_abort);
}

#[tokio::test]
async fn detached_inflight_nested_call_survives_foreground_abort_and_cancels_on_bg_abort() {
    type ChildTaskSlot =
        Arc<Mutex<Option<tokio::task::JoinHandle<Result<NestedToolResult, ToolError>>>>>;

    struct InFlightDetacher {
        bg_signal: pi_core::AbortSignal,
        started: Arc<tokio::sync::Notify>,
        detached_guard: Arc<Mutex<Option<pi_contract::DetachedNestedGuard>>>,
        child_task: ChildTaskSlot,
    }

    #[async_trait]
    impl Tool for InFlightDetacher {
        fn spec(&self) -> ToolSpec {
            spec("inflight_detacher", ToolExecutionMode::Parallel)
        }

        async fn execute(
            &self,
            context: ToolContext,
            _tool_call_id: ToolCallId,
            _arguments: Arc<RawValue>,
            _updates: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            let executor = context.nested_executor().unwrap();
            let handle = tokio::spawn(async move {
                executor
                    .execute("wait", raw_json("{}"), AbortHandle::new().1)
                    .await
            });
            self.started.notified().await;
            let guard = context
                .detach_nested_lifetime(self.bg_signal.clone())
                .unwrap();
            *self.detached_guard.lock().unwrap() = Some(guard);
            *self.child_task.lock().unwrap() = Some(handle);
            Ok(ToolResult::text("detached"))
        }
    }

    let observed = Arc::new(Observed::default());
    let started = Arc::new(tokio::sync::Notify::new());
    let cancelled = Arc::new(AtomicBool::new(false));
    let (bg_abort, bg_signal) = AbortHandle::new();
    let detached_guard = Arc::new(Mutex::new(None));
    let child_task = Arc::new(Mutex::new(None));

    let mut builder = RegistriesBuilder::new();
    builder
        .register_tool(
            PluginId::new("test"),
            Arc::new(InFlightDetacher {
                bg_signal,
                started: Arc::clone(&started),
                detached_guard: Arc::clone(&detached_guard),
                child_task: Arc::clone(&child_task),
            }),
        )
        .unwrap();
    builder
        .register_tool(
            PluginId::new("test"),
            Arc::new(WaitingChild {
                started: Arc::clone(&started),
                cancelled_on_drop: Arc::clone(&cancelled),
            }),
        )
        .unwrap();
    let (plugins, registries) = builder.register_plugins(Vec::new()).unwrap();
    let scheduler = ToolScheduler::new(Arc::new(registries), Arc::new(plugins), 2);
    let (run_abort, run_signal) = AbortHandle::new();
    let assistant = assistant();
    let batch = scheduler
        .execute_batch(
            &RunId::new("inflight-detach"),
            &assistant,
            Arc::new(AgentContext {
                system_prompt: String::new(),
                messages: vec![Message::assistant(assistant.clone())],
                active_tools: vec!["inflight_detacher".into(), "wait".into()],
            }),
            vec![ToolCall::new("outer", "inflight_detacher", raw_json("{}"))],
            ToolExecutionMode::Parallel,
            run_signal,
            observed,
        )
        .await
        .unwrap();
    assert!(!batch.messages[0].is_error);

    // Abort the foreground run signal: the already-in-flight nested child must NOT cancel!
    run_abort.abort();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        !cancelled.load(Ordering::SeqCst),
        "foreground run abort must not cancel detached in-flight nested call"
    );

    // Aborting the background signal cancels the in-flight nested child immediately.
    bg_abort.abort();
    let handle = child_task.lock().unwrap().take().unwrap();
    let outcome = tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("bg abort must terminate detached nested call")
        .unwrap();
    assert!(
        outcome.is_err() || outcome.as_ref().is_ok_and(|res| res.result.is_error),
        "expected aborted nested outcome, got {outcome:?}"
    );
    assert!(cancelled.load(Ordering::SeqCst));

    let guard = detached_guard.lock().unwrap().take().unwrap();
    let _ = guard.settle().await;
}
