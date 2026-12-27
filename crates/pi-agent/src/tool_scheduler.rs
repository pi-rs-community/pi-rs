use std::sync::{Arc, Mutex};
use std::time::Instant;

use pi_core::time::unix_timestamp_ms as now_ms;

use futures::stream::{FuturesUnordered, StreamExt};
use pi_contract::{
    ContextParts, FrozenRegistries, LazyToolCatalog, PluginDriver, Tool, ToolCallEvent,
    ToolContext, ToolResultEvent, ToolUpdateSink,
};
use pi_core::{
    AbortSignal, AgentContext, AgentEvent, AssistantMessage, DetachHandle, DetachSignal,
    Environment, Message, RunId, SuspendReason, ToolCall, ToolCallId, ToolExecutionMode,
    ToolReplay, ToolResult, ToolResultMessage,
};

use crate::AgentEventSink;

mod nested;

use nested::{InvocationLifetime, InvocationNestedExecutor};

/// Generation-local execution target resolved dynamically for detached nested tool execution.
#[derive(Clone)]
pub struct LiveSchedulerTarget {
    pub registries: Arc<FrozenRegistries>,
    pub plugins: Arc<PluginDriver>,
    pub context_parts: ContextParts,
}

/// Failure while resolving the active runtime generation for detached nested tool execution.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LiveTargetError {
    #[error("runtime scope closed")]
    Closed,
    #[error("{0}")]
    Unavailable(String),
}

/// Resolves the live runtime generation for detached nested tool calls that outlive
/// a single generation (for example, background `codemode` scripts surviving `/reload`).
#[async_trait::async_trait]
pub trait LiveTargetResolver: Send + Sync {
    async fn resolve_live(&self) -> Result<LiveSchedulerTarget, LiveTargetError>;
}

#[derive(Debug, Clone)]
pub struct ToolExecutionIntent {
    pub tool_index: usize,
    pub tool_call_id: ToolCallId,
    pub tool_name: String,
    pub effective_args: Arc<serde_json::value::RawValue>,
    pub replay: ToolReplay,
}

/// Optional durable-journal sink notified immediately before provider steps
/// and executable top-level tool calls begin.
#[async_trait::async_trait]
pub trait ToolIntentSink: Send + Sync {
    async fn record_assistant_step_attempt(&self) -> Result<Option<String>, String> {
        Ok(None)
    }

    async fn record_tool_started(&self, intent: ToolExecutionIntent) -> Result<String, String>;

    /// Persists start intents for a concurrent launch wave in a single batch.
    /// The default implementation delegates sequentially to [`Self::record_tool_started`].
    async fn record_tool_batch_started(
        &self,
        intents: Vec<ToolExecutionIntent>,
    ) -> Result<Vec<String>, String> {
        let mut ids = Vec::with_capacity(intents.len());
        for intent in intents {
            ids.push(self.record_tool_started(intent).await?);
        }
        Ok(ids)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum SchedulerError {
    #[error("event dispatch failed: {0}")]
    Event(String),
}

/// Pi's scheduler-generated failure, not a default for tool-owned results.
/// Missing, null and empty details returned by a tool remain distinct.
fn failed_tool_result(message: impl Into<String>) -> ToolResult {
    ToolResult {
        details: Some(pi_core::json::parse_raw_value(b"{}").expect("static JSON is valid")),
        ..ToolResult::error(message)
    }
}

fn skipped_detached_tool_result() -> ToolResult {
    ToolResult::text("Skipped because an earlier tool call in this turn was moved to background.")
}

struct BatchDetachGuard {
    slot: Option<Arc<Mutex<Option<DetachHandle>>>>,
}

impl BatchDetachGuard {
    fn install(slot: Option<Arc<Mutex<Option<DetachHandle>>>>) -> (Self, DetachSignal) {
        let (handle, signal) = DetachHandle::new();
        (Self::install_handle(slot, handle), signal)
    }

    fn install_handle(
        slot: Option<Arc<Mutex<Option<DetachHandle>>>>,
        handle: DetachHandle,
    ) -> Self {
        if let Some(slot) = &slot {
            *slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(handle);
        }
        Self { slot }
    }
}

impl Drop for BatchDetachGuard {
    fn drop(&mut self) {
        if let Some(slot) = &self.slot {
            *slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        }
    }
}

pub struct ExecutedToolBatch {
    pub messages: Vec<ToolResultMessage>,
    pub terminate: bool,
    pub suspended: Option<SuspendReason>,
}

#[derive(Debug, Clone)]
pub enum ToolCallRecoveryPlan {
    AlreadySettled {
        message: ToolResultMessage,
        terminate: bool,
    },
    ReplaySafe {
        call: ToolCall,
        effective_args: Arc<serde_json::value::RawValue>,
    },
    FailInterrupted {
        call: ToolCall,
        effective_args: Arc<serde_json::value::RawValue>,
        reason: String,
    },
    ExecuteFresh {
        call: ToolCall,
    },
}

pub struct ExecutedRecoveryToolBatch {
    pub messages: Vec<ToolResultMessage>,
    pub new_messages: Vec<ToolResultMessage>,
    pub terminate: bool,
    pub suspended: Option<SuspendReason>,
}

enum PreparedToolCall {
    Ready {
        source_index: usize,
        call: ToolCall,
        tool: Arc<dyn Tool>,
        context: ToolContext,
        args: Arc<serde_json::value::RawValue>,
        lifetime: InvocationLifetime,
        intent_recorded: bool,
    },
    Immediate {
        source_index: usize,
        call: ToolCall,
        result: ToolResult,
    },
    SuspendedImmediate {
        source_index: usize,
        call: ToolCall,
        result: ToolResult,
        reason: SuspendReason,
    },
    InterruptedResult {
        source_index: usize,
        call: ToolCall,
        args: Arc<serde_json::value::RawValue>,
        result: ToolResult,
    },
}

struct FinalizedToolCall {
    source_index: usize,
    call: ToolCall,
    result: ToolResult,
    duration_ms: Option<u64>,
    finished_at_ms: i64,
    suspend: Option<SuspendReason>,
}

#[derive(Clone)]
pub struct ToolScheduler {
    registries: Arc<FrozenRegistries>,
    plugins: Arc<PluginDriver>,
    max_parallel_tools: usize,
    nested_gate: Arc<tokio::sync::RwLock<()>>,
    parent_call_id: Option<pi_core::ToolCallId>,
    sequential_nested: bool,
    nested_catalog: Option<LazyToolCatalog>,
    nested_assistant: Option<Arc<AssistantMessage>>,
    intent_sink: Option<Arc<dyn ToolIntentSink>>,
    active_detach: Option<Arc<Mutex<Option<DetachHandle>>>>,
    live_target_resolver: Option<Arc<dyn LiveTargetResolver>>,
    terminal_permission_gate: Option<Arc<dyn pi_contract::TerminalPermissionGate>>,
    context_parts_override: Option<ContextParts>,
    env_override: Option<Environment>,
}

impl ToolScheduler {
    fn lazy_nested_catalog(&self, active_tools: &[String]) -> LazyToolCatalog {
        let registries = Arc::clone(&self.registries);
        let active: Arc<[String]> = Arc::from(active_tools);
        LazyToolCatalog::lazy(move || registries.nested_tools(&active))
    }

    fn lazy_discoverable_catalog(&self, active_tools: &[String]) -> LazyToolCatalog {
        if !self.registries.has_deferred_tools() {
            return LazyToolCatalog::empty();
        }
        let registries = Arc::clone(&self.registries);
        let active: Arc<[String]> = Arc::from(active_tools);
        LazyToolCatalog::lazy(move || registries.discoverable_tools(&active))
    }
    pub fn new(
        registries: Arc<FrozenRegistries>,
        plugins: Arc<PluginDriver>,
        max_parallel_tools: usize,
    ) -> Self {
        let terminal_permission_gate = registries.terminal_permission_gate().cloned();
        Self {
            registries,
            plugins,
            max_parallel_tools: max_parallel_tools.max(1),
            nested_gate: Arc::new(tokio::sync::RwLock::with_max_readers(
                (),
                max_parallel_tools.clamp(1, (u32::MAX >> 3) as usize) as u32,
            )),
            parent_call_id: None,
            sequential_nested: false,
            nested_catalog: None,
            nested_assistant: None,
            intent_sink: None,
            active_detach: None,
            live_target_resolver: None,
            terminal_permission_gate,
            context_parts_override: None,
            env_override: None,
        }
    }

    #[must_use]
    pub fn with_terminal_permission_gate(
        mut self,
        gate: Option<Arc<dyn pi_contract::TerminalPermissionGate>>,
    ) -> Self {
        self.terminal_permission_gate = gate;
        self
    }

    fn active_terminal_permission_gate(
        &self,
    ) -> Option<&Arc<dyn pi_contract::TerminalPermissionGate>> {
        self.terminal_permission_gate
            .as_ref()
            .or_else(|| self.registries.terminal_permission_gate())
    }

    #[must_use]
    pub fn with_intent_sink(mut self, intent_sink: Option<Arc<dyn ToolIntentSink>>) -> Self {
        self.intent_sink = intent_sink;
        self
    }

    #[must_use]
    pub fn with_active_detach(
        mut self,
        active_detach: Option<Arc<Mutex<Option<DetachHandle>>>>,
    ) -> Self {
        self.active_detach = active_detach;
        self
    }

    #[must_use]
    pub fn with_live_target_resolver(
        mut self,
        live_target_resolver: Option<Arc<dyn LiveTargetResolver>>,
    ) -> Self {
        self.live_target_resolver = live_target_resolver;
        self
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn execute_batch(
        &self,
        run_id: &RunId,
        assistant: &AssistantMessage,
        context: Arc<AgentContext>,
        calls: Vec<ToolCall>,
        mode: ToolExecutionMode,
        signal: AbortSignal,
        events: Arc<dyn AgentEventSink>,
    ) -> Result<ExecutedToolBatch, SchedulerError> {
        let force_sequential = mode == ToolExecutionMode::Sequential
            || calls.iter().any(|call| {
                self.registries.tool_execution_mode(&call.name)
                    == Some(ToolExecutionMode::Sequential)
            });

        let scheduler = Self {
            sequential_nested: mode == ToolExecutionMode::Sequential,
            nested_catalog: Some(self.lazy_nested_catalog(&context.active_tools)),
            nested_assistant: Some(Arc::new(assistant.clone())),
            ..self.clone()
        };

        if force_sequential {
            let (_detach_guard, detach_signal) =
                BatchDetachGuard::install(self.active_detach.clone());
            scheduler
                .execute_sequential(
                    run_id,
                    assistant,
                    &context,
                    calls,
                    signal,
                    detach_signal,
                    events,
                )
                .await
        } else {
            let (detach_handle, detach_signal) = DetachHandle::new();
            scheduler
                .execute_parallel(
                    run_id,
                    assistant,
                    &context,
                    calls,
                    signal,
                    detach_handle,
                    detach_signal,
                    events,
                )
                .await
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn execute_recovery_batch(
        &self,
        run_id: &RunId,
        assistant: &AssistantMessage,
        context: Arc<AgentContext>,
        plans: Vec<ToolCallRecoveryPlan>,
        mode: ToolExecutionMode,
        signal: AbortSignal,
        events: Arc<dyn AgentEventSink>,
    ) -> Result<ExecutedRecoveryToolBatch, SchedulerError> {
        let force_sequential = mode == ToolExecutionMode::Sequential
            || plans.iter().any(|plan| match plan {
                ToolCallRecoveryPlan::AlreadySettled { .. } => false,
                ToolCallRecoveryPlan::ReplaySafe { call, .. }
                | ToolCallRecoveryPlan::FailInterrupted { call, .. }
                | ToolCallRecoveryPlan::ExecuteFresh { call } => {
                    self.registries.tool_execution_mode(&call.name)
                        == Some(ToolExecutionMode::Sequential)
                }
            });

        let scheduler = Self {
            sequential_nested: mode == ToolExecutionMode::Sequential,
            nested_catalog: Some(self.lazy_nested_catalog(&context.active_tools)),
            nested_assistant: Some(Arc::new(assistant.clone())),
            ..self.clone()
        };

        if force_sequential {
            let (_detach_guard, detach_signal) =
                BatchDetachGuard::install(self.active_detach.clone());
            scheduler
                .execute_recovery_sequential(
                    run_id,
                    assistant,
                    &context,
                    plans,
                    signal,
                    detach_signal,
                    events,
                )
                .await
        } else {
            let (detach_handle, detach_signal) = DetachHandle::new();
            scheduler
                .execute_recovery_parallel(
                    run_id,
                    assistant,
                    &context,
                    plans,
                    signal,
                    detach_handle,
                    detach_signal,
                    events,
                )
                .await
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_recovery_sequential(
        &self,
        run_id: &RunId,
        assistant: &AssistantMessage,
        context: &Arc<AgentContext>,
        plans: Vec<ToolCallRecoveryPlan>,
        signal: AbortSignal,
        detach_signal: DetachSignal,
        events: Arc<dyn AgentEventSink>,
    ) -> Result<ExecutedRecoveryToolBatch, SchedulerError> {
        let mut messages = Vec::with_capacity(plans.len());
        let mut new_messages = Vec::new();
        let mut all_terminate = !plans.is_empty();
        let mut suspended: Option<SuspendReason> = None;
        let mut discovery_active = context.active_tools.clone();

        for (source_index, plan) in plans.into_iter().enumerate() {
            match plan {
                ToolCallRecoveryPlan::AlreadySettled { message, terminate } => {
                    all_terminate &= terminate;
                    if !message.is_error
                        && let Some(names) = &message.added_tool_names
                    {
                        discovery_active
                            .extend(self.registries.tool_additions(names, &discovery_active));
                    }
                    messages.push(message);
                }
                plan => {
                    let prepared = match plan {
                        ToolCallRecoveryPlan::ReplaySafe {
                            call,
                            effective_args,
                        } => {
                            self.emit_start(&call, &signal, Arc::clone(&events)).await?;
                            if detach_signal.was_acknowledged() {
                                PreparedToolCall::Immediate {
                                    source_index,
                                    call,
                                    result: skipped_detached_tool_result(),
                                }
                            } else {
                                self.prepare_replay_safe_call(
                                    run_id,
                                    assistant,
                                    context,
                                    &discovery_active,
                                    source_index,
                                    call,
                                    effective_args,
                                    &signal,
                                    &detach_signal,
                                    Arc::clone(&events),
                                )
                                .await
                            }
                        }
                        ToolCallRecoveryPlan::FailInterrupted {
                            call,
                            effective_args,
                            reason,
                        } => {
                            self.emit_start(&call, &signal, Arc::clone(&events)).await?;
                            PreparedToolCall::InterruptedResult {
                                source_index,
                                call,
                                args: effective_args,
                                result: failed_tool_result(reason),
                            }
                        }
                        ToolCallRecoveryPlan::ExecuteFresh { call } => {
                            self.emit_start(&call, &signal, Arc::clone(&events)).await?;
                            if detach_signal.was_acknowledged() {
                                PreparedToolCall::Immediate {
                                    source_index,
                                    call,
                                    result: skipped_detached_tool_result(),
                                }
                            } else {
                                self.prepare_call(
                                    run_id,
                                    assistant,
                                    context,
                                    &discovery_active,
                                    source_index,
                                    call,
                                    &signal,
                                    &detach_signal,
                                    Arc::clone(&events),
                                )
                                .await
                            }
                        }
                        ToolCallRecoveryPlan::AlreadySettled { .. } => unreachable!(),
                    };
                    let finalized = self
                        .execute_prepared(
                            run_id,
                            assistant,
                            context,
                            prepared,
                            &signal,
                            Arc::clone(&events),
                        )
                        .await;
                    self.emit_end(&finalized, &signal, Arc::clone(&events))
                        .await?;
                    all_terminate &= finalized.result.terminate;
                    if suspended.is_none() {
                        suspended = finalized.suspend.clone();
                    }
                    let message = self
                        .emit_result_message(&finalized, &signal, Arc::clone(&events))
                        .await?;
                    if !message.is_error
                        && let Some(names) = &message.added_tool_names
                    {
                        discovery_active
                            .extend(self.registries.tool_additions(names, &discovery_active));
                    }
                    new_messages.push(message.clone());
                    messages.push(message);

                    if signal.is_aborted() {
                        break;
                    }
                }
            }
        }

        Ok(ExecutedRecoveryToolBatch {
            terminate: !messages.is_empty() && all_terminate,
            suspended,
            messages,
            new_messages,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_recovery_parallel(
        &self,
        run_id: &RunId,
        assistant: &AssistantMessage,
        context: &Arc<AgentContext>,
        plans: Vec<ToolCallRecoveryPlan>,
        signal: AbortSignal,
        detach_handle: DetachHandle,
        detach_signal: DetachSignal,
        events: Arc<dyn AgentEventSink>,
    ) -> Result<ExecutedRecoveryToolBatch, SchedulerError> {
        enum SlotOutcome {
            Settled {
                message: ToolResultMessage,
                terminate: bool,
            },
            Finalized(FinalizedToolCall),
        }

        let plan_count = plans.len();
        let mut outcomes: Vec<Option<SlotOutcome>> = (0..plan_count).map(|_| None).collect();
        let mut prepared_ready = Vec::with_capacity(plan_count);
        let mut discovery_active = context.active_tools.clone();
        for plan in &plans {
            if let ToolCallRecoveryPlan::AlreadySettled { message, .. } = plan
                && !message.is_error
                && let Some(names) = &message.added_tool_names
            {
                discovery_active.extend(self.registries.tool_additions(names, &discovery_active));
            }
        }

        for (source_index, plan) in plans.into_iter().enumerate() {
            match plan {
                ToolCallRecoveryPlan::AlreadySettled { message, terminate } => {
                    outcomes[source_index] = Some(SlotOutcome::Settled { message, terminate });
                }
                plan => {
                    let prepared = match plan {
                        ToolCallRecoveryPlan::ReplaySafe {
                            call,
                            effective_args,
                        } => {
                            self.emit_start(&call, &signal, Arc::clone(&events)).await?;
                            self.prepare_replay_safe_call(
                                run_id,
                                assistant,
                                context,
                                &discovery_active,
                                source_index,
                                call,
                                effective_args,
                                &signal,
                                &detach_signal,
                                Arc::clone(&events),
                            )
                            .await
                        }
                        ToolCallRecoveryPlan::FailInterrupted {
                            call,
                            effective_args,
                            reason,
                        } => {
                            self.emit_start(&call, &signal, Arc::clone(&events)).await?;
                            PreparedToolCall::InterruptedResult {
                                source_index,
                                call,
                                args: effective_args,
                                result: failed_tool_result(reason),
                            }
                        }
                        ToolCallRecoveryPlan::ExecuteFresh { call } => {
                            self.emit_start(&call, &signal, Arc::clone(&events)).await?;
                            self.prepare_call(
                                run_id,
                                assistant,
                                context,
                                &discovery_active,
                                source_index,
                                call,
                                &signal,
                                &detach_signal,
                                Arc::clone(&events),
                            )
                            .await
                        }
                        ToolCallRecoveryPlan::AlreadySettled { .. } => unreachable!(),
                    };
                    match prepared {
                        immediate @ (PreparedToolCall::Immediate { .. }
                        | PreparedToolCall::SuspendedImmediate { .. }
                        | PreparedToolCall::InterruptedResult { .. }) => {
                            let finalized = self
                                .execute_prepared(
                                    run_id,
                                    assistant,
                                    context,
                                    immediate,
                                    &signal,
                                    Arc::clone(&events),
                                )
                                .await;
                            self.emit_end(&finalized, &signal, Arc::clone(&events))
                                .await?;
                            let index = finalized.source_index;
                            outcomes[index] = Some(SlotOutcome::Finalized(finalized));
                        }
                        ready @ PreparedToolCall::Ready { .. } => prepared_ready.push(ready),
                    }
                    if signal.is_aborted() {
                        break;
                    }
                }
            }
        }

        for finalized in self
            .record_initial_wave_intents(&mut prepared_ready, &signal)
            .await
        {
            self.emit_end(&finalized, &signal, Arc::clone(&events))
                .await?;
            let index = finalized.source_index;
            outcomes[index] = Some(SlotOutcome::Finalized(finalized));
        }

        let _detach_guard =
            BatchDetachGuard::install_handle(self.active_detach.clone(), detach_handle);
        let mut ready = FuturesUnordered::new();
        for prepared in prepared_ready {
            if detach_signal.was_acknowledged()
                && let PreparedToolCall::Ready {
                    source_index,
                    call,
                    lifetime,
                    ..
                } = prepared
            {
                lifetime.settle().await;
                let finalized = FinalizedToolCall {
                    source_index,
                    call,
                    result: skipped_detached_tool_result(),
                    duration_ms: None,
                    finished_at_ms: now_ms(),
                    suspend: None,
                };
                self.emit_end(&finalized, &signal, Arc::clone(&events))
                    .await?;
                let index = finalized.source_index;
                outcomes[index] = Some(SlotOutcome::Finalized(finalized));
                continue;
            }
            ready.push(self.execute_prepared(
                run_id,
                assistant,
                context,
                prepared,
                &signal,
                Arc::clone(&events),
            ));
            if ready.len() >= self.max_parallel_tools
                && let Some(finalized) = ready.next().await
            {
                self.emit_end(&finalized, &signal, Arc::clone(&events))
                    .await?;
                let index = finalized.source_index;
                outcomes[index] = Some(SlotOutcome::Finalized(finalized));
            }
        }
        while let Some(finalized) = ready.next().await {
            self.emit_end(&finalized, &signal, Arc::clone(&events))
                .await?;
            let index = finalized.source_index;
            outcomes[index] = Some(SlotOutcome::Finalized(finalized));
        }

        let mut messages = Vec::with_capacity(plan_count);
        let mut new_messages = Vec::new();
        let mut all_terminate = plan_count > 0;
        let mut suspended: Option<SuspendReason> = None;
        for outcome in outcomes.into_iter().flatten() {
            match outcome {
                SlotOutcome::Settled { message, terminate } => {
                    all_terminate &= terminate;
                    messages.push(message);
                }
                SlotOutcome::Finalized(finalized) => {
                    all_terminate &= finalized.result.terminate;
                    if suspended.is_none() {
                        suspended = finalized.suspend.clone();
                    }
                    let message = self
                        .emit_result_message(&finalized, &signal, Arc::clone(&events))
                        .await?;
                    new_messages.push(message.clone());
                    messages.push(message);
                }
            }
        }

        Ok(ExecutedRecoveryToolBatch {
            terminate: plan_count > 0 && all_terminate,
            suspended,
            messages,
            new_messages,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn prepare_replay_safe_call(
        &self,
        run_id: &RunId,
        assistant: &AssistantMessage,
        context: &Arc<AgentContext>,
        discovery_active: &[String],
        source_index: usize,
        call: ToolCall,
        effective_args: Arc<serde_json::value::RawValue>,
        signal: &AbortSignal,
        detach_signal: &DetachSignal,
        events: Arc<dyn AgentEventSink>,
    ) -> PreparedToolCall {
        if signal.is_aborted() {
            return PreparedToolCall::Immediate {
                source_index,
                call,
                result: failed_tool_result("Operation aborted"),
            };
        }

        let Some(tool) = self.registries.tool(&call.name) else {
            let name = call.name.clone();
            return PreparedToolCall::Immediate {
                source_index,
                call,
                result: failed_tool_result(format!("Tool {name} not found")),
            };
        };

        let lifetime = InvocationLifetime::new();
        let is_nested = self.parent_call_id.is_some();
        let context_parts = self
            .context_parts_override
            .clone()
            .unwrap_or_else(|| self.plugins.context_parts());
        let mut tool_context = ToolContext::with_plugin_context(lifetime.signal(), context_parts)
            .with_detach_signal(if is_nested {
                DetachSignal::none()
            } else {
                detach_signal.clone()
            })
            .with_nested(is_nested)
            .with_run_id(run_id.clone())
            .with_tool_call_id(call.id.clone())
            .with_lazy_discoverable_tools(self.lazy_discoverable_catalog(discovery_active));
        if let Some(env) = &self.env_override {
            tool_context = tool_context.with_env(env.clone());
        }
        if self.parent_call_id.is_none() {
            let nested_tools = self.nested_catalog.clone().unwrap_or_default();
            let executor = InvocationNestedExecutor::new(
                self,
                tool_context.env().clone(),
                run_id.clone(),
                self.nested_assistant
                    .clone()
                    .unwrap_or_else(|| Arc::new(assistant.clone())),
                Arc::clone(context),
                call.clone(),
                signal.clone(),
                &lifetime,
                events,
                nested_tools.clone(),
            );
            tool_context = tool_context.with_lazy_nested_executor(nested_tools, Arc::new(executor));
        }

        // Read-only policy recheck: honor `block`/`terminate` (e.g. permissions, signal fence,
        // budget ceiling) while keeping the frozen `effective_args` from `ToolStarted`.
        let event = ToolCallEvent {
            assistant_message: assistant.clone(),
            tool_call: call.clone(),
            validated_args: Arc::clone(&effective_args),
            context: Arc::clone(context),
            parent_tool_call_id: self.parent_call_id.clone(),
        };
        let hook = tokio::select! {
            biased;
            () = signal.wait() => {
                lifetime.settle().await;
                return PreparedToolCall::Immediate {
                    source_index,
                    call,
                    result: failed_tool_result("Operation aborted"),
                };
            }
            hook = self.plugins.tool_call(run_id, signal, event) => hook,
        };
        match hook {
            Ok(patch) => {
                if let Some(block) = patch.block {
                    let mut result = failed_tool_result(block.reason);
                    result.terminate = block.terminate;
                    lifetime.settle().await;
                    PreparedToolCall::Immediate {
                        source_index,
                        call,
                        result,
                    }
                } else {
                    if let Some(gate) = self.active_terminal_permission_gate() {
                        let gate_outcome = tokio::select! {
                            biased;
                            () = signal.wait() => {
                                lifetime.settle().await;
                                return PreparedToolCall::Immediate {
                                    source_index,
                                    call,
                                    result: failed_tool_result("Operation aborted"),
                                };
                            }
                            res = gate.check(&call.name, &effective_args, &tool_context) => res,
                        };
                        match gate_outcome {
                            Ok(Some(gate_patch)) => {
                                if let Some(call_suspend) = gate_patch.suspend {
                                    let mut result = failed_tool_result(call_suspend.result_reason);
                                    result.is_error = call_suspend.is_error;
                                    lifetime.settle().await;
                                    return PreparedToolCall::SuspendedImmediate {
                                        source_index,
                                        call,
                                        result,
                                        reason: call_suspend.reason,
                                    };
                                }
                                if let Some(block) = gate_patch.block {
                                    let mut result = failed_tool_result(block.reason);
                                    result.terminate = block.terminate;
                                    lifetime.settle().await;
                                    return PreparedToolCall::Immediate {
                                        source_index,
                                        call,
                                        result,
                                    };
                                }
                            }
                            Ok(None) => {}
                            Err(error) => {
                                lifetime.settle().await;
                                return PreparedToolCall::Immediate {
                                    source_index,
                                    call,
                                    result: failed_tool_result(format!(
                                        "Permission gate failed, blocking execution: {error}"
                                    )),
                                };
                            }
                        }
                    }
                    PreparedToolCall::Ready {
                        source_index,
                        call,
                        tool,
                        context: tool_context,
                        args: effective_args,
                        lifetime,
                        intent_recorded: false,
                    }
                }
            }
            Err(error) => {
                lifetime.settle().await;
                PreparedToolCall::Immediate {
                    source_index,
                    call,
                    result: failed_tool_result(format!(
                        "Extension failed, blocking execution: {error}"
                    )),
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_sequential(
        &self,
        run_id: &RunId,
        assistant: &AssistantMessage,
        context: &Arc<AgentContext>,
        calls: Vec<ToolCall>,
        signal: AbortSignal,
        detach_signal: DetachSignal,
        events: Arc<dyn AgentEventSink>,
    ) -> Result<ExecutedToolBatch, SchedulerError> {
        let mut messages = Vec::with_capacity(calls.len());
        let mut all_terminate = !calls.is_empty();
        let mut suspended: Option<SuspendReason> = None;
        let mut discovery_active = context.active_tools.clone();

        for (source_index, call) in calls.into_iter().enumerate() {
            self.emit_start(&call, &signal, Arc::clone(&events)).await?;
            let prepared = if detach_signal.was_acknowledged() {
                PreparedToolCall::Immediate {
                    source_index,
                    call,
                    result: skipped_detached_tool_result(),
                }
            } else {
                self.prepare_call(
                    run_id,
                    assistant,
                    context,
                    &discovery_active,
                    source_index,
                    call,
                    &signal,
                    &detach_signal,
                    Arc::clone(&events),
                )
                .await
            };
            let finalized = self
                .execute_prepared(
                    run_id,
                    assistant,
                    context,
                    prepared,
                    &signal,
                    Arc::clone(&events),
                )
                .await;
            self.emit_end(&finalized, &signal, Arc::clone(&events))
                .await?;
            all_terminate &= finalized.result.terminate;
            if suspended.is_none() {
                suspended = finalized.suspend.clone();
            }
            let message = self
                .emit_result_message(&finalized, &signal, Arc::clone(&events))
                .await?;
            if !message.is_error
                && let Some(names) = &message.added_tool_names
            {
                discovery_active.extend(self.registries.tool_additions(names, &discovery_active));
            }
            messages.push(message);

            if signal.is_aborted() {
                break;
            }
        }

        Ok(ExecutedToolBatch {
            terminate: !messages.is_empty() && all_terminate,
            suspended,
            messages,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_parallel(
        &self,
        run_id: &RunId,
        assistant: &AssistantMessage,
        context: &Arc<AgentContext>,
        calls: Vec<ToolCall>,
        signal: AbortSignal,
        detach_handle: DetachHandle,
        detach_signal: DetachSignal,
        events: Arc<dyn AgentEventSink>,
    ) -> Result<ExecutedToolBatch, SchedulerError> {
        let call_count = calls.len();
        let mut outcomes: Vec<Option<FinalizedToolCall>> = (0..call_count).map(|_| None).collect();
        let mut prepared_ready = Vec::with_capacity(call_count);

        // Pi prepares calls in source order. Immediate outcomes are finalized
        // during that pass, while executable calls do not start until every
        // preceding call has finished preparation.
        for (source_index, call) in calls.into_iter().enumerate() {
            self.emit_start(&call, &signal, Arc::clone(&events)).await?;
            let prepared = self
                .prepare_call(
                    run_id,
                    assistant,
                    context,
                    &context.active_tools,
                    source_index,
                    call,
                    &signal,
                    &detach_signal,
                    Arc::clone(&events),
                )
                .await;
            match prepared {
                immediate @ (PreparedToolCall::Immediate { .. }
                | PreparedToolCall::SuspendedImmediate { .. }
                | PreparedToolCall::InterruptedResult { .. }) => {
                    let finalized = self
                        .execute_prepared(
                            run_id,
                            assistant,
                            context,
                            immediate,
                            &signal,
                            Arc::clone(&events),
                        )
                        .await;
                    self.emit_end(&finalized, &signal, Arc::clone(&events))
                        .await?;
                    let index = finalized.source_index;
                    outcomes[index] = Some(finalized);
                }
                ready @ PreparedToolCall::Ready { .. } => prepared_ready.push(ready),
            }

            if signal.is_aborted() {
                break;
            }
        }

        for finalized in self
            .record_initial_wave_intents(&mut prepared_ready, &signal)
            .await
        {
            self.emit_end(&finalized, &signal, Arc::clone(&events))
                .await?;
            let index = finalized.source_index;
            outcomes[index] = Some(finalized);
        }

        // FuturesUnordered preserves completion-order end events. The indexed
        // outcome slots below restore source order for transcript messages.
        let _detach_guard =
            BatchDetachGuard::install_handle(self.active_detach.clone(), detach_handle);
        let mut ready = FuturesUnordered::new();
        for prepared in prepared_ready {
            if detach_signal.was_acknowledged()
                && let PreparedToolCall::Ready {
                    source_index,
                    call,
                    lifetime,
                    ..
                } = prepared
            {
                lifetime.settle().await;
                let finalized = FinalizedToolCall {
                    source_index,
                    call,
                    result: skipped_detached_tool_result(),
                    duration_ms: None,
                    finished_at_ms: now_ms(),
                    suspend: None,
                };
                self.emit_end(&finalized, &signal, Arc::clone(&events))
                    .await?;
                let index = finalized.source_index;
                outcomes[index] = Some(finalized);
                continue;
            }
            ready.push(self.execute_prepared(
                run_id,
                assistant,
                context,
                prepared,
                &signal,
                Arc::clone(&events),
            ));
            if ready.len() >= self.max_parallel_tools
                && let Some(finalized) = ready.next().await
            {
                self.emit_end(&finalized, &signal, Arc::clone(&events))
                    .await?;
                let index = finalized.source_index;
                outcomes[index] = Some(finalized);
            }
        }
        while let Some(finalized) = ready.next().await {
            self.emit_end(&finalized, &signal, Arc::clone(&events))
                .await?;
            let index = finalized.source_index;
            outcomes[index] = Some(finalized);
        }

        let mut messages = Vec::with_capacity(outcomes.len());
        let mut all_terminate = !outcomes.is_empty();
        let mut suspended: Option<SuspendReason> = None;
        for finalized in outcomes.into_iter().flatten() {
            all_terminate &= finalized.result.terminate;
            if suspended.is_none() {
                suspended = finalized.suspend.clone();
            }
            messages.push(
                self.emit_result_message(&finalized, &signal, Arc::clone(&events))
                    .await?,
            );
        }

        Ok(ExecutedToolBatch {
            messages,
            terminate: !call_count.eq(&0) && all_terminate,
            suspended,
        })
    }

    async fn emit_start(
        &self,
        call: &ToolCall,
        signal: &AbortSignal,
        events: Arc<dyn AgentEventSink>,
    ) -> Result<(), SchedulerError> {
        events
            .emit(
                AgentEvent::ToolExecutionStart {
                    tool_call_id: call.id.clone(),
                    tool_name: call.name.clone(),
                    args: call.arguments.clone(),
                },
                signal.clone(),
            )
            .await
            .map(|_| ())
            .map_err(|error| SchedulerError::Event(error.to_string()))
    }

    async fn emit_result_message(
        &self,
        finalized: &FinalizedToolCall,
        signal: &AbortSignal,
        events: Arc<dyn AgentEventSink>,
    ) -> Result<ToolResultMessage, SchedulerError> {
        let message = ToolResultMessage {
            duration_ms: finalized.duration_ms,
            tool_call_id: finalized.call.id.clone(),
            tool_name: finalized.call.name.clone(),
            content: finalized.result.content.clone(),
            details: finalized.result.details.clone(),
            usage: finalized.result.usage.clone(),
            added_tool_names: finalized
                .result
                .added_tool_names
                .clone()
                .filter(|names| !names.is_empty()),
            is_error: finalized.result.is_error,
            timestamp_ms: finalized.finished_at_ms,
        };
        events
            .emit(
                AgentEvent::MessageStart {
                    message: Message::tool_result(message.clone()),
                },
                signal.clone(),
            )
            .await
            .map_err(|error| SchedulerError::Event(error.to_string()))?;
        let event = events
            .emit(
                AgentEvent::MessageEnd {
                    message: Message::tool_result(message),
                },
                signal.clone(),
            )
            .await
            .map_err(|error| SchedulerError::Event(error.to_string()))?;
        let AgentEvent::MessageEnd {
            message: Message::ToolResult(message),
        } = event
        else {
            return Err(SchedulerError::Event(
                "message_end changed a tool-result event role".to_string(),
            ));
        };
        Ok(Arc::unwrap_or_clone(message))
    }

    #[allow(clippy::too_many_arguments)]
    async fn prepare_call(
        &self,
        run_id: &RunId,
        assistant: &AssistantMessage,
        context: &Arc<AgentContext>,
        discovery_active: &[String],
        source_index: usize,
        call: ToolCall,
        signal: &AbortSignal,
        detach_signal: &DetachSignal,
        events: Arc<dyn AgentEventSink>,
    ) -> PreparedToolCall {
        if signal.is_aborted() {
            return PreparedToolCall::Immediate {
                source_index,
                call,
                result: failed_tool_result("Operation aborted"),
            };
        }

        let Some(tool) = self.registries.tool(&call.name) else {
            let name = call.name.clone();
            return PreparedToolCall::Immediate {
                source_index,
                call,
                result: failed_tool_result(format!("Tool {name} not found")),
            };
        };

        let lifetime = InvocationLifetime::new();
        let is_nested = self.parent_call_id.is_some();
        let context_parts = self
            .context_parts_override
            .clone()
            .unwrap_or_else(|| self.plugins.context_parts());
        let mut tool_context = ToolContext::with_plugin_context(lifetime.signal(), context_parts)
            .with_detach_signal(if is_nested {
                DetachSignal::none()
            } else {
                detach_signal.clone()
            })
            .with_nested(is_nested)
            .with_run_id(run_id.clone())
            .with_tool_call_id(call.id.clone())
            .with_lazy_discoverable_tools(self.lazy_discoverable_catalog(discovery_active));
        if let Some(env) = &self.env_override {
            tool_context = tool_context.with_env(env.clone());
        }
        // The first slice supports a model-issued compositor calling ordinary
        // tools. Further nesting needs an explicit reentrant scheduling model;
        // it must never silently bypass a sequential tool's exclusive lease.
        if self.parent_call_id.is_none() {
            let nested_tools = self.nested_catalog.clone().unwrap_or_default();
            let executor = InvocationNestedExecutor::new(
                self,
                tool_context.env().clone(),
                run_id.clone(),
                self.nested_assistant
                    .clone()
                    .unwrap_or_else(|| Arc::new(assistant.clone())),
                Arc::clone(context),
                call.clone(),
                signal.clone(),
                &lifetime,
                events,
                nested_tools.clone(),
            );
            tool_context = tool_context.with_lazy_nested_executor(nested_tools, Arc::new(executor));
        }
        let raw_args = call.arguments.clone();
        let prepared = tokio::select! {
            biased;
            () = signal.wait() => Err(pi_contract::ToolError::Aborted),
            outcome = pi_contract::catch_async_unwind(|| tool.prepare_arguments(&tool_context, raw_args)) => {
                match outcome {
                    Ok(args) => args,
                    Err(panic_msg) => Err(pi_contract::ToolError::Execution(format!(
                        "Tool {} panicked during argument preparation: {panic_msg}",
                        call.name
                    ))),
                }
            }
        };
        let args = match prepared {
            Ok(args) => args,
            Err(error) => {
                lifetime.settle().await;
                return PreparedToolCall::Immediate {
                    source_index,
                    call,
                    result: failed_tool_result(error.to_string()),
                };
            }
        };
        let validation = pi_contract::catch_sync_unwind(|| tool.validate_arguments(&args))
            .map_err(|panic_msg| {
                pi_contract::ToolError::Execution(format!(
                    "Tool {} panicked during argument validation: {panic_msg}",
                    call.name
                ))
            })
            .and_then(|res| res);
        if let Err(error) = validation {
            lifetime.settle().await;
            return PreparedToolCall::Immediate {
                source_index,
                call,
                result: failed_tool_result(error.to_string()),
            };
        }

        let event = ToolCallEvent {
            assistant_message: assistant.clone(),
            tool_call: call.clone(),
            validated_args: args.clone(),
            context: Arc::clone(context),
            parent_tool_call_id: self.parent_call_id.clone(),
        };
        let hook = tokio::select! {
            biased;
            () = signal.wait() => {
                lifetime.settle().await;
                return PreparedToolCall::Immediate {
                    source_index,
                    call,
                    result: failed_tool_result("Operation aborted"),
                };
            },
            hook = self.plugins.tool_call(run_id, signal, event) => hook,
        };
        match hook {
            Ok(patch) => {
                let mut final_args = match patch.arguments {
                    Some(patched) => patched,
                    None => Arc::clone(&args),
                };
                let args_mutated =
                    !Arc::ptr_eq(&final_args, &args) && final_args.get() != args.get();
                if let Some(call_suspend) = patch.suspend {
                    let mut result = failed_tool_result(call_suspend.result_reason);
                    result.is_error = call_suspend.is_error;
                    lifetime.settle().await;
                    PreparedToolCall::SuspendedImmediate {
                        source_index,
                        call,
                        result,
                        reason: call_suspend.reason,
                    }
                } else if let Some(block) = patch.block {
                    let mut result = failed_tool_result(block.reason);
                    result.terminate = block.terminate;
                    lifetime.settle().await;
                    PreparedToolCall::Immediate {
                        source_index,
                        call,
                        result,
                    }
                } else {
                    if args_mutated {
                        let revalidation = pi_contract::catch_sync_unwind(|| {
                            tool.validate_arguments(&final_args)
                        })
                        .map_err(|panic_msg| {
                            pi_contract::ToolError::Execution(format!(
                                "Tool {} panicked during post-hook argument validation: {panic_msg}",
                                call.name
                            ))
                        })
                        .and_then(|res| res);
                        if let Err(error) = revalidation {
                            lifetime.settle().await;
                            return PreparedToolCall::Immediate {
                                source_index,
                                call,
                                result: failed_tool_result(error.to_string()),
                            };
                        }
                    }
                    if let Some(gate) = self.active_terminal_permission_gate() {
                        let gate_outcome = tokio::select! {
                            biased;
                            () = signal.wait() => {
                                lifetime.settle().await;
                                return PreparedToolCall::Immediate {
                                    source_index,
                                    call,
                                    result: failed_tool_result("Operation aborted"),
                                };
                            },
                            res = gate.check(&call.name, &final_args, &tool_context) => res,
                        };
                        match gate_outcome {
                            Ok(Some(gate_patch)) => {
                                if let Some(updated_args) = gate_patch.arguments {
                                    let revalidation = pi_contract::catch_sync_unwind(|| {
                                        tool.validate_arguments(&updated_args)
                                    })
                                    .map_err(|panic_msg| {
                                        pi_contract::ToolError::Execution(format!(
                                            "Tool {} panicked during permission-gate argument validation: {panic_msg}",
                                            call.name
                                        ))
                                    })
                                    .and_then(|res| res);
                                    if let Err(error) = revalidation {
                                        lifetime.settle().await;
                                        return PreparedToolCall::Immediate {
                                            source_index,
                                            call,
                                            result: failed_tool_result(error.to_string()),
                                        };
                                    }
                                    final_args = updated_args;
                                }
                                if let Some(call_suspend) = gate_patch.suspend {
                                    let mut result = failed_tool_result(call_suspend.result_reason);
                                    result.is_error = call_suspend.is_error;
                                    lifetime.settle().await;
                                    return PreparedToolCall::SuspendedImmediate {
                                        source_index,
                                        call,
                                        result,
                                        reason: call_suspend.reason,
                                    };
                                }
                                if let Some(block) = gate_patch.block {
                                    let mut result = failed_tool_result(block.reason);
                                    result.terminate = block.terminate;
                                    lifetime.settle().await;
                                    return PreparedToolCall::Immediate {
                                        source_index,
                                        call,
                                        result,
                                    };
                                }
                            }
                            Ok(None) => {}
                            Err(error) => {
                                lifetime.settle().await;
                                return PreparedToolCall::Immediate {
                                    source_index,
                                    call,
                                    result: failed_tool_result(format!(
                                        "Permission gate failed, blocking execution: {error}"
                                    )),
                                };
                            }
                        }
                    }
                    PreparedToolCall::Ready {
                        source_index,
                        call,
                        tool,
                        context: tool_context,
                        args: final_args,
                        lifetime,
                        intent_recorded: false,
                    }
                }
            }
            Err(error) => {
                lifetime.settle().await;
                PreparedToolCall::Immediate {
                    source_index,
                    call,
                    result: failed_tool_result(format!(
                        "Extension failed, blocking execution: {error}"
                    )),
                }
            }
        }
    }

    async fn record_initial_wave_intents(
        &self,
        prepared_ready: &mut Vec<PreparedToolCall>,
        signal: &AbortSignal,
    ) -> Vec<FinalizedToolCall> {
        if self.parent_call_id.is_some() || signal.is_aborted() {
            return Vec::new();
        }
        let Some(intent_sink) = &self.intent_sink else {
            return Vec::new();
        };
        let wave_len = prepared_ready.len().min(self.max_parallel_tools);
        if wave_len <= 1 {
            return Vec::new();
        }
        let intents = prepared_ready[..wave_len]
            .iter()
            .filter_map(|prepared| match prepared {
                PreparedToolCall::Ready {
                    source_index,
                    call,
                    tool,
                    args,
                    ..
                } => Some(ToolExecutionIntent {
                    tool_index: *source_index,
                    tool_call_id: call.id.clone(),
                    tool_name: call.name.clone(),
                    effective_args: Arc::clone(args),
                    replay: tool.replay_policy(),
                }),
                _ => None,
            })
            .collect::<Vec<_>>();
        match intent_sink.record_tool_batch_started(intents).await {
            Ok(_) => {
                for prepared in &mut prepared_ready[..wave_len] {
                    if let PreparedToolCall::Ready {
                        intent_recorded, ..
                    } = prepared
                    {
                        *intent_recorded = true;
                    }
                }
                Vec::new()
            }
            Err(error) => {
                let mut failed = Vec::with_capacity(wave_len);
                for prepared in prepared_ready.drain(..wave_len) {
                    if let PreparedToolCall::Ready {
                        source_index,
                        call,
                        lifetime,
                        ..
                    } = prepared
                    {
                        lifetime.settle().await;
                        failed.push(FinalizedToolCall {
                            source_index,
                            call,
                            result: failed_tool_result(format!(
                                "Failed to persist tool start intent: {error}"
                            )),
                            duration_ms: None,
                            finished_at_ms: now_ms(),
                            suspend: None,
                        });
                    }
                }
                failed
            }
        }
    }

    async fn execute_prepared(
        &self,
        run_id: &RunId,
        assistant: &AssistantMessage,
        context: &Arc<AgentContext>,
        prepared: PreparedToolCall,
        signal: &AbortSignal,
        events: Arc<dyn AgentEventSink>,
    ) -> FinalizedToolCall {
        let (
            source_index,
            call,
            args,
            mut result,
            run_after_hook,
            interrupted,
            execution_timing,
            suspend,
        ) = match prepared {
            PreparedToolCall::Immediate {
                source_index,
                call,
                result,
            } => (
                source_index,
                call,
                pi_core::json::parse_raw_value(b"{}").expect("static JSON is valid"),
                result,
                false,
                false,
                None,
                None,
            ),
            PreparedToolCall::SuspendedImmediate {
                source_index,
                call,
                result,
                reason,
            } => (
                source_index,
                call,
                pi_core::json::parse_raw_value(b"{}").expect("static JSON is valid"),
                result,
                false,
                false,
                None,
                Some(reason),
            ),
            PreparedToolCall::InterruptedResult {
                source_index,
                call,
                args,
                result,
            } => (source_index, call, args, result, true, true, None, None),
            PreparedToolCall::Ready {
                source_index,
                call,
                tool,
                context,
                args,
                lifetime,
                intent_recorded,
            } => {
                if signal.is_aborted() {
                    lifetime.close();
                    let mut aborted_result = failed_tool_result("Operation aborted");
                    aborted_result.usage = lifetime.settle().await.map(Box::new);
                    drop(lifetime);
                    (
                        source_index,
                        call,
                        args,
                        aborted_result,
                        true,
                        true,
                        Some((0, now_ms())),
                        None,
                    )
                } else if !intent_recorded
                    && self.parent_call_id.is_none()
                    && let Some(intent_sink) = &self.intent_sink
                    && let Err(error) = intent_sink
                        .record_tool_started(ToolExecutionIntent {
                            tool_index: source_index,
                            tool_call_id: call.id.clone(),
                            tool_name: call.name.clone(),
                            effective_args: Arc::clone(&args),
                            replay: tool.replay_policy(),
                        })
                        .await
                {
                    lifetime.settle().await;
                    return FinalizedToolCall {
                        source_index,
                        call,
                        result: failed_tool_result(format!(
                            "Failed to persist tool start intent: {error}"
                        )),
                        duration_ms: None,
                        finished_at_ms: now_ms(),
                        suspend: None,
                    };
                } else {
                    let (updates, mut update_receiver) = ToolUpdateSink::channel();
                    let started_at = Instant::now();
                    let call_id = call.id.clone();
                    let exec_args = args.clone();
                    let tool_ref = &tool;
                    let mut execution = Box::pin(pi_contract::catch_async_unwind(move || {
                        tool_ref.execute(context, call_id, exec_args, updates)
                    }));
                    let mut updates_open = true;
                    let mut interrupted = false;

                    let mut result = loop {
                        tokio::select! {
                            biased;
                            () = signal.wait() => {
                                interrupted = true;
                                break failed_tool_result("Operation aborted");
                            }
                            update = update_receiver.recv(), if updates_open => {
                                if let Some(update) = update {
                                    Self::emit_update(&events, signal, &call, update).await;
                                } else {
                                    // A tool may move/drop its sink before returning. A closed
                                    // biased branch must not starve the execution future.
                                    updates_open = false;
                                }
                            }
                            executed = &mut execution => {
                                break match executed {
                                    Ok(Ok(result)) => result,
                                    Ok(Err(error)) => failed_tool_result(error.to_string()),
                                    Err(panic_msg) => failed_tool_result(format!(
                                        "Tool {} panicked: {panic_msg}",
                                        call.name
                                    )),
                                };
                            }
                        }
                    };
                    // Match Pi's rounded execution-only duration: preparation and result
                    // hooks are outside it, as are updates drained after the tool settles.
                    let finished_at_ms = now_ms();
                    let duration_ms =
                        u64::try_from((started_at.elapsed().as_nanos() + 500_000) / 1_000_000)
                            .unwrap_or(u64::MAX);
                    // A cancelled compositor may own futures awaiting nested
                    // calls. Drop it first, then finish those tracked pipelines
                    // before the parent's result hook and terminal end event.
                    // When the compositor transferred ownership to a background
                    // task via `detach_nested_lifetime`, leave the lifetime open.
                    let detached = lifetime.is_detached();
                    if !detached {
                        lifetime.close();
                    }
                    drop(execution);
                    if !detached {
                        let nested_usage = lifetime.settle().await;
                        if interrupted {
                            result.usage = nested_usage.map(Box::new);
                        }
                    }
                    // Dropping the execution future closes its update sink. Drain
                    // updates accepted before settlement; sends after settlement fail
                    // and are ignored by ToolUpdateSink.
                    while let Ok(update) = update_receiver.try_recv() {
                        Self::emit_update(&events, signal, &call, update).await;
                    }
                    // Retained contexts and unawaited nested calls lose their
                    // capability as soon as the owning tool settles unless detached.
                    drop(lifetime);
                    (
                        source_index,
                        call,
                        args,
                        result,
                        true,
                        interrupted,
                        Some((duration_ms, finished_at_ms)),
                        None,
                    )
                }
            }
        };

        let (duration_ms, finished_at_ms) = execution_timing.map_or_else(
            || (None, now_ms()),
            |(duration_ms, finished_at_ms)| (Some(duration_ms), finished_at_ms),
        );

        if run_after_hook {
            result = self
                .plugins
                .tool_result(
                    run_id,
                    signal,
                    ToolResultEvent {
                        assistant_message: assistant.clone(),
                        tool_call: call.clone(),
                        validated_args: args,
                        result,
                        context: Arc::clone(context),
                        interrupted,
                        parent_tool_call_id: self.parent_call_id.clone(),
                    },
                )
                .await
                .unwrap_or_else(|error| {
                    failed_tool_result(format!(
                        "Extension failed while finalizing tool result: {error}"
                    ))
                });
        }

        FinalizedToolCall {
            source_index,
            call,
            result,
            duration_ms,
            finished_at_ms,
            suspend,
        }
    }

    async fn emit_update(
        events: &Arc<dyn AgentEventSink>,
        signal: &AbortSignal,
        call: &ToolCall,
        update: pi_core::ToolUpdate,
    ) {
        let partial_result = ToolResult {
            structured_content: None,
            content: update.content,
            details: update.details,
            usage: None,
            added_tool_names: None,
            is_error: false,
            terminate: false,
        };
        let _ = events
            .emit(
                AgentEvent::ToolExecutionUpdate {
                    tool_call_id: call.id.clone(),
                    tool_name: call.name.clone(),
                    args: call.arguments.clone(),
                    partial_result: Box::new(partial_result),
                },
                signal.clone(),
            )
            .await;
    }

    async fn emit_end(
        &self,
        finalized: &FinalizedToolCall,
        signal: &AbortSignal,
        events: Arc<dyn AgentEventSink>,
    ) -> Result<(), SchedulerError> {
        events
            .emit(
                AgentEvent::ToolExecutionEnd {
                    tool_call_id: finalized.call.id.clone(),
                    tool_name: finalized.call.name.clone(),
                    result: Box::new(finalized.result.clone()),
                    is_error: finalized.result.is_error,
                    duration_ms: finalized.duration_ms,
                },
                signal.clone(),
            )
            .await
            .map(|_| ())
            .map_err(|error| SchedulerError::Event(error.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use async_trait::async_trait;
    use pi_contract::{
        AgentPluginContext, Plugin, PluginError, RegisterContext, RegistriesBuilder, ToolCallEvent,
        ToolError, ToolResultEvent, ToolResultPatch,
    };
    use pi_core::{AbortHandle, ModelId, PluginId, ProviderId, StopReason, ToolSpec, Usage};
    use pi_test_support::{RawValueExt, raw_json};
    use serde_json::value::RawValue;

    use super::*;

    fn option_document_wire_eq(
        left: &Option<Arc<RawValue>>,
        right: &Option<Arc<RawValue>>,
    ) -> bool {
        match (left, right) {
            (Some(left), Some(right)) => left.wire_eq(right),
            (None, None) => true,
            _ => false,
        }
    }

    struct RecordingTool {
        name: &'static str,
        log: Arc<Mutex<Vec<String>>>,
        added_tool_names: Option<Vec<String>>,
    }

    #[async_trait]
    impl Tool for RecordingTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                output_schema: None,
                constrained_sampling: None,
                name: self.name.to_string(),
                label: self.name.to_string(),
                description: self.name.to_string(),
                parameters: raw_json(r#"{"type":"object"}"#),
                execution_mode: ToolExecutionMode::Parallel,
                prompt_snippet: None,
                prompt_guidelines: Vec::new(),
            }
        }

        async fn execute(
            &self,
            _context: ToolContext,
            tool_call_id: pi_core::ToolCallId,
            _input: Arc<RawValue>,
            _updates: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            self.log
                .lock()
                .unwrap()
                .push(format!("execute:{tool_call_id}"));
            let mut result = ToolResult::text(self.name);
            result.added_tool_names.clone_from(&self.added_tool_names);
            Ok(result)
        }
    }

    struct RecordingPlugin {
        tools: Vec<Arc<dyn Tool>>,
        log: Arc<Mutex<Vec<String>>>,
        patched_added_tool_names: Option<Vec<String>>,
        observed_contexts: Option<Arc<Mutex<Vec<Arc<AgentContext>>>>>,
    }

    struct DelayedTool {
        name: &'static str,
        delay: Duration,
        log: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl Tool for DelayedTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                output_schema: None,
                constrained_sampling: None,
                name: self.name.to_string(),
                label: self.name.to_string(),
                description: self.name.to_string(),
                parameters: raw_json(r#"{"type":"object"}"#),
                execution_mode: ToolExecutionMode::Parallel,
                prompt_snippet: None,
                prompt_guidelines: Vec::new(),
            }
        }

        async fn execute(
            &self,
            _context: ToolContext,
            tool_call_id: pi_core::ToolCallId,
            _input: Arc<RawValue>,
            _updates: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            tokio::time::sleep(self.delay).await;
            self.log
                .lock()
                .unwrap()
                .push(format!("execute:{tool_call_id}"));
            Ok(ToolResult::text(self.name))
        }
    }

    #[pi_contract::plugin]
    impl Plugin for RecordingPlugin {
        fn id(&self) -> PluginId {
            PluginId::new("recording")
        }

        fn register(&self, context: &mut RegisterContext<'_>) -> pi_contract::Result<()> {
            for tool in &self.tools {
                context.register_tool(Arc::clone(tool))?;
            }
            Ok(())
        }

        async fn tool_call(
            &self,
            _context: AgentPluginContext,
            event: ToolCallEvent,
        ) -> Result<pi_contract::ToolCallPatch, PluginError> {
            if let Some(observed) = &self.observed_contexts {
                observed.lock().unwrap().push(Arc::clone(&event.context));
            }
            self.log
                .lock()
                .unwrap()
                .push(format!("prepare:{}", event.tool_call.id));
            Ok(pi_contract::ToolCallPatch::default())
        }

        async fn tool_result(
            &self,
            _context: AgentPluginContext,
            event: ToolResultEvent,
        ) -> Result<ToolResultPatch, PluginError> {
            if let Some(observed) = &self.observed_contexts {
                observed.lock().unwrap().push(Arc::clone(&event.context));
            }
            self.log
                .lock()
                .unwrap()
                .push(format!("finalize:{}", event.tool_call.id));
            Ok(ToolResultPatch {
                added_tool_names: self.patched_added_tool_names.clone(),
                ..ToolResultPatch::default()
            })
        }
    }

    struct RecordingEvents {
        log: Arc<Mutex<Vec<String>>>,
        abort_after_result: Option<pi_core::AbortHandle>,
    }

    #[async_trait]
    impl AgentEventSink for RecordingEvents {
        async fn emit(
            &self,
            event: AgentEvent,
            _signal: AbortSignal,
        ) -> Result<AgentEvent, crate::EventError> {
            let entry = match &event {
                AgentEvent::ToolExecutionStart { tool_call_id, .. } => {
                    Some(format!("start:{tool_call_id}"))
                }
                AgentEvent::ToolExecutionEnd { tool_call_id, .. } => {
                    Some(format!("end:{tool_call_id}"))
                }
                AgentEvent::MessageStart {
                    message: Message::ToolResult(message),
                } => Some(format!("message_start:{}", message.tool_call_id)),
                AgentEvent::MessageEnd {
                    message: Message::ToolResult(message),
                } => {
                    if let Some(handle) = &self.abort_after_result {
                        handle.abort();
                    }
                    Some(format!("message_end:{}", message.tool_call_id))
                }
                _ => None,
            };
            if let Some(entry) = entry {
                self.log.lock().unwrap().push(entry);
            }
            Ok(event)
        }
    }

    pub(super) fn assistant() -> AssistantMessage {
        AssistantMessage {
            duration_ms: None,
            thinking_level: None,
            content: Vec::new(),
            api: "test".to_string(),
            provider: ProviderId::new("test"),
            model: ModelId::new("test"),
            provider_thinking_level: None,
            response_model: None,
            response_id: None,
            diagnostics: None,
            usage: Usage::default(),
            stop_reason: StopReason::ToolUse,
            error_message: None,
            deferred: None,
            raw_stop_reason: None,
            end_turn: None,
            timestamp_ms: 1,
        }
    }

    fn context() -> Arc<AgentContext> {
        Arc::new(AgentContext {
            system_prompt: "test system prompt".to_string(),
            messages: vec![Message::assistant(assistant())],
            active_tools: vec!["one".to_string(), "two".to_string()],
        })
    }

    fn scheduler(log: Arc<Mutex<Vec<String>>>) -> ToolScheduler {
        let tools: Vec<Arc<dyn Tool>> = vec![
            Arc::new(RecordingTool {
                name: "one",
                log: Arc::clone(&log),
                added_tool_names: None,
            }),
            Arc::new(RecordingTool {
                name: "two",
                log: Arc::clone(&log),
                added_tool_names: None,
            }),
        ];
        let plugins: Vec<Arc<dyn Plugin>> = vec![Arc::new(RecordingPlugin {
            tools,
            log: Arc::clone(&log),
            patched_added_tool_names: None,
            observed_contexts: None,
        })];
        let (plugins, registries) = RegistriesBuilder::new().register_plugins(plugins).unwrap();
        ToolScheduler::new(Arc::new(registries), Arc::new(plugins), 8)
    }

    #[tokio::test]
    async fn only_executed_tools_have_a_duration_in_result_messages() {
        struct Blocker;
        #[pi_contract::plugin]
        impl Plugin for Blocker {
            fn id(&self) -> PluginId {
                PluginId::new("duration-blocker")
            }
            async fn tool_call(
                &self,
                _: AgentPluginContext,
                event: ToolCallEvent,
            ) -> Result<pi_contract::ToolCallPatch, PluginError> {
                Ok(pi_contract::ToolCallPatch {
                    block: (event.tool_call.id.as_str() == "blocked").then(|| {
                        pi_contract::ToolCallBlock {
                            reason: "blocked by fixture".into(),
                            terminate: false,
                        }
                    }),
                    ..Default::default()
                })
            }
        }
        type RecordedEnd = (String, Option<u64>, Option<Arc<RawValue>>);
        #[derive(Default)]
        struct EndEvents(Mutex<Vec<RecordedEnd>>);
        #[async_trait]
        impl AgentEventSink for EndEvents {
            async fn emit(
                &self,
                event: AgentEvent,
                _: AbortSignal,
            ) -> Result<AgentEvent, crate::EventError> {
                if let AgentEvent::ToolExecutionEnd {
                    tool_call_id,
                    duration_ms,
                    result,
                    ..
                } = &event
                {
                    self.0.lock().unwrap().push((
                        tool_call_id.to_string(),
                        *duration_ms,
                        result.details.clone(),
                    ));
                }
                Ok(event)
            }
        }
        for mode in [ToolExecutionMode::Sequential, ToolExecutionMode::Parallel] {
            let (plugins, registries) = RegistriesBuilder::new()
                .register_plugins(vec![
                    Arc::new(pi_test_support::TestToolsPlugin::new()),
                    Arc::new(Blocker),
                ])
                .unwrap();
            let scheduler = ToolScheduler::new(Arc::new(registries), Arc::new(plugins), 8);
            let mut context = Arc::unwrap_or_clone(context());
            context.active_tools = vec!["echo".into(), "fail".into()];
            let context = Arc::new(context);
            let events = Arc::new(EndEvents::default());
            let (_abort, signal) = AbortHandle::new();
            let result = scheduler
                .execute_batch(
                    &RunId::new("durations"),
                    &assistant(),
                    context.clone(),
                    vec![
                        ToolCall::new("success", "echo", raw_json(r#"{"text":"ok"}"#)),
                        ToolCall::new("throws", "fail", raw_json("{}")),
                        ToolCall::new("missing", "missing", raw_json("{}")),
                        ToolCall::new("invalid", "echo", raw_json("null")),
                        ToolCall::new("blocked", "echo", raw_json("{}")),
                    ],
                    mode,
                    signal,
                    events.clone(),
                )
                .await
                .unwrap();
            let durations: Vec<_> = result
                .messages
                .iter()
                .map(|message| message.duration_ms.is_some())
                .collect();
            assert_eq!(durations, [true, true, false, false, false]);
            assert!(
                result.messages[0].details.is_none(),
                "tool-owned absence is unchanged"
            );
            for message in &result.messages[1..] {
                assert!(
                    message
                        .details
                        .as_ref()
                        .is_some_and(|details| details.wire_eq(&raw_json("{}"))),
                    "scheduler-generated error {} has Pi's empty details",
                    message.tool_call_id
                );
            }
            {
                let ends = events.0.lock().unwrap();
                assert_eq!(ends.len(), result.messages.len());
                for message in &result.messages {
                    let (_, duration, details) = ends
                        .iter()
                        .find(|(id, _, _)| id == message.tool_call_id.as_str())
                        .unwrap();
                    assert_eq!(*duration, message.duration_ms);
                    assert!(option_document_wire_eq(details, &message.details));
                }
            }
            let (abort, signal) = AbortHandle::new();
            abort.abort();
            let cancelled = scheduler
                .execute_batch(
                    &RunId::new("cancelled"),
                    &assistant(),
                    context,
                    vec![ToolCall::new("cancelled", "echo", raw_json("{}"))],
                    mode,
                    signal,
                    events,
                )
                .await
                .unwrap();
            assert_eq!(cancelled.messages.len(), 1);
            assert_eq!(cancelled.messages[0].duration_ms, None);
            assert!(
                cancelled.messages[0]
                    .details
                    .as_ref()
                    .is_some_and(|details| details.wire_eq(&raw_json("{}")))
            );
        }
    }

    #[tokio::test]
    async fn parallel_tool_result_timestamps_track_individual_completions() {
        #[derive(Default)]
        struct EndEvents(Mutex<Vec<(ToolCallId, i64)>>);

        #[async_trait]
        impl AgentEventSink for EndEvents {
            async fn emit(
                &self,
                event: AgentEvent,
                _: AbortSignal,
            ) -> Result<AgentEvent, crate::EventError> {
                if let AgentEvent::ToolExecutionEnd { tool_call_id, .. } = &event {
                    self.0
                        .lock()
                        .unwrap()
                        .push((tool_call_id.clone(), pi_core::time::unix_timestamp_ms()));
                    // The next immediate tool future won't be polled until this
                    // callback returns. Separate the two completions on the wall clock.
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
                Ok(event)
            }
        }

        let scheduler = scheduler(Arc::default());
        let (_abort, signal) = AbortHandle::new();
        let events = Arc::new(EndEvents::default());
        let before = pi_core::time::unix_timestamp_ms();
        let result = scheduler
            .execute_batch(
                &RunId::new("tool-timestamps"),
                &assistant(),
                context(),
                vec![
                    ToolCall::new("first", "one", raw_json("{}")),
                    ToolCall::new("second", "two", raw_json("{}")),
                ],
                ToolExecutionMode::Parallel,
                signal,
                events.clone(),
            )
            .await
            .unwrap();

        let ends = events.0.lock().unwrap();
        assert_eq!(ends.len(), 2);
        let timestamp = |id: &ToolCallId| {
            result
                .messages
                .iter()
                .find(|msg| &msg.tool_call_id == id)
                .unwrap()
                .timestamp_ms
        };
        let (first, first_end) = &ends[0];
        let (second, second_end) = &ends[1];
        assert!((before..=*first_end).contains(&timestamp(first)));
        assert!((*first_end + 1..=*second_end).contains(&timestamp(second)));
    }

    #[tokio::test]
    async fn sequential_calls_complete_the_full_lifecycle_before_starting_the_next() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let scheduler = scheduler(Arc::clone(&log));
        let (_abort, signal) = AbortHandle::new();
        let events: Arc<dyn AgentEventSink> = Arc::new(RecordingEvents {
            log: Arc::clone(&log),
            abort_after_result: None,
        });

        scheduler
            .execute_batch(
                &RunId::new("run"),
                &assistant(),
                context(),
                vec![
                    ToolCall::new("call-1", "one", raw_json("{}")),
                    ToolCall::new("call-2", "two", raw_json("{}")),
                ],
                ToolExecutionMode::Sequential,
                signal,
                events,
            )
            .await
            .unwrap();

        assert_eq!(
            *log.lock().unwrap(),
            [
                "start:call-1",
                "prepare:call-1",
                "execute:call-1",
                "finalize:call-1",
                "end:call-1",
                "message_start:call-1",
                "message_end:call-1",
                "start:call-2",
                "prepare:call-2",
                "execute:call-2",
                "finalize:call-2",
                "end:call-2",
                "message_start:call-2",
                "message_end:call-2",
            ]
        );
    }

    #[tokio::test]
    async fn sequential_abort_after_a_result_does_not_start_remaining_calls() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let scheduler = scheduler(Arc::clone(&log));
        let (abort, signal) = AbortHandle::new();
        let events: Arc<dyn AgentEventSink> = Arc::new(RecordingEvents {
            log: Arc::clone(&log),
            abort_after_result: Some(abort),
        });

        let outcome = scheduler
            .execute_batch(
                &RunId::new("run"),
                &assistant(),
                context(),
                vec![
                    ToolCall::new("call-1", "one", raw_json("{}")),
                    ToolCall::new("call-2", "two", raw_json("{}")),
                ],
                ToolExecutionMode::Sequential,
                signal,
                events,
            )
            .await
            .unwrap();

        assert_eq!(outcome.messages.len(), 1);
        assert!(
            log.lock()
                .unwrap()
                .iter()
                .all(|entry| !entry.ends_with("call-2"))
        );
    }

    #[tokio::test]
    async fn added_tool_names_and_agent_context_flow_through_result_hooks() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let observed_contexts = Arc::new(Mutex::new(Vec::new()));
        let tools: Vec<Arc<dyn Tool>> = vec![Arc::new(RecordingTool {
            name: "one",
            log: Arc::clone(&log),
            added_tool_names: Some(vec!["from-tool".to_string()]),
        })];
        let plugins: Vec<Arc<dyn Plugin>> = vec![Arc::new(RecordingPlugin {
            tools,
            log: Arc::clone(&log),
            patched_added_tool_names: Some(vec![
                "dynamic-one".to_string(),
                "dynamic-two".to_string(),
            ]),
            observed_contexts: Some(Arc::clone(&observed_contexts)),
        })];
        let (plugins, registries) = RegistriesBuilder::new().register_plugins(plugins).unwrap();
        let scheduler = ToolScheduler::new(Arc::new(registries), Arc::new(plugins), 8);
        let (_abort, signal) = AbortHandle::new();
        let events: Arc<dyn AgentEventSink> = Arc::new(RecordingEvents {
            log,
            abort_after_result: None,
        });

        let agent_context = context();
        let outcome = scheduler
            .execute_batch(
                &RunId::new("run"),
                &assistant(),
                Arc::clone(&agent_context),
                vec![ToolCall::new("call-1", "one", raw_json("{}"))],
                ToolExecutionMode::Sequential,
                signal,
                events,
            )
            .await
            .unwrap();

        assert_eq!(
            outcome.messages[0].added_tool_names.as_deref(),
            Some(["dynamic-one".to_string(), "dynamic-two".to_string()].as_slice())
        );
        let observed_contexts = observed_contexts.lock().unwrap();
        assert_eq!(observed_contexts.len(), 2);
        assert!(Arc::ptr_eq(&observed_contexts[0], &agent_context));
        assert!(Arc::ptr_eq(&observed_contexts[1], &agent_context));
        assert_eq!(observed_contexts[0].system_prompt, "test system prompt");
        assert!(observed_contexts[0].messages.last().unwrap().is_assistant());
        assert_eq!(observed_contexts[0].active_tools, ["one", "two"]);
    }

    #[tokio::test]
    async fn parallel_calls_end_in_completion_order_and_emit_results_in_source_order() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let tools: Vec<Arc<dyn Tool>> = vec![
            Arc::new(DelayedTool {
                name: "one",
                delay: Duration::from_millis(30),
                log: Arc::clone(&log),
            }),
            Arc::new(DelayedTool {
                name: "two",
                delay: Duration::from_millis(1),
                log: Arc::clone(&log),
            }),
        ];
        let plugins: Vec<Arc<dyn Plugin>> = vec![Arc::new(RecordingPlugin {
            tools,
            log: Arc::clone(&log),
            patched_added_tool_names: None,
            observed_contexts: None,
        })];
        let (plugins, registries) = RegistriesBuilder::new().register_plugins(plugins).unwrap();
        let scheduler = ToolScheduler::new(Arc::new(registries), Arc::new(plugins), 8);
        let (_abort, signal) = AbortHandle::new();
        let events: Arc<dyn AgentEventSink> = Arc::new(RecordingEvents {
            log: Arc::clone(&log),
            abort_after_result: None,
        });

        let outcome = scheduler
            .execute_batch(
                &RunId::new("run"),
                &assistant(),
                context(),
                vec![
                    ToolCall::new("call-1", "one", raw_json("{}")),
                    ToolCall::new("call-2", "two", raw_json("{}")),
                ],
                ToolExecutionMode::Parallel,
                signal,
                events,
            )
            .await
            .unwrap();

        assert_eq!(outcome.messages[0].tool_call_id.as_str(), "call-1");
        assert_eq!(outcome.messages[1].tool_call_id.as_str(), "call-2");
        assert_eq!(
            *log.lock().unwrap(),
            [
                "start:call-1",
                "prepare:call-1",
                "start:call-2",
                "prepare:call-2",
                "execute:call-2",
                "finalize:call-2",
                "end:call-2",
                "execute:call-1",
                "finalize:call-1",
                "end:call-1",
                "message_start:call-1",
                "message_end:call-1",
                "message_start:call-2",
                "message_end:call-2",
            ]
        );
    }

    /// Records whether each `tool_result` hook saw an interrupted call.
    struct InterruptProbe {
        tool: Arc<dyn Tool>,
        seen: Arc<Mutex<Vec<(String, bool)>>>,
    }

    #[pi_contract::plugin]
    impl Plugin for InterruptProbe {
        fn id(&self) -> PluginId {
            PluginId::new("interrupt-probe")
        }

        fn register(&self, context: &mut RegisterContext<'_>) -> pi_contract::Result<()> {
            context.register_tool(Arc::clone(&self.tool))
        }

        async fn tool_result(
            &self,
            _context: AgentPluginContext,
            event: ToolResultEvent,
        ) -> Result<ToolResultPatch, PluginError> {
            self.seen
                .lock()
                .unwrap()
                .push((event.tool_call.id.to_string(), event.interrupted));
            Ok(ToolResultPatch::default())
        }
    }

    fn probe_scheduler(
        tool: Arc<dyn Tool>,
        seen: &Arc<Mutex<Vec<(String, bool)>>>,
    ) -> ToolScheduler {
        let plugins: Vec<Arc<dyn Plugin>> = vec![Arc::new(InterruptProbe {
            tool,
            seen: Arc::clone(seen),
        })];
        let (plugins, registries) = RegistriesBuilder::new().register_plugins(plugins).unwrap();
        ToolScheduler::new(Arc::new(registries), Arc::new(plugins), 8)
    }

    #[tokio::test]
    async fn result_hooks_see_a_typed_interruption_marker() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let scheduler = probe_scheduler(
            Arc::new(DelayedTool {
                name: "slow",
                delay: Duration::from_secs(30),
                log: Arc::new(Mutex::new(Vec::new())),
            }),
            &seen,
        );
        let (abort, signal) = AbortHandle::new();
        let events: Arc<dyn AgentEventSink> = Arc::new(RecordingEvents {
            log: Arc::new(Mutex::new(Vec::new())),
            abort_after_result: None,
        });
        let run_id = RunId::new("run");
        let assistant = assistant();
        let batch = scheduler.execute_batch(
            &run_id,
            &assistant,
            context(),
            vec![ToolCall::new("call-1", "slow", raw_json("{}"))],
            ToolExecutionMode::Sequential,
            signal,
            events,
        );
        tokio::pin!(batch);
        tokio::select! {
            _ = &mut batch => panic!("the slow tool finished before the abort"),
            () = tokio::time::sleep(Duration::from_millis(20)) => abort.abort(),
        }
        batch.await.unwrap();

        assert_eq!(*seen.lock().unwrap(), [("call-1".to_string(), true)]);
    }

    #[tokio::test]
    async fn a_tool_whose_text_says_operation_aborted_is_not_interrupted() {
        struct AbortTextTool(Option<Arc<RawValue>>);

        #[async_trait]
        impl Tool for AbortTextTool {
            fn spec(&self) -> ToolSpec {
                ToolSpec {
                    output_schema: None,
                    constrained_sampling: None,
                    name: "abort-text".to_string(),
                    label: "abort-text".to_string(),
                    description: "abort-text".to_string(),
                    parameters: raw_json(r#"{"type":"object"}"#),
                    execution_mode: ToolExecutionMode::Sequential,
                    prompt_snippet: None,
                    prompt_guidelines: Vec::new(),
                }
            }

            async fn execute(
                &self,
                _context: ToolContext,
                _tool_call_id: pi_core::ToolCallId,
                _input: Arc<RawValue>,
                _updates: ToolUpdateSink,
            ) -> Result<ToolResult, ToolError> {
                let mut result = ToolResult::error("Operation aborted");
                result.details = self.0.clone();
                Ok(result)
            }
        }

        for details in [None, Some(raw_json("null")), Some(raw_json("{}"))] {
            let seen = Arc::new(Mutex::new(Vec::new()));
            let scheduler = probe_scheduler(Arc::new(AbortTextTool(details.clone())), &seen);
            let (_abort, signal) = AbortHandle::new();
            let events: Arc<dyn AgentEventSink> = Arc::new(RecordingEvents {
                log: Arc::new(Mutex::new(Vec::new())),
                abort_after_result: None,
            });
            let outcome = scheduler
                .execute_batch(
                    &RunId::new("run"),
                    &assistant(),
                    context(),
                    vec![ToolCall::new("call-1", "abort-text", raw_json("{}"))],
                    ToolExecutionMode::Sequential,
                    signal,
                    events,
                )
                .await
                .unwrap();

            assert!(
                option_document_wire_eq(&outcome.messages[0].details, &details),
                "tool-returned details stay untouched"
            );
            assert_eq!(*seen.lock().unwrap(), [("call-1".to_string(), false)]);
        }
    }

    #[tokio::test]
    async fn panicking_tools_convert_to_error_results_without_dropping_tool_pairing() {
        struct PanickingTool {
            name: &'static str,
            stage: &'static str,
        }

        #[async_trait]
        impl Tool for PanickingTool {
            fn spec(&self) -> ToolSpec {
                ToolSpec {
                    output_schema: None,
                    constrained_sampling: None,
                    name: self.name.to_string(),
                    label: self.name.to_string(),
                    description: self.name.to_string(),
                    parameters: raw_json(r#"{"type":"object"}"#),
                    execution_mode: ToolExecutionMode::Parallel,
                    prompt_snippet: None,
                    prompt_guidelines: Vec::new(),
                }
            }

            async fn prepare_arguments(
                &self,
                _context: &ToolContext,
                input: Arc<RawValue>,
            ) -> Result<Arc<RawValue>, ToolError> {
                if self.stage == "prepare" {
                    tokio::task::yield_now().await;
                    panic!("prepare panic");
                }
                Ok(input)
            }

            fn validate_arguments(&self, _input: &Arc<RawValue>) -> Result<(), ToolError> {
                if self.stage == "validate" {
                    panic!("validate panic");
                }
                Ok(())
            }

            async fn execute(
                &self,
                _context: ToolContext,
                _tool_call_id: pi_core::ToolCallId,
                _input: Arc<RawValue>,
                _updates: ToolUpdateSink,
            ) -> Result<ToolResult, ToolError> {
                if self.stage == "execute" {
                    tokio::task::yield_now().await;
                    panic!("execute panic");
                }
                Ok(ToolResult::text("healthy ok"))
            }
        }

        let mut builder = pi_contract::RegistriesBuilder::default();
        let owner = pi_core::PluginId::new("test");
        for (name, stage) in [
            ("panic-prepare", "prepare"),
            ("panic-validate", "validate"),
            ("panic-execute", "execute"),
            ("healthy", "ok"),
        ] {
            builder
                .register_tool(owner.clone(), Arc::new(PanickingTool { name, stage }))
                .unwrap();
        }
        let registries = Arc::new(builder.freeze());
        let plugins = Arc::new(PluginDriver::new(Vec::new()).unwrap());
        let scheduler = ToolScheduler::new(registries, plugins, 4);
        let mut ctx = (*context()).clone();
        ctx.active_tools = vec![
            "panic-prepare".to_string(),
            "panic-validate".to_string(),
            "panic-execute".to_string(),
            "healthy".to_string(),
        ];
        let (_abort, signal) = AbortHandle::new();
        let events: Arc<dyn AgentEventSink> = Arc::new(RecordingEvents {
            log: Arc::new(Mutex::new(Vec::new())),
            abort_after_result: None,
        });
        let outcome = scheduler
            .execute_batch(
                &RunId::new("run-panic"),
                &assistant(),
                Arc::new(ctx),
                vec![
                    ToolCall::new("c1", "panic-prepare", raw_json("{}")),
                    ToolCall::new("c2", "panic-validate", raw_json("{}")),
                    ToolCall::new("c3", "panic-execute", raw_json("{}")),
                    ToolCall::new("c4", "healthy", raw_json("{}")),
                ],
                ToolExecutionMode::Parallel,
                signal,
                events,
            )
            .await
            .unwrap();

        assert_eq!(outcome.messages.len(), 4);
        assert!(outcome.messages[0].is_error);
        assert!(format!("{:?}", outcome.messages[0].content).contains("prepare panic"));
        assert!(outcome.messages[1].is_error);
        assert!(format!("{:?}", outcome.messages[1].content).contains("validate panic"));
        assert!(outcome.messages[2].is_error);
        assert!(format!("{:?}", outcome.messages[2].content).contains("execute panic"));
        assert!(!outcome.messages[3].is_error);
        assert_eq!(
            outcome
                .messages
                .iter()
                .map(|m| m.tool_call_id.as_str())
                .collect::<Vec<_>>(),
            vec!["c1", "c2", "c3", "c4"]
        );
    }

    #[tokio::test]
    async fn async_tool_intent_sink_completes_before_tool_execution_begins() {
        struct GatedIntentSink {
            log: Arc<Mutex<Vec<String>>>,
            entered_tx: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
            release_rx: Mutex<Option<tokio::sync::oneshot::Receiver<Result<String, String>>>>,
        }

        #[async_trait]
        impl ToolIntentSink for GatedIntentSink {
            async fn record_tool_started(
                &self,
                intent: ToolExecutionIntent,
            ) -> Result<String, String> {
                self.log
                    .lock()
                    .unwrap()
                    .push(format!("intent_start:{}", intent.tool_call_id));
                if let Some(tx) = self.entered_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                let rx = self
                    .release_rx
                    .lock()
                    .unwrap()
                    .take()
                    .expect("release gate present");
                let result = rx.await.expect("release gate resolved");
                self.log
                    .lock()
                    .unwrap()
                    .push(format!("intent_done:{}", intent.tool_call_id));
                result
            }
        }

        // 1. Success path: tool execution waits until the async intent sink resolves.
        let log = Arc::new(Mutex::new(Vec::new()));
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let sink: Arc<dyn ToolIntentSink> = Arc::new(GatedIntentSink {
            log: Arc::clone(&log),
            entered_tx: Mutex::new(Some(entered_tx)),
            release_rx: Mutex::new(Some(release_rx)),
        });

        let ok_scheduler = scheduler(Arc::clone(&log)).with_intent_sink(Some(sink));
        let (_abort, signal) = AbortHandle::new();
        let events: Arc<dyn AgentEventSink> = Arc::new(RecordingEvents {
            log: Arc::clone(&log),
            abort_after_result: None,
        });

        let batch = tokio::spawn(async move {
            ok_scheduler
                .execute_batch(
                    &RunId::new("run-intent"),
                    &assistant(),
                    context(),
                    vec![ToolCall::new("call-1", "one", raw_json("{}"))],
                    ToolExecutionMode::Sequential,
                    signal,
                    events,
                )
                .await
                .unwrap()
        });

        entered_rx.await.unwrap();
        // Yield a few times to prove tool execution cannot run while intent persistence is pending.
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        assert!(
            !log.lock()
                .unwrap()
                .iter()
                .any(|entry| entry == "execute:call-1"),
            "tool must not execute before async ToolIntentSink finishes"
        );

        release_tx.send(Ok("intent-entry-1".to_string())).unwrap();
        let outcome = batch.await.unwrap();
        assert_eq!(outcome.messages.len(), 1);
        assert!(!outcome.messages[0].is_error);

        {
            let recorded = log.lock().unwrap();
            let intent_start = recorded
                .iter()
                .position(|entry| entry == "intent_start:call-1")
                .unwrap();
            let intent_done = recorded
                .iter()
                .position(|entry| entry == "intent_done:call-1")
                .unwrap();
            let execute = recorded
                .iter()
                .position(|entry| entry == "execute:call-1")
                .unwrap();
            assert!(intent_start < intent_done);
            assert!(intent_done < execute);
        }

        // 2. Failure path: async intent persistence error prevents tool execution.
        let fail_log = Arc::new(Mutex::new(Vec::new()));
        let (fail_entered_tx, fail_entered_rx) = tokio::sync::oneshot::channel();
        let (fail_release_tx, fail_release_rx) = tokio::sync::oneshot::channel();
        let fail_sink: Arc<dyn ToolIntentSink> = Arc::new(GatedIntentSink {
            log: Arc::clone(&fail_log),
            entered_tx: Mutex::new(Some(fail_entered_tx)),
            release_rx: Mutex::new(Some(fail_release_rx)),
        });
        let fail_scheduler = scheduler(Arc::clone(&fail_log)).with_intent_sink(Some(fail_sink));
        let (_abort, signal) = AbortHandle::new();
        let events: Arc<dyn AgentEventSink> = Arc::new(RecordingEvents {
            log: Arc::clone(&fail_log),
            abort_after_result: None,
        });
        let fail_batch = tokio::spawn(async move {
            fail_scheduler
                .execute_batch(
                    &RunId::new("run-intent-fail"),
                    &assistant(),
                    context(),
                    vec![ToolCall::new("call-2", "one", raw_json("{}"))],
                    ToolExecutionMode::Sequential,
                    signal,
                    events,
                )
                .await
                .unwrap()
        });
        fail_entered_rx.await.unwrap();
        fail_release_tx
            .send(Err("journal unavailable".to_string()))
            .unwrap();
        let fail_outcome = fail_batch.await.unwrap();
        assert_eq!(fail_outcome.messages.len(), 1);
        assert!(fail_outcome.messages[0].is_error);
        assert!(
            format!("{:?}", fail_outcome.messages[0].content)
                .contains("Failed to persist tool start intent: journal unavailable")
        );
        assert!(
            !fail_log
                .lock()
                .unwrap()
                .iter()
                .any(|entry| entry == "execute:call-2")
        );
    }

    #[tokio::test]
    async fn parallel_initial_wave_records_tool_intents_in_one_batch() {
        struct RecordingIntentSink {
            batches: Mutex<Vec<Vec<String>>>,
            singles: Mutex<Vec<String>>,
            fail_batch: bool,
        }

        #[async_trait]
        impl ToolIntentSink for RecordingIntentSink {
            async fn record_tool_started(
                &self,
                intent: ToolExecutionIntent,
            ) -> Result<String, String> {
                self.singles
                    .lock()
                    .unwrap()
                    .push(intent.tool_call_id.to_string());
                Ok(format!("single-{}", intent.tool_call_id))
            }

            async fn record_tool_batch_started(
                &self,
                intents: Vec<ToolExecutionIntent>,
            ) -> Result<Vec<String>, String> {
                let ids: Vec<String> = intents
                    .iter()
                    .map(|intent| intent.tool_call_id.to_string())
                    .collect();
                self.batches.lock().unwrap().push(ids.clone());
                if self.fail_batch {
                    return Err("batch journal write failed".to_string());
                }
                Ok(ids.into_iter().map(|id| format!("batch-{id}")).collect())
            }
        }

        // 1. 4 parallel tools with max_parallel_tools=8 -> single batch of 4, zero single calls.
        let log = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::new(RecordingIntentSink {
            batches: Mutex::new(Vec::new()),
            singles: Mutex::new(Vec::new()),
            fail_batch: false,
        });
        let sched = scheduler(Arc::clone(&log))
            .with_intent_sink(Some(Arc::clone(&sink) as Arc<dyn ToolIntentSink>));
        let (_abort, signal) = AbortHandle::new();
        let events: Arc<dyn AgentEventSink> = Arc::new(RecordingEvents {
            log: Arc::clone(&log),
            abort_after_result: None,
        });
        let outcome = sched
            .execute_batch(
                &RunId::new("run-batch-4"),
                &assistant(),
                context(),
                vec![
                    ToolCall::new("c0", "one", raw_json("{}")),
                    ToolCall::new("c1", "two", raw_json("{}")),
                    ToolCall::new("c2", "one", raw_json("{}")),
                    ToolCall::new("c3", "two", raw_json("{}")),
                ],
                ToolExecutionMode::Parallel,
                signal,
                events,
            )
            .await
            .unwrap();
        assert_eq!(outcome.messages.len(), 4);
        assert!(outcome.messages.iter().all(|m| !m.is_error));
        assert_eq!(
            *sink.batches.lock().unwrap(),
            vec![vec!["c0", "c1", "c2", "c3"]]
        );
        assert!(sink.singles.lock().unwrap().is_empty());

        // 2. Batch persistence failure prevents every tool in that wave from executing.
        let fail_log = Arc::new(Mutex::new(Vec::new()));
        let fail_sink = Arc::new(RecordingIntentSink {
            batches: Mutex::new(Vec::new()),
            singles: Mutex::new(Vec::new()),
            fail_batch: true,
        });
        let fail_sched = scheduler(Arc::clone(&fail_log))
            .with_intent_sink(Some(Arc::clone(&fail_sink) as Arc<dyn ToolIntentSink>));
        let (_abort, signal) = AbortHandle::new();
        let events: Arc<dyn AgentEventSink> = Arc::new(RecordingEvents {
            log: Arc::clone(&fail_log),
            abort_after_result: None,
        });
        let fail_outcome = fail_sched
            .execute_batch(
                &RunId::new("run-batch-fail"),
                &assistant(),
                context(),
                vec![
                    ToolCall::new("f0", "one", raw_json("{}")),
                    ToolCall::new("f1", "two", raw_json("{}")),
                ],
                ToolExecutionMode::Parallel,
                signal,
                events,
            )
            .await
            .unwrap();
        assert_eq!(fail_outcome.messages.len(), 2);
        assert!(fail_outcome.messages.iter().all(|m| m.is_error));
        assert!(fail_outcome.messages.iter().all(|m| {
            format!("{:?}", m.content)
                .contains("Failed to persist tool start intent: batch journal write failed")
        }));
        assert!(
            !fail_log
                .lock()
                .unwrap()
                .iter()
                .any(|entry| entry.starts_with("execute:"))
        );
    }

    #[tokio::test]
    async fn parallel_wave_respects_max_parallel_tools_and_skips_overflow_on_abort() {
        struct AbortingTool {
            abort: AbortHandle,
            log: Arc<Mutex<Vec<String>>>,
        }

        #[async_trait]
        impl Tool for AbortingTool {
            fn spec(&self) -> ToolSpec {
                ToolSpec {
                    output_schema: None,
                    constrained_sampling: None,
                    name: "aborting".to_string(),
                    label: "aborting".to_string(),
                    description: "aborting".to_string(),
                    parameters: raw_json(r#"{"type":"object"}"#),
                    execution_mode: ToolExecutionMode::Parallel,
                    prompt_snippet: None,
                    prompt_guidelines: Vec::new(),
                }
            }

            async fn execute(
                &self,
                _context: ToolContext,
                tool_call_id: pi_core::ToolCallId,
                _input: Arc<RawValue>,
                _updates: ToolUpdateSink,
            ) -> Result<ToolResult, ToolError> {
                self.log
                    .lock()
                    .unwrap()
                    .push(format!("execute:{tool_call_id}"));
                self.abort.abort();
                Ok(ToolResult::text("done"))
            }
        }

        struct CountingSink {
            batches: Mutex<Vec<Vec<String>>>,
            singles: Mutex<Vec<String>>,
        }

        #[async_trait]
        impl ToolIntentSink for CountingSink {
            async fn record_tool_started(
                &self,
                intent: ToolExecutionIntent,
            ) -> Result<String, String> {
                self.singles
                    .lock()
                    .unwrap()
                    .push(intent.tool_call_id.to_string());
                Ok(format!("single-{}", intent.tool_call_id))
            }

            async fn record_tool_batch_started(
                &self,
                intents: Vec<ToolExecutionIntent>,
            ) -> Result<Vec<String>, String> {
                let ids: Vec<String> = intents
                    .iter()
                    .map(|intent| intent.tool_call_id.to_string())
                    .collect();
                self.batches.lock().unwrap().push(ids.clone());
                Ok(ids.into_iter().map(|id| format!("batch-{id}")).collect())
            }
        }

        let log = Arc::new(Mutex::new(Vec::new()));
        let (abort, signal) = AbortHandle::new();
        let tools: Vec<Arc<dyn Tool>> = vec![Arc::new(AbortingTool {
            abort,
            log: Arc::clone(&log),
        })];
        let plugins: Vec<Arc<dyn Plugin>> = vec![Arc::new(RecordingPlugin {
            tools,
            log: Arc::clone(&log),
            patched_added_tool_names: None,
            observed_contexts: None,
        })];
        let (plugins, registries) = RegistriesBuilder::new().register_plugins(plugins).unwrap();
        let sink = Arc::new(CountingSink {
            batches: Mutex::new(Vec::new()),
            singles: Mutex::new(Vec::new()),
        });
        let sched = ToolScheduler::new(Arc::new(registries), Arc::new(plugins), 2)
            .with_intent_sink(Some(Arc::clone(&sink) as Arc<dyn ToolIntentSink>));
        let events: Arc<dyn AgentEventSink> = Arc::new(RecordingEvents {
            log: Arc::clone(&log),
            abort_after_result: None,
        });
        let ctx = Arc::new(AgentContext {
            active_tools: vec!["aborting".to_string()],
            ..(*context()).clone()
        });

        let outcome = sched
            .execute_batch(
                &RunId::new("run-wave-cap"),
                &assistant(),
                ctx,
                vec![
                    ToolCall::new("w0", "aborting", raw_json("{}")),
                    ToolCall::new("w1", "aborting", raw_json("{}")),
                    ToolCall::new("w2", "aborting", raw_json("{}")),
                    ToolCall::new("w3", "aborting", raw_json("{}")),
                ],
                ToolExecutionMode::Parallel,
                signal,
                events,
            )
            .await
            .unwrap();
        assert_eq!(outcome.messages.len(), 4);
        // Only the initial wave of 2 was batch-recorded; w2/w3 were aborted before starting.
        assert_eq!(*sink.batches.lock().unwrap(), vec![vec!["w0", "w1"]]);
        assert!(sink.singles.lock().unwrap().is_empty());
        assert!(outcome.messages[2].is_error);
        assert!(outcome.messages[3].is_error);
    }
}
