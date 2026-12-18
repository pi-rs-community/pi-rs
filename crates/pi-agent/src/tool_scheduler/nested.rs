use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use pi_core::{
    AbortHandle, AbortSignal, AgentContext, AgentEvent, AssistantMessage, DetachSignal,
    Environment, RunId, ToolCall, ToolCallId, ToolExecutionMode, ToolResult, Usage,
};
use pi_plugin::{
    ContextParts, DetachedNestedGuard, FrozenRegistries, LazyToolCatalog, NestedToolExecutor,
    NestedToolResult, PluginDriver, ToolError,
};
use serde_json::value::RawValue;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinSet;

use super::{LiveTargetError, LiveTargetResolver, ToolScheduler};
use crate::{AgentEventSink, EventError};

struct InvocationLifetimeInner {
    handle: AbortHandle,
    signal: AbortSignal,
    tasks: Mutex<InvocationTasks>,
    detached: AtomicBool,
}

impl InvocationLifetimeInner {
    fn close(&self) {
        let mut tasks = self
            .tasks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        tasks.closed = true;
        self.handle.abort();
    }

    async fn settle(&self) -> Option<Usage> {
        let mut running = {
            let mut tasks = self
                .tasks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            tasks.closed = true;
            self.handle.abort();
            std::mem::take(&mut tasks.running)
        };
        let completed = tokio::time::timeout(CLEANUP_TIMEOUT, async {
            while running.join_next().await.is_some() {}
        })
        .await;
        if completed.is_err() {
            running.shutdown().await;
        }
        self.tasks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .usage
            .clone()
    }

    fn abort_all_sync(&self) {
        self.handle.abort();
        if let Ok(mut tasks) = self.tasks.lock() {
            tasks.closed = true;
            tasks.running.abort_all();
        }
    }
}

/// Only the invocation owner can keep task admission open. A retained executor
/// cannot keep an invocation alive after preparation/execution settles unless
/// ownership was explicitly transferred via `detach_for_background`.
pub(super) struct InvocationLifetime {
    inner: Arc<InvocationLifetimeInner>,
}

const CLEANUP_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Default)]
struct InvocationTasks {
    running: JoinSet<()>,
    closed: bool,
    usage: Option<Usage>,
}

impl InvocationLifetime {
    pub(super) fn new() -> Self {
        let (handle, signal) = AbortHandle::new();
        Self {
            inner: Arc::new(InvocationLifetimeInner {
                handle,
                signal,
                tasks: Mutex::default(),
                detached: AtomicBool::new(false),
            }),
        }
    }

    pub(super) fn signal(&self) -> AbortSignal {
        self.inner.signal.clone()
    }

    pub(super) fn is_detached(&self) -> bool {
        self.inner.detached.load(Ordering::Acquire)
    }

    pub(super) fn close(&self) {
        self.inner.close();
    }

    /// Close admission before cancellation, then let started calls report
    /// interruption through the ordinary result hooks. A stuck async hook is
    /// aborted after the fixed cleanup window; no task is detached.
    pub(super) async fn settle(&self) -> Option<Usage> {
        self.inner.settle().await
    }
}

impl Drop for InvocationLifetime {
    fn drop(&mut self) {
        if !self.is_detached() {
            // Fallback for a dropped scheduler/prepare future: a JoinSet aborts
            // children on drop, rather than allowing retained generation work.
            self.inner.abort_all_sync();
        }
    }
}

struct NoopEventSink;

#[async_trait]
impl AgentEventSink for NoopEventSink {
    async fn emit(
        &self,
        event: AgentEvent,
        _signal: AbortSignal,
    ) -> Result<AgentEvent, EventError> {
        Ok(event)
    }
}

async fn wait_active_run_signal(mut rx: watch::Receiver<AbortSignal>) {
    loop {
        let current = rx.borrow_and_update().clone();
        tokio::select! {
            biased;
            changed = rx.changed() => {
                if changed.is_err() {
                    current.wait().await;
                    return;
                }
            }
            () = current.wait() => {
                if rx.has_changed().unwrap_or(false) {
                    continue;
                }
                return;
            }
        }
    }
}

type InitialTarget = (Arc<FrozenRegistries>, Arc<PluginDriver>);

#[derive(Clone)]
pub(super) struct InvocationNestedExecutor {
    initial_target: Arc<RwLock<Option<InitialTarget>>>,
    live_target_resolver: Option<Arc<dyn LiveTargetResolver>>,
    max_parallel_tools: usize,
    nested_gate: Arc<tokio::sync::RwLock<()>>,
    sequential_nested: bool,
    pinned_env: Environment,
    run_id: RunId,
    assistant: Arc<AssistantMessage>,
    context: Arc<AgentContext>,
    parent: ToolCall,
    run_signal_tx: Arc<watch::Sender<AbortSignal>>,
    lifetime: Arc<InvocationLifetimeInner>,
    events: Arc<RwLock<Option<Arc<dyn AgentEventSink>>>>,
    events_muted: Arc<AtomicBool>,
    allowed: Arc<RwLock<LazyToolCatalog>>,
    next_id: Arc<AtomicU64>,
}

impl InvocationNestedExecutor {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        scheduler: &ToolScheduler,
        pinned_env: Environment,
        run_id: RunId,
        assistant: Arc<AssistantMessage>,
        context: Arc<AgentContext>,
        parent: ToolCall,
        run_signal: AbortSignal,
        lifetime: &InvocationLifetime,
        events: Arc<dyn AgentEventSink>,
        allowed: LazyToolCatalog,
    ) -> Self {
        let (run_signal_tx, _) = watch::channel(run_signal);
        Self {
            initial_target: Arc::new(RwLock::new(Some((
                Arc::clone(&scheduler.registries),
                Arc::clone(&scheduler.plugins),
            )))),
            live_target_resolver: scheduler.live_target_resolver.clone(),
            max_parallel_tools: scheduler.max_parallel_tools,
            nested_gate: Arc::clone(&scheduler.nested_gate),
            sequential_nested: scheduler.sequential_nested,
            pinned_env,
            run_id,
            assistant,
            context,
            parent,
            run_signal_tx: Arc::new(run_signal_tx),
            lifetime: Arc::clone(&lifetime.inner),
            events: Arc::new(RwLock::new(Some(events))),
            events_muted: Arc::new(AtomicBool::new(false)),
            allowed: Arc::new(RwLock::new(allowed)),
            next_id: Arc::new(AtomicU64::new(1)),
        }
    }

    fn is_active_run_aborted(&self) -> bool {
        self.run_signal_tx.borrow().is_aborted()
    }

    fn find_allowed_mode(&self, name: &str) -> Option<ToolExecutionMode> {
        let allowed = self
            .allowed
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        allowed
            .as_slice()
            .iter()
            .find(|tool| tool.spec.name == name)
            .map(|tool| tool.spec.execution_mode)
    }

    async fn resolve_target(
        &self,
        name: &str,
        signal: &AbortSignal,
    ) -> Result<
        (
            Arc<FrozenRegistries>,
            Arc<PluginDriver>,
            Option<ContextParts>,
            Arc<dyn pi_plugin::Tool>,
        ),
        ToolError,
    > {
        if self.lifetime.detached.load(Ordering::Acquire)
            && let Some(resolver) = &self.live_target_resolver
        {
            let target = tokio::select! {
                biased;
                () = signal.wait() => return Err(ToolError::Aborted),
                () = self.lifetime.signal.wait() => return Err(ToolError::Aborted),
                resolved = resolver.resolve_live() => resolved.map_err(|error| match error {
                    LiveTargetError::Closed => ToolError::Aborted,
                    LiveTargetError::Unavailable(message) => ToolError::Execution(message),
                })?,
            };
            let tool = target.registries.tool(name).ok_or_else(|| {
                ToolError::Execution(format!("Tool '{name}' is no longer available after reload"))
            })?;
            return Ok((
                target.registries,
                target.plugins,
                Some(target.context_parts),
                tool,
            ));
        }

        let (registries, plugins) = self
            .initial_target
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .ok_or(ToolError::Aborted)?;
        let tool = registries
            .tool(name)
            .ok_or_else(|| ToolError::Execution(format!("Tool {name} not found")))?;
        Ok((registries, plugins, None, tool))
    }

    async fn execute_scoped(
        &self,
        name: &str,
        arguments: Arc<RawValue>,
        signal: AbortSignal,
    ) -> Result<NestedToolResult, ToolError> {
        // Check the launch snapshot before resolving a tool. Guessed names must not
        // reach inactive direct tools, model-only tools, scoped-out tools, or new
        // tools introduced across a reload.
        if signal.is_aborted() {
            return Err(ToolError::Aborted);
        }
        if self.find_allowed_mode(name).is_none() {
            return Err(ToolError::Execution(format!(
                "Tool {name} is not available for nested execution"
            )));
        }
        let (registries, plugins, context_parts_override, tool) =
            self.resolve_target(name, &signal).await?;
        let call = ToolCall::new(
            ToolCallId::new(format!(
                "{}/{}",
                self.parent.id,
                self.next_id.fetch_add(1, Ordering::Relaxed)
            )),
            name,
            arguments,
        );
        let events: Arc<dyn AgentEventSink> = if self.events_muted.load(Ordering::Acquire) {
            Arc::new(NoopEventSink)
        } else if let Some(inner_events) = self
            .events
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
        {
            Arc::new(NestedEvents {
                parent: self.parent.clone(),
                events: inner_events,
                lifetime: self.lifetime.signal.clone(),
                muted: Arc::clone(&self.events_muted),
            })
        } else {
            Arc::new(NoopEventSink)
        };
        if signal.is_aborted() {
            return Err(ToolError::Aborted);
        }
        let scheduler = ToolScheduler {
            registries,
            plugins,
            max_parallel_tools: self.max_parallel_tools,
            nested_gate: Arc::clone(&self.nested_gate),
            parent_call_id: Some(self.parent.id.clone()),
            sequential_nested: self.sequential_nested,
            nested_catalog: None,
            nested_assistant: None,
            intent_sink: None,
            active_detach: None,
            live_target_resolver: None,
            context_parts_override,
            env_override: Some(self.pinned_env.clone()),
        };
        scheduler
            .emit_start(&call, &signal, Arc::clone(&events))
            .await
            .map_err(|error| ToolError::Execution(error.to_string()))?;
        let nested_detach = DetachSignal::none();
        let prepared = scheduler
            .prepare_call(
                &self.run_id,
                &self.assistant,
                &self.context,
                &self.context.active_tools,
                0,
                call,
                &signal,
                &nested_detach,
                Arc::clone(&events),
            )
            .await;
        let finalized = scheduler
            .execute_prepared(
                &self.run_id,
                &self.assistant,
                &self.context,
                prepared,
                &signal,
                Arc::clone(&events),
            )
            .await;
        scheduler
            .emit_end(&finalized, &signal, events)
            .await
            .map_err(|error| ToolError::Execution(error.to_string()))?;
        let structured_content = tool.structured_output(&finalized.result);
        Ok(NestedToolResult {
            call_id: finalized.call.id,
            result: finalized.result,
            structured_content,
        })
    }

    async fn execute_linked(
        &self,
        name: &str,
        arguments: Arc<RawValue>,
        signal: AbortSignal,
        caller_dropped: AbortSignal,
    ) -> Result<NestedToolResult, ToolError> {
        let (handle, call_signal) = AbortHandle::new();
        let _cancel = CancelOnDrop(handle.clone());
        let run_signal_rx = self.run_signal_tx.subscribe();
        let cancel = async {
            tokio::select! {
                biased;
                () = self.lifetime.signal.wait() => {},
                () = wait_active_run_signal(run_signal_rx) => {},
                () = signal.wait() => {},
                () = caller_dropped.wait() => {},
            }
        };
        let execution = self.execute_scoped(name, arguments, call_signal);
        tokio::pin!(execution);
        tokio::select! {
            biased;
            () = cancel => {
                handle.abort();
                tokio::time::timeout(CLEANUP_TIMEOUT, &mut execution).await
                    .unwrap_or(Err(ToolError::Aborted))
            },
            result = &mut execution => result,
        }
    }
}

struct CancelOnDrop(AbortHandle);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[async_trait]
impl NestedToolExecutor for InvocationNestedExecutor {
    fn record_usage(&self, usage: &Usage) {
        let mut tasks = self
            .lifetime
            .tasks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !tasks.closed {
            add_usage(&mut tasks.usage, Some(usage));
        }
    }

    fn detach_for_background(&self, background_signal: AbortSignal) -> Option<DetachedNestedGuard> {
        {
            let tasks = self
                .lifetime
                .tasks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if tasks.closed
                || self
                    .lifetime
                    .detached
                    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                    .is_err()
            {
                return None;
            }
        }
        // Mute and drop the foreground event sink immediately so neither in-flight
        // nor future detached nested calls touch the settled foreground turn or
        // retain generation-bound PluginDriver/Agent handles.
        self.events_muted.store(true, Ordering::Release);
        *self
            .events
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        // Switch cancellation source from foreground run_signal to background_signal,
        // waking any in-flight `wait_active_run_signal` loops onto the new signal.
        self.run_signal_tx.send_replace(background_signal);
        // Materialize `allowed` into a plain `Vec<ToolInfo>` so any lazy catalog
        // closure capturing G1's `Arc<FrozenRegistries>` is released right away.
        {
            let mut allowed = self
                .allowed
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let snapshot = Arc::new(allowed.as_slice().to_vec());
            *allowed = LazyToolCatalog::ready(snapshot);
        }
        // When a LiveTargetResolver is present, drop G1's registries/driver so G1
        // can be reclaimed right after `/reload`.
        if self.live_target_resolver.is_some() {
            *self
                .initial_target
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        }
        let settle_inner = Arc::clone(&self.lifetime);
        let drop_inner = Arc::clone(&self.lifetime);
        Some(DetachedNestedGuard::new(
            Box::new(move || Box::pin(async move { settle_inner.settle().await })),
            move || drop_inner.abort_all_sync(),
        ))
    }

    async fn execute(
        &self,
        name: &str,
        arguments: Arc<RawValue>,
        signal: AbortSignal,
    ) -> Result<NestedToolResult, ToolError> {
        let (handle, caller_dropped) = AbortHandle::new();
        let _cancel = CancelOnDrop(handle);
        if self.lifetime.signal.is_aborted() || self.is_active_run_aborted() || signal.is_aborted()
        {
            return Err(ToolError::Aborted);
        }
        let execution_mode = self.find_allowed_mode(name).ok_or_else(|| {
            ToolError::Execution(format!("Tool {name} is not available for nested execution"))
        })?;
        let exclusive = self.sequential_nested || execution_mode == ToolExecutionMode::Sequential;
        // Enter the fair queue in caller order, before moving execution to a
        // task. Task scheduling must not reorder sequential mutations. Queued
        // calls have not started a pipeline and can simply be dropped.
        let gate = Arc::clone(&self.nested_gate);
        let run_signal_rx = self.run_signal_tx.subscribe();
        let lease = tokio::select! {
            biased;
            () = self.lifetime.signal.wait() => return Err(ToolError::Aborted),
            () = wait_active_run_signal(run_signal_rx) => return Err(ToolError::Aborted),
            () = signal.wait() => return Err(ToolError::Aborted),
            lease = async {
                if exclusive {
                    (None, Some(gate.write_owned().await))
                } else {
                    (Some(gate.read_owned().await), None)
                }
            } => lease,
        };
        let (reply, result) = oneshot::channel();
        {
            let mut tasks = self
                .lifetime
                .tasks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if tasks.closed
                || self.lifetime.signal.is_aborted()
                || self.is_active_run_aborted()
                || signal.is_aborted()
            {
                return Err(ToolError::Aborted);
            }
            while tasks.running.try_join_next().is_some() {}
            let executor = self.clone();
            let name = name.to_owned();
            tasks.running.spawn(async move {
                let _lease = lease;
                let outcome = executor
                    .execute_linked(&name, arguments, signal, caller_dropped)
                    .await;
                if let Ok(result) = &outcome {
                    add_usage(
                        &mut executor
                            .lifetime
                            .tasks
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .usage,
                        result.result.usage.as_deref(),
                    );
                }
                let _ = reply.send(outcome);
            });
        }
        result.await.map_err(|_| {
            ToolError::Execution("Nested tool pipeline stopped during cleanup".into())
        })?
    }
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

/// Nested progress belongs to its model-issued parent. Mapping it to an update
/// avoids both orphan result messages and terminal entries without a parent.
struct NestedEvents {
    parent: ToolCall,
    events: Arc<dyn AgentEventSink>,
    lifetime: AbortSignal,
    muted: Arc<AtomicBool>,
}

#[async_trait]
impl AgentEventSink for NestedEvents {
    async fn emit(&self, event: AgentEvent, signal: AbortSignal) -> Result<AgentEvent, EventError> {
        if self.lifetime.is_aborted() || self.muted.load(Ordering::Acquire) {
            return Ok(event);
        }
        let (id, name, status) = match &event {
            AgentEvent::ToolExecutionStart {
                tool_call_id,
                tool_name,
                ..
            } => (tool_call_id, tool_name, "running"),
            AgentEvent::ToolExecutionUpdate {
                tool_call_id,
                tool_name,
                ..
            } => (tool_call_id, tool_name, "running"),
            AgentEvent::ToolExecutionEnd {
                tool_call_id,
                tool_name,
                is_error,
                ..
            } => (
                tool_call_id,
                tool_name,
                if *is_error { "error" } else { "ok" },
            ),
            _ => {
                return Err(EventError(
                    "nested execution cannot emit transcript events".into(),
                ));
            }
        };
        let encoded = format!(
            "{{\"nested_call\":{{\"id\":{},\"name\":{},\"status\":{}}}}}",
            serde_json::to_string(id.as_str()).map_err(|error| EventError(error.to_string()))?,
            serde_json::to_string(name).map_err(|error| EventError(error.to_string()))?,
            serde_json::to_string(status).map_err(|error| EventError(error.to_string()))?,
        )
        .into_bytes();
        let details = pi_core::json::parse_raw_value(&encoded)
            .map_err(|error| EventError(error.to_string()))?;
        self.events
            .emit(
                AgentEvent::ToolExecutionUpdate {
                    tool_call_id: self.parent.id.clone(),
                    tool_name: self.parent.name.clone(),
                    args: self.parent.arguments.clone(),
                    partial_result: Box::new(ToolResult {
                        structured_content: None,
                        content: Vec::new(),
                        details: Some(details),
                        usage: None,
                        added_tool_names: None,
                        is_error: false,
                        terminate: false,
                    }),
                },
                signal,
            )
            .await?;
        Ok(event)
    }
}

#[cfg(test)]
mod tests;
