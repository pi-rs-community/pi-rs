use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Instant;

use parking_lot::Mutex;
use pi_core::time::unix_timestamp_ms as now_ms;

use futures::stream::{FuturesUnordered, StreamExt};
use pi_core::{
    AbortSignal, AgentContext, AgentEvent, AssistantMessage, DetachHandle, DetachSignal,
    Environment, Message, RunId, SuspendReason, ToolCall, ToolCallId, ToolExecutionMode,
    ToolReplay, ToolResult, ToolResultMessage,
};
use pi_plugin::{
    AgentHook, ContextParts, FrozenRegistries, LazyToolCatalog, PluginDriver, Tool, ToolCallEvent,
    ToolContext, ToolResultEvent, ToolUpdateSink,
};
use pi_telemetry::{
    HookEnd, HookOutcome, HookSpan, HookStart, SpanStatus, TelemetryContext, ToolEnd,
    ToolReplay as TelemetryToolReplay, ToolSpan, ToolStart,
};

use crate::AgentEventSink;

mod execute;
mod nested;
mod plan;
mod prepare;
mod telemetry;
#[cfg(test)]
mod tests;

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
pub(crate) fn failed_tool_result(message: impl Into<String>) -> ToolResult {
    ToolResult {
        details: Some(pi_core::json::parse_raw_value(b"{}").expect("static JSON is valid")),
        ..ToolResult::error(message)
    }
}

pub(crate) fn skipped_detached_tool_result() -> ToolResult {
    ToolResult::text("Skipped because an earlier tool call in this turn was moved to background.")
}

pub(crate) struct BatchDetachGuard {
    pub(crate) slot: Option<Arc<Mutex<Option<DetachHandle>>>>,
}

impl BatchDetachGuard {
    pub(crate) fn install(slot: Option<Arc<Mutex<Option<DetachHandle>>>>) -> (Self, DetachSignal) {
        let (handle, signal) = DetachHandle::new();
        (Self::install_handle(slot, handle), signal)
    }

    pub(crate) fn install_handle(
        slot: Option<Arc<Mutex<Option<DetachHandle>>>>,
        handle: DetachHandle,
    ) -> Self {
        if let Some(slot) = &slot {
            *slot.lock() = Some(handle);
        }
        Self { slot }
    }
}

impl Drop for BatchDetachGuard {
    fn drop(&mut self) {
        if let Some(slot) = &self.slot {
            *slot.lock() = None;
        }
    }
}

pub struct ExecutedToolBatch {
    pub messages: Vec<ToolResultMessage>,
    pub terminate: bool,
    pub suspended: Option<SuspendReason>,
}

/// Unified tool execution plan driving both fresh turns and crash-recovery replays.
#[derive(Debug, Clone)]
pub enum ToolCallPlan {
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

pub type ToolCallRecoveryPlan = ToolCallPlan;

pub struct ExecutedRecoveryToolBatch {
    pub messages: Vec<ToolResultMessage>,
    pub new_messages: Vec<ToolResultMessage>,
    pub terminate: bool,
    pub suspended: Option<SuspendReason>,
}

pub(crate) enum PreparedToolCall {
    Ready {
        source_index: usize,
        call: ToolCall,
        tool: Arc<dyn Tool>,
        context: ToolContext,
        args: Arc<serde_json::value::RawValue>,
        lifetime: InvocationLifetime,
        intent_recorded: bool,
        recovery: bool,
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

pub(crate) struct FinalizedToolCall {
    pub(crate) source_index: usize,
    pub(crate) call: ToolCall,
    pub(crate) result: Arc<ToolResult>,
    pub(crate) duration_ms: Option<u64>,
    pub(crate) finished_at_ms: i64,
    pub(crate) suspend: Option<SuspendReason>,
}

#[derive(Clone)]
pub struct ToolScheduler {
    pub(crate) registries: Arc<FrozenRegistries>,
    pub(crate) plugins: Arc<PluginDriver>,
    pub(crate) max_parallel_tools: usize,
    pub(crate) nested_gate: Arc<tokio::sync::RwLock<()>>,
    pub(crate) parent_call_id: Option<pi_core::ToolCallId>,
    pub(crate) sequential_nested: bool,
    pub(crate) nested_catalog: Option<LazyToolCatalog>,
    pub(crate) nested_assistant: Option<Arc<AssistantMessage>>,
    pub(crate) intent_sink: Option<Arc<dyn ToolIntentSink>>,
    pub(crate) active_detach: Option<Arc<Mutex<Option<DetachHandle>>>>,
    pub(crate) live_target_resolver: Option<Arc<dyn LiveTargetResolver>>,
    pub(crate) terminal_permission_gate: Option<Arc<dyn pi_plugin::TerminalPermissionGate>>,
    pub(crate) context_parts_override: Option<ContextParts>,
    pub(crate) env_override: Option<Environment>,
    pub(crate) telemetry: TelemetryContext,
    pub(crate) turn_id: Option<String>,
}

impl ToolScheduler {
    pub(crate) fn lazy_nested_catalog(&self, active_tools: &[String]) -> LazyToolCatalog {
        let registries = Arc::clone(&self.registries);
        let active: Arc<[String]> = Arc::from(active_tools);
        LazyToolCatalog::lazy(move || registries.nested_tools(&active))
    }

    pub(crate) fn lazy_discoverable_catalog(&self, active_tools: &[String]) -> LazyToolCatalog {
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
            telemetry: TelemetryContext::noop(),
            turn_id: None,
        }
    }

    #[must_use]
    pub fn with_telemetry(mut self, telemetry: TelemetryContext, turn_id: Option<String>) -> Self {
        self.telemetry = telemetry;
        self.turn_id = turn_id;
        self
    }

    #[must_use]
    pub fn with_terminal_permission_gate(
        mut self,
        gate: Option<Arc<dyn pi_plugin::TerminalPermissionGate>>,
    ) -> Self {
        self.terminal_permission_gate = gate;
        self
    }

    pub(crate) fn active_terminal_permission_gate(
        &self,
    ) -> Option<&Arc<dyn pi_plugin::TerminalPermissionGate>> {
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
}
