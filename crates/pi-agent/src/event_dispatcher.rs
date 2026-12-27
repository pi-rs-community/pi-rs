use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arc_swap::ArcSwap;
use async_trait::async_trait;
use parking_lot::Mutex;
use pi_contract::{
    AgentEndEvent, AgentHook, AgentStartEvent, MessageEndEvent, MessageStartEvent,
    MessageUpdateEvent, PluginDriver, ToolExecutionEndEvent, ToolExecutionStartEvent,
    ToolExecutionUpdateEvent, TurnEndEvent, TurnStartEvent,
};
use pi_core::time::unix_timestamp_ms as now_ms;
use pi_core::{AbortSignal, AgentEvent, AssistantStream, Message, RunId, StopReason, StreamEvent};
use pi_telemetry::{HookEnd, HookOutcome, HookSpan, HookStart, TelemetryContext};

use crate::agent::{AgentMutableState, RegisteredListenersVec};

#[derive(Debug, thiserror::Error)]
#[error("event listener failed: {0}")]
pub struct EventError(pub String);

#[async_trait]
pub trait AgentEventSink: Send + Sync {
    /// Observes the semantic request after context transforms and tool selection.
    fn record_context_request(&self, _request: &pi_provider_core::ProviderRequest) {}

    /// Synchronous zero-allocation fast-path for streaming token deltas.
    ///
    /// Returns `Ok(true)` when no async `MessageUpdate` hooks or async listeners
    /// are attached and the state update completed synchronously without boxing
    /// a future or cloning `AgentEvent`.
    fn try_emit_message_update_fast(
        &self,
        _stream: &AssistantStream,
        _update: &Arc<StreamEvent>,
    ) -> Result<bool, EventError> {
        Ok(false)
    }

    async fn emit(&self, event: AgentEvent, signal: AbortSignal) -> Result<AgentEvent, EventError>;
}

#[async_trait]
pub trait AgentEventListener: Send + Sync {
    async fn on_event(&self, event: AgentEvent, signal: AbortSignal) -> Result<(), EventError>;
}

#[async_trait]
impl<F, Fut> AgentEventListener for F
where
    F: Fn(AgentEvent, AbortSignal) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Result<(), EventError>> + Send,
{
    async fn on_event(&self, event: AgentEvent, signal: AbortSignal) -> Result<(), EventError> {
        self(event, signal).await
    }
}

pub(crate) struct AgentEventDispatcher {
    mutable: Arc<Mutex<AgentMutableState>>,
    listeners: Arc<ArcSwap<RegisteredListenersVec>>,
    plugins: Arc<PluginDriver>,
    run_id: RunId,
    turn_index: AtomicU64,
    turn_control: Arc<dyn crate::AgentTurnControl>,
    registries: Arc<pi_contract::FrozenRegistries>,
    telemetry: TelemetryContext,
}

impl AgentEventDispatcher {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        mutable: Arc<Mutex<AgentMutableState>>,
        listeners: Arc<ArcSwap<RegisteredListenersVec>>,
        plugins: Arc<PluginDriver>,
        run_id: RunId,
        turn_control: Arc<dyn crate::AgentTurnControl>,
        registries: Arc<pi_contract::FrozenRegistries>,
        telemetry: TelemetryContext,
    ) -> Self {
        Self {
            mutable,
            listeners,
            plugins,
            run_id,
            turn_index: AtomicU64::new(0),
            turn_control,
            registries,
            telemetry,
        }
    }

    fn reduce(&self, event: &AgentEvent) {
        let mut state = self.mutable.lock();
        match event {
            AgentEvent::MessageStart { .. } => {
                state.snapshot.streaming_message = None;
            }
            AgentEvent::MessageUpdate { stream, .. } => {
                if state.snapshot.streaming_message.as_ref() != Some(stream) {
                    state.snapshot.streaming_message = Some(stream.clone());
                }
            }
            AgentEvent::MessageEnd { message } => {
                state.snapshot.streaming_message = None;
                let is_deferred_placeholder = matches!(
                    message,
                    Message::Assistant(assistant) if assistant.stop_reason == StopReason::Deferred
                );
                if !is_deferred_placeholder {
                    Arc::make_mut(&mut state.snapshot.messages).push(message.clone());
                }
            }
            AgentEvent::ToolExecutionStart { tool_call_id, .. } => {
                state
                    .snapshot
                    .pending_tool_calls
                    .insert(tool_call_id.clone());
            }
            AgentEvent::ToolExecutionEnd { tool_call_id, .. } => {
                state.snapshot.pending_tool_calls.remove(tool_call_id);
            }
            AgentEvent::TurnEnd { message, .. }
                if matches!(message.stop_reason, StopReason::Error | StopReason::Aborted) =>
            {
                state.snapshot.error_message = message.error_message.clone();
            }
            AgentEvent::AgentStart
            | AgentEvent::AgentEnd { .. }
            | AgentEvent::TurnStart
            | AgentEvent::TurnEnd { .. }
            | AgentEvent::ToolExecutionUpdate { .. } => {}
        }
    }

    async fn dispatch_plugin(&self, event: &AgentEvent, signal: &AbortSignal) -> Option<Message> {
        match event {
            AgentEvent::AgentStart => {
                self.turn_index.store(0, Ordering::Relaxed);
                if self.plugins.has_hooks(AgentHook::AgentStart) {
                    let span = self.start_hook_span(AgentHook::AgentStart);
                    self.plugins
                        .agent_start(&self.run_id, signal, AgentStartEvent)
                        .await;
                    self.finish_hook_span(&span);
                }
                None
            }
            AgentEvent::AgentEnd { messages } => {
                if self.plugins.has_hooks(AgentHook::AgentEnd) {
                    let span = self.start_hook_span(AgentHook::AgentEnd);
                    self.plugins
                        .agent_end(
                            &self.run_id,
                            signal,
                            AgentEndEvent {
                                messages: messages.clone(),
                            },
                        )
                        .await;
                    self.finish_hook_span(&span);
                }
                None
            }
            AgentEvent::TurnStart => {
                if self.plugins.has_hooks(AgentHook::TurnStart) {
                    let span = self.start_hook_span(AgentHook::TurnStart);
                    self.plugins
                        .turn_start(
                            &self.run_id,
                            signal,
                            TurnStartEvent {
                                turn_index: self.turn_index.load(Ordering::Relaxed),
                                timestamp_ms: now_ms(),
                            },
                        )
                        .await;
                    self.finish_hook_span(&span);
                }
                None
            }
            AgentEvent::TurnEnd {
                message,
                tool_results,
            } => {
                let turn_index = self.turn_index.load(Ordering::Relaxed);
                if self.plugins.has_hooks(AgentHook::TurnEnd) {
                    let span = self.start_hook_span(AgentHook::TurnEnd);
                    self.plugins
                        .turn_end(
                            &self.run_id,
                            signal,
                            TurnEndEvent {
                                boundary: None,
                                message_entry_id: None,
                                tool_result_entry_ids: Vec::new(),
                                turn_index,
                                message: Arc::clone(message),
                                tool_results: tool_results.clone(),
                            },
                        )
                        .await;
                    self.finish_hook_span(&span);
                }
                self.turn_index.fetch_add(1, Ordering::Relaxed);
                None
            }
            AgentEvent::MessageStart { message } => {
                if self.plugins.has_hooks(AgentHook::MessageStart) {
                    let span = self.start_hook_span(AgentHook::MessageStart);
                    self.plugins
                        .message_start(
                            &self.run_id,
                            signal,
                            MessageStartEvent {
                                message: message.clone(),
                            },
                        )
                        .await;
                    self.finish_hook_span(&span);
                }
                None
            }
            AgentEvent::MessageUpdate { stream, update } => {
                if self.plugins.has_hooks(AgentHook::MessageUpdate) {
                    self.plugins
                        .message_update(
                            &self.run_id,
                            signal,
                            MessageUpdateEvent {
                                stream: stream.clone(),
                                update: Arc::clone(update),
                            },
                        )
                        .await;
                }
                None
            }
            AgentEvent::MessageEnd { message } => {
                if !self.plugins.has_hooks(AgentHook::MessageEnd) {
                    return None;
                }
                let span = self.start_hook_span(AgentHook::MessageEnd);
                let replaced = self
                    .plugins
                    .message_end(
                        &self.run_id,
                        signal,
                        MessageEndEvent {
                            message: message.clone(),
                        },
                    )
                    .await;
                self.finish_hook_span(&span);
                Some(replaced)
            }
            AgentEvent::ToolExecutionStart {
                tool_call_id,
                tool_name,
                args,
            } => {
                if self.plugins.has_hooks(AgentHook::ToolExecutionStart) {
                    let span = self.start_hook_span(AgentHook::ToolExecutionStart);
                    self.plugins
                        .tool_execution_start(
                            &self.run_id,
                            signal,
                            ToolExecutionStartEvent {
                                tool_call_id: tool_call_id.clone(),
                                tool_name: tool_name.clone(),
                                args: Arc::clone(args),
                            },
                        )
                        .await;
                    self.finish_hook_span(&span);
                }
                None
            }
            AgentEvent::ToolExecutionUpdate {
                tool_call_id,
                tool_name,
                args,
                partial_result,
            } => {
                if self.plugins.has_hooks(AgentHook::ToolExecutionUpdate) {
                    self.plugins
                        .tool_execution_update(
                            &self.run_id,
                            signal,
                            ToolExecutionUpdateEvent {
                                tool_call_id: tool_call_id.clone(),
                                tool_name: tool_name.clone(),
                                args: Arc::clone(args),
                                partial_result: Arc::clone(partial_result),
                            },
                        )
                        .await;
                }
                None
            }
            AgentEvent::ToolExecutionEnd {
                tool_call_id,
                tool_name,
                result,
                is_error,
                duration_ms,
            } => {
                if self.plugins.has_hooks(AgentHook::ToolExecutionEnd) {
                    let span = self.start_hook_span(AgentHook::ToolExecutionEnd);
                    self.plugins
                        .tool_execution_end(
                            &self.run_id,
                            signal,
                            ToolExecutionEndEvent {
                                duration_ms: *duration_ms,
                                tool_call_id: tool_call_id.clone(),
                                tool_name: tool_name.clone(),
                                result: Arc::clone(result),
                                is_error: *is_error,
                            },
                        )
                        .await;
                    self.finish_hook_span(&span);
                }
                None
            }
        }
    }

    fn start_hook_span(&self, hook: AgentHook) -> pi_telemetry::ActiveSpan<HookSpan> {
        self.telemetry.start_span::<HookSpan>(HookStart {
            lane_name: "main".to_string(),
            operation_id: Some(self.run_id.to_string()),
            name: hook.as_str().to_string(),
            registration_id: None,
        })
    }

    fn finish_hook_span(&self, span: &pi_telemetry::ActiveSpan<HookSpan>) {
        span.set_end_attributes(HookEnd {
            outcome: Some(HookOutcome::Completed),
        });
        span.finish();
    }
}

#[async_trait]
impl AgentEventSink for AgentEventDispatcher {
    fn record_context_request(&self, request: &pi_provider_core::ProviderRequest) {
        let contributions = Arc::clone(&self.mutable.lock().prompt_contributions);
        let usage =
            crate::context_usage::estimate_request(request, &self.registries, &contributions);
        self.mutable.lock().context_request = Some(Arc::new(usage));
    }

    fn try_emit_message_update_fast(
        &self,
        stream: &AssistantStream,
        _update: &Arc<StreamEvent>,
    ) -> Result<bool, EventError> {
        if self.plugins.has_hooks(AgentHook::MessageUpdate) || !self.listeners.load().is_empty() {
            return Ok(false);
        }
        let mut state = self.mutable.lock();
        if state.snapshot.streaming_message.as_ref() != Some(stream) {
            state.snapshot.streaming_message = Some(stream.clone());
        }
        Ok(true)
    }

    async fn emit(
        &self,
        mut event: AgentEvent,
        signal: AbortSignal,
    ) -> Result<AgentEvent, EventError> {
        self.reduce(&event);
        let handled = if let AgentEvent::TurnEnd {
            message,
            tool_results,
        } = &event
        {
            let handled = self
                .turn_control
                .dispatch_turn_end(
                    self.run_id.clone(),
                    TurnEndEvent {
                        boundary: None,
                        message_entry_id: None,
                        tool_result_entry_ids: Vec::new(),
                        turn_index: self.turn_index.load(Ordering::Relaxed),
                        message: Arc::clone(message),
                        tool_results: tool_results.clone(),
                    },
                    signal.clone(),
                )
                .await
                .map_err(|error| EventError(error.to_string()))?;
            if handled {
                self.turn_index.fetch_add(1, Ordering::Relaxed);
            }
            handled
        } else {
            false
        };
        if !handled && let Some(message) = self.dispatch_plugin(&event, &signal).await {
            event = AgentEvent::MessageEnd { message };
            let mut state = self.mutable.lock();
            if let AgentEvent::MessageEnd { message } = &event
                && let Some(last) = Arc::make_mut(&mut state.snapshot.messages).last_mut()
            {
                *last = message.clone();
            }
        }
        if let AgentEvent::MessageEnd {
            message: Message::ToolResult(message),
        } = &event
            && !message.is_error
            && let Some(names) = &message.added_tool_names
        {
            let mut state = self.mutable.lock();
            let additions = self
                .registries
                .tool_additions(names, &state.snapshot.active_tools);
            state.snapshot.active_tools.extend(additions);
        }
        let listeners = self.listeners.load_full();
        for (_, listener) in listeners.iter() {
            listener.on_event(event.clone(), signal.clone()).await?;
        }
        Ok(event)
    }
}
