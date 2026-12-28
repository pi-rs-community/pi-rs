use pi_provider_core::ProviderFrozenRegistriesExt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use pi_contract::{FrozenRegistries, PluginDriver, PreparedToolLoadout, ProviderError};
use pi_core::time::unix_timestamp_ms as now_ms;
use pi_core::{
    AbortSignal, AgentContext, AgentEvent, AssistantMessage, ContentBlock, DetachHandle, Message,
    ModelId, ProviderId, RunId, StopReason, SuspendReason, SuspendSignal, TextContent,
    ThinkingBudgets, ThinkingLevel, ToolExecutionMode, ToolResult, ToolResultMessage, Usage,
};
use pi_provider_core::{ProviderCallContext, ProviderPluginDriver, ProviderRequest};
use pi_telemetry::{
    AiOperation, AiRequestSpan, AiRequestStart, HookEnd, HookOutcome, HookSpan, HookStart,
    SpanStatus, StepEnd, StepKind, StepOutcome, StepSpan, StepStart, TelemetryContext, TurnSpan,
    TurnStart as TelemetryTurnStart,
};

use crate::deferred::{
    cancel_deferred_best_effort as cancel_deferred_provider_best_effort,
    fallback_deferred_model_spec, fetch_deferred_message, finish_ai_request_span,
};
use crate::llm_callbacks::StreamFnError;
use crate::{
    AgentEventSink, AssistantResponse, ConvertToLlm, LiveTargetResolver, StreamFn,
    ToolCallRecoveryPlan, ToolIntentSink, ToolScheduler, TransformContext,
};

mod response_stream;

#[cfg(test)]
use pi_core::StreamEvent;

#[derive(Debug, thiserror::Error)]
pub enum AgentLoopError {
    #[error("Cannot continue: no messages in context")]
    EmptyContext,
    #[error("Cannot continue from message role: assistant")]
    CannotContinueFromAssistant,
    #[error(
        "No default stream function configured. Pass stream_fn explicitly or configure default_stream_fn."
    )]
    NoDefaultStreamFunction,
    #[error("provider not found: {0}")]
    ProviderNotFound(String),
    #[error("stream assembly failed: {0}")]
    Assembly(String),
    #[error("event dispatch failed: {0}")]
    Event(String),
    #[error("tool scheduling failed: {0}")]
    ToolScheduling(String),
    #[error(transparent)]
    TurnControl(#[from] AgentTurnControlError),
    #[error("maximum tool iterations exceeded: {0}")]
    MaxToolIterations(usize),
}

#[derive(Debug, Clone)]
pub struct AgentLoopConfig {
    pub prompt_state: Option<pi_contract::RunSystemPrompt>,
    /// Overrides the runtime's configured default for this run.
    pub stream_fn: Option<StreamFn>,
    pub convert_to_llm: ConvertToLlm,
    pub transform_context: Option<TransformContext>,
    pub provider_id: ProviderId,
    pub model_id: ModelId,
    pub thinking_level: ThinkingLevel,
    pub thinking_budgets: Option<ThinkingBudgets>,
    pub cache_retention: Option<pi_provider_core::CacheRetention>,
    pub block_images: bool,
    pub tool_execution: ToolExecutionMode,
    pub max_tool_iterations: Option<usize>,
    pub max_parallel_tools: usize,
    pub session_id: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentLoopStop {
    Completed,
    Aborted,
    Suspended,
    ProviderError,
    MaxToolIterations,
    TerminatedByTools,
}

#[derive(Debug, Clone)]
pub struct AgentLoopOutcome {
    pub new_messages: Vec<Message>,
    pub final_context: AgentContext,
    pub stop: AgentLoopStop,
    pub suspend_reason: Option<SuspendReason>,
}

/// Shared, immutable state captured after one assistant response and its tool
/// batch have completed.
///
/// Cloning this value or any field is O(1). The live loop uses copy-on-write,
/// so retaining a snapshot beyond the callback is safe but may make a later
/// transcript mutation clone the retained data.
#[derive(Debug, Clone)]
pub struct AgentTurnContext {
    pub message: Arc<AssistantMessage>,
    pub tool_results: Arc<Vec<ToolResultMessage>>,
    pub context: Arc<AgentContext>,
    pub new_messages: Arc<Vec<Message>>,
}

/// Run-local replacements applied before the next provider request.
#[derive(Debug, Clone, Default)]
pub struct AgentLoopTurnUpdate {
    pub context: Option<AgentContext>,
    pub provider_id: Option<ProviderId>,
    pub model_id: Option<ModelId>,
    pub thinking_level: Option<ThinkingLevel>,
}

#[derive(Debug, thiserror::Error)]
#[error("turn control failed: {0}")]
pub struct AgentTurnControlError(pub String);

/// Run-local control seam for stopping after a turn and preparing a continuation.
#[async_trait]
pub trait AgentTurnControl: Send + Sync {
    /// A session owner may dispatch enriched turn-end hooks after message persistence.
    /// Return true when the hooks were dispatched; standalone agents use the default driver.
    async fn dispatch_turn_end(
        &self,
        _run_id: RunId,
        _event: pi_contract::TurnEndEvent,
        _signal: AbortSignal,
    ) -> Result<bool, AgentTurnControlError> {
        Ok(false)
    }

    /// Explicit continuation is checked before queue polling; an existing stop policy wins.
    async fn should_continue_after_turn(
        &self,
        _context: AgentTurnContext,
        _signal: AbortSignal,
    ) -> Result<bool, AgentTurnControlError> {
        Ok(false)
    }

    /// Prepare an actual continuation from the previous completed turn, after
    /// the stop decision and queue polling, but before the next `turn_start`.
    async fn prepare_next_turn(
        &self,
        _context: AgentTurnContext,
        _signal: AbortSignal,
    ) -> Result<Option<AgentLoopTurnUpdate>, AgentTurnControlError> {
        Ok(None)
    }

    /// Decide whether to stop after `turn_end`, before polling either queue.
    /// This also runs for a final response that has no continuation.
    async fn should_stop_after_turn(
        &self,
        _context: AgentTurnContext,
        _signal: AbortSignal,
    ) -> Result<bool, AgentTurnControlError> {
        Ok(false)
    }

    /// Invoked immediately before a semantic provider request is dispatched.
    /// Auxiliary features such as prompt cache warming use this seam to capture
    /// the exact outgoing request without duplicating request assembly.
    fn on_provider_request(&self, _provider_id: &ProviderId, _request: &ProviderRequest) {}
}

pub struct NoopAgentTurnControl;

#[async_trait]
impl AgentTurnControl for NoopAgentTurnControl {}

type TurnControlFuture<T> =
    Pin<Box<dyn Future<Output = Result<T, AgentTurnControlError>> + Send + 'static>>;
type PrepareNextTurnFn = dyn Fn(AgentTurnContext, AbortSignal) -> TurnControlFuture<Option<AgentLoopTurnUpdate>>
    + Send
    + Sync;
type ShouldStopAfterTurnFn =
    dyn Fn(AgentTurnContext, AbortSignal) -> TurnControlFuture<bool> + Send + Sync;

/// Closure adapter for [`AgentTurnControl`].
///
/// Hooks that are not configured retain the trait's no-op behavior. The
/// adapter owns future boxing so callers can provide ordinary async closures.
#[derive(Default)]
pub struct FnTurnControl {
    prepare_next_turn: Option<Box<PrepareNextTurnFn>>,
    should_stop_after_turn: Option<Box<ShouldStopAfterTurnFn>>,
}

impl FnTurnControl {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            prepare_next_turn: None,
            should_stop_after_turn: None,
        }
    }

    #[must_use]
    pub fn with_prepare_next_turn<F, Fut>(mut self, callback: F) -> Self
    where
        F: Fn(AgentTurnContext, AbortSignal) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Option<AgentLoopTurnUpdate>, AgentTurnControlError>>
            + Send
            + 'static,
    {
        self.prepare_next_turn = Some(Box::new(move |context, signal| {
            Box::pin(callback(context, signal))
        }));
        self
    }

    #[must_use]
    pub fn with_should_stop_after_turn<F, Fut>(mut self, callback: F) -> Self
    where
        F: Fn(AgentTurnContext, AbortSignal) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<bool, AgentTurnControlError>> + Send + 'static,
    {
        self.should_stop_after_turn = Some(Box::new(move |context, signal| {
            Box::pin(callback(context, signal))
        }));
        self
    }
}

#[async_trait]
impl AgentTurnControl for FnTurnControl {
    async fn prepare_next_turn(
        &self,
        context: AgentTurnContext,
        signal: AbortSignal,
    ) -> Result<Option<AgentLoopTurnUpdate>, AgentTurnControlError> {
        let Some(callback) = &self.prepare_next_turn else {
            return Ok(None);
        };
        callback(context, signal).await
    }

    async fn should_stop_after_turn(
        &self,
        context: AgentTurnContext,
        signal: AbortSignal,
    ) -> Result<bool, AgentTurnControlError> {
        let Some(callback) = &self.should_stop_after_turn else {
            return Ok(false);
        };
        callback(context, signal).await
    }
}

#[async_trait]
pub trait AgentMessageQueues: Send + Sync {
    async fn drain_steering(&self) -> Vec<Message>;
    async fn drain_follow_up(&self) -> Vec<Message>;
}

pub struct NoopMessageQueues;

#[derive(Clone)]
pub struct AgentLoopServices {
    pub default_stream_fn: Option<StreamFn>,
    pub generation: u64,
    pub registries: Arc<FrozenRegistries>,
    pub plugins: Arc<PluginDriver>,
    pub provider_plugins: Arc<ProviderPluginDriver>,
    pub queues: Arc<dyn AgentMessageQueues>,
    pub turn_control: Arc<dyn AgentTurnControl>,
    pub intent_sink: Option<Arc<dyn ToolIntentSink>>,
    pub live_target_resolver: Option<Arc<dyn LiveTargetResolver>>,
    pub suspend: SuspendSignal,
    pub active_detach: Option<Arc<Mutex<Option<DetachHandle>>>>,
    pub telemetry: TelemetryContext,
    pub events: Arc<dyn AgentEventSink>,
}

struct AssistantResponseServices {
    stream_fn: StreamFn,
    generation: u64,
    registries: Arc<FrozenRegistries>,
    plugins: Arc<PluginDriver>,
    provider_plugins: Arc<ProviderPluginDriver>,
    turn_control: Arc<dyn AgentTurnControl>,
    telemetry: TelemetryContext,
    events: Arc<dyn AgentEventSink>,
}

#[async_trait]
impl AgentMessageQueues for NoopMessageQueues {
    async fn drain_steering(&self) -> Vec<Message> {
        Vec::new()
    }

    async fn drain_follow_up(&self) -> Vec<Message> {
        Vec::new()
    }
}

pub async fn run_agent_loop(
    run_id: RunId,
    mut prompts: Vec<Message>,
    mut context: AgentContext,
    config: AgentLoopConfig,
    services: AgentLoopServices,
    signal: AbortSignal,
) -> Result<AgentLoopOutcome, AgentLoopError> {
    let events = Arc::clone(&services.events);
    if let Some(update) = config
        .prompt_state
        .as_ref()
        .and_then(|prompt| prompt.section_update(&context.messages, now_ms()))
    {
        prompts.insert(0, Message::system(update));
    }
    let tools = services
        .registries
        .prepare_tool_loadout(&context.active_tools)
        .map_err(|error| AgentLoopError::ProviderNotFound(error.to_string()))?;
    crate::tool_declarations::declare_tool_changes(
        &context.messages,
        &mut prompts,
        &tools.declarations,
        now_ms(),
    );
    let mut new_messages = Vec::with_capacity(prompts.len());
    emit(&events, AgentEvent::AgentStart, &signal).await?;
    emit(&events, AgentEvent::TurnStart, &signal).await?;
    for prompt in prompts {
        emit(
            &events,
            AgentEvent::MessageStart {
                message: prompt.clone(),
            },
            &signal,
        )
        .await?;
        let prompt = emit_message_end(&events, &signal, prompt).await?;
        context.messages.push(prompt.clone());
        new_messages.push(prompt);
    }
    run_loop(
        run_id,
        context,
        new_messages,
        config,
        services,
        signal,
        Some(tools),
        None,
        None,
    )
    .await
}

pub async fn run_agent_loop_continue(
    run_id: RunId,
    context: AgentContext,
    config: AgentLoopConfig,
    services: AgentLoopServices,
    signal: AbortSignal,
) -> Result<AgentLoopOutcome, AgentLoopError> {
    let events = Arc::clone(&services.events);
    if context.messages.is_empty() {
        return Err(AgentLoopError::EmptyContext);
    }
    if context.messages.last().is_some_and(Message::is_assistant) {
        return Err(AgentLoopError::CannotContinueFromAssistant);
    }
    emit(&events, AgentEvent::AgentStart, &signal).await?;
    emit(&events, AgentEvent::TurnStart, &signal).await?;
    run_loop(
        run_id,
        context,
        Vec::new(),
        config,
        services,
        signal,
        None,
        None,
        None,
    )
    .await
}

pub async fn run_agent_loop_recover_tools(
    run_id: RunId,
    assistant: AssistantMessage,
    plans: Vec<ToolCallRecoveryPlan>,
    context: AgentContext,
    config: AgentLoopConfig,
    services: AgentLoopServices,
    signal: AbortSignal,
) -> Result<AgentLoopOutcome, AgentLoopError> {
    let events = Arc::clone(&services.events);
    if context.messages.is_empty() {
        return Err(AgentLoopError::EmptyContext);
    }
    emit(&events, AgentEvent::AgentStart, &signal).await?;
    emit(&events, AgentEvent::TurnStart, &signal).await?;
    run_loop(
        run_id,
        context,
        Vec::new(),
        config,
        services,
        signal,
        None,
        Some((assistant, plans)),
        None,
    )
    .await
}

pub async fn run_agent_loop_recover_deferred(
    run_id: RunId,
    handle: pi_core::DeferredHandle,
    context: AgentContext,
    config: AgentLoopConfig,
    services: AgentLoopServices,
    signal: AbortSignal,
) -> Result<AgentLoopOutcome, AgentLoopError> {
    let events = Arc::clone(&services.events);
    if context.messages.is_empty() {
        return Err(AgentLoopError::EmptyContext);
    }
    emit(&events, AgentEvent::AgentStart, &signal).await?;
    emit(&events, AgentEvent::TurnStart, &signal).await?;
    run_loop(
        run_id,
        context,
        Vec::new(),
        config,
        services,
        signal,
        None,
        None,
        Some(handle),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_loop(
    run_id: RunId,
    context: AgentContext,
    new_messages: Vec<Message>,
    mut config: AgentLoopConfig,
    services: AgentLoopServices,
    signal: AbortSignal,
    mut initial_tools: Option<PreparedToolLoadout>,
    mut initial_tool_recovery: Option<(AssistantMessage, Vec<ToolCallRecoveryPlan>)>,
    mut initial_deferred_recovery: Option<pi_core::DeferredHandle>,
) -> Result<AgentLoopOutcome, AgentLoopError> {
    let AgentLoopServices {
        default_stream_fn,
        generation,
        registries,
        plugins,
        provider_plugins,
        queues,
        turn_control,
        intent_sink,
        live_target_resolver,
        suspend,
        active_detach,
        telemetry,
        events,
    } = services;
    let stream_fn = config
        .stream_fn
        .clone()
        .or(default_stream_fn)
        .ok_or(AgentLoopError::NoDefaultStreamFunction)?;
    let mut context = Arc::new(context);
    let mut new_messages = Arc::new(new_messages);
    let scheduler = ToolScheduler::new(
        Arc::clone(&registries),
        Arc::clone(&plugins),
        config.max_parallel_tools,
    )
    .with_intent_sink(intent_sink.clone())
    .with_active_detach(active_detach)
    .with_live_target_resolver(live_target_resolver);
    let response_services = AssistantResponseServices {
        stream_fn,
        generation,
        registries: Arc::clone(&registries),
        plugins: Arc::clone(&plugins),
        provider_plugins,
        turn_control: Arc::clone(&turn_control),
        telemetry,
        events: Arc::clone(&events),
    };
    let mut pending = if suspend.is_suspended() {
        Vec::new()
    } else {
        queues.drain_steering().await
    };
    let mut tool_iterations = 0usize;
    let mut turn_counter = 0u64;
    let mut stop = AgentLoopStop::Completed;
    let mut suspend_reason: Option<SuspendReason> = None;
    let mut last_batch_terminated = false;
    let mut last_completed_turn: Option<AgentTurnContext> = None;
    let mut last_synced_active_tools: Option<Vec<String>> = None;

    'run: loop {
        let mut should_continue = true;
        while should_continue || !pending.is_empty() {
            turn_counter = turn_counter.saturating_add(1);
            let turn_id = format!("turn-{turn_counter}");
            let turn_span =
                response_services
                    .telemetry
                    .start_span::<TurnSpan>(TelemetryTurnStart {
                        lane_name: "main".to_string(),
                        operation_id: run_id.to_string(),
                        turn_id: turn_id.clone(),
                    });
            let turn_telemetry = turn_span.child_context();
            let turn_scheduler = scheduler
                .clone()
                .with_telemetry(turn_telemetry.clone(), Some(turn_id.clone()));

            if let Some(previous_turn) = last_completed_turn.take() {
                if let Some(update) = turn_control
                    .prepare_next_turn(previous_turn, signal.clone())
                    .await?
                {
                    if let Some(next_context) = update.context {
                        if next_context.system_prompt != context.system_prompt {
                            // A controller's run-local replacement must survive the
                            // next loadout render, just like an agent-start override.
                            config.prompt_state = config
                                .prompt_state
                                .take()
                                .map(|state| state.with_text(next_context.system_prompt.clone()));
                        }
                        context = Arc::new(next_context);
                        last_synced_active_tools = None;
                    }
                    if let Some(provider_id) = update.provider_id {
                        config.provider_id = provider_id;
                    }
                    if let Some(model_id) = update.model_id {
                        config.model_id = model_id;
                    }
                    if let Some(thinking_level) = update.thinking_level {
                        config.thinking_level = thinking_level;
                    }
                }
                // Preparation can queue new steering. Preserve an already
                // drained batch so one-at-a-time delivery stays one-at-a-time.
                if pending.is_empty() {
                    pending = queues.drain_steering().await;
                }
                emit(&events, AgentEvent::TurnStart, &signal).await?;
            }

            if let Some((assistant, plans)) = initial_tool_recovery.take() {
                tool_iterations = tool_iterations.saturating_add(1);
                let batch = turn_scheduler
                    .execute_recovery_batch(
                        &run_id,
                        &assistant,
                        Arc::clone(&context),
                        plans,
                        config.tool_execution,
                        signal.clone(),
                        Arc::clone(&events),
                    )
                    .await
                    .map_err(|error| AgentLoopError::ToolScheduling(error.to_string()))?;
                should_continue = !batch.terminate;
                last_batch_terminated = batch.terminate;
                let tool_results = batch.messages;
                {
                    let ctx = Arc::make_mut(&mut context);
                    if let Some(last_assistant_pos) =
                        ctx.messages.iter().rposition(Message::is_assistant)
                    {
                        ctx.messages.truncate(last_assistant_pos + 1);
                    }
                    for result in &tool_results {
                        if !result.is_error
                            && let Some(names) = &result.added_tool_names
                        {
                            let additions = registries.tool_additions(names, &ctx.active_tools);
                            ctx.active_tools.extend(additions);
                        }
                        ctx.messages.push(Message::tool_result(result.clone()));
                    }
                }
                for result in batch.new_messages {
                    Arc::make_mut(&mut new_messages).push(Message::tool_result(result));
                }

                emit(
                    &events,
                    AgentEvent::TurnEnd {
                        message: assistant.clone().into(),
                        tool_results: tool_results.clone(),
                    },
                    &signal,
                )
                .await?;

                if batch.suspended.is_some() || suspend.is_suspended() {
                    stop = AgentLoopStop::Suspended;
                    suspend_reason = batch.suspended.or_else(|| suspend.reason());
                    break 'run;
                }

                let completed_turn = AgentTurnContext {
                    message: Arc::new(assistant),
                    tool_results: Arc::new(tool_results),
                    context: Arc::clone(&context),
                    new_messages: Arc::clone(&new_messages),
                };
                if turn_control
                    .should_stop_after_turn(completed_turn.clone(), signal.clone())
                    .await?
                {
                    break 'run;
                }
                should_continue |= turn_control
                    .should_continue_after_turn(completed_turn.clone(), signal.clone())
                    .await?;
                last_completed_turn = Some(completed_turn);
                pending = queues.drain_steering().await;
                continue;
            }

            let step_span = turn_telemetry.start_span::<StepSpan>(StepStart {
                lane_name: "main".to_string(),
                operation_id: run_id.to_string(),
                kind: StepKind::Assistant,
                attempt: 1,
                compaction_reason: None,
            });
            let mut turn_response_services = AssistantResponseServices {
                stream_fn: response_services.stream_fn.clone(),
                generation: response_services.generation,
                registries: Arc::clone(&response_services.registries),
                plugins: Arc::clone(&response_services.plugins),
                provider_plugins: Arc::clone(&response_services.provider_plugins),
                turn_control: Arc::clone(&response_services.turn_control),
                telemetry: step_span.child_context(),
                events: Arc::clone(&response_services.events),
            };
            let assistant = if let Some(deferred_handle) = initial_deferred_recovery.take() {
                let res = poll_deferred_until_settled(
                    &run_id,
                    deferred_handle,
                    true,
                    Arc::make_mut(&mut context),
                    &config,
                    &turn_response_services,
                    intent_sink.as_deref(),
                    signal.clone(),
                )
                .await;
                if res.is_err() {
                    step_span.set_end_attributes(StepEnd {
                        outcome: Some(StepOutcome::Failed),
                    });
                    step_span.set_status(SpanStatus::Error);
                }
                res?
            } else {
                let tools = match initial_tools.take() {
                    Some(tools) => tools,
                    None => registries
                        .prepare_tool_loadout(&context.active_tools)
                        .map_err(|error| AgentLoopError::ProviderNotFound(error.to_string()))?,
                };
                let tools_unchanged = last_synced_active_tools.as_deref()
                    == Some(context.active_tools.as_slice())
                    && !pending
                        .iter()
                        .any(|message| matches!(message, Message::System(_)));
                if !tools_unchanged {
                    if let Some(prompt) = &config.prompt_state {
                        let prompt = prompt
                            .with_active_tools(&context.active_tools)
                            .map_err(AgentLoopError::Event)?;
                        Arc::make_mut(&mut context).system_prompt = prompt.text().to_string();
                        if let Some(update) = prompt.section_update(&context.messages, now_ms()) {
                            pending.insert(0, Message::system(update));
                        }
                        config.prompt_state = Some(prompt);
                    }
                    crate::tool_declarations::declare_tool_changes(
                        &context.messages,
                        &mut pending,
                        &tools.declarations,
                        now_ms(),
                    );
                    last_synced_active_tools = Some(context.active_tools.clone());
                }
                for message in std::mem::take(&mut pending) {
                    emit(
                        &events,
                        AgentEvent::MessageStart {
                            message: message.clone(),
                        },
                        &signal,
                    )
                    .await?;
                    let message = emit_message_end(&events, &signal, message).await?;
                    Arc::make_mut(&mut context).messages.push(message.clone());
                    Arc::make_mut(&mut new_messages).push(message);
                }

                // Pi enters the turn even when cancellation raced with queue
                // polling: already-drained steering is committed before the
                // aborted assistant closes the turn. Avoid returning early here,
                // otherwise those messages disappear from the observable run.
                if signal.is_aborted() {
                    // No provider request has begun. Settle this local response with
                    // the current turn's catalog identity and requested thinking level,
                    // not the previous assistant's model or an RPC-only decoration.
                    let stamp = AssistantResponseStamp::new(config.thinking_level);
                    let mut assistant = provider_failure_message(
                        &config,
                        "This operation was aborted".to_string(),
                        StopReason::Aborted,
                    );
                    if let Some(model) = registries.model(&config.provider_id, &config.model_id) {
                        assistant.api.clone_from(&model.api);
                    }
                    let assistant =
                        emit_message_pair(&events, &signal, &assistant, Some(&stamp)).await?;
                    Arc::make_mut(&mut context)
                        .messages
                        .push(Message::assistant(assistant.clone()));
                    Arc::make_mut(&mut new_messages).push(Message::assistant(assistant.clone()));
                    emit(
                        &events,
                        AgentEvent::TurnEnd {
                            message: assistant.into(),
                            tool_results: Vec::new(),
                        },
                        &signal,
                    )
                    .await?;
                    stop = AgentLoopStop::Aborted;
                    break 'run;
                }

                if suspend.is_suspended() {
                    stop = AgentLoopStop::Suspended;
                    suspend_reason = suspend.reason();
                    break 'run;
                }

                if let Some(intent_sink) = &intent_sink {
                    intent_sink
                        .record_assistant_step_attempt()
                        .await
                        .map_err(AgentLoopError::Event)?;
                }
                turn_response_services.telemetry = step_span.child_context();
                let mut assistant = match stream_assistant_response(
                    &run_id,
                    Arc::make_mut(&mut context),
                    &config,
                    &turn_response_services,
                    signal.clone(),
                    tools,
                )
                .await
                {
                    Ok(msg) => msg,
                    Err(err) => {
                        step_span.set_end_attributes(StepEnd {
                            outcome: Some(StepOutcome::Failed),
                        });
                        step_span.set_status(SpanStatus::Error);
                        return Err(err);
                    }
                };
                if assistant.stop_reason == StopReason::Deferred {
                    pop_trailing_deferred_assistant(Arc::make_mut(&mut context));
                    let handle = *assistant
                        .deferred
                        .clone()
                        .expect("validated DeferredHandle on StopReason::Deferred");
                    assistant = poll_deferred_until_settled(
                        &run_id,
                        handle,
                        false,
                        Arc::make_mut(&mut context),
                        &config,
                        &turn_response_services,
                        intent_sink.as_deref(),
                        signal.clone(),
                    )
                    .await?;
                }
                assistant
            };
            let step_outcome = match assistant.stop_reason {
                StopReason::Aborted => StepOutcome::Aborted,
                StopReason::Error => StepOutcome::Failed,
                StopReason::Deferred => StepOutcome::Deferred,
                _ => StepOutcome::Succeeded,
            };
            step_span.set_end_attributes(StepEnd {
                outcome: Some(step_outcome),
            });
            if assistant.stop_reason == StopReason::Error {
                step_span.set_status(SpanStatus::Error);
            }
            step_span.finish();
            Arc::make_mut(&mut new_messages).push(Message::assistant(assistant.clone()));

            if matches!(
                assistant.stop_reason,
                StopReason::Error | StopReason::Aborted
            ) {
                emit(
                    &events,
                    AgentEvent::TurnEnd {
                        message: assistant.clone().into(),
                        tool_results: Vec::new(),
                    },
                    &signal,
                )
                .await?;
                stop = if assistant.stop_reason == StopReason::Aborted {
                    AgentLoopStop::Aborted
                } else {
                    AgentLoopStop::ProviderError
                };
                break 'run;
            }

            let calls = assistant.tool_calls();
            let mut tool_results = Vec::new();
            let mut batch_suspended: Option<SuspendReason> = None;
            should_continue = false;
            if !calls.is_empty() {
                tool_iterations = tool_iterations.saturating_add(1);
                if let Some(limit) = config.max_tool_iterations
                    && tool_iterations > limit
                {
                    let batch = fail_unexecuted_tool_calls(
                        calls,
                        &signal,
                        Arc::clone(&events),
                        now_ms(),
                        move |call| {
                            format!(
                                "Tool call \"{}\" was not executed: the maximum of {limit} tool iterations was reached.",
                                call.name
                            )
                        },
                    )
                    .await?;
                    tool_results = batch.messages;
                    for result in &tool_results {
                        let message = Message::tool_result(result.clone());
                        Arc::make_mut(&mut context).messages.push(message.clone());
                        Arc::make_mut(&mut new_messages).push(message);
                    }
                    emit(
                        &events,
                        AgentEvent::TurnEnd {
                            message: assistant.into(),
                            tool_results,
                        },
                        &signal,
                    )
                    .await?;
                    stop = AgentLoopStop::MaxToolIterations;
                    break 'run;
                }

                let batch = if assistant.stop_reason == StopReason::Length {
                    fail_truncated_tool_calls(calls, &signal, Arc::clone(&events), now_ms()).await?
                } else {
                    turn_scheduler
                        .execute_batch(
                            &run_id,
                            &assistant,
                            Arc::clone(&context),
                            calls,
                            config.tool_execution,
                            signal.clone(),
                            Arc::clone(&events),
                        )
                        .await
                        .map_err(|error| AgentLoopError::ToolScheduling(error.to_string()))?
                };
                should_continue = !batch.terminate && batch.suspended.is_none();
                last_batch_terminated = batch.terminate;
                batch_suspended = batch.suspended;
                tool_results = batch.messages;
                for result in &tool_results {
                    if !result.is_error
                        && let Some(names) = &result.added_tool_names
                    {
                        let additions = registries.tool_additions(names, &context.active_tools);
                        Arc::make_mut(&mut context).active_tools.extend(additions);
                    }
                    let message = Message::tool_result(result.clone());
                    Arc::make_mut(&mut context).messages.push(message.clone());
                    Arc::make_mut(&mut new_messages).push(message);
                }
            }

            emit(
                &events,
                AgentEvent::TurnEnd {
                    message: assistant.clone().into(),
                    tool_results: tool_results.clone(),
                },
                &signal,
            )
            .await?;

            if batch_suspended.is_some() || suspend.is_suspended() {
                stop = AgentLoopStop::Suspended;
                suspend_reason = batch_suspended.or_else(|| suspend.reason());
                break 'run;
            }

            let completed_turn = AgentTurnContext {
                message: Arc::new(assistant),
                tool_results: Arc::new(tool_results),
                context: Arc::clone(&context),
                new_messages: Arc::clone(&new_messages),
            };
            if turn_control
                .should_stop_after_turn(completed_turn.clone(), signal.clone())
                .await?
            {
                break 'run;
            }
            should_continue |= turn_control
                .should_continue_after_turn(completed_turn.clone(), signal.clone())
                .await?;
            last_completed_turn = Some(completed_turn);

            // Steering is polled after every completed turn, including a final
            // text-only turn and a terminating tool batch. This matches Pi's
            // contract: steering may keep an otherwise settled run alive.
            pending = queues.drain_steering().await;
        }

        if stop != AgentLoopStop::Completed {
            break;
        }
        let follow_up = queues.drain_follow_up().await;
        if follow_up.is_empty() {
            if last_batch_terminated {
                stop = AgentLoopStop::TerminatedByTools;
            }
            break;
        }
        last_batch_terminated = false;
        pending = follow_up;
    }

    emit(
        &events,
        AgentEvent::AgentEnd {
            messages: new_messages.as_ref().clone(),
        },
        &signal,
    )
    .await?;

    Ok(AgentLoopOutcome {
        new_messages: Arc::unwrap_or_clone(new_messages),
        final_context: Arc::unwrap_or_clone(context),
        stop,
        suspend_reason,
    })
}

struct AssistantResponseStamp {
    started: std::time::Instant,
    started_at: i64,
    thinking_level: ThinkingLevel,
}

impl AssistantResponseStamp {
    fn new(thinking_level: ThinkingLevel) -> Self {
        Self {
            started: std::time::Instant::now(),
            started_at: now_ms(),
            thinking_level,
        }
    }
    fn finish(&self, message: AssistantMessage) -> AssistantMessage {
        self.finish_with_ttft(message, None)
    }
    fn finish_with_ttft(
        &self,
        mut message: AssistantMessage,
        ttft_ms: Option<u64>,
    ) -> AssistantMessage {
        // Forwarded/cached responses and explicitly timed provider responses keep
        // their provenance. Pi only times a response that started in this request.
        if message.timestamp_ms >= self.started_at {
            if message.duration_ms.is_none() {
                message.duration_ms =
                    Some((self.started.elapsed().as_secs_f64() * 1000.0).round() as u64);
            }
            if message.ttft_ms.is_none() {
                message.ttft_ms = ttft_ms;
            }
        }
        message.thinking_level = Some(self.thinking_level);
        message.normalize_text_phases();
        message
    }
}

async fn stream_assistant_response(
    run_id: &RunId,
    context: &mut AgentContext,
    config: &AgentLoopConfig,
    services: &AssistantResponseServices,
    signal: AbortSignal,
    loadout: PreparedToolLoadout,
) -> Result<AssistantMessage, AgentLoopError> {
    let generation = services.generation;
    let registries = Arc::clone(&services.registries);
    let plugins = Arc::clone(&services.plugins);
    let provider_plugins = Arc::clone(&services.provider_plugins);
    let events = Arc::clone(&services.events);

    let mut request_messages = if plugins.has_hooks(pi_contract::AgentHook::Context) {
        let hook_span = services.telemetry.start_span::<HookSpan>(HookStart {
            lane_name: "main".to_string(),
            operation_id: Some(run_id.to_string()),
            name: pi_contract::AgentHook::Context.as_str().to_string(),
            registration_id: None,
        });
        let res = plugins
            .context(run_id, &signal, context.messages.clone())
            .await;
        match res {
            Ok(msgs) => {
                hook_span.set_end_attributes(HookEnd {
                    outcome: Some(HookOutcome::Completed),
                });
                hook_span.finish();
                msgs
            }
            Err(error) => {
                hook_span.set_end_attributes(HookEnd {
                    outcome: Some(HookOutcome::Failed),
                });
                hook_span.set_status(SpanStatus::Error);
                hook_span.finish();
                return Err(AgentLoopError::Event(error.to_string()));
            }
        }
    } else {
        context.messages.clone()
    };
    if let Some(transform) = &config.transform_context {
        request_messages = transform.call(request_messages, signal.clone()).await;
    }
    crate::tool_declarations::hide_request_declarations(
        &mut request_messages,
        &loadout.hidden_tools,
    );
    if let Some(prompt) = &config.prompt_state
        && prompt.is_forced()
    {
        if prompt.has_sections() {
            let timestamp_ms = request_messages
                .iter()
                .find_map(|message| match message {
                    Message::System(system) => Some(system.timestamp_ms),
                    _ => None,
                })
                .unwrap_or_else(now_ms);
            if prompt.has_head_override() {
                // Explicit `forceSystemPrompt` / `with_text` or base-prompt transform
                // (e.g. child subagent specialization, daemon static prefix reshaping).
                // Collapse leading system messages into `head` while preserving later
                // mid-conversation tool-declaration deltas (`tools_added`/`tools_removed`)
                // so providers with mid-convo tool support keep top-level `tools` cached.
                let leading_system_count = request_messages
                    .iter()
                    .take_while(|message| matches!(message, Message::System(_)))
                    .count();
                let leading_tools = pi_core::SystemMessage::current_tools(
                    &request_messages[..leading_system_count],
                );
                let head_text = prompt.head_text();
                let head = pi_core::SystemMessage {
                    content: if head_text.is_empty() {
                        Vec::new()
                    } else {
                        pi_core::SystemMessage::text(head_text.into_owned(), timestamp_ms).content
                    },
                    sections: Vec::new(),
                    tools_added: (!leading_tools.is_empty()).then_some(leading_tools),
                    tools_removed: None,
                    timestamp_ms,
                };
                request_messages.drain(..leading_system_count);
                request_messages.retain_mut(|message| match message {
                    Message::System(system) => {
                        let keep = system
                            .tools_added
                            .as_ref()
                            .is_some_and(|tools| !tools.is_empty())
                            || system
                                .tools_removed
                                .as_ref()
                                .is_some_and(|tools| !tools.is_empty());
                        if keep && (!system.content.is_empty() || !system.sections.is_empty()) {
                            let system = Arc::make_mut(system);
                            system.content.clear();
                            system.sections.clear();
                        }
                        keep
                    }
                    _ => true,
                });
                request_messages.insert(0, Message::system(head));
            } else if let Some(suffix) = prompt.transient_head_suffix() {
                // Non-persisted session-stable suffix (e.g. Hermes frozen `MEMORY.md`/`USER.md`).
                // Project onto the leading `Message::System` without collapsing mid-conversation
                // section or tool deltas so the leading prefix and tools stay byte-identical.
                if let Some(Message::System(head)) = request_messages.first_mut() {
                    let head = Arc::make_mut(head);
                    head.sections
                        .push(("transient_context".to_owned(), Some(suffix)));
                } else {
                    request_messages.insert(
                        0,
                        Message::system(pi_core::SystemMessage {
                            content: Vec::new(),
                            sections: vec![("transient_context".to_owned(), Some(suffix))],
                            tools_added: None,
                            tools_removed: None,
                            timestamp_ms,
                        }),
                    );
                }
            }
            if let Some(turn_message) = prompt.transient_turn_message(timestamp_ms) {
                // Non-persisted per-turn dynamic context (e.g. external memory prefetch,
                // daemon per-wake context). Anchor before the current turn's user message
                // so `messages[0]`, top-level `tools`, prior turns, and tool-call steps
                // within the current turn keep a stable prefix cache.
                let insert_at = request_messages
                    .iter()
                    .rposition(|message| matches!(message, Message::User(_)))
                    .unwrap_or(request_messages.len());
                request_messages.insert(insert_at, Message::system(turn_message));
            }
        } else {
            request_messages.retain_mut(|message| match message {
                Message::System(system) => {
                    let keep = system
                        .tools_added
                        .as_ref()
                        .is_some_and(|tools| !tools.is_empty())
                        || system
                            .tools_removed
                            .as_ref()
                            .is_some_and(|tools| !tools.is_empty());
                    if keep && (!system.content.is_empty() || !system.sections.is_empty()) {
                        let system = Arc::make_mut(system);
                        system.content.clear();
                        system.sections.clear();
                    }
                    keep
                }
                _ => true,
            });
        }
    }
    let request_messages: Vec<Message> = config
        .convert_to_llm
        .call(request_messages)
        .await
        .into_iter()
        .map(|message| filter_blocked_images(message, config.block_images))
        .collect();
    let system_prompt = match &config.prompt_state {
        Some(prompt) if prompt.has_sections() => "",
        Some(prompt) if prompt.is_forced() => prompt.text(),
        _ => &context.system_prompt,
    };
    let model_spec = registries
        .model(&config.provider_id, &config.model_id)
        .cloned();
    let model_cost = model_spec.as_ref().map(|model| model.cost.clone());
    let api = model_spec
        .as_ref()
        .map_or_else(|| "unknown".to_string(), |model| model.api.clone());
    let request = ProviderRequest {
        model: config.model_id.clone(),
        model_spec,
        system_prompt: system_prompt.to_string(),
        messages: request_messages,
        tools: loadout.tools,
        thinking_level: config.thinking_level,
        thinking_budgets: config.thinking_budgets,
        max_output_tokens: None,
        cache_retention: config.cache_retention,
        headers: Default::default(),
        sampling_params: Default::default(),
        session_id: config.session_id.clone(),
        service_tier: None,
        thinking_display: None,
        metadata_user_id: None,
        deferred: false,
    };

    events.record_context_request(&request);
    services
        .turn_control
        .on_provider_request(&config.provider_id, &request);
    let call_context = ProviderCallContext::new(
        generation,
        config.provider_id.clone(),
        config.model_id.clone(),
        provider_plugins,
    );
    let telemetry_span = services
        .telemetry
        .start_span::<AiRequestSpan>(AiRequestStart {
            operation: AiOperation::Stream,
            provider: config.provider_id.to_string(),
            model: config.model_id.to_string(),
            api: api.clone(),
            streaming: true,
            deferred: None,
        });
    let stamp = AssistantResponseStamp::new(config.thinking_level);
    let request_started = stamp.started;
    let chunk_count = 0_u64;
    let time_to_first_chunk_ms = None;
    let stream_result = tokio::select! {
        biased;
        () = signal.wait() => {
            let mut message = provider_failure_message(config, "Request aborted".to_string(), StopReason::Aborted);
            message.api = api.clone();
            let message = emit_message_pair(&events, &signal, &message, Some(&stamp)).await?;
            context.messages.push(Message::assistant(message.clone()));
            finish_ai_request(&telemetry_span, &message, 0, None);
            return Ok(message);
        }
        result = services.stream_fn.call(request, call_context, signal.child()) => result,
    };
    let stream = match stream_result {
        Ok(AssistantResponse::Stream(stream)) => stream,
        Ok(AssistantResponse::Complete(mut message)) => {
            if message.stop_reason == StopReason::Deferred {
                if message.deferred.is_none() {
                    let mut failed = provider_failure_message(
                        config,
                        "provider protocol error: StopReason::Deferred missing DeferredHandle"
                            .to_string(),
                        StopReason::Error,
                    );
                    failed.api = api.clone();
                    let failed = emit_message_pair(&events, &signal, &failed, Some(&stamp)).await?;
                    context.messages.push(Message::assistant(failed.clone()));
                    let elapsed_ms =
                        u64::try_from(request_started.elapsed().as_millis()).unwrap_or(u64::MAX);
                    finish_ai_request(&telemetry_span, &failed, 1, Some(elapsed_ms));
                    return Ok(failed);
                }
                message.usage = Usage::default();
            } else if let Some(cost) = &model_cost
                && message.usage.cost.total_from_provider != Some(true)
            {
                message.usage.cost = cost.calculate(&message.usage);
            }
            let message = emit_message_pair(&events, &signal, &message, Some(&stamp)).await?;
            if message.stop_reason != StopReason::Deferred {
                context.messages.push(Message::assistant(message.clone()));
            }
            let elapsed_ms =
                u64::try_from(request_started.elapsed().as_millis()).unwrap_or(u64::MAX);
            finish_ai_request(&telemetry_span, &message, 1, Some(elapsed_ms));
            return Ok(message);
        }
        Err(StreamFnError::ProviderNotFound(provider_id)) => {
            return Err(AgentLoopError::ProviderNotFound(provider_id.to_string()));
        }
        Err(StreamFnError::Provider(error)) => {
            let (stop_reason, reason_text) =
                if matches!(error, ProviderError::Aborted) || signal.is_aborted() {
                    (StopReason::Aborted, "Request aborted".to_string())
                } else {
                    (StopReason::Error, error.to_string())
                };
            let mut message = provider_failure_message(config, reason_text, stop_reason);
            message.api = api.clone();
            let message = emit_message_pair(&events, &signal, &message, Some(&stamp)).await?;
            context.messages.push(Message::assistant(message.clone()));
            finish_ai_request(
                &telemetry_span,
                &message,
                chunk_count,
                time_to_first_chunk_ms,
            );
            return Ok(message);
        }
    };
    let mut response = response_stream::ResponseStream::new(stream, model_cost, request_started);
    let mut started = false;

    loop {
        let item = tokio::select! {
            biased;
            () = signal.wait() => {
                // Deliver parsed deltas in order before closing their blocks.
                // Cancellation stops source polling, not already accepted events.
                while let Some(pending) = response.pop_pending() {
                    let Ok(pending) = pending else { break };
                    if let Some(update) = pending.update {
                        emit(&events, AgentEvent::MessageUpdate { stream: response.assembler.stream(), update }, &signal).await?;
                    }
                }
                for update in response.assembler.close_interrupted_content().map_err(|error| AgentLoopError::Assembly(error.to_string()))? {
                    emit(&events, AgentEvent::MessageUpdate { stream: response.assembler.stream(), update }, &signal).await?;
                }
                let message = response.assembler.failure_message(StopReason::Aborted, "Request was aborted");
                if !started {
                    emit(&events, AgentEvent::MessageStart { message: Message::assistant(message.clone()) }, &signal).await?;
                }
                let message = message_as_assistant(
                    emit_message_end(
                        &events,
                        &signal,
                        Message::assistant(
                            stamp.finish_with_ttft(message, response.time_to_first_token_ms),
                        ),
                    )
                    .await?,
                )?;
                if started {
                    replace_last_assistant(context, message.clone());
                } else {
                    context.messages.push(Message::assistant(message.clone()));
                }
                finish_ai_request(
                    &telemetry_span,
                    &message,
                    response.chunk_count,
                    response.time_to_first_chunk_ms,
                );
                return Ok(message);
            }
            item = response.next() => item,
        };
        let Some(item) = item else {
            break;
        };
        let update = match item {
            Ok(update) => update,
            Err(failure) => {
                let message = match failure {
                    response_stream::StreamFailure::Aborted => {
                        for update in response
                            .assembler
                            .close_interrupted_content()
                            .map_err(|error| AgentLoopError::Assembly(error.to_string()))?
                        {
                            emit(
                                &events,
                                AgentEvent::MessageUpdate {
                                    stream: response.assembler.stream(),
                                    update,
                                },
                                &signal,
                            )
                            .await?;
                        }
                        response
                            .assembler
                            .failure_message(StopReason::Aborted, "Request was aborted")
                    }
                    response_stream::StreamFailure::Error(error) => {
                        if signal.is_aborted() {
                            for update in response
                                .assembler
                                .close_interrupted_content()
                                .map_err(|error| AgentLoopError::Assembly(error.to_string()))?
                            {
                                emit(
                                    &events,
                                    AgentEvent::MessageUpdate {
                                        stream: response.assembler.stream(),
                                        update,
                                    },
                                    &signal,
                                )
                                .await?;
                            }
                            response
                                .assembler
                                .failure_message(StopReason::Aborted, "Request was aborted")
                        } else {
                            response.assembler.failure_message(StopReason::Error, error)
                        }
                    }
                };
                let message = commit_failed_assistant(
                    context,
                    &events,
                    &signal,
                    message,
                    started,
                    &stamp,
                    response.time_to_first_token_ms,
                )
                .await?;
                finish_ai_request(
                    &telemetry_span,
                    &message,
                    response.chunk_count,
                    response.time_to_first_chunk_ms,
                );
                return Ok(message);
            }
        };
        if update.started && !started {
            let partial = Arc::new(
                response
                    .assembler
                    .snapshot()
                    .map_err(|error| AgentLoopError::Assembly(error.to_string()))?,
            );
            context
                .messages
                .push(Message::Assistant(Arc::clone(&partial)));
            response
                .emit(
                    &events,
                    AgentEvent::MessageStart {
                        message: Message::Assistant(partial),
                    },
                    &signal,
                )
                .await?;
            started = true;
        } else if let Some(stream_update) = update.update {
            let stream_handle = response.assembler.stream();
            if !events
                .try_emit_message_update_fast(&stream_handle, &stream_update)
                .map_err(|error| AgentLoopError::Event(error.to_string()))?
            {
                response
                    .emit(
                        &events,
                        AgentEvent::MessageUpdate {
                            stream: stream_handle,
                            update: stream_update,
                        },
                        &signal,
                    )
                    .await?;
            }
        }
    }

    let mut final_message = match response.assembler.finish() {
        Ok(message) => message,
        Err(error) => {
            let message = response
                .assembler
                .failure_message(StopReason::Error, error.to_string());
            let message = commit_failed_assistant(
                context,
                &events,
                &signal,
                message,
                started,
                &stamp,
                response.time_to_first_token_ms,
            )
            .await?;
            finish_ai_request(
                &telemetry_span,
                &message,
                response.chunk_count,
                response.time_to_first_chunk_ms,
            );
            return Ok(message);
        }
    };
    if final_message.stop_reason == StopReason::Deferred {
        if final_message.deferred.is_none() {
            let message = response.assembler.failure_message(
                StopReason::Error,
                "provider protocol error: StopReason::Deferred missing DeferredHandle",
            );
            let message = commit_failed_assistant(
                context,
                &events,
                &signal,
                message,
                started,
                &stamp,
                response.time_to_first_token_ms,
            )
            .await?;
            finish_ai_request(
                &telemetry_span,
                &message,
                response.chunk_count,
                response.time_to_first_chunk_ms,
            );
            return Ok(message);
        }
        final_message.usage = Usage::default();
    }
    if started {
        replace_last_assistant(context, final_message.clone());
    } else {
        context
            .messages
            .push(Message::assistant(final_message.clone()));
        emit(
            &events,
            AgentEvent::MessageStart {
                message: Message::assistant(final_message.clone()),
            },
            &signal,
        )
        .await?;
    }
    let final_message = message_as_assistant(
        emit_message_end(
            &events,
            &signal,
            Message::assistant(
                stamp.finish_with_ttft(final_message, response.time_to_first_token_ms),
            ),
        )
        .await?,
    )?;
    if final_message.stop_reason == StopReason::Deferred {
        pop_trailing_deferred_assistant(context);
    } else {
        replace_last_assistant(context, final_message.clone());
    }
    finish_ai_request(
        &telemetry_span,
        &final_message,
        response.chunk_count,
        response.time_to_first_chunk_ms,
    );
    Ok(final_message)
}

fn pop_trailing_deferred_assistant(context: &mut AgentContext) {
    if matches!(
        context.messages.last(),
        Some(Message::Assistant(assistant)) if assistant.stop_reason == StopReason::Deferred
    ) {
        context.messages.pop();
    }
}

#[allow(clippy::too_many_arguments)]
async fn poll_deferred_until_settled(
    _run_id: &RunId,
    initial_handle: pi_core::DeferredHandle,
    skip_initial_delay: bool,
    context: &mut AgentContext,
    config: &AgentLoopConfig,
    services: &AssistantResponseServices,
    intent_sink: Option<&dyn ToolIntentSink>,
    signal: AbortSignal,
) -> Result<AssistantMessage, AgentLoopError> {
    const DEFAULT_POLL_INTERVAL_MS: u64 = 2_000;
    const MIN_POLL_INTERVAL_MS: u64 = 500;
    const MAX_POLL_INTERVAL_MS: u64 = 30_000;
    const BACKOFF_CEILING_MS: u64 = 15_000;
    const MAX_TRANSIENT_POLL_RETRIES: u32 = 3;

    let Some(provider) = services.registries.provider(&initial_handle.provider) else {
        return Err(AgentLoopError::ProviderNotFound(
            initial_handle.provider.to_string(),
        ));
    };
    let catalog_model_spec = services
        .registries
        .model(&initial_handle.provider, &initial_handle.model_id)
        .cloned();
    let model_cost = catalog_model_spec.as_ref().map(|model| model.cost.clone());
    let model_spec =
        catalog_model_spec.unwrap_or_else(|| fallback_deferred_model_spec(&initial_handle));
    let api = initial_handle.api.clone();

    let mut current_handle = initial_handle;
    let mut base_delay_ms = current_handle
        .poll_after_ms
        .unwrap_or(DEFAULT_POLL_INTERVAL_MS)
        .clamp(MIN_POLL_INTERVAL_MS, MAX_POLL_INTERVAL_MS);
    let mut next_delay_ms = if skip_initial_delay { 0 } else { base_delay_ms };
    let mut transient_retries = 0_u32;

    loop {
        if current_handle
            .expires_at
            .is_some_and(|expires_at| now_ms() >= expires_at)
        {
            let failed = deferred_failure_message(
                &current_handle,
                &api,
                format!(
                    "Deferred response {} expired before completion",
                    current_handle.id
                ),
                StopReason::Error,
            );
            return commit_settled_deferred(
                failed,
                context,
                config,
                services,
                intent_sink,
                &model_cost,
                &signal,
            )
            .await;
        }

        if signal.is_aborted() {
            cancel_deferred_best_effort(provider.as_ref(), &model_spec, &current_handle, services)
                .await;
            let aborted = deferred_failure_message(
                &current_handle,
                &api,
                "Request aborted".to_string(),
                StopReason::Aborted,
            );
            return commit_settled_deferred(
                aborted,
                context,
                config,
                services,
                intent_sink,
                &model_cost,
                &signal,
            )
            .await;
        }

        if next_delay_ms > 0 {
            tokio::select! {
                biased;
                () = signal.wait() => {
                    cancel_deferred_best_effort(provider.as_ref(), &model_spec, &current_handle, services).await;
                    let aborted = deferred_failure_message(
                        &current_handle,
                        &api,
                        "Request aborted".to_string(),
                        StopReason::Aborted,
                    );
                    return commit_settled_deferred(
                        aborted,
                        context,
                        config,
                        services,
                        intent_sink,
                        &model_cost,
                        &signal,
                    )
                    .await;
                }
                () = tokio::time::sleep(std::time::Duration::from_millis(next_delay_ms)) => {}
            }
        }

        if current_handle
            .expires_at
            .is_some_and(|expires_at| now_ms() >= expires_at)
        {
            let failed = deferred_failure_message(
                &current_handle,
                &api,
                format!(
                    "Deferred response {} expired before completion",
                    current_handle.id
                ),
                StopReason::Error,
            );
            return commit_settled_deferred(
                failed,
                context,
                config,
                services,
                intent_sink,
                &model_cost,
                &signal,
            )
            .await;
        }

        let call_context = ProviderCallContext::new(
            services.generation,
            current_handle.provider.clone(),
            current_handle.model_id.clone(),
            Arc::clone(&services.provider_plugins),
        );
        let telemetry_span = services
            .telemetry
            .start_span::<AiRequestSpan>(AiRequestStart {
                operation: AiOperation::FetchDeferred,
                provider: current_handle.provider.to_string(),
                model: current_handle.model_id.to_string(),
                api: api.clone(),
                streaming: false,
                deferred: Some(true),
            });
        let poll_started = std::time::Instant::now();
        let poll_result = tokio::select! {
            biased;
            () = signal.wait() => {
                cancel_deferred_best_effort(provider.as_ref(), &model_spec, &current_handle, services).await;
                let aborted = deferred_failure_message(
                    &current_handle,
                    &api,
                    "Request aborted".to_string(),
                    StopReason::Aborted,
                );
                finish_ai_request(&telemetry_span, &aborted, 0, None);
                return commit_settled_deferred(
                    aborted,
                    context,
                    config,
                    services,
                    intent_sink,
                    &model_cost,
                    &signal,
                )
                .await;
            }
            res = fetch_deferred_message(
                provider.as_ref(),
                &model_spec,
                &current_handle,
                call_context,
                &model_cost,
                signal.child(),
            ) => res,
        };
        let elapsed_ms = u64::try_from(poll_started.elapsed().as_millis()).unwrap_or(u64::MAX);

        match poll_result {
            Err(pi_contract::ProviderError::Aborted) => {
                cancel_deferred_best_effort(
                    provider.as_ref(),
                    &model_spec,
                    &current_handle,
                    services,
                )
                .await;
                let aborted = deferred_failure_message(
                    &current_handle,
                    &api,
                    "Request aborted".to_string(),
                    StopReason::Aborted,
                );
                finish_ai_request(&telemetry_span, &aborted, 0, Some(elapsed_ms));
                return commit_settled_deferred(
                    aborted,
                    context,
                    config,
                    services,
                    intent_sink,
                    &model_cost,
                    &signal,
                )
                .await;
            }
            Err(error) => {
                if signal.is_aborted() {
                    cancel_deferred_best_effort(
                        provider.as_ref(),
                        &model_spec,
                        &current_handle,
                        services,
                    )
                    .await;
                    let aborted = deferred_failure_message(
                        &current_handle,
                        &api,
                        "Request aborted".to_string(),
                        StopReason::Aborted,
                    );
                    finish_ai_request(&telemetry_span, &aborted, 0, Some(elapsed_ms));
                    return commit_settled_deferred(
                        aborted,
                        context,
                        config,
                        services,
                        intent_sink,
                        &model_cost,
                        &signal,
                    )
                    .await;
                }
                let err_text = error.to_string();
                // Classify the provider's own text, not the Rust diagnostic prefix.
                let provider_text = match &error {
                    pi_contract::ProviderError::Failure(text)
                    | pi_contract::ProviderError::Protocol(text) => text.as_str(),
                    pi_contract::ProviderError::Aborted => err_text.as_str(),
                };
                if transient_retries < MAX_TRANSIENT_POLL_RETRIES
                    && provider.classify_error(provider_text)
                        == pi_provider_core::ProviderErrorClass::Transient
                {
                    transient_retries = transient_retries.saturating_add(1);
                    let failed_probe = deferred_failure_message(
                        &current_handle,
                        &api,
                        err_text,
                        StopReason::Error,
                    );
                    finish_ai_request(&telemetry_span, &failed_probe, 0, Some(elapsed_ms));
                    next_delay_ms = 1_000_u64
                        .saturating_mul(1_u64 << (transient_retries - 1))
                        .clamp(MIN_POLL_INTERVAL_MS, BACKOFF_CEILING_MS);
                    continue;
                }
                let final_err = if transient_retries > 0 {
                    format!("Deferred poll exhausted retries ({transient_retries}): {err_text}")
                } else {
                    err_text
                };
                let failed =
                    deferred_failure_message(&current_handle, &api, final_err, StopReason::Error);
                finish_ai_request(&telemetry_span, &failed, 0, Some(elapsed_ms));
                return commit_settled_deferred(
                    failed,
                    context,
                    config,
                    services,
                    intent_sink,
                    &model_cost,
                    &signal,
                )
                .await;
            }
            Ok(polled) if polled.stop_reason == StopReason::Deferred => {
                transient_retries = 0;
                finish_ai_request(&telemetry_span, &polled, 0, Some(elapsed_ms));
                if let Some(updated) = polled.deferred {
                    let changed_interval = updated.poll_after_ms.is_some()
                        && updated.poll_after_ms != current_handle.poll_after_ms;
                    if let Some(ms) = updated.poll_after_ms {
                        current_handle.poll_after_ms = Some(ms);
                        base_delay_ms = ms.clamp(MIN_POLL_INTERVAL_MS, MAX_POLL_INTERVAL_MS);
                    }
                    if updated.expires_at.is_some() {
                        current_handle.expires_at = updated.expires_at;
                    }
                    if updated.data.is_some() {
                        current_handle.data = updated.data;
                    }
                    if changed_interval || next_delay_ms == 0 {
                        next_delay_ms = base_delay_ms;
                    } else {
                        let ceiling = BACKOFF_CEILING_MS.max(base_delay_ms);
                        next_delay_ms = (next_delay_ms.saturating_mul(3) / 2)
                            .clamp(MIN_POLL_INTERVAL_MS, ceiling);
                    }
                } else if next_delay_ms == 0 {
                    next_delay_ms = base_delay_ms;
                } else {
                    let ceiling = BACKOFF_CEILING_MS.max(base_delay_ms);
                    next_delay_ms =
                        (next_delay_ms.saturating_mul(3) / 2).clamp(MIN_POLL_INTERVAL_MS, ceiling);
                }
            }
            Ok(mut polled) => {
                if polled.stop_reason == StopReason::Error {
                    let err_text = polled
                        .error_message
                        .as_deref()
                        .unwrap_or("Unknown error")
                        .to_string();
                    if transient_retries < MAX_TRANSIENT_POLL_RETRIES
                        && provider.classify_error(&err_text)
                            == pi_provider_core::ProviderErrorClass::Transient
                    {
                        transient_retries = transient_retries.saturating_add(1);
                        finish_ai_request(&telemetry_span, &polled, 0, Some(elapsed_ms));
                        next_delay_ms = 1_000_u64
                            .saturating_mul(1_u64 << (transient_retries - 1))
                            .clamp(MIN_POLL_INTERVAL_MS, BACKOFF_CEILING_MS);
                        continue;
                    }
                    if transient_retries > 0 {
                        polled.error_message = Some(format!(
                            "Deferred poll exhausted retries ({transient_retries}): {err_text}"
                        ));
                    }
                }
                polled.deferred = None;
                finish_ai_request(&telemetry_span, &polled, 1, Some(elapsed_ms));
                return commit_settled_deferred(
                    polled,
                    context,
                    config,
                    services,
                    intent_sink,
                    &model_cost,
                    &signal,
                )
                .await;
            }
        }
    }
}

async fn cancel_deferred_best_effort(
    provider: &dyn pi_provider_core::Provider,
    model_spec: &pi_core::ModelSpec,
    handle: &pi_core::DeferredHandle,
    services: &AssistantResponseServices,
) {
    cancel_deferred_provider_best_effort(
        provider,
        model_spec,
        handle,
        services.generation,
        Arc::clone(&services.provider_plugins),
        &services.telemetry,
    )
    .await;
}

async fn commit_settled_deferred(
    mut message: AssistantMessage,
    context: &mut AgentContext,
    config: &AgentLoopConfig,
    services: &AssistantResponseServices,
    intent_sink: Option<&dyn ToolIntentSink>,
    model_cost: &Option<pi_core::ModelCost>,
    signal: &AbortSignal,
) -> Result<AssistantMessage, AgentLoopError> {
    if let Some(sink) = intent_sink {
        sink.record_assistant_step_attempt()
            .await
            .map_err(AgentLoopError::Event)?;
    }
    if let Some(cost) = model_cost
        && message.usage.cost.total_from_provider != Some(true)
    {
        message.usage.cost = cost.calculate(&message.usage);
    }
    let stamp = AssistantResponseStamp::new(config.thinking_level);
    let message = emit_message_pair(&services.events, signal, &message, Some(&stamp)).await?;
    context.messages.push(Message::assistant(message.clone()));
    Ok(message)
}

fn deferred_failure_message(
    handle: &pi_core::DeferredHandle,
    api: &str,
    error: String,
    reason: StopReason,
) -> AssistantMessage {
    AssistantMessage {
        duration_ms: None,
        ttft_ms: None,
        thinking_level: None,
        content: Vec::new(),
        api: api.to_string(),
        provider: handle.provider.clone(),
        model: handle.model_id.clone(),
        provider_thinking_level: None,
        response_model: None,
        response_id: Some(handle.id.clone()),
        diagnostics: None,
        usage: Usage::default(),
        stop_reason: reason,
        error_message: Some(error),
        deferred: None,
        raw_stop_reason: None,
        end_turn: None,
        timestamp_ms: now_ms(),
    }
}

fn filter_blocked_images(mut message: Message, block_images: bool) -> Message {
    if !block_images {
        return message;
    }
    let has_images = match &message {
        Message::User(message) => message
            .content
            .iter()
            .any(|block| matches!(block, ContentBlock::Image(_))),
        Message::ToolResult(message) => message
            .content
            .iter()
            .any(|block| matches!(block, ContentBlock::Image(_))),
        Message::System(_) | Message::Assistant(_) | Message::Custom(_) => return message,
    };
    if !has_images {
        return message;
    }
    let content = match &mut message {
        Message::User(message) => &mut Arc::make_mut(message).content,
        Message::ToolResult(message) => &mut Arc::make_mut(message).content,
        Message::System(_) | Message::Assistant(_) | Message::Custom(_) => unreachable!(),
    };
    let mut previous_was_placeholder = false;
    *content = std::mem::take(content)
        .into_iter()
        .filter_map(|block| {
            let block = if matches!(block, ContentBlock::Image(_)) {
                ContentBlock::Text(TextContent::new("Image reading is disabled."))
            } else {
                block
            };
            let is_placeholder = matches!(
                &block,
                ContentBlock::Text(text) if text.text == "Image reading is disabled."
            );
            if is_placeholder && previous_was_placeholder {
                return None;
            }
            previous_was_placeholder = is_placeholder;
            Some(block)
        })
        .collect();
    message
}

fn finish_ai_request(
    span: &pi_telemetry::ActiveSpan<AiRequestSpan>,
    message: &AssistantMessage,
    chunk_count: u64,
    time_to_first_chunk_ms: Option<u64>,
) {
    finish_ai_request_span(span, message, chunk_count, time_to_first_chunk_ms);
}

async fn commit_failed_assistant(
    context: &mut AgentContext,
    events: &Arc<dyn AgentEventSink>,
    signal: &AbortSignal,
    message: AssistantMessage,
    started: bool,
    stamp: &AssistantResponseStamp,
    ttft_ms: Option<u64>,
) -> Result<AssistantMessage, AgentLoopError> {
    if !started {
        emit(
            events,
            AgentEvent::MessageStart {
                message: Message::assistant(message.clone()),
            },
            signal,
        )
        .await?;
    }
    let message = message_as_assistant(
        emit_message_end(
            events,
            signal,
            Message::assistant(stamp.finish_with_ttft(message, ttft_ms)),
        )
        .await?,
    )?;
    if started {
        replace_last_assistant(context, message.clone());
    } else {
        context.messages.push(Message::assistant(message.clone()));
    }
    Ok(message)
}

fn replace_last_assistant(context: &mut AgentContext, message: AssistantMessage) {
    replace_last_assistant_shared(context, Arc::new(message));
}

fn replace_last_assistant_shared(context: &mut AgentContext, message: Arc<AssistantMessage>) {
    if let Some(last) = context.messages.last_mut()
        && last.is_assistant()
    {
        *last = Message::Assistant(message);
    }
}

fn provider_failure_message(
    config: &AgentLoopConfig,
    error: String,
    reason: StopReason,
) -> AssistantMessage {
    AssistantMessage {
        duration_ms: None,
        ttft_ms: None,
        thinking_level: None,
        content: Vec::new(),
        api: "unknown".to_string(),
        provider: config.provider_id.clone(),
        model: config.model_id.clone(),
        provider_thinking_level: None,
        response_model: None,
        response_id: None,
        diagnostics: None,
        usage: Usage::default(),
        stop_reason: reason,
        error_message: Some(error),
        deferred: None,
        raw_stop_reason: None,
        end_turn: None,
        timestamp_ms: now_ms(),
    }
}

/// Best-effort outer lifecycle recovery matching Pi's `handleRunFailure`.
///
/// The originating loop error remains the caller's result. Recovery emission
/// deliberately continues after listener failures so the state reducer still
/// observes `message_end`, `turn_end`, and `agent_end` whenever possible.
pub(crate) async fn emit_run_failure_lifecycle(
    events: &Arc<dyn AgentEventSink>,
    signal: &AbortSignal,
    config: &AgentLoopConfig,
    error: &AgentLoopError,
) {
    let reason = if signal.is_aborted() {
        StopReason::Aborted
    } else {
        StopReason::Error
    };
    let mut assistant = provider_failure_message(config, error.to_string(), reason);
    let _ = events
        .emit(
            AgentEvent::MessageStart {
                message: Message::assistant(assistant.clone()),
            },
            signal.clone(),
        )
        .await;
    if let Ok(AgentEvent::MessageEnd {
        message: Message::Assistant(message),
    }) = events
        .emit(
            AgentEvent::MessageEnd {
                message: Message::assistant(assistant.clone()),
            },
            signal.clone(),
        )
        .await
    {
        assistant = Arc::unwrap_or_clone(message);
    }
    let _ = events
        .emit(
            AgentEvent::TurnEnd {
                message: assistant.clone().into(),
                tool_results: Vec::new(),
            },
            signal.clone(),
        )
        .await;
    let _ = events
        .emit(
            AgentEvent::AgentEnd {
                messages: vec![Message::assistant(assistant)],
            },
            signal.clone(),
        )
        .await;
}

async fn emit_message_pair(
    events: &Arc<dyn AgentEventSink>,
    signal: &AbortSignal,
    message: &AssistantMessage,
    stamp: Option<&AssistantResponseStamp>,
) -> Result<AssistantMessage, AgentLoopError> {
    let message = stamp.map_or_else(|| message.clone(), |stamp| stamp.finish(message.clone()));
    emit(
        events,
        AgentEvent::MessageStart {
            message: Message::assistant(message.clone()),
        },
        signal,
    )
    .await?;
    message_as_assistant(emit_message_end(events, signal, Message::assistant(message)).await?)
}

async fn fail_truncated_tool_calls(
    calls: Vec<pi_core::ToolCall>,
    signal: &AbortSignal,
    events: Arc<dyn AgentEventSink>,
    timestamp_ms: i64,
) -> Result<crate::ExecutedToolBatch, AgentLoopError> {
    fail_unexecuted_tool_calls(calls, signal, events, timestamp_ms, |call| {
        format!(
            "Tool call \"{}\" was not executed: the response hit the output token limit, so its arguments may be truncated. Re-issue the tool call with complete arguments.",
            call.name
        )
    })
    .await
}

async fn fail_unexecuted_tool_calls<F>(
    calls: Vec<pi_core::ToolCall>,
    signal: &AbortSignal,
    events: Arc<dyn AgentEventSink>,
    timestamp_ms: i64,
    error_message: F,
) -> Result<crate::ExecutedToolBatch, AgentLoopError>
where
    F: Fn(&pi_core::ToolCall) -> String,
{
    let mut messages = Vec::with_capacity(calls.len());
    for call in calls {
        emit(
            &events,
            AgentEvent::ToolExecutionStart {
                tool_call_id: call.id.clone(),
                tool_name: call.name.clone(),
                args: call.arguments.clone(),
            },
            signal,
        )
        .await?;
        let result = Arc::new(ToolResult::error(error_message(&call)));
        emit(
            &events,
            AgentEvent::ToolExecutionEnd {
                tool_call_id: call.id.clone(),
                tool_name: call.name.clone(),
                result: Arc::clone(&result),
                is_error: true,
                duration_ms: None,
            },
            signal,
        )
        .await?;
        let result = Arc::unwrap_or_clone(result);
        let message = ToolResultMessage {
            duration_ms: None,
            tool_call_id: call.id,
            tool_name: call.name,
            content: result.content,
            details: result.details,
            usage: result.usage,
            added_tool_names: None,
            is_error: true,
            timestamp_ms,
        };
        emit(
            &events,
            AgentEvent::MessageStart {
                message: Message::tool_result(message.clone()),
            },
            signal,
        )
        .await?;
        let message = message_as_tool_result(
            emit_message_end(&events, signal, Message::tool_result(message)).await?,
        )?;
        messages.push(message);
    }
    Ok(crate::ExecutedToolBatch {
        messages,
        terminate: false,
        suspended: None,
    })
}

async fn emit(
    events: &Arc<dyn AgentEventSink>,
    event: AgentEvent,
    signal: &AbortSignal,
) -> Result<(), AgentLoopError> {
    events
        .emit(event, signal.clone())
        .await
        .map(|_| ())
        .map_err(|error| AgentLoopError::Event(error.to_string()))
}

async fn emit_message_end(
    events: &Arc<dyn AgentEventSink>,
    signal: &AbortSignal,
    message: Message,
) -> Result<Message, AgentLoopError> {
    match events
        .emit(AgentEvent::MessageEnd { message }, signal.clone())
        .await
        .map_err(|error| AgentLoopError::Event(error.to_string()))?
    {
        AgentEvent::MessageEnd { message } => Ok(message),
        event => Err(AgentLoopError::Event(format!(
            "message_end dispatch returned a different event: {event:?}"
        ))),
    }
}

fn message_as_assistant(message: Message) -> Result<AssistantMessage, AgentLoopError> {
    match message {
        Message::Assistant(message) => Ok(Arc::unwrap_or_clone(message)),
        message => Err(AgentLoopError::Event(format!(
            "message_end changed assistant role to {message:?}"
        ))),
    }
}

fn message_as_tool_result(message: Message) -> Result<ToolResultMessage, AgentLoopError> {
    match message {
        Message::ToolResult(message) => Ok(Arc::unwrap_or_clone(message)),
        message => Err(AgentLoopError::Event(format!(
            "message_end changed tool-result role to {message:?}"
        ))),
    }
}

#[cfg(test)]
#[path = "agent_loop/tests.rs"]
mod conformance_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use pi_core::{ImageContent, ToolCallId, ToolResultMessage};

    #[test]
    fn blocked_images_are_replaced_only_in_the_provider_projection() {
        let original = Message::tool_result(ToolResultMessage {
            duration_ms: None,
            tool_call_id: ToolCallId::new("call"),
            tool_name: "read".to_string(),
            content: vec![
                ContentBlock::Image(ImageContent {
                    data: "one".to_string(),
                    mime_type: "image/png".to_string(),
                }),
                ContentBlock::Image(ImageContent {
                    data: "two".to_string(),
                    mime_type: "image/png".to_string(),
                }),
                ContentBlock::Text(TextContent::new("kept")),
            ],
            details: None,
            usage: None,
            added_tool_names: None,
            is_error: false,
            timestamp_ms: 0,
        });

        let filtered = filter_blocked_images(original.clone(), true);

        let Message::ToolResult(filtered) = filtered else {
            panic!("expected tool result")
        };
        assert_eq!(filtered.content.len(), 2);
        assert!(matches!(
            &filtered.content[0],
            ContentBlock::Text(text) if text.text == "Image reading is disabled."
        ));
        assert!(matches!(
            &filtered.content[1],
            ContentBlock::Text(text) if text.text == "kept"
        ));
        let Message::ToolResult(original) = original else {
            panic!("expected tool result")
        };
        assert!(matches!(original.content[0], ContentBlock::Image(_)));
    }
}
