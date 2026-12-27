//! Shared deferred response fetching, cancellation, and AI telemetry completion helpers
//! used by both the live `agent_loop` and `AgentEngine` (`PiRuntime`).

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use pi_contract::ProviderError;
use pi_core::{
    AbortHandle, AbortSignal, AssistantMessage, DeferredHandle, ModelCost, ModelSpec, StopReason,
    StreamEvent,
};
use pi_provider_core::{Provider, ProviderCallContext, ProviderPluginDriver};
use pi_telemetry::{
    ActiveSpan, AiOperation, AiRequestEnd, AiRequestSpan, AiRequestStart, AiStopReason, SpanStatus,
    TelemetryContext,
};

use crate::StreamAssembler;

pub(crate) fn fallback_deferred_model_spec(handle: &DeferredHandle) -> ModelSpec {
    ModelSpec {
        provider: handle.provider.clone(),
        id: handle.model_id.clone(),
        name: handle.model_id.to_string(),
        api: handle.api.clone(),
        base_url: None,
        reasoning: false,
        input: Vec::new(),
        input_limits: None,
        prompt_cache: None,
        cost: Default::default(),
        context_window: 0,
        max_tokens: 0,
        thinking_level_map: Default::default(),
        sampling_params: Default::default(),
        sampling_params_by_thinking_level: None,
        compat: None,
    }
}

pub(crate) fn finish_ai_request_span(
    span: &ActiveSpan<AiRequestSpan>,
    message: &AssistantMessage,
    chunk_count: u64,
    time_to_first_chunk_ms: Option<u64>,
) {
    let stop_reason = match message.stop_reason {
        StopReason::Stop => Some(AiStopReason::Stop),
        StopReason::Length => Some(AiStopReason::Length),
        StopReason::ToolUse => Some(AiStopReason::ToolUse),
        StopReason::Error => Some(AiStopReason::Error),
        StopReason::Aborted => Some(AiStopReason::Aborted),
        StopReason::Deferred => Some(AiStopReason::Deferred),
        StopReason::Pending => None,
    };
    span.set_end_attributes(AiRequestEnd {
        response_model: message.response_model.clone(),
        response_id: message.response_id.clone(),
        stop_reason,
        input_tokens: Some(message.usage.input),
        output_tokens: Some(message.usage.output),
        cache_read_tokens: Some(message.usage.cache_read),
        cache_write_tokens: Some(message.usage.cache_write),
        reasoning_tokens: message.usage.reasoning,
        total_tokens: Some(message.usage.total_tokens),
        cost: Some(message.usage.cost.total),
        chunk_count: Some(chunk_count),
        time_to_first_chunk_ms,
        error_type: message
            .error_message
            .as_ref()
            .map(|_| "provider".to_string()),
        ..AiRequestEnd::default()
    });
    if message.stop_reason == StopReason::Error {
        span.set_status(SpanStatus::Error);
    }
    span.finish();
}

pub(crate) async fn fetch_deferred_message(
    provider: &dyn Provider,
    model_spec: &ModelSpec,
    handle: &DeferredHandle,
    call_context: ProviderCallContext,
    model_cost: &Option<ModelCost>,
    signal: AbortSignal,
) -> Result<AssistantMessage, ProviderError> {
    let mut stream = provider
        .fetch_deferred(
            model_spec,
            handle,
            Default::default(),
            call_context,
            signal.child(),
        )
        .await?;
    let mut assembler = StreamAssembler::new();
    loop {
        let item = tokio::select! {
            biased;
            () = signal.wait() => return Err(ProviderError::Aborted),
            item = stream.next() => item,
        };
        let Some(item) = item else {
            break;
        };
        let mut event = item?;
        if let (Some(cost), StreamEvent::Done { usage, .. }) = (model_cost, &mut event)
            && usage.cost.total_from_provider != Some(true)
        {
            usage.cost = cost.calculate(usage);
        }
        assembler
            .push(event)
            .map_err(|error| ProviderError::Protocol(error.to_string()))?;
    }
    assembler
        .finish()
        .map_err(|error| ProviderError::Protocol(error.to_string()))
}

pub(crate) async fn cancel_deferred_request(
    provider: &dyn Provider,
    model_spec: &ModelSpec,
    handle: &DeferredHandle,
    generation: u64,
    provider_plugins: Arc<ProviderPluginDriver>,
    telemetry: &TelemetryContext,
    signal: AbortSignal,
) -> Result<(), ProviderError> {
    let span = telemetry.start_span::<AiRequestSpan>(AiRequestStart {
        operation: AiOperation::CancelDeferred,
        provider: handle.provider.to_string(),
        model: handle.model_id.to_string(),
        api: handle.api.clone(),
        streaming: false,
        deferred: Some(true),
    });
    let call_context = ProviderCallContext::new(
        generation,
        handle.provider.clone(),
        handle.model_id.clone(),
        provider_plugins,
    );
    let result = provider
        .cancel_deferred(model_spec, handle, Default::default(), call_context, signal)
        .await;
    if let Err(err) = &result {
        span.set_end_attributes(AiRequestEnd {
            error_type: Some("provider".to_string()),
            stop_reason: Some(if matches!(err, ProviderError::Aborted) {
                AiStopReason::Aborted
            } else {
                AiStopReason::Error
            }),
            ..AiRequestEnd::default()
        });
        if !matches!(err, ProviderError::Aborted) {
            span.set_status(SpanStatus::Error);
        }
    }
    span.finish();
    result
}

pub(crate) async fn cancel_deferred_best_effort(
    provider: &dyn Provider,
    model_spec: &ModelSpec,
    handle: &DeferredHandle,
    generation: u64,
    provider_plugins: Arc<ProviderPluginDriver>,
    telemetry: &TelemetryContext,
) {
    let (_cancel_abort, cancel_signal) = AbortHandle::new();
    let _ = tokio::time::timeout(
        Duration::from_secs(3),
        cancel_deferred_request(
            provider,
            model_spec,
            handle,
            generation,
            provider_plugins,
            telemetry,
            cancel_signal,
        ),
    )
    .await;
}
