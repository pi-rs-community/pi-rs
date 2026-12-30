use super::*;

impl ToolScheduler {
    pub(crate) async fn emit_start(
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

    pub(crate) async fn emit_result_message(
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

    pub(crate) fn start_hook_span(
        &self,
        run_id: &RunId,
        hook: AgentHook,
    ) -> Option<pi_telemetry::ActiveSpan<HookSpan>> {
        if !self.plugins.has_hooks(hook) {
            return None;
        }
        Some(self.telemetry.start_span::<HookSpan>(HookStart {
            lane_name: "main".to_string(),
            operation_id: Some(run_id.to_string()),
            name: hook.as_str().to_string(),
            registration_id: None,
        }))
    }

    pub(crate) fn finish_hook_span(
        &self,
        span: Option<pi_telemetry::ActiveSpan<HookSpan>>,
        outcome: HookOutcome,
        is_error: bool,
    ) {
        if let Some(span) = span {
            span.set_end_attributes(HookEnd {
                outcome: Some(outcome),
            });
            if is_error {
                span.set_status(SpanStatus::Error);
            }
            span.finish();
        }
    }

    pub(crate) async fn emit_update(
        events: &Arc<dyn AgentEventSink>,
        signal: &AbortSignal,
        call: &ToolCall,
        update: pi_core::ToolUpdate,
    ) {
        let partial_result = Arc::new(ToolResult {
            structured_content: None,
            content: update.content,
            details: update.details,
            usage: None,
            added_tool_names: None,
            is_error: false,
            terminate: false,
        });
        let _ = events
            .emit(
                AgentEvent::ToolExecutionUpdate {
                    tool_call_id: call.id.clone(),
                    tool_name: call.name.clone(),
                    args: call.arguments.clone(),
                    partial_result,
                },
                signal.clone(),
            )
            .await;
    }

    pub(crate) async fn emit_end(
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
                    result: Arc::clone(&finalized.result),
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
