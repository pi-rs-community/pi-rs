use super::*;

impl ToolScheduler {
    pub(crate) async fn record_initial_wave_intents(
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
                            result: Arc::new(failed_tool_result(format!(
                                "Failed to persist tool start intent: {error}"
                            ))),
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

    pub(crate) async fn execute_prepared(
        &self,
        run_id: &RunId,
        assistant: &Arc<AssistantMessage>,
        context: &Arc<AgentContext>,
        prepared: PreparedToolCall,
        signal: &AbortSignal,
        events: Arc<dyn AgentEventSink>,
    ) -> FinalizedToolCall {
        let (
            source_index,
            call,
            args,
            result,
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
                Arc::new(result),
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
                Arc::new(result),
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
            } => (
                source_index,
                call,
                args,
                Arc::new(result),
                true,
                true,
                None,
                None,
            ),
            PreparedToolCall::Ready {
                source_index,
                call,
                tool,
                context,
                args,
                lifetime,
                intent_recorded,
                recovery,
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
                        Arc::new(aborted_result),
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
                        result: Arc::new(failed_tool_result(format!(
                            "Failed to persist tool start intent: {error}"
                        ))),
                        duration_ms: None,
                        finished_at_ms: now_ms(),
                        suspend: None,
                    };
                } else {
                    let replay_attr = match tool.replay_policy() {
                        ToolReplay::Safe => TelemetryToolReplay::Safe,
                        ToolReplay::Never => TelemetryToolReplay::Never,
                    };
                    let tool_span = self.telemetry.start_span::<ToolSpan>(ToolStart {
                        lane_name: "main".to_string(),
                        operation_id: run_id.to_string(),
                        turn_id: self.turn_id.clone(),
                        tool_name: call.name.clone(),
                        tool_call_id: call.id.to_string(),
                        replay: replay_attr,
                        recovery,
                    });
                    let (updates, mut update_receiver) = ToolUpdateSink::channel();
                    let started_at = Instant::now();
                    let call_id = call.id.clone();
                    let exec_args = Arc::clone(&args);
                    let tool_ref = &tool;
                    let mut execution = Box::pin(pi_plugin::catch_async_unwind(move || {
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
                    let finished_at_ms = now_ms();
                    let duration_ms =
                        u64::try_from((started_at.elapsed().as_nanos() + 500_000) / 1_000_000)
                            .unwrap_or(u64::MAX);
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
                    while let Ok(update) = update_receiver.try_recv() {
                        Self::emit_update(&events, signal, &call, update).await;
                    }
                    drop(lifetime);
                    tool_span.set_end_attributes(ToolEnd {
                        is_error: Some(result.is_error),
                    });
                    if result.is_error {
                        tool_span.set_status(SpanStatus::Error);
                    }
                    tool_span.finish();
                    (
                        source_index,
                        call,
                        args,
                        Arc::new(result),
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

        let result = if run_after_hook && self.plugins.has_hooks(AgentHook::ToolResult) {
            let hook_span = self.start_hook_span(run_id, AgentHook::ToolResult);
            match self
                .plugins
                .tool_result(
                    run_id,
                    signal,
                    ToolResultEvent {
                        assistant_message: Arc::clone(assistant),
                        tool_call: call.clone(),
                        validated_args: args,
                        result: Arc::clone(&result),
                        context: Arc::clone(context),
                        interrupted,
                        parent_tool_call_id: self.parent_call_id.clone(),
                    },
                )
                .await
            {
                Ok(patched) => {
                    self.finish_hook_span(hook_span, HookOutcome::Completed, false);
                    patched
                }
                Err(error) => {
                    self.finish_hook_span(hook_span, HookOutcome::Failed, true);
                    Arc::new(failed_tool_result(format!(
                        "Extension failed while finalizing tool result: {error}"
                    )))
                }
            }
        } else {
            result
        };

        FinalizedToolCall {
            source_index,
            call,
            result,
            duration_ms,
            finished_at_ms,
            suspend,
        }
    }
}
