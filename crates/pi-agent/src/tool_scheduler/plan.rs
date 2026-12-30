use super::*;

impl ToolScheduler {
    /// Computes effective wave concurrency for a batch of recovery/fresh tool call plans.
    ///
    /// Already-settled recovery entries do not force serial execution; any unsettled
    /// sequential tool downgrades the batch concurrency to `1`.
    #[must_use]
    pub fn effective_batch_concurrency(
        &self,
        plans: &[ToolCallPlan],
        concurrency: NonZeroUsize,
    ) -> usize {
        let has_sequential_tool = plans.iter().any(|plan| match plan {
            ToolCallPlan::AlreadySettled { .. } => false,
            ToolCallPlan::ReplaySafe { call, .. }
            | ToolCallPlan::FailInterrupted { call, .. }
            | ToolCallPlan::ExecuteFresh { call } => {
                self.registries.tool_execution_mode(&call.name)
                    == Some(ToolExecutionMode::Sequential)
            }
        });
        if concurrency.get() == 1 || has_sequential_tool {
            1
        } else {
            concurrency.get()
        }
    }

    /// Unified scheduler engine executing both fresh and recovery tool plans with bounded
    /// `concurrency`, sharing `Arc<AssistantMessage>` and `Arc<ToolResult>` by reference
    /// across hooks and events without deep-cloning payloads.
    #[allow(clippy::too_many_arguments)]
    pub async fn execute_plans(
        &self,
        run_id: &RunId,
        assistant: Arc<AssistantMessage>,
        context: Arc<AgentContext>,
        plans: Vec<ToolCallPlan>,
        concurrency: NonZeroUsize,
        signal: AbortSignal,
        events: Arc<dyn AgentEventSink>,
    ) -> Result<ExecutedRecoveryToolBatch, SchedulerError> {
        let effective_concurrency = self.effective_batch_concurrency(&plans, concurrency);

        let mut scheduler = self.clone();
        scheduler.max_parallel_tools = effective_concurrency;
        scheduler.sequential_nested = concurrency.get() == 1;
        scheduler.nested_catalog = Some(self.lazy_nested_catalog(&context.active_tools));
        scheduler.nested_assistant = Some(Arc::clone(&assistant));

        if effective_concurrency == 1 {
            let (_detach_guard, detach_signal) =
                BatchDetachGuard::install(self.active_detach.clone());
            let mut messages = Vec::with_capacity(plans.len());
            let mut new_messages = Vec::new();
            let mut all_terminate = !plans.is_empty();
            let mut suspended: Option<SuspendReason> = None;
            let mut discovery_active = context.active_tools.clone();

            for (source_index, plan) in plans.into_iter().enumerate() {
                match plan {
                    ToolCallPlan::AlreadySettled { message, terminate } => {
                        all_terminate &= terminate;
                        if !message.is_error
                            && let Some(names) = &message.added_tool_names
                        {
                            discovery_active.extend(
                                scheduler
                                    .registries
                                    .tool_additions(names, &discovery_active),
                            );
                        }
                        messages.push(message);
                    }
                    executable => {
                        let prepared = scheduler
                            .prepare_executable_plan(
                                run_id,
                                &assistant,
                                &context,
                                &discovery_active,
                                source_index,
                                executable,
                                true,
                                &signal,
                                &detach_signal,
                                Arc::clone(&events),
                            )
                            .await?;
                        let finalized = scheduler
                            .execute_prepared(
                                run_id,
                                &assistant,
                                &context,
                                prepared,
                                &signal,
                                Arc::clone(&events),
                            )
                            .await;
                        scheduler
                            .emit_end(&finalized, &signal, Arc::clone(&events))
                            .await?;
                        all_terminate &= finalized.result.terminate;
                        if suspended.is_none() {
                            suspended = finalized.suspend.clone();
                        }
                        let message = scheduler
                            .emit_result_message(&finalized, &signal, Arc::clone(&events))
                            .await?;
                        if !message.is_error
                            && let Some(names) = &message.added_tool_names
                        {
                            discovery_active.extend(
                                scheduler
                                    .registries
                                    .tool_additions(names, &discovery_active),
                            );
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
        } else {
            enum SlotOutcome {
                Settled {
                    message: ToolResultMessage,
                    terminate: bool,
                },
                Finalized(FinalizedToolCall),
            }

            let (detach_handle, detach_signal) = DetachHandle::new();
            let plan_count = plans.len();
            let mut outcomes: Vec<Option<SlotOutcome>> = (0..plan_count).map(|_| None).collect();
            let mut prepared_ready = Vec::with_capacity(plan_count);
            let mut discovery_active = context.active_tools.clone();
            for plan in &plans {
                if let ToolCallPlan::AlreadySettled { message, .. } = plan
                    && !message.is_error
                    && let Some(names) = &message.added_tool_names
                {
                    discovery_active.extend(
                        scheduler
                            .registries
                            .tool_additions(names, &discovery_active),
                    );
                }
            }

            for (source_index, plan) in plans.into_iter().enumerate() {
                match plan {
                    ToolCallPlan::AlreadySettled { message, terminate } => {
                        outcomes[source_index] = Some(SlotOutcome::Settled { message, terminate });
                    }
                    executable => {
                        let prepared = scheduler
                            .prepare_executable_plan(
                                run_id,
                                &assistant,
                                &context,
                                &discovery_active,
                                source_index,
                                executable,
                                false,
                                &signal,
                                &detach_signal,
                                Arc::clone(&events),
                            )
                            .await?;
                        match prepared {
                            immediate @ (PreparedToolCall::Immediate { .. }
                            | PreparedToolCall::SuspendedImmediate { .. }
                            | PreparedToolCall::InterruptedResult { .. }) => {
                                let finalized = scheduler
                                    .execute_prepared(
                                        run_id,
                                        &assistant,
                                        &context,
                                        immediate,
                                        &signal,
                                        Arc::clone(&events),
                                    )
                                    .await;
                                scheduler
                                    .emit_end(&finalized, &signal, Arc::clone(&events))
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

            for finalized in scheduler
                .record_initial_wave_intents(&mut prepared_ready, &signal)
                .await
            {
                scheduler
                    .emit_end(&finalized, &signal, Arc::clone(&events))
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
                        result: Arc::new(skipped_detached_tool_result()),
                        duration_ms: None,
                        finished_at_ms: now_ms(),
                        suspend: None,
                    };
                    scheduler
                        .emit_end(&finalized, &signal, Arc::clone(&events))
                        .await?;
                    let index = finalized.source_index;
                    outcomes[index] = Some(SlotOutcome::Finalized(finalized));
                    continue;
                }
                ready.push(scheduler.execute_prepared(
                    run_id,
                    &assistant,
                    &context,
                    prepared,
                    &signal,
                    Arc::clone(&events),
                ));
                if ready.len() >= effective_concurrency
                    && let Some(finalized) = ready.next().await
                {
                    scheduler
                        .emit_end(&finalized, &signal, Arc::clone(&events))
                        .await?;
                    let index = finalized.source_index;
                    outcomes[index] = Some(SlotOutcome::Finalized(finalized));
                }
            }
            while let Some(finalized) = ready.next().await {
                scheduler
                    .emit_end(&finalized, &signal, Arc::clone(&events))
                    .await?;
                let index = finalized.source_index;
                outcomes[index] = Some(SlotOutcome::Finalized(finalized));
            }

            let mut settled_count = 0usize;
            let mut messages = Vec::with_capacity(plan_count);
            let mut new_messages = Vec::new();
            let mut all_terminate = true;
            let mut suspended: Option<SuspendReason> = None;
            for outcome in outcomes.into_iter().flatten() {
                settled_count += 1;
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
                        let message = scheduler
                            .emit_result_message(&finalized, &signal, Arc::clone(&events))
                            .await?;
                        new_messages.push(message.clone());
                        messages.push(message);
                    }
                }
            }

            Ok(ExecutedRecoveryToolBatch {
                terminate: settled_count > 0 && all_terminate,
                suspended,
                messages,
                new_messages,
            })
        }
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
        let concurrency = match mode {
            ToolExecutionMode::Sequential => NonZeroUsize::MIN,
            ToolExecutionMode::Parallel => {
                NonZeroUsize::new(self.max_parallel_tools.max(1)).unwrap()
            }
        };
        let plans = calls
            .into_iter()
            .map(|call| ToolCallPlan::ExecuteFresh { call })
            .collect();
        let batch = self
            .execute_plans(
                run_id,
                Arc::new(assistant.clone()),
                context,
                plans,
                concurrency,
                signal,
                events,
            )
            .await?;
        Ok(ExecutedToolBatch {
            messages: batch.messages,
            terminate: batch.terminate,
            suspended: batch.suspended,
        })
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
        let concurrency = match mode {
            ToolExecutionMode::Sequential => NonZeroUsize::MIN,
            ToolExecutionMode::Parallel => {
                NonZeroUsize::new(self.max_parallel_tools.max(1)).unwrap()
            }
        };
        self.execute_plans(
            run_id,
            Arc::new(assistant.clone()),
            context,
            plans,
            concurrency,
            signal,
            events,
        )
        .await
    }
}
