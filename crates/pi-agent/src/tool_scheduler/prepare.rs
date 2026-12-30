use super::*;

impl ToolScheduler {
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn prepare_executable_plan(
        &self,
        run_id: &RunId,
        assistant: &Arc<AssistantMessage>,
        context: &Arc<AgentContext>,
        discovery_active: &[String],
        source_index: usize,
        plan: ToolCallPlan,
        check_detach_before_prepare: bool,
        signal: &AbortSignal,
        detach_signal: &DetachSignal,
        events: Arc<dyn AgentEventSink>,
    ) -> Result<PreparedToolCall, SchedulerError> {
        match plan {
            ToolCallPlan::ReplaySafe {
                call,
                effective_args,
            } => {
                self.emit_start(&call, signal, Arc::clone(&events)).await?;
                if check_detach_before_prepare && detach_signal.was_acknowledged() {
                    Ok(PreparedToolCall::Immediate {
                        source_index,
                        call,
                        result: skipped_detached_tool_result(),
                    })
                } else {
                    Ok(self
                        .prepare_replay_safe_call(
                            run_id,
                            assistant,
                            context,
                            discovery_active,
                            source_index,
                            call,
                            effective_args,
                            signal,
                            detach_signal,
                            events,
                        )
                        .await)
                }
            }
            ToolCallPlan::FailInterrupted {
                call,
                effective_args,
                reason,
            } => {
                self.emit_start(&call, signal, events).await?;
                Ok(PreparedToolCall::InterruptedResult {
                    source_index,
                    call,
                    args: effective_args,
                    result: failed_tool_result(reason),
                })
            }
            ToolCallPlan::ExecuteFresh { call } => {
                self.emit_start(&call, signal, Arc::clone(&events)).await?;
                if check_detach_before_prepare && detach_signal.was_acknowledged() {
                    Ok(PreparedToolCall::Immediate {
                        source_index,
                        call,
                        result: skipped_detached_tool_result(),
                    })
                } else {
                    Ok(self
                        .prepare_call(
                            run_id,
                            assistant,
                            context,
                            discovery_active,
                            source_index,
                            call,
                            signal,
                            detach_signal,
                            events,
                        )
                        .await)
                }
            }
            ToolCallPlan::AlreadySettled { .. } => unreachable!("AlreadySettled handled by caller"),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn prepare_replay_safe_call(
        &self,
        run_id: &RunId,
        assistant: &Arc<AssistantMessage>,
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

        let (lifetime, tool_context) = self.build_tool_context(
            run_id,
            assistant,
            context,
            discovery_active,
            &call,
            signal,
            detach_signal,
            events,
        );

        let event = ToolCallEvent {
            assistant_message: Arc::clone(assistant),
            tool_call: call.clone(),
            validated_args: Arc::clone(&effective_args),
            context: Arc::clone(context),
            parent_tool_call_id: self.parent_call_id.clone(),
        };
        let hook_span = self.start_hook_span(run_id, AgentHook::ToolCall);
        let hook = tokio::select! {
            biased;
            () = signal.wait() => {
                self.finish_hook_span(hook_span, HookOutcome::Failed, true);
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
                    self.finish_hook_span(hook_span, HookOutcome::Blocked, false);
                    let mut result = failed_tool_result(block.reason);
                    result.terminate = block.terminate;
                    lifetime.settle().await;
                    PreparedToolCall::Immediate {
                        source_index,
                        call,
                        result,
                    }
                } else {
                    self.finish_hook_span(hook_span, HookOutcome::Completed, false);
                    if let Some(gate) = self.active_terminal_permission_gate() {
                        let perm_profile = pi_plugin::catch_sync_unwind(|| {
                            tool.permission_profile(&effective_args)
                        })
                        .ok();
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
                            res = gate.check_with_profile(&call.name, &effective_args, perm_profile.as_ref(), &tool_context) => res,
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
                        recovery: true,
                    }
                }
            }
            Err(error) => {
                self.finish_hook_span(hook_span, HookOutcome::Failed, true);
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
    pub(crate) fn build_tool_context(
        &self,
        run_id: &RunId,
        assistant: &Arc<AssistantMessage>,
        context: &Arc<AgentContext>,
        discovery_active: &[String],
        call: &ToolCall,
        signal: &AbortSignal,
        detach_signal: &DetachSignal,
        events: Arc<dyn AgentEventSink>,
    ) -> (InvocationLifetime, ToolContext) {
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
                    .unwrap_or_else(|| Arc::clone(assistant)),
                Arc::clone(context),
                call.clone(),
                signal.clone(),
                &lifetime,
                events,
                nested_tools.clone(),
            );
            tool_context = tool_context.with_lazy_nested_executor(nested_tools, Arc::new(executor));
        }
        (lifetime, tool_context)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn prepare_call(
        &self,
        run_id: &RunId,
        assistant: &Arc<AssistantMessage>,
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

        let (lifetime, tool_context) = self.build_tool_context(
            run_id,
            assistant,
            context,
            discovery_active,
            &call,
            signal,
            detach_signal,
            events,
        );

        let raw_args = call.arguments.clone();
        let prepared = tokio::select! {
            biased;
            () = signal.wait() => Err(pi_plugin::ToolError::Aborted),
            outcome = pi_plugin::catch_async_unwind(|| tool.prepare_arguments(&tool_context, raw_args)) => {
                match outcome {
                    Ok(args) => args,
                    Err(panic_msg) => Err(pi_plugin::ToolError::Execution(format!(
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
        let validation = pi_plugin::catch_sync_unwind(|| tool.validate_arguments(&args))
            .map_err(|panic_msg| {
                pi_plugin::ToolError::Execution(format!(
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
            assistant_message: Arc::clone(assistant),
            tool_call: call.clone(),
            validated_args: Arc::clone(&args),
            context: Arc::clone(context),
            parent_tool_call_id: self.parent_call_id.clone(),
        };
        let hook_span = self.start_hook_span(run_id, AgentHook::ToolCall);
        let hook = tokio::select! {
            biased;
            () = signal.wait() => {
                self.finish_hook_span(hook_span, HookOutcome::Failed, true);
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
                    self.finish_hook_span(hook_span, HookOutcome::Blocked, false);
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
                    self.finish_hook_span(hook_span, HookOutcome::Blocked, false);
                    let mut result = failed_tool_result(block.reason);
                    result.terminate = block.terminate;
                    lifetime.settle().await;
                    PreparedToolCall::Immediate {
                        source_index,
                        call,
                        result,
                    }
                } else {
                    self.finish_hook_span(hook_span, HookOutcome::Completed, false);
                    if args_mutated {
                        let revalidation = pi_plugin::catch_sync_unwind(|| {
                            tool.validate_arguments(&final_args)
                        })
                        .map_err(|panic_msg| {
                            pi_plugin::ToolError::Execution(format!(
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
                        let perm_profile =
                            pi_plugin::catch_sync_unwind(|| tool.permission_profile(&final_args))
                                .ok();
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
                            res = gate.check_with_profile(&call.name, &final_args, perm_profile.as_ref(), &tool_context) => res,
                        };
                        match gate_outcome {
                            Ok(Some(gate_patch)) => {
                                if let Some(updated_args) = gate_patch.arguments {
                                    let revalidation = pi_plugin::catch_sync_unwind(|| {
                                        tool.validate_arguments(&updated_args)
                                    })
                                    .map_err(|panic_msg| {
                                        pi_plugin::ToolError::Execution(format!(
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
                        recovery: false,
                    }
                }
            }
            Err(error) => {
                self.finish_hook_span(hook_span, HookOutcome::Failed, true);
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
}
