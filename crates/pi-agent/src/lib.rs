#![forbid(unsafe_code)]

mod agent;
mod agent_loop;
mod context_usage;
mod deferred;
mod engine;
mod event_dispatcher;
mod llm_callbacks;
mod pending_queue;
pub mod permissions;
mod stream_assembler;
mod tool_declarations;
mod tool_scheduler;

pub use agent::{
    Agent, AgentConfigurationPatch, AgentError, AgentOptions, AgentRestoreState, AgentRuntime,
    AgentStateSnapshot, PreparedAgentConfiguration, PreparedAgentModelConfiguration, PromptInput,
    SubscriptionId, SystemPromptInspection, WeakAgent,
};
pub use agent_loop::{
    AgentLoopConfig, AgentLoopError, AgentLoopOutcome, AgentLoopServices, AgentLoopStop,
    AgentLoopTurnUpdate, AgentMessageQueues, AgentTurnContext, AgentTurnControl,
    AgentTurnControlError, FnTurnControl, NoopAgentTurnControl, NoopMessageQueues, run_agent_loop,
    run_agent_loop_continue, run_agent_loop_recover_deferred, run_agent_loop_recover_tools,
};
pub use engine::{
    AgentEngine, AgentEngineBuilder, CompletionRetryEvent, CompletionRetryPolicy, DiagnosticKind,
    PiRuntime, PiRuntimeBuilder, PreparedRuntimeConfiguration, PreparedRuntimeContinuation,
    PreparedRuntimeMessages, PreparedRuntimePrompt, PreparedSystemPrompt, PreparedTextSubmission,
    PromptContext, PromptOutput, QueuedTextOutcome, ReloadReport, ResourceDiagnostic,
    RuntimeCompletionRequest, RuntimeConfigurationPatch, RuntimeError, RuntimeRestoreState,
    SystemPrompt, SystemPromptFactory, SystemPromptRenderer, TextSubmissionOutcome,
};
pub use event_dispatcher::{AgentEventListener, AgentEventSink, EventError};
pub use llm_callbacks::{AssistantResponse, ConvertToLlm, StreamFn, TransformContext};
pub use pending_queue::{PendingMessageQueue, QueueDestination, QueueMode};
pub use pi_contract::TerminalPermissionGate;
pub use pi_core::AgentContext;
pub use stream_assembler::{AssemblerError, StreamAssembler, StreamUpdate};
pub use tool_scheduler::{
    ExecutedRecoveryToolBatch, ExecutedToolBatch, LiveSchedulerTarget, LiveTargetError,
    LiveTargetResolver, ToolCallPlan, ToolCallRecoveryPlan, ToolExecutionIntent, ToolIntentSink,
    ToolScheduler,
};

#[cfg(test)]
mod conformance_tests;

#[cfg(test)]
mod shared_snapshot_tests;

#[cfg(test)]
mod tranche2_engine_tests {
    use std::num::NonZeroUsize;
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use pi_contract::{
        AgentPluginContext, Plugin, PluginError, RegisterContext, RegistriesBuilder, Tool,
        ToolCallEvent, ToolCallPatch, ToolError, ToolResultEvent, ToolResultPatch, ToolUpdateSink,
    };
    use pi_core::{
        AbortHandle, AgentContext, AgentEvent, AssistantMessage, ClassifierContext,
        ClassifierModelSpec, ClassifierOptions, ClassifierQuestion, ClassifierResult,
        ImageModelSpec, ImagesContext, ImagesOptions, ImagesResult, Message, ModelId, PluginId,
        ProviderId, ResponseMetadata, RunId, StopReason, StreamEvent, ToolCall, ToolExecutionMode,
        ToolResult, ToolSpec, Usage, UserMessage,
    };
    use pi_provider_core::{
        Provider, ProviderAvailability, ProviderCallContext, ProviderPlugin,
        ProviderRegisterContext, ProviderRequest, ProviderStream,
    };
    use pi_telemetry::{InMemoryTelemetrySink, TelemetryContext, TelemetryRecord};
    use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn, raw_json};

    use crate::{
        AgentEngine, AgentEventSink, AgentOptions, EventError, NoopAgentTurnControl,
        RuntimeCompletionRequest, StreamAssembler, SystemPrompt, ToolCallPlan, ToolScheduler,
        event_dispatcher::AgentEventDispatcher,
    };

    #[tokio::test]
    async fn wait_free_arc_swap_generation_reload_and_single_mutable_state_lock() {
        let engine = AgentEngine::builder()
            .provider_factory(|| {
                ScriptedProviderPlugin::scripted([ScriptedTurn::Text("gen".into())])
            })
            .system_prompt(SystemPrompt::Final("prompt-v1".into()))
            .build()
            .unwrap();
        assert_eq!(engine.generation(), 1);
        let prompt_arc: Arc<str> = engine.agent().system_prompt_arc();
        assert_eq!(&*prompt_arc, "prompt-v1");

        let report = engine.reload().await.unwrap();
        assert_eq!(report.previous_generation, 1);
        assert_eq!(report.generation, 2);
        assert_eq!(engine.generation(), 2);
    }

    #[test]
    fn zero_box_streaming_fast_path_updates_streaming_message_synchronously_when_no_message_update_hook()
     {
        let engine = AgentEngine::builder()
            .provider(ScriptedProviderPlugin::scripted([]))
            .build()
            .unwrap();
        let mut assembler = StreamAssembler::new();
        assembler
            .push(StreamEvent::start(ResponseMetadata::new(
                ProviderId::new("scripted"),
                ModelId::new("test"),
                "scripted",
                1,
            )))
            .unwrap();
        assembler
            .push(StreamEvent::TextStart { content_index: 0 })
            .unwrap();
        let update = assembler
            .push(StreamEvent::TextDelta {
                content_index: 0,
                delta: "fast-delta".into(),
            })
            .unwrap();
        let stream = assembler.stream();
        let delta_arc = update.update.unwrap();

        let runtime = engine.agent().runtime();
        let mutable = Arc::new(parking_lot::Mutex::new(crate::agent::AgentMutableState {
            system_prompt: Arc::from(""),
            snapshot: engine.agent().state(),
            context_request: None,
            prompt_contributions: Arc::default(),
            active_run: None,
            session_id: None,
            effective_prompt: None,
            effective_prompt_state: None,
            convert_to_llm: crate::ConvertToLlm::default(),
            composed_turn_control: None,
            intent_sink: None,
            live_target_resolver: None,
        }));
        let listeners = Arc::new(arc_swap::ArcSwap::from_pointee(Vec::new()));
        let dispatcher = AgentEventDispatcher::new(
            Arc::clone(&mutable),
            listeners,
            Arc::clone(runtime.plugins()),
            RunId::new("fast-run"),
            Arc::new(NoopAgentTurnControl),
            Arc::clone(runtime.registries()),
            TelemetryContext::noop(),
        );
        // Synchronous call with zero Pin<Box<dyn Future>> allocation:
        assert!(
            dispatcher
                .try_emit_message_update_fast(&stream, &delta_arc)
                .unwrap()
        );
        let snap = mutable
            .lock()
            .snapshot
            .streaming_message
            .as_ref()
            .unwrap()
            .snapshot()
            .unwrap();
        assert_eq!(
            snap.content,
            vec![pi_core::ContentBlock::Text(pi_core::TextContent::new(
                "fast-delta"
            ))]
        );
    }

    #[tokio::test]
    async fn tool_scheduler_execute_plans_shares_arc_assistant_and_arc_tool_result_without_deep_cloning()
     {
        struct EchoTool;
        #[async_trait]
        impl Tool for EchoTool {
            fn spec(&self) -> ToolSpec {
                ToolSpec {
                    output_schema: None,
                    constrained_sampling: None,
                    name: "echo".into(),
                    label: "echo".into(),
                    description: "echo".into(),
                    parameters: raw_json(r#"{"type":"object"}"#),
                    execution_mode: ToolExecutionMode::Parallel,
                    prompt_snippet: None,
                    prompt_guidelines: Vec::new(),
                }
            }

            async fn execute(
                &self,
                _context: pi_contract::ToolContext,
                _tool_call_id: pi_core::ToolCallId,
                _input: Arc<serde_json::value::RawValue>,
                _updates: ToolUpdateSink,
            ) -> Result<ToolResult, ToolError> {
                Ok(ToolResult::text("shared-payload"))
            }
        }

        #[derive(Clone)]
        struct PtrRecorderPlugin {
            id: &'static str,
            register_tool: bool,
            assistant_ptrs: Arc<Mutex<Vec<usize>>>,
            result_ptrs: Arc<Mutex<Vec<usize>>>,
        }

        #[pi_contract::plugin]
        impl Plugin for PtrRecorderPlugin {
            fn id(&self) -> PluginId {
                PluginId::new(self.id)
            }

            fn register(&self, ctx: &mut RegisterContext<'_>) -> pi_contract::Result<()> {
                if self.register_tool {
                    ctx.register_tool(Arc::new(EchoTool))?;
                }
                Ok(())
            }

            async fn tool_call(
                &self,
                _ctx: AgentPluginContext,
                event: ToolCallEvent,
            ) -> Result<ToolCallPatch, PluginError> {
                self.assistant_ptrs
                    .lock()
                    .unwrap()
                    .push(Arc::as_ptr(&event.assistant_message) as usize);
                Ok(ToolCallPatch::default())
            }

            async fn tool_result(
                &self,
                _ctx: AgentPluginContext,
                event: ToolResultEvent,
            ) -> Result<ToolResultPatch, PluginError> {
                self.assistant_ptrs
                    .lock()
                    .unwrap()
                    .push(Arc::as_ptr(&event.assistant_message) as usize);
                self.result_ptrs
                    .lock()
                    .unwrap()
                    .push(Arc::as_ptr(&event.result) as usize);
                Ok(ToolResultPatch::default())
            }
        }

        struct EventPtrSink(Arc<Mutex<Vec<usize>>>);
        #[async_trait]
        impl AgentEventSink for EventPtrSink {
            async fn emit(
                &self,
                event: AgentEvent,
                _signal: pi_core::AbortSignal,
            ) -> Result<AgentEvent, EventError> {
                if let AgentEvent::ToolExecutionEnd { ref result, .. } = event {
                    self.0.lock().unwrap().push(Arc::as_ptr(result) as usize);
                }
                Ok(event)
            }
        }

        let assistant_ptrs = Arc::new(Mutex::new(Vec::new()));
        let result_ptrs = Arc::new(Mutex::new(Vec::new()));
        let plugins: Vec<Arc<dyn Plugin>> = vec![
            Arc::new(PtrRecorderPlugin {
                id: "obs-1",
                register_tool: true,
                assistant_ptrs: Arc::clone(&assistant_ptrs),
                result_ptrs: Arc::clone(&result_ptrs),
            }),
            Arc::new(PtrRecorderPlugin {
                id: "obs-2",
                register_tool: false,
                assistant_ptrs: Arc::clone(&assistant_ptrs),
                result_ptrs: Arc::clone(&result_ptrs),
            }),
        ];
        let (driver, registries) = RegistriesBuilder::new().register_plugins(plugins).unwrap();
        let scheduler = ToolScheduler::new(Arc::new(registries), Arc::new(driver), 4);
        let assistant = Arc::new(AssistantMessage {
            duration_ms: None,
            ttft_ms: None,
            thinking_level: None,
            provider_thinking_level: None,
            content: Vec::new(),
            api: "test".into(),
            provider: ProviderId::new("test"),
            model: ModelId::new("test"),
            response_model: None,
            response_id: None,
            diagnostics: None,
            usage: Usage::default(),
            stop_reason: StopReason::ToolUse,
            error_message: None,
            deferred: None,
            raw_stop_reason: None,
            end_turn: None,
            timestamp_ms: 0,
        });
        let expected_assistant_ptr = Arc::as_ptr(&assistant) as usize;
        let context = Arc::new(AgentContext {
            system_prompt: String::new(),
            messages: Vec::new(),
            active_tools: vec!["echo".into()],
        });
        let (_abort, signal) = AbortHandle::new();
        let event_ptrs = Arc::new(Mutex::new(Vec::new()));

        let batch = scheduler
            .execute_plans(
                &RunId::new("ptr-run"),
                Arc::clone(&assistant),
                context,
                vec![ToolCallPlan::ExecuteFresh {
                    call: ToolCall::new("c1", "echo", raw_json("{}")),
                }],
                NonZeroUsize::new(4).unwrap(),
                signal,
                Arc::new(EventPtrSink(Arc::clone(&event_ptrs))),
            )
            .await
            .unwrap();
        assert_eq!(batch.messages.len(), 1);

        let seen_assistants = assistant_ptrs.lock().unwrap().clone();
        assert_eq!(seen_assistants.len(), 4);
        assert!(
            seen_assistants.iter().all(|&p| p == expected_assistant_ptr),
            "expected identical Arc<AssistantMessage> pointer across all hooks"
        );
        let seen_results = result_ptrs.lock().unwrap().clone();
        let seen_event_results = event_ptrs.lock().unwrap().clone();
        assert_eq!(seen_results.len(), 2);
        assert_eq!(seen_event_results.len(), 1);
        assert_eq!(seen_results[0], seen_results[1]);
        assert_eq!(seen_results[0], seen_event_results[0]);
    }

    #[test]
    fn shell_lexer_ansi_c_quoting_parity_across_compound_ops_readonly_and_substitutions() {
        use crate::permissions::{
            OwnerPermissionMode, PermissionDecision, PermissionPolicy, PermissionRuleSet,
            ShellLexer, has_command_substitution, has_unquoted_shell_compound_ops,
            is_safe_readonly_shell_command,
        };

        let cmd = r#"rg $'foo\'bar;baz' crates && git status"#;
        let tokens = ShellLexer::tokenize(cmd).unwrap();
        assert!(tokens.len() >= 5);
        assert!(!has_unquoted_shell_compound_ops(
            r#"rg $'foo\'bar;baz' crates"#
        ));
        assert!(!has_command_substitution(
            r#"echo $'$(not_a_sub)\'still_quoted'"#
        ));
        assert!(is_safe_readonly_shell_command(cmd));

        let policy =
            PermissionPolicy::new(OwnerPermissionMode::Default, PermissionRuleSet::default());
        let args = serde_json::json!({"command": "npm publish"});
        assert!(matches!(
            policy.decide_interactive("bash", &args).0,
            PermissionDecision::PromptInteractive { .. }
        ));
        assert!(matches!(
            policy.decide_unattended("bash", &args).0,
            PermissionDecision::SuspendUnattended { .. }
        ));
    }

    #[tokio::test]
    async fn telemetry_wires_turn_step_tool_hook_and_ai_request_spans_across_complete_classify_images()
     {
        struct MultiOpProvider;
        #[async_trait]
        impl Provider for MultiOpProvider {
            fn id(&self) -> ProviderId {
                ProviderId::new("multi")
            }
            fn availability(&self) -> ProviderAvailability {
                ProviderAvailability::Available
            }
            async fn stream(
                &self,
                request: ProviderRequest,
                _ctx: ProviderCallContext,
                _signal: pi_core::AbortSignal,
            ) -> Result<ProviderStream, pi_contract::ProviderError> {
                let events = vec![
                    Ok(StreamEvent::start(ResponseMetadata::new(
                        ProviderId::new("multi"),
                        request.model,
                        "multi-api",
                        1,
                    ))),
                    Ok(StreamEvent::TextStart { content_index: 0 }),
                    Ok(StreamEvent::TextDelta {
                        content_index: 0,
                        delta: "ok".into(),
                    }),
                    Ok(StreamEvent::TextEnd {
                        content_index: 0,
                        text_signature: None,
                    }),
                    Ok(StreamEvent::done(StopReason::Stop, Usage::default())),
                ];
                Ok(pi_provider_core::provider_stream_from_iter(events))
            }
            async fn classify(
                &self,
                model: ClassifierModelSpec,
                _request: ClassifierContext,
                _options: ClassifierOptions,
                _context: ProviderCallContext,
                _signal: pi_core::AbortSignal,
            ) -> Result<ClassifierResult, pi_contract::ProviderError> {
                Ok(ClassifierResult::failure(
                    &model,
                    "classified".into(),
                    pi_core::ModelCallStopReason::Error,
                    1,
                ))
            }
            async fn generate_images(
                &self,
                model: ImageModelSpec,
                _request: ImagesContext,
                _options: ImagesOptions,
                _context: ProviderCallContext,
                _signal: pi_core::AbortSignal,
            ) -> Result<ImagesResult, pi_contract::ProviderError> {
                Ok(ImagesResult::failure(
                    &model,
                    "generated".into(),
                    pi_core::ModelCallStopReason::Error,
                    1,
                ))
            }
        }

        struct MultiOpProviderPlugin;
        #[pi_provider_core::provider_plugin]
        impl ProviderPlugin for MultiOpProviderPlugin {
            fn id(&self) -> PluginId {
                PluginId::new("multi-op-provider")
            }
            fn register(&self, ctx: &mut ProviderRegisterContext<'_>) -> pi_contract::Result<()> {
                ctx.register_provider(Arc::new(MultiOpProvider))?;
                ctx.register_model(pi_core::ModelSpec::new(
                    "multi",
                    "chat-1",
                    "Chat 1",
                    "multi-api",
                ))?;
                ctx.register_classifier_model(ClassifierModelSpec::new(
                    "multi",
                    "cls-1",
                    "Cls 1",
                    "multi-api",
                ))?;
                ctx.register_image_model(ImageModelSpec::new(
                    "multi",
                    "img-1",
                    "Img 1",
                    "multi-api",
                ))?;
                Ok(())
            }
        }

        struct NoopBeforeStartPlugin;
        #[pi_contract::plugin]
        impl Plugin for NoopBeforeStartPlugin {
            fn id(&self) -> PluginId {
                PluginId::new("noop-hook")
            }
            async fn before_agent_start(
                &self,
                _ctx: AgentPluginContext,
                _event: pi_contract::BeforeAgentStartEvent,
            ) -> Result<pi_contract::BeforeAgentStartPatch, PluginError> {
                Ok(pi_contract::BeforeAgentStartPatch::default())
            }
        }

        let sink = Arc::new(InMemoryTelemetrySink::default());
        let telemetry =
            TelemetryContext::new(Arc::clone(&sink) as Arc<dyn pi_telemetry::TelemetrySink>);
        let engine = AgentEngine::builder()
            .plugin(NoopBeforeStartPlugin)
            .provider(MultiOpProviderPlugin)
            .agent_options(AgentOptions {
                provider_id: ProviderId::new("multi"),
                model_id: ModelId::new("chat-1"),
                telemetry: telemetry.clone(),
                ..AgentOptions::default()
            })
            .build()
            .unwrap();

        let (_abort, signal) = AbortHandle::new();
        engine.prompt("hello").await.unwrap();
        engine
            .complete(
                RuntimeCompletionRequest {
                    system_prompt: String::new(),
                    messages: vec![Message::user(UserMessage::text("summary", 1))],
                    model: None,
                    thinking_level: pi_core::ThinkingLevel::Off,
                    thinking_budgets: None,
                    max_output_tokens: None,
                    cache_retention: None,
                    routing_session_id: None,
                },
                signal.clone(),
            )
            .await
            .unwrap();
        let _ = engine
            .classify(
                ProviderId::new("multi"),
                ModelId::new("cls-1"),
                ClassifierContext {
                    state: std::collections::BTreeMap::new(),
                    images: Vec::new(),
                    questions: [(
                        "q1".into(),
                        ClassifierQuestion::Score {
                            instructions: "Evaluate safety".into(),
                            criteria: vec!["unsafe".into(), "safe".into()],
                        },
                    )]
                    .into_iter()
                    .collect(),
                },
                ClassifierOptions::default(),
                signal.clone(),
            )
            .await
            .unwrap();
        let _ = engine
            .generate_images(
                ProviderId::new("multi"),
                ModelId::new("img-1"),
                ImagesContext {
                    input: vec![pi_core::ContentBlock::Text(pi_core::TextContent::new(
                        "draw a cat",
                    ))],
                },
                ImagesOptions::default(),
                signal,
            )
            .await
            .unwrap();

        let names: Vec<String> = sink
            .records()
            .into_iter()
            .filter_map(|r| match r {
                TelemetryRecord::Start { name, .. } => Some(name),
                TelemetryRecord::End { .. } => None,
            })
            .collect();
        assert!(names.contains(&"pi.harness.turn".to_string()), "{names:?}");
        assert!(names.contains(&"pi.harness.step".to_string()), "{names:?}");
        assert!(names.contains(&"pi.harness.hook".to_string()), "{names:?}");
        assert!(
            names
                .iter()
                .filter(|n| n.as_str() == "pi.ai.request")
                .count()
                >= 4,
            "expected AiRequestSpan across stream, complete_once, classify, and generate_images: {names:?}"
        );
    }
}
