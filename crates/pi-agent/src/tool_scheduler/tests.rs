use super::*;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use pi_core::{AbortHandle, ModelId, PluginId, ProviderId, StopReason, ToolSpec, Usage};
use pi_plugin::{
    AgentPluginContext, Plugin, PluginError, RegisterContext, RegistriesBuilder, ToolCallEvent,
    ToolError, ToolResultEvent, ToolResultPatch,
};
use pi_test_support::{RawValueExt, raw_json};
use serde_json::value::RawValue;

fn option_document_wire_eq(left: &Option<Arc<RawValue>>, right: &Option<Arc<RawValue>>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => left.wire_eq(right),
        (None, None) => true,
        _ => false,
    }
}

struct RecordingTool {
    name: &'static str,
    log: Arc<Mutex<Vec<String>>>,
    added_tool_names: Option<Vec<String>>,
}

#[async_trait]
impl Tool for RecordingTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            output_schema: None,
            constrained_sampling: None,
            name: self.name.to_string(),
            label: self.name.to_string(),
            description: self.name.to_string(),
            parameters: raw_json(r#"{"type":"object"}"#),
            execution_mode: ToolExecutionMode::Parallel,
            prompt_snippet: None,
            prompt_guidelines: Vec::new(),
        }
    }

    async fn execute(
        &self,
        _context: ToolContext,
        tool_call_id: pi_core::ToolCallId,
        _input: Arc<RawValue>,
        _updates: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        self.log
            .lock()
            .unwrap()
            .push(format!("execute:{tool_call_id}"));
        let mut result = ToolResult::text(self.name);
        result.added_tool_names.clone_from(&self.added_tool_names);
        Ok(result)
    }
}

struct RecordingPlugin {
    tools: Vec<Arc<dyn Tool>>,
    log: Arc<Mutex<Vec<String>>>,
    patched_added_tool_names: Option<Vec<String>>,
    observed_contexts: Option<Arc<Mutex<Vec<Arc<AgentContext>>>>>,
}

struct DelayedTool {
    name: &'static str,
    delay: Duration,
    log: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl Tool for DelayedTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            output_schema: None,
            constrained_sampling: None,
            name: self.name.to_string(),
            label: self.name.to_string(),
            description: self.name.to_string(),
            parameters: raw_json(r#"{"type":"object"}"#),
            execution_mode: ToolExecutionMode::Parallel,
            prompt_snippet: None,
            prompt_guidelines: Vec::new(),
        }
    }

    async fn execute(
        &self,
        _context: ToolContext,
        tool_call_id: pi_core::ToolCallId,
        _input: Arc<RawValue>,
        _updates: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        tokio::time::sleep(self.delay).await;
        self.log
            .lock()
            .unwrap()
            .push(format!("execute:{tool_call_id}"));
        Ok(ToolResult::text(self.name))
    }
}

#[pi_plugin::plugin]
impl Plugin for RecordingPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("recording")
    }

    fn register(&self, context: &mut RegisterContext<'_>) -> pi_plugin::Result<()> {
        for tool in &self.tools {
            context.register_tool(Arc::clone(tool))?;
        }
        Ok(())
    }

    async fn tool_call(
        &self,
        _context: AgentPluginContext,
        event: ToolCallEvent,
    ) -> Result<pi_plugin::ToolCallPatch, PluginError> {
        if let Some(observed) = &self.observed_contexts {
            observed.lock().unwrap().push(Arc::clone(&event.context));
        }
        self.log
            .lock()
            .unwrap()
            .push(format!("prepare:{}", event.tool_call.id));
        Ok(pi_plugin::ToolCallPatch::default())
    }

    async fn tool_result(
        &self,
        _context: AgentPluginContext,
        event: ToolResultEvent,
    ) -> Result<ToolResultPatch, PluginError> {
        if let Some(observed) = &self.observed_contexts {
            observed.lock().unwrap().push(Arc::clone(&event.context));
        }
        self.log
            .lock()
            .unwrap()
            .push(format!("finalize:{}", event.tool_call.id));
        Ok(ToolResultPatch {
            added_tool_names: self.patched_added_tool_names.clone(),
            ..ToolResultPatch::default()
        })
    }
}

struct RecordingEvents {
    log: Arc<Mutex<Vec<String>>>,
    abort_after_result: Option<pi_core::AbortHandle>,
}

#[async_trait]
impl AgentEventSink for RecordingEvents {
    async fn emit(
        &self,
        event: AgentEvent,
        _signal: AbortSignal,
    ) -> Result<AgentEvent, crate::EventError> {
        let entry = match &event {
            AgentEvent::ToolExecutionStart { tool_call_id, .. } => {
                Some(format!("start:{tool_call_id}"))
            }
            AgentEvent::ToolExecutionEnd { tool_call_id, .. } => {
                Some(format!("end:{tool_call_id}"))
            }
            AgentEvent::MessageStart {
                message: Message::ToolResult(message),
            } => Some(format!("message_start:{}", message.tool_call_id)),
            AgentEvent::MessageEnd {
                message: Message::ToolResult(message),
            } => {
                if let Some(handle) = &self.abort_after_result {
                    handle.abort();
                }
                Some(format!("message_end:{}", message.tool_call_id))
            }
            _ => None,
        };
        if let Some(entry) = entry {
            self.log.lock().unwrap().push(entry);
        }
        Ok(event)
    }
}

pub(crate) fn assistant() -> AssistantMessage {
    AssistantMessage {
        duration_ms: None,
        ttft_ms: None,
        thinking_level: None,
        content: Vec::new(),
        api: "test".to_string(),
        provider: ProviderId::new("test"),
        model: ModelId::new("test"),
        provider_thinking_level: None,
        response_model: None,
        response_id: None,
        diagnostics: None,
        usage: Usage::default(),
        stop_reason: StopReason::ToolUse,
        error_message: None,
        deferred: None,
        raw_stop_reason: None,
        end_turn: None,
        timestamp_ms: 1,
    }
}

fn context() -> Arc<AgentContext> {
    Arc::new(AgentContext {
        system_prompt: "test system prompt".to_string(),
        messages: vec![Message::assistant(assistant())],
        active_tools: vec!["one".to_string(), "two".to_string()],
    })
}

fn scheduler(log: Arc<Mutex<Vec<String>>>) -> ToolScheduler {
    let tools: Vec<Arc<dyn Tool>> = vec![
        Arc::new(RecordingTool {
            name: "one",
            log: Arc::clone(&log),
            added_tool_names: None,
        }),
        Arc::new(RecordingTool {
            name: "two",
            log: Arc::clone(&log),
            added_tool_names: None,
        }),
    ];
    let plugins: Vec<Arc<dyn Plugin>> = vec![Arc::new(RecordingPlugin {
        tools,
        log: Arc::clone(&log),
        patched_added_tool_names: None,
        observed_contexts: None,
    })];
    let (plugins, registries) = RegistriesBuilder::new().register_plugins(plugins).unwrap();
    ToolScheduler::new(Arc::new(registries), Arc::new(plugins), 8)
}

#[tokio::test]
async fn only_executed_tools_have_a_duration_in_result_messages() {
    struct Blocker;
    #[pi_plugin::plugin]
    impl Plugin for Blocker {
        fn id(&self) -> PluginId {
            PluginId::new("duration-blocker")
        }
        async fn tool_call(
            &self,
            _: AgentPluginContext,
            event: ToolCallEvent,
        ) -> Result<pi_plugin::ToolCallPatch, PluginError> {
            Ok(pi_plugin::ToolCallPatch {
                block: (event.tool_call.id.as_str() == "blocked").then(|| {
                    pi_plugin::ToolCallBlock {
                        reason: "blocked by fixture".into(),
                        terminate: false,
                    }
                }),
                ..Default::default()
            })
        }
    }
    type RecordedEnd = (String, Option<u64>, Option<Arc<RawValue>>);
    #[derive(Default)]
    struct EndEvents(Mutex<Vec<RecordedEnd>>);
    #[async_trait]
    impl AgentEventSink for EndEvents {
        async fn emit(
            &self,
            event: AgentEvent,
            _: AbortSignal,
        ) -> Result<AgentEvent, crate::EventError> {
            if let AgentEvent::ToolExecutionEnd {
                tool_call_id,
                duration_ms,
                result,
                ..
            } = &event
            {
                self.0.lock().unwrap().push((
                    tool_call_id.to_string(),
                    *duration_ms,
                    result.details.clone(),
                ));
            }
            Ok(event)
        }
    }
    for mode in [ToolExecutionMode::Sequential, ToolExecutionMode::Parallel] {
        let (plugins, registries) = RegistriesBuilder::new()
            .register_plugins(vec![
                Arc::new(pi_test_support::TestToolsPlugin::new()),
                Arc::new(Blocker),
            ])
            .unwrap();
        let scheduler = ToolScheduler::new(Arc::new(registries), Arc::new(plugins), 8);
        let mut context = Arc::unwrap_or_clone(context());
        context.active_tools = vec!["echo".into(), "fail".into()];
        let context = Arc::new(context);
        let events = Arc::new(EndEvents::default());
        let (_abort, signal) = AbortHandle::new();
        let result = scheduler
            .execute_batch(
                &RunId::new("durations"),
                &assistant(),
                context.clone(),
                vec![
                    ToolCall::new("success", "echo", raw_json(r#"{"text":"ok"}"#)),
                    ToolCall::new("throws", "fail", raw_json("{}")),
                    ToolCall::new("missing", "missing", raw_json("{}")),
                    ToolCall::new("invalid", "echo", raw_json("null")),
                    ToolCall::new("blocked", "echo", raw_json("{}")),
                ],
                mode,
                signal,
                events.clone(),
            )
            .await
            .unwrap();
        let durations: Vec<_> = result
            .messages
            .iter()
            .map(|message| message.duration_ms.is_some())
            .collect();
        assert_eq!(durations, [true, true, false, false, false]);
        assert!(
            result.messages[0].details.is_none(),
            "tool-owned absence is unchanged"
        );
        for message in &result.messages[1..] {
            assert!(
                message
                    .details
                    .as_ref()
                    .is_some_and(|details| details.wire_eq(&raw_json("{}"))),
                "scheduler-generated error {} has Pi's empty details",
                message.tool_call_id
            );
        }
        {
            let ends = events.0.lock().unwrap();
            assert_eq!(ends.len(), result.messages.len());
            for message in &result.messages {
                let (_, duration, details) = ends
                    .iter()
                    .find(|(id, _, _)| id == message.tool_call_id.as_str())
                    .unwrap();
                assert_eq!(*duration, message.duration_ms);
                assert!(option_document_wire_eq(details, &message.details));
            }
        }
        let (abort, signal) = AbortHandle::new();
        abort.abort();
        let cancelled = scheduler
            .execute_batch(
                &RunId::new("cancelled"),
                &assistant(),
                context,
                vec![ToolCall::new("cancelled", "echo", raw_json("{}"))],
                mode,
                signal,
                events,
            )
            .await
            .unwrap();
        assert_eq!(cancelled.messages.len(), 1);
        assert_eq!(cancelled.messages[0].duration_ms, None);
        assert!(
            cancelled.messages[0]
                .details
                .as_ref()
                .is_some_and(|details| details.wire_eq(&raw_json("{}")))
        );
    }
}

#[tokio::test]
async fn parallel_tool_result_timestamps_track_individual_completions() {
    #[derive(Default)]
    struct EndEvents(Mutex<Vec<(ToolCallId, i64)>>);

    #[async_trait]
    impl AgentEventSink for EndEvents {
        async fn emit(
            &self,
            event: AgentEvent,
            _: AbortSignal,
        ) -> Result<AgentEvent, crate::EventError> {
            if let AgentEvent::ToolExecutionEnd { tool_call_id, .. } = &event {
                self.0
                    .lock()
                    .unwrap()
                    .push((tool_call_id.clone(), pi_core::time::unix_timestamp_ms()));
                // The next immediate tool future won't be polled until this
                // callback returns. Separate the two completions on the wall clock.
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            Ok(event)
        }
    }

    let scheduler = scheduler(Arc::default());
    let (_abort, signal) = AbortHandle::new();
    let events = Arc::new(EndEvents::default());
    let before = pi_core::time::unix_timestamp_ms();
    let result = scheduler
        .execute_batch(
            &RunId::new("tool-timestamps"),
            &assistant(),
            context(),
            vec![
                ToolCall::new("first", "one", raw_json("{}")),
                ToolCall::new("second", "two", raw_json("{}")),
            ],
            ToolExecutionMode::Parallel,
            signal,
            events.clone(),
        )
        .await
        .unwrap();

    let ends = events.0.lock().unwrap();
    assert_eq!(ends.len(), 2);
    let timestamp = |id: &ToolCallId| {
        result
            .messages
            .iter()
            .find(|msg| &msg.tool_call_id == id)
            .unwrap()
            .timestamp_ms
    };
    let (first, first_end) = &ends[0];
    let (second, second_end) = &ends[1];
    assert!((before..=*first_end).contains(&timestamp(first)));
    assert!((*first_end + 1..=*second_end).contains(&timestamp(second)));
}

#[tokio::test]
async fn sequential_calls_complete_the_full_lifecycle_before_starting_the_next() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let scheduler = scheduler(Arc::clone(&log));
    let (_abort, signal) = AbortHandle::new();
    let events: Arc<dyn AgentEventSink> = Arc::new(RecordingEvents {
        log: Arc::clone(&log),
        abort_after_result: None,
    });

    scheduler
        .execute_batch(
            &RunId::new("run"),
            &assistant(),
            context(),
            vec![
                ToolCall::new("call-1", "one", raw_json("{}")),
                ToolCall::new("call-2", "two", raw_json("{}")),
            ],
            ToolExecutionMode::Sequential,
            signal,
            events,
        )
        .await
        .unwrap();

    assert_eq!(
        *log.lock().unwrap(),
        [
            "start:call-1",
            "prepare:call-1",
            "execute:call-1",
            "finalize:call-1",
            "end:call-1",
            "message_start:call-1",
            "message_end:call-1",
            "start:call-2",
            "prepare:call-2",
            "execute:call-2",
            "finalize:call-2",
            "end:call-2",
            "message_start:call-2",
            "message_end:call-2",
        ]
    );
}

#[tokio::test]
async fn sequential_abort_after_a_result_does_not_start_remaining_calls() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let scheduler = scheduler(Arc::clone(&log));
    let (abort, signal) = AbortHandle::new();
    let events: Arc<dyn AgentEventSink> = Arc::new(RecordingEvents {
        log: Arc::clone(&log),
        abort_after_result: Some(abort),
    });

    let outcome = scheduler
        .execute_batch(
            &RunId::new("run"),
            &assistant(),
            context(),
            vec![
                ToolCall::new("call-1", "one", raw_json("{}")),
                ToolCall::new("call-2", "two", raw_json("{}")),
            ],
            ToolExecutionMode::Sequential,
            signal,
            events,
        )
        .await
        .unwrap();

    assert_eq!(outcome.messages.len(), 1);
    assert!(
        log.lock()
            .unwrap()
            .iter()
            .all(|entry| !entry.ends_with("call-2"))
    );
}

#[tokio::test]
async fn added_tool_names_and_agent_context_flow_through_result_hooks() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let observed_contexts = Arc::new(Mutex::new(Vec::new()));
    let tools: Vec<Arc<dyn Tool>> = vec![Arc::new(RecordingTool {
        name: "one",
        log: Arc::clone(&log),
        added_tool_names: Some(vec!["from-tool".to_string()]),
    })];
    let plugins: Vec<Arc<dyn Plugin>> = vec![Arc::new(RecordingPlugin {
        tools,
        log: Arc::clone(&log),
        patched_added_tool_names: Some(vec!["dynamic-one".to_string(), "dynamic-two".to_string()]),
        observed_contexts: Some(Arc::clone(&observed_contexts)),
    })];
    let (plugins, registries) = RegistriesBuilder::new().register_plugins(plugins).unwrap();
    let scheduler = ToolScheduler::new(Arc::new(registries), Arc::new(plugins), 8);
    let (_abort, signal) = AbortHandle::new();
    let events: Arc<dyn AgentEventSink> = Arc::new(RecordingEvents {
        log,
        abort_after_result: None,
    });

    let agent_context = context();
    let outcome = scheduler
        .execute_batch(
            &RunId::new("run"),
            &assistant(),
            Arc::clone(&agent_context),
            vec![ToolCall::new("call-1", "one", raw_json("{}"))],
            ToolExecutionMode::Sequential,
            signal,
            events,
        )
        .await
        .unwrap();

    assert_eq!(
        outcome.messages[0].added_tool_names.as_deref(),
        Some(["dynamic-one".to_string(), "dynamic-two".to_string()].as_slice())
    );
    let observed_contexts = observed_contexts.lock().unwrap();
    assert_eq!(observed_contexts.len(), 2);
    assert!(Arc::ptr_eq(&observed_contexts[0], &agent_context));
    assert!(Arc::ptr_eq(&observed_contexts[1], &agent_context));
    assert_eq!(observed_contexts[0].system_prompt, "test system prompt");
    assert!(observed_contexts[0].messages.last().unwrap().is_assistant());
    assert_eq!(observed_contexts[0].active_tools, ["one", "two"]);
}

#[tokio::test]
async fn parallel_calls_end_in_completion_order_and_emit_results_in_source_order() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let tools: Vec<Arc<dyn Tool>> = vec![
        Arc::new(DelayedTool {
            name: "one",
            delay: Duration::from_millis(30),
            log: Arc::clone(&log),
        }),
        Arc::new(DelayedTool {
            name: "two",
            delay: Duration::from_millis(1),
            log: Arc::clone(&log),
        }),
    ];
    let plugins: Vec<Arc<dyn Plugin>> = vec![Arc::new(RecordingPlugin {
        tools,
        log: Arc::clone(&log),
        patched_added_tool_names: None,
        observed_contexts: None,
    })];
    let (plugins, registries) = RegistriesBuilder::new().register_plugins(plugins).unwrap();
    let scheduler = ToolScheduler::new(Arc::new(registries), Arc::new(plugins), 8);
    let (_abort, signal) = AbortHandle::new();
    let events: Arc<dyn AgentEventSink> = Arc::new(RecordingEvents {
        log: Arc::clone(&log),
        abort_after_result: None,
    });

    let outcome = scheduler
        .execute_batch(
            &RunId::new("run"),
            &assistant(),
            context(),
            vec![
                ToolCall::new("call-1", "one", raw_json("{}")),
                ToolCall::new("call-2", "two", raw_json("{}")),
            ],
            ToolExecutionMode::Parallel,
            signal,
            events,
        )
        .await
        .unwrap();

    assert_eq!(outcome.messages[0].tool_call_id.as_str(), "call-1");
    assert_eq!(outcome.messages[1].tool_call_id.as_str(), "call-2");
    assert_eq!(
        *log.lock().unwrap(),
        [
            "start:call-1",
            "prepare:call-1",
            "start:call-2",
            "prepare:call-2",
            "execute:call-2",
            "finalize:call-2",
            "end:call-2",
            "execute:call-1",
            "finalize:call-1",
            "end:call-1",
            "message_start:call-1",
            "message_end:call-1",
            "message_start:call-2",
            "message_end:call-2",
        ]
    );
}

/// Records whether each `tool_result` hook saw an interrupted call.
struct InterruptProbe {
    tool: Arc<dyn Tool>,
    seen: Arc<Mutex<Vec<(String, bool)>>>,
}

#[pi_plugin::plugin]
impl Plugin for InterruptProbe {
    fn id(&self) -> PluginId {
        PluginId::new("interrupt-probe")
    }

    fn register(&self, context: &mut RegisterContext<'_>) -> pi_plugin::Result<()> {
        context.register_tool(Arc::clone(&self.tool))
    }

    async fn tool_result(
        &self,
        _context: AgentPluginContext,
        event: ToolResultEvent,
    ) -> Result<ToolResultPatch, PluginError> {
        self.seen
            .lock()
            .unwrap()
            .push((event.tool_call.id.to_string(), event.interrupted));
        Ok(ToolResultPatch::default())
    }
}

fn probe_scheduler(tool: Arc<dyn Tool>, seen: &Arc<Mutex<Vec<(String, bool)>>>) -> ToolScheduler {
    let plugins: Vec<Arc<dyn Plugin>> = vec![Arc::new(InterruptProbe {
        tool,
        seen: Arc::clone(seen),
    })];
    let (plugins, registries) = RegistriesBuilder::new().register_plugins(plugins).unwrap();
    ToolScheduler::new(Arc::new(registries), Arc::new(plugins), 8)
}

#[tokio::test]
async fn result_hooks_see_a_typed_interruption_marker() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let scheduler = probe_scheduler(
        Arc::new(DelayedTool {
            name: "slow",
            delay: Duration::from_secs(30),
            log: Arc::new(Mutex::new(Vec::new())),
        }),
        &seen,
    );
    let (abort, signal) = AbortHandle::new();
    let events: Arc<dyn AgentEventSink> = Arc::new(RecordingEvents {
        log: Arc::new(Mutex::new(Vec::new())),
        abort_after_result: None,
    });
    let run_id = RunId::new("run");
    let assistant = assistant();
    let batch = scheduler.execute_batch(
        &run_id,
        &assistant,
        context(),
        vec![ToolCall::new("call-1", "slow", raw_json("{}"))],
        ToolExecutionMode::Sequential,
        signal,
        events,
    );
    tokio::pin!(batch);
    tokio::select! {
        _ = &mut batch => panic!("the slow tool finished before the abort"),
        () = tokio::time::sleep(Duration::from_millis(20)) => abort.abort(),
    }
    batch.await.unwrap();

    assert_eq!(*seen.lock().unwrap(), [("call-1".to_string(), true)]);
}

#[tokio::test]
async fn a_tool_whose_text_says_operation_aborted_is_not_interrupted() {
    struct AbortTextTool(Option<Arc<RawValue>>);

    #[async_trait]
    impl Tool for AbortTextTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                output_schema: None,
                constrained_sampling: None,
                name: "abort-text".to_string(),
                label: "abort-text".to_string(),
                description: "abort-text".to_string(),
                parameters: raw_json(r#"{"type":"object"}"#),
                execution_mode: ToolExecutionMode::Sequential,
                prompt_snippet: None,
                prompt_guidelines: Vec::new(),
            }
        }

        async fn execute(
            &self,
            _context: ToolContext,
            _tool_call_id: pi_core::ToolCallId,
            _input: Arc<RawValue>,
            _updates: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            let mut result = ToolResult::error("Operation aborted");
            result.details = self.0.clone();
            Ok(result)
        }
    }

    for details in [None, Some(raw_json("null")), Some(raw_json("{}"))] {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let scheduler = probe_scheduler(Arc::new(AbortTextTool(details.clone())), &seen);
        let (_abort, signal) = AbortHandle::new();
        let events: Arc<dyn AgentEventSink> = Arc::new(RecordingEvents {
            log: Arc::new(Mutex::new(Vec::new())),
            abort_after_result: None,
        });
        let outcome = scheduler
            .execute_batch(
                &RunId::new("run"),
                &assistant(),
                context(),
                vec![ToolCall::new("call-1", "abort-text", raw_json("{}"))],
                ToolExecutionMode::Sequential,
                signal,
                events,
            )
            .await
            .unwrap();

        assert!(
            option_document_wire_eq(&outcome.messages[0].details, &details),
            "tool-returned details stay untouched"
        );
        assert_eq!(*seen.lock().unwrap(), [("call-1".to_string(), false)]);
    }
}

#[tokio::test]
async fn panicking_tools_convert_to_error_results_without_dropping_tool_pairing() {
    struct PanickingTool {
        name: &'static str,
        stage: &'static str,
    }

    #[async_trait]
    impl Tool for PanickingTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                output_schema: None,
                constrained_sampling: None,
                name: self.name.to_string(),
                label: self.name.to_string(),
                description: self.name.to_string(),
                parameters: raw_json(r#"{"type":"object"}"#),
                execution_mode: ToolExecutionMode::Parallel,
                prompt_snippet: None,
                prompt_guidelines: Vec::new(),
            }
        }

        async fn prepare_arguments(
            &self,
            _context: &ToolContext,
            input: Arc<RawValue>,
        ) -> Result<Arc<RawValue>, ToolError> {
            if self.stage == "prepare" {
                tokio::task::yield_now().await;
                panic!("prepare panic");
            }
            Ok(input)
        }

        fn validate_arguments(&self, _input: &Arc<RawValue>) -> Result<(), ToolError> {
            if self.stage == "validate" {
                panic!("validate panic");
            }
            Ok(())
        }

        async fn execute(
            &self,
            _context: ToolContext,
            _tool_call_id: pi_core::ToolCallId,
            _input: Arc<RawValue>,
            _updates: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            if self.stage == "execute" {
                tokio::task::yield_now().await;
                panic!("execute panic");
            }
            Ok(ToolResult::text("healthy ok"))
        }
    }

    let mut builder = pi_plugin::RegistriesBuilder::default();
    let owner = pi_core::PluginId::new("test");
    for (name, stage) in [
        ("panic-prepare", "prepare"),
        ("panic-validate", "validate"),
        ("panic-execute", "execute"),
        ("healthy", "ok"),
    ] {
        builder
            .register_tool(owner.clone(), Arc::new(PanickingTool { name, stage }))
            .unwrap();
    }
    let registries = Arc::new(builder.freeze());
    let plugins = Arc::new(PluginDriver::new(Vec::new()).unwrap());
    let scheduler = ToolScheduler::new(registries, plugins, 4);
    let mut ctx = (*context()).clone();
    ctx.active_tools = vec![
        "panic-prepare".to_string(),
        "panic-validate".to_string(),
        "panic-execute".to_string(),
        "healthy".to_string(),
    ];
    let (_abort, signal) = AbortHandle::new();
    let events: Arc<dyn AgentEventSink> = Arc::new(RecordingEvents {
        log: Arc::new(Mutex::new(Vec::new())),
        abort_after_result: None,
    });
    let outcome = scheduler
        .execute_batch(
            &RunId::new("run-panic"),
            &assistant(),
            Arc::new(ctx),
            vec![
                ToolCall::new("c1", "panic-prepare", raw_json("{}")),
                ToolCall::new("c2", "panic-validate", raw_json("{}")),
                ToolCall::new("c3", "panic-execute", raw_json("{}")),
                ToolCall::new("c4", "healthy", raw_json("{}")),
            ],
            ToolExecutionMode::Parallel,
            signal,
            events,
        )
        .await
        .unwrap();

    assert_eq!(outcome.messages.len(), 4);
    assert!(outcome.messages[0].is_error);
    assert!(format!("{:?}", outcome.messages[0].content).contains("prepare panic"));
    assert!(outcome.messages[1].is_error);
    assert!(format!("{:?}", outcome.messages[1].content).contains("validate panic"));
    assert!(outcome.messages[2].is_error);
    assert!(format!("{:?}", outcome.messages[2].content).contains("execute panic"));
    assert!(!outcome.messages[3].is_error);
    assert_eq!(
        outcome
            .messages
            .iter()
            .map(|m| m.tool_call_id.as_str())
            .collect::<Vec<_>>(),
        vec!["c1", "c2", "c3", "c4"]
    );
}

#[tokio::test]
async fn async_tool_intent_sink_completes_before_tool_execution_begins() {
    struct GatedIntentSink {
        log: Arc<Mutex<Vec<String>>>,
        entered_tx: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release_rx: Mutex<Option<tokio::sync::oneshot::Receiver<Result<String, String>>>>,
    }

    #[async_trait]
    impl ToolIntentSink for GatedIntentSink {
        async fn record_tool_started(&self, intent: ToolExecutionIntent) -> Result<String, String> {
            self.log
                .lock()
                .unwrap()
                .push(format!("intent_start:{}", intent.tool_call_id));
            if let Some(tx) = self.entered_tx.lock().unwrap().take() {
                let _ = tx.send(());
            }
            let rx = self
                .release_rx
                .lock()
                .unwrap()
                .take()
                .expect("release gate present");
            let result = rx.await.expect("release gate resolved");
            self.log
                .lock()
                .unwrap()
                .push(format!("intent_done:{}", intent.tool_call_id));
            result
        }
    }

    // 1. Success path: tool execution waits until the async intent sink resolves.
    let log = Arc::new(Mutex::new(Vec::new()));
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    let sink: Arc<dyn ToolIntentSink> = Arc::new(GatedIntentSink {
        log: Arc::clone(&log),
        entered_tx: Mutex::new(Some(entered_tx)),
        release_rx: Mutex::new(Some(release_rx)),
    });

    let ok_scheduler = scheduler(Arc::clone(&log)).with_intent_sink(Some(sink));
    let (_abort, signal) = AbortHandle::new();
    let events: Arc<dyn AgentEventSink> = Arc::new(RecordingEvents {
        log: Arc::clone(&log),
        abort_after_result: None,
    });

    let batch = tokio::spawn(async move {
        ok_scheduler
            .execute_batch(
                &RunId::new("run-intent"),
                &assistant(),
                context(),
                vec![ToolCall::new("call-1", "one", raw_json("{}"))],
                ToolExecutionMode::Sequential,
                signal,
                events,
            )
            .await
            .unwrap()
    });

    entered_rx.await.unwrap();
    // Yield a few times to prove tool execution cannot run while intent persistence is pending.
    for _ in 0..4 {
        tokio::task::yield_now().await;
    }
    assert!(
        !log.lock()
            .unwrap()
            .iter()
            .any(|entry| entry == "execute:call-1"),
        "tool must not execute before async ToolIntentSink finishes"
    );

    release_tx.send(Ok("intent-entry-1".to_string())).unwrap();
    let outcome = batch.await.unwrap();
    assert_eq!(outcome.messages.len(), 1);
    assert!(!outcome.messages[0].is_error);

    {
        let recorded = log.lock().unwrap();
        let intent_start = recorded
            .iter()
            .position(|entry| entry == "intent_start:call-1")
            .unwrap();
        let intent_done = recorded
            .iter()
            .position(|entry| entry == "intent_done:call-1")
            .unwrap();
        let execute = recorded
            .iter()
            .position(|entry| entry == "execute:call-1")
            .unwrap();
        assert!(intent_start < intent_done);
        assert!(intent_done < execute);
    }

    // 2. Failure path: async intent persistence error prevents tool execution.
    let fail_log = Arc::new(Mutex::new(Vec::new()));
    let (fail_entered_tx, fail_entered_rx) = tokio::sync::oneshot::channel();
    let (fail_release_tx, fail_release_rx) = tokio::sync::oneshot::channel();
    let fail_sink: Arc<dyn ToolIntentSink> = Arc::new(GatedIntentSink {
        log: Arc::clone(&fail_log),
        entered_tx: Mutex::new(Some(fail_entered_tx)),
        release_rx: Mutex::new(Some(fail_release_rx)),
    });
    let fail_scheduler = scheduler(Arc::clone(&fail_log)).with_intent_sink(Some(fail_sink));
    let (_abort, signal) = AbortHandle::new();
    let events: Arc<dyn AgentEventSink> = Arc::new(RecordingEvents {
        log: Arc::clone(&fail_log),
        abort_after_result: None,
    });
    let fail_batch = tokio::spawn(async move {
        fail_scheduler
            .execute_batch(
                &RunId::new("run-intent-fail"),
                &assistant(),
                context(),
                vec![ToolCall::new("call-2", "one", raw_json("{}"))],
                ToolExecutionMode::Sequential,
                signal,
                events,
            )
            .await
            .unwrap()
    });
    fail_entered_rx.await.unwrap();
    fail_release_tx
        .send(Err("journal unavailable".to_string()))
        .unwrap();
    let fail_outcome = fail_batch.await.unwrap();
    assert_eq!(fail_outcome.messages.len(), 1);
    assert!(fail_outcome.messages[0].is_error);
    assert!(
        format!("{:?}", fail_outcome.messages[0].content)
            .contains("Failed to persist tool start intent: journal unavailable")
    );
    assert!(
        !fail_log
            .lock()
            .unwrap()
            .iter()
            .any(|entry| entry == "execute:call-2")
    );
}

#[tokio::test]
async fn parallel_initial_wave_records_tool_intents_in_one_batch() {
    struct RecordingIntentSink {
        batches: Mutex<Vec<Vec<String>>>,
        singles: Mutex<Vec<String>>,
        fail_batch: bool,
    }

    #[async_trait]
    impl ToolIntentSink for RecordingIntentSink {
        async fn record_tool_started(&self, intent: ToolExecutionIntent) -> Result<String, String> {
            self.singles
                .lock()
                .unwrap()
                .push(intent.tool_call_id.to_string());
            Ok(format!("single-{}", intent.tool_call_id))
        }

        async fn record_tool_batch_started(
            &self,
            intents: Vec<ToolExecutionIntent>,
        ) -> Result<Vec<String>, String> {
            let ids: Vec<String> = intents
                .iter()
                .map(|intent| intent.tool_call_id.to_string())
                .collect();
            self.batches.lock().unwrap().push(ids.clone());
            if self.fail_batch {
                return Err("batch journal write failed".to_string());
            }
            Ok(ids.into_iter().map(|id| format!("batch-{id}")).collect())
        }
    }

    // 1. 4 parallel tools with max_parallel_tools=8 -> single batch of 4, zero single calls.
    let log = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::new(RecordingIntentSink {
        batches: Mutex::new(Vec::new()),
        singles: Mutex::new(Vec::new()),
        fail_batch: false,
    });
    let sched = scheduler(Arc::clone(&log))
        .with_intent_sink(Some(Arc::clone(&sink) as Arc<dyn ToolIntentSink>));
    let (_abort, signal) = AbortHandle::new();
    let events: Arc<dyn AgentEventSink> = Arc::new(RecordingEvents {
        log: Arc::clone(&log),
        abort_after_result: None,
    });
    let outcome = sched
        .execute_batch(
            &RunId::new("run-batch-4"),
            &assistant(),
            context(),
            vec![
                ToolCall::new("c0", "one", raw_json("{}")),
                ToolCall::new("c1", "two", raw_json("{}")),
                ToolCall::new("c2", "one", raw_json("{}")),
                ToolCall::new("c3", "two", raw_json("{}")),
            ],
            ToolExecutionMode::Parallel,
            signal,
            events,
        )
        .await
        .unwrap();
    assert_eq!(outcome.messages.len(), 4);
    assert!(outcome.messages.iter().all(|m| !m.is_error));
    assert_eq!(
        *sink.batches.lock().unwrap(),
        vec![vec!["c0", "c1", "c2", "c3"]]
    );
    assert!(sink.singles.lock().unwrap().is_empty());

    // 2. Batch persistence failure prevents every tool in that wave from executing.
    let fail_log = Arc::new(Mutex::new(Vec::new()));
    let fail_sink = Arc::new(RecordingIntentSink {
        batches: Mutex::new(Vec::new()),
        singles: Mutex::new(Vec::new()),
        fail_batch: true,
    });
    let fail_sched = scheduler(Arc::clone(&fail_log))
        .with_intent_sink(Some(Arc::clone(&fail_sink) as Arc<dyn ToolIntentSink>));
    let (_abort, signal) = AbortHandle::new();
    let events: Arc<dyn AgentEventSink> = Arc::new(RecordingEvents {
        log: Arc::clone(&fail_log),
        abort_after_result: None,
    });
    let fail_outcome = fail_sched
        .execute_batch(
            &RunId::new("run-batch-fail"),
            &assistant(),
            context(),
            vec![
                ToolCall::new("f0", "one", raw_json("{}")),
                ToolCall::new("f1", "two", raw_json("{}")),
            ],
            ToolExecutionMode::Parallel,
            signal,
            events,
        )
        .await
        .unwrap();
    assert_eq!(fail_outcome.messages.len(), 2);
    assert!(fail_outcome.messages.iter().all(|m| m.is_error));
    assert!(fail_outcome.messages.iter().all(|m| {
        format!("{:?}", m.content)
            .contains("Failed to persist tool start intent: batch journal write failed")
    }));
    assert!(
        !fail_log
            .lock()
            .unwrap()
            .iter()
            .any(|entry| entry.starts_with("execute:"))
    );
}

#[tokio::test]
async fn parallel_wave_respects_max_parallel_tools_and_skips_overflow_on_abort() {
    struct AbortingTool {
        abort: AbortHandle,
        log: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl Tool for AbortingTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                output_schema: None,
                constrained_sampling: None,
                name: "aborting".to_string(),
                label: "aborting".to_string(),
                description: "aborting".to_string(),
                parameters: raw_json(r#"{"type":"object"}"#),
                execution_mode: ToolExecutionMode::Parallel,
                prompt_snippet: None,
                prompt_guidelines: Vec::new(),
            }
        }

        async fn execute(
            &self,
            _context: ToolContext,
            tool_call_id: pi_core::ToolCallId,
            _input: Arc<RawValue>,
            _updates: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            self.log
                .lock()
                .unwrap()
                .push(format!("execute:{tool_call_id}"));
            self.abort.abort();
            Ok(ToolResult::text("done"))
        }
    }

    struct CountingSink {
        batches: Mutex<Vec<Vec<String>>>,
        singles: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl ToolIntentSink for CountingSink {
        async fn record_tool_started(&self, intent: ToolExecutionIntent) -> Result<String, String> {
            self.singles
                .lock()
                .unwrap()
                .push(intent.tool_call_id.to_string());
            Ok(format!("single-{}", intent.tool_call_id))
        }

        async fn record_tool_batch_started(
            &self,
            intents: Vec<ToolExecutionIntent>,
        ) -> Result<Vec<String>, String> {
            let ids: Vec<String> = intents
                .iter()
                .map(|intent| intent.tool_call_id.to_string())
                .collect();
            self.batches.lock().unwrap().push(ids.clone());
            Ok(ids.into_iter().map(|id| format!("batch-{id}")).collect())
        }
    }

    let log = Arc::new(Mutex::new(Vec::new()));
    let (abort, signal) = AbortHandle::new();
    let tools: Vec<Arc<dyn Tool>> = vec![Arc::new(AbortingTool {
        abort,
        log: Arc::clone(&log),
    })];
    let plugins: Vec<Arc<dyn Plugin>> = vec![Arc::new(RecordingPlugin {
        tools,
        log: Arc::clone(&log),
        patched_added_tool_names: None,
        observed_contexts: None,
    })];
    let (plugins, registries) = RegistriesBuilder::new().register_plugins(plugins).unwrap();
    let sink = Arc::new(CountingSink {
        batches: Mutex::new(Vec::new()),
        singles: Mutex::new(Vec::new()),
    });
    let sched = ToolScheduler::new(Arc::new(registries), Arc::new(plugins), 2)
        .with_intent_sink(Some(Arc::clone(&sink) as Arc<dyn ToolIntentSink>));
    let events: Arc<dyn AgentEventSink> = Arc::new(RecordingEvents {
        log: Arc::clone(&log),
        abort_after_result: None,
    });
    let ctx = Arc::new(AgentContext {
        active_tools: vec!["aborting".to_string()],
        ..(*context()).clone()
    });

    let outcome = sched
        .execute_batch(
            &RunId::new("run-wave-cap"),
            &assistant(),
            ctx,
            vec![
                ToolCall::new("w0", "aborting", raw_json("{}")),
                ToolCall::new("w1", "aborting", raw_json("{}")),
                ToolCall::new("w2", "aborting", raw_json("{}")),
                ToolCall::new("w3", "aborting", raw_json("{}")),
            ],
            ToolExecutionMode::Parallel,
            signal,
            events,
        )
        .await
        .unwrap();
    assert_eq!(outcome.messages.len(), 4);
    // Only the initial wave of 2 was batch-recorded; w2/w3 were aborted before starting.
    assert_eq!(*sink.batches.lock().unwrap(), vec![vec!["w0", "w1"]]);
    assert!(sink.singles.lock().unwrap().is_empty());
    assert!(outcome.messages[2].is_error);
    assert!(outcome.messages[3].is_error);
}

#[test]
fn effective_batch_concurrency_downgrades_only_for_unsettled_sequential_plans() {
    struct SeqStubTool;

    #[async_trait]
    impl Tool for SeqStubTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                output_schema: None,
                constrained_sampling: None,
                name: "seq".to_string(),
                label: "seq".to_string(),
                description: "seq".to_string(),
                parameters: raw_json(r#"{"type":"object"}"#),
                execution_mode: ToolExecutionMode::Sequential,
                prompt_snippet: None,
                prompt_guidelines: Vec::new(),
            }
        }

        async fn execute(
            &self,
            _context: ToolContext,
            _tool_call_id: pi_core::ToolCallId,
            _input: Arc<RawValue>,
            _updates: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            Ok(ToolResult::text("seq"))
        }
    }

    let log = Arc::new(Mutex::new(Vec::new()));
    let plugins: Vec<Arc<dyn Plugin>> = vec![Arc::new(RecordingPlugin {
        tools: vec![
            Arc::new(RecordingTool {
                name: "par",
                log: Arc::clone(&log),
                added_tool_names: None,
            }),
            Arc::new(SeqStubTool),
        ],
        log,
        patched_added_tool_names: None,
        observed_contexts: None,
    })];
    let (plugins, registries) = RegistriesBuilder::new().register_plugins(plugins).unwrap();
    let sched = ToolScheduler::new(Arc::new(registries), Arc::new(plugins), 8);
    let four = NonZeroUsize::new(4).unwrap();

    let settled_seq_plus_parallel = vec![
        ToolCallPlan::AlreadySettled {
            message: ToolResultMessage {
                duration_ms: None,
                tool_call_id: ToolCallId::new("settled-seq"),
                tool_name: "seq".into(),
                content: Vec::new(),
                details: None,
                usage: None,
                added_tool_names: None,
                is_error: false,
                timestamp_ms: 1,
            },
            terminate: false,
        },
        ToolCallPlan::ExecuteFresh {
            call: ToolCall::new("p1", "par", raw_json("{}")),
        },
        ToolCallPlan::ExecuteFresh {
            call: ToolCall::new("p2", "par", raw_json("{}")),
        },
    ];
    assert_eq!(
        sched.effective_batch_concurrency(&settled_seq_plus_parallel, four),
        4
    );

    let unsettled_seq = vec![
        ToolCallPlan::ExecuteFresh {
            call: ToolCall::new("p1", "par", raw_json("{}")),
        },
        ToolCallPlan::ExecuteFresh {
            call: ToolCall::new("s1", "seq", raw_json("{}")),
        },
    ];
    assert_eq!(sched.effective_batch_concurrency(&unsettled_seq, four), 1);
}
