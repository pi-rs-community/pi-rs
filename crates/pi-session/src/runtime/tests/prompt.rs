use super::*;

#[tokio::test]
async fn before_agent_start_custom_messages_follow_the_user_and_persist_as_custom_entries() {
    let repo = InMemorySessionRepository::new();
    let scripted = ScriptedProviderPlugin::scripted([ScriptedTurn::Text("done".to_string())]);
    let provider = scripted.provider();
    let runtime = PiRuntime::builder()
        .plugin(BeforeStartInjectionPlugin)
        .provider(scripted)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .system_prompt(generic_system_prompt())
        .build()
        .unwrap();
    let session = Generation::create_with_journal(
        runtime,
        repo.create(&SessionHeader::new("before-start"))
            .await
            .unwrap(),
        Default::default(),
    )
    .await
    .unwrap();

    session.prompt("hello").await.unwrap();

    let requests = provider.requests();
    assert!(requests[0].system_prompt.ends_with("|injected"));
    assert!(matches!(
        &requests[0].messages[..2],
        [Message::User(user), Message::User(injected)]
            if matches!(&user.content[0], ContentBlock::Text(text) if text.text == "hello")
                && matches!(&injected.content[0], ContentBlock::Text(text) if text.text == "injected context")
    ));

    let document = repo.read_document("before-start").await.unwrap();
    let branch = document.branch().unwrap();
    let conversation = branch
        .into_iter()
        .filter(|record| {
            matches!(
                record.entry.as_ref(),
                SessionEntry::Message(_) | SessionEntry::CustomMessage(_)
            )
        })
        .collect::<Vec<_>>();
    assert!(matches!(
        conversation[0].entry.as_ref(),
        SessionEntry::Message(message) if message.message.role() == "user"
    ));
    assert!(matches!(
        conversation[1].entry.as_ref(),
        SessionEntry::CustomMessage(message)
            if message.custom_type == "fixture-context"
                && message.details.as_ref().is_some_and(|details| {
                    serde_json::from_str::<serde_json::Value>(details.get()).unwrap()
                        == serde_json::json!({"source": "fixture"})
                })
    ));
    assert!(matches!(
        &session.runtime().agent().state().messages[1],
        Message::Custom(message) if message.custom_type == "fixture-context"
    ));
}

#[tokio::test]
async fn session_input_images_reach_the_provider_and_persist() {
    let repo = InMemorySessionRepository::new();
    let scripted = ScriptedProviderPlugin::scripted([ScriptedTurn::Text("done".to_string())]);
    let provider = scripted.provider();
    let runtime = PiRuntime::builder()
        .provider(scripted)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .system_prompt(generic_system_prompt())
        .build()
        .unwrap();
    let session = Generation::create_with_journal(
        runtime,
        repo.create(&SessionHeader::new("multimodal"))
            .await
            .unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
    let image = ImageContent {
        data: "aW1hZ2U=".to_string(),
        mime_type: "image/png".to_string(),
    };

    session
        .prompt(SessionInput::new("inspect").with_images([image.clone()]))
        .await
        .unwrap();

    assert!(matches!(
        &provider.requests()[0].messages[0],
        Message::User(user)
            if matches!(&user.content[..], [ContentBlock::Text(text), ContentBlock::Image(actual)]
                if text.text == "inspect" && actual == &image)
    ));
    let document = repo.read_document("multimodal").await.unwrap();
    assert!(matches!(
        document.messages()[0].as_standard(),
        Some(Message::User(user))
            if matches!(&user.content[..], [ContentBlock::Text(text), ContentBlock::Image(actual)]
                if text.text == "inspect" && actual == &image)
    ));
}

#[tokio::test]
async fn message_end_replacements_are_the_messages_persisted_and_restored() {
    let repo = InMemorySessionRepository::new();
    let runtime = PiRuntime::builder()
        .plugin(PersistMessageEndReplacement)
        .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
            "provider assistant".to_string(),
        )]))
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .system_prompt(generic_system_prompt())
        .build()
        .unwrap();
    let session = Generation::create_with_journal(
        runtime,
        repo.create(&SessionHeader::new("session")).await.unwrap(),
        Default::default(),
    )
    .await
    .unwrap();

    session.prompt("submitted user").await.unwrap();
    drop(session);

    let document = repo.read_document("session").await.unwrap();
    let messages = document.context().unwrap().runtime_messages();
    assert!(matches!(&messages[0], Message::User(user)
        if matches!(&user.content[0], ContentBlock::Text(text)
            if text.text == "persisted user")));
    assert!(matches!(&messages[1], Message::Assistant(assistant)
        if matches!(&assistant.content[0], ContentBlock::Text(text)
            if text.text == "persisted assistant")));

    let reopened = Generation::open_store(
        scripted_runtime([]),
        open_repo_store(&repo, "session").await,
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        reopened.runtime().agent().state().messages.as_ref(),
        &messages
    );
}
#[tokio::test]
async fn explicit_commands_run_immediately_during_active_turn_without_queuing_or_prompting() {
    let calls = Arc::new(AtomicUsize::new(0));
    let session = Generation::create_ephemeral(
        explicit_command_runtime(Arc::clone(&calls), ScriptedTurn::WaitForAbort),
        Default::default(),
    )
    .await
    .unwrap();
    let running = {
        let session = Arc::clone(&session);
        tokio::spawn(async move { session.prompt("parent working").await })
    };
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while !session.snapshot().agent.is_running {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let outcome = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        session.invoke_command("ui-action", "stop child"),
    )
    .await
    .expect("a control must not wait for the parent turn")
    .unwrap();
    assert!(matches!(outcome, PromptOutcome::Handled));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(session.snapshot().queue.steering.is_empty());
    assert!(
        session
            .invoke_command("missing", "never prompt this")
            .await
            .is_err()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(session.snapshot().agent.messages.len(), 1);

    let outcome = session
        .invoke_command("ui-action", "transform")
        .await
        .unwrap();
    assert!(matches!(outcome, PromptOutcome::Queued { .. }));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(session.snapshot().queue.steering, ["/ui-action transform"]);
    session.abort();
    running.await.unwrap().unwrap();
    session.shutdown().await;
    assert!(matches!(
        session.invoke_command("ui-action", "stop child").await,
        Err(SessionError::Closed)
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn explicit_command_transform_runs_once_and_unknown_idle_command_is_not_model_input() {
    let repo = InMemorySessionRepository::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let session = Generation::create_with_journal(
        explicit_command_runtime(Arc::clone(&calls), ScriptedTurn::Text("done".into())),
        repo.create(&SessionHeader::new("session")).await.unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
    assert!(
        session
            .invoke_command("missing", "never prompt this")
            .await
            .is_err()
    );
    assert!(session.snapshot().agent.messages.is_empty());
    assert!(!session.history().is_materialized());
    assert!(repo.open("session").await.is_err());
    session
        .invoke_command("ui-action", "transform")
        .await
        .unwrap();
    assert!(session.history().is_materialized());
    assert!(repo.open("session").await.is_ok());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let document = session.store().load().unwrap();
    let user = document
        .messages()
        .into_iter()
        .find(|message| message.role() == "user")
        .unwrap();
    assert_eq!(user.display_text(), Some("/ui-action transform"));
    assert!(matches!(user.as_standard(), Some(Message::User(message))
        if matches!(&message.content[0], ContentBlock::Text(text) if text.text == "/ui-action literal model input")));
    session.shutdown().await;
}
#[tokio::test]
async fn transformed_command_persists_model_text_and_original_display_text() {
    let repo = InMemorySessionRepository::new();
    let runtime = PiRuntime::builder()
        .plugin(ExpandingCommandPlugin)
        .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
            "done".to_string(),
        )]))
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .system_prompt(generic_system_prompt())
        .build()
        .unwrap();
    let session = Generation::create_with_journal(
        runtime,
        repo.create(&SessionHeader::new("session")).await.unwrap(),
        Default::default(),
    )
    .await
    .unwrap();

    session.prompt("/review accessibility").await.unwrap();

    let document = repo.read_document("session").await.unwrap();
    let user = document
        .messages()
        .into_iter()
        .find(|message| message.role() == "user")
        .unwrap();
    assert!(matches!(
        user.as_standard(),
        Some(Message::User(message))
            if matches!(&message.content[0], ContentBlock::Text(text)
                if text.text == "Run the private review prompt for accessibility")
    ));
    assert_eq!(user.display_text(), Some("/review accessibility"));
}
#[tokio::test]
async fn transient_provider_failure_retries_without_reprojecting_failed_assistant() {
    let provider_plugin = ScriptedProviderPlugin::scripted([
        ScriptedTurn::Error("Connection closed.".to_string()),
        ScriptedTurn::Text("recovered".to_string()),
    ]);
    let provider = provider_plugin.provider();
    let runtime = PiRuntime::builder()
        .provider(provider_plugin)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .build()
        .unwrap();
    let session = Generation::create_ephemeral(
        runtime,
        SessionOptions::default().retry(AutoRetrySettings {
            enabled: true,
            max_retries: 3,
            base_delay_ms: 0,
        }),
    )
    .await
    .unwrap();
    let mut subscription = session.subscribe();

    let pi_session::PromptOutcome::Agent(outcome) = session.prompt("recover this").await.unwrap()
    else {
        panic!("expected an agent run");
    };

    assert_eq!(outcome.stop, AgentLoopStop::Completed);
    let requests = provider.requests();
    assert_eq!(requests.len(), 2);
    assert!(requests[1].messages.iter().all(|message| {
        !matches!(message, Message::Assistant(assistant) if assistant.stop_reason == StopReason::Error)
    }));
    let messages = session
        .store()
        .load()
        .unwrap()
        .entries
        .iter()
        .filter_map(|record| match record.entry.as_ref() {
            SessionEntry::Message(message) => message.message.as_standard(),
            _ => None,
        })
        .cloned()
        .collect::<Vec<_>>();
    assert!(messages.iter().any(|message| {
        matches!(message, Message::Assistant(assistant) if assistant.stop_reason == StopReason::Error)
    }));
    assert!(messages.iter().any(|message| {
        matches!(message, Message::Assistant(assistant) if assistant.stop_reason == StopReason::Stop)
    }));

    let mut starts = Vec::new();
    let mut ends = Vec::new();
    let mut agent_ends = Vec::new();
    while let Ok(event) = subscription.events.try_recv() {
        match event.event {
            AgentSessionEvent::AgentEnd { will_retry, .. } => {
                agent_ends.push(will_retry);
            }
            AgentSessionEvent::AutoRetryStart {
                attempt,
                max_attempts,
                delay_ms,
                ..
            } => starts.push((attempt, max_attempts, delay_ms)),
            AgentSessionEvent::AutoRetryEnd {
                success, attempt, ..
            } => ends.push((success, attempt)),
            _ => {}
        }
    }
    assert_eq!(starts, vec![(1, 3, 0)]);
    assert_eq!(ends, vec![(true, 1)]);
    assert_eq!(agent_ends, vec![true, false]);
    assert!(session.snapshot().auto_retry.is_none());
}

#[tokio::test]
async fn quota_failure_is_not_retried() {
    for message in [
        "429 insufficient_quota: check billing",
        "HTTP 429 Too Many Requests\n{\"error\":{\"code\":\"subscription_sharing_usage_limit_exceeded\"}}",
        "HTTP 429 Too Many Requests\n{\"error\":{\"code\":\"1308\"}}",
    ] {
        assert_failure_is_not_retried(message).await;
    }
}

#[tokio::test]
async fn invalid_key_with_status_digits_in_request_id_is_not_retried() {
    assert_failure_is_not_retried(
        "HTTP 401 Unauthorized\n{\"error\":\"invalid_api_key\",\"request_id\":\"req500abc\"}",
    )
    .await;
}

async fn assert_failure_is_not_retried(message: &str) {
    let provider_plugin =
        ScriptedProviderPlugin::scripted([ScriptedTurn::Error(message.to_string())]);
    let provider = provider_plugin.provider();
    let runtime = PiRuntime::builder()
        .provider(provider_plugin)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .build()
        .unwrap();
    let session = Generation::create_ephemeral(
        runtime,
        SessionOptions::default().retry(AutoRetrySettings {
            enabled: true,
            max_retries: 3,
            base_delay_ms: 0,
        }),
    )
    .await
    .unwrap();
    let mut subscription = session.subscribe();

    let pi_session::PromptOutcome::Agent(outcome) = session
        .prompt("do not retry terminal failure")
        .await
        .unwrap()
    else {
        panic!("expected an agent run");
    };

    assert_eq!(outcome.stop, AgentLoopStop::ProviderError);
    assert_eq!(provider.requests().len(), 1);
    assert!(
        !std::iter::from_fn(|| subscription.events.try_recv().ok()).any(|event| {
            matches!(
                event.event,
                AgentSessionEvent::AutoRetryStart { .. } | AgentSessionEvent::AutoRetryEnd { .. }
            )
        })
    );
}

#[tokio::test]
async fn abort_cancels_retry_backoff_without_starting_another_provider_call() {
    let provider_plugin = ScriptedProviderPlugin::scripted([
        ScriptedTurn::Error("connection lost".to_string()),
        ScriptedTurn::Text("must not run".to_string()),
    ]);
    let provider = provider_plugin.provider();
    let runtime = PiRuntime::builder()
        .provider(provider_plugin)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .build()
        .unwrap();
    let session = Generation::create_ephemeral(
        runtime,
        SessionOptions::default().retry(AutoRetrySettings {
            enabled: true,
            max_retries: 3,
            base_delay_ms: 30_000,
        }),
    )
    .await
    .unwrap();
    let mut subscription = session.subscribe();
    let prompting = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("cancel retry").await }
    });

    loop {
        let event = subscription.events.recv().await.unwrap();
        if matches!(event.event, AgentSessionEvent::AutoRetryStart { .. }) {
            break;
        }
    }
    assert!(session.snapshot().auto_retry.is_some());
    session.abort();

    let pi_session::PromptOutcome::Agent(outcome) = prompting.await.unwrap().unwrap() else {
        panic!("expected an agent run");
    };
    assert_eq!(outcome.stop, AgentLoopStop::ProviderError);
    assert_eq!(provider.requests().len(), 1);
    assert!(session.snapshot().auto_retry.is_none());
    let retry_end = loop {
        let event = subscription.events.recv().await.unwrap();
        if let AgentSessionEvent::AutoRetryEnd {
            success,
            attempt,
            final_error,
        } = event.event
        {
            break (success, attempt, final_error);
        }
    };
    assert_eq!(retry_end, (false, 1, Some("Retry cancelled".to_string())));
}
#[tokio::test]
async fn live_run_records_step_attempts_and_tool_started_intents_with_matching_provisioned_entry_ids()
 {
    use pi_contract::{
        AgentPluginContext, Plugin, PluginError, RegisterContext, Tool, ToolCallBlock,
        ToolCallEvent, ToolCallPatch, ToolContext, ToolError, ToolUpdateSink,
    };
    use pi_core::{ToolCall, ToolCallId, ToolExecutionMode, ToolReplay, ToolResult, ToolSpec};
    use std::sync::Mutex;

    struct SafeInspectTool {
        observed_in_flight: Arc<Mutex<Vec<(String, String, ToolReplay)>>>,
        shared_log: Arc<Mutex<Option<SessionStore>>>,
    }

    #[async_trait::async_trait]
    impl Tool for SafeInspectTool {
        fn replay_policy(&self) -> ToolReplay {
            ToolReplay::Safe
        }

        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "safe_inspect".to_string(),
                label: "Safe Inspect".to_string(),
                description: "Read-only inspection".to_string(),
                parameters: pi_core::json::parse_raw_value(br#"{"type":"object"}"#).unwrap(),
                output_schema: None,
                constrained_sampling: None,
                execution_mode: ToolExecutionMode::Parallel,
                prompt_snippet: None,
                prompt_guidelines: Vec::new(),
            }
        }

        async fn execute(
            &self,
            _context: ToolContext,
            tool_call_id: ToolCallId,
            input: Arc<serde_json::value::RawValue>,
            _updates: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            let log = self
                .shared_log
                .lock()
                .unwrap()
                .clone()
                .expect("log attached");
            let records = log.find_records(&Default::default()).unwrap();
            let started = records
                .iter()
                .find_map(|record| match record.record.as_ref() {
                    LaneRecordEntry::ToolStarted {
                        tool_call_id: id,
                        effective_args,
                        replay,
                        result_entry_id,
                        ..
                    } if id == tool_call_id.as_str() => {
                        assert!(
                            log.get_entry(result_entry_id).is_none(),
                            "ToolStarted must be durable before ToolResult entry commits"
                        );
                        Some((id.clone(), effective_args.get().to_string(), *replay))
                    }
                    _ => None,
                })
                .expect("ToolStarted record must already be persisted while Tool::execute runs");
            self.observed_in_flight.lock().unwrap().push(started);
            Ok(ToolResult::text(format!("inspected {}", input.get())))
        }
    }

    struct PlainTool(&'static str);

    #[async_trait::async_trait]
    impl Tool for PlainTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: self.0.to_string(),
                label: self.0.to_string(),
                description: self.0.to_string(),
                parameters: pi_core::json::parse_raw_value(br#"{"type":"object"}"#).unwrap(),
                output_schema: None,
                constrained_sampling: None,
                execution_mode: ToolExecutionMode::Parallel,
                prompt_snippet: None,
                prompt_guidelines: Vec::new(),
            }
        }

        async fn execute(
            &self,
            _context: ToolContext,
            _tool_call_id: ToolCallId,
            _input: Arc<serde_json::value::RawValue>,
            _updates: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            Ok(ToolResult::text(format!("ran {}", self.0)))
        }
    }

    struct IntentProbePlugin {
        observed_in_flight: Arc<Mutex<Vec<(String, String, ToolReplay)>>>,
        shared_log: Arc<Mutex<Option<SessionStore>>>,
    }

    #[pi_contract::plugin]
    impl Plugin for IntentProbePlugin {
        fn id(&self) -> pi_core::PluginId {
            pi_core::PluginId::new("intent-probe")
        }

        fn register(&self, context: &mut RegisterContext<'_>) -> pi_contract::Result<()> {
            context.register_tool(Arc::new(SafeInspectTool {
                observed_in_flight: Arc::clone(&self.observed_in_flight),
                shared_log: Arc::clone(&self.shared_log),
            }))?;
            context.register_tool(Arc::new(PlainTool("blocked_tool")))?;
            context.register_tool(Arc::new(PlainTool("never_mutate")))?;
            Ok(())
        }

        async fn tool_call(
            &self,
            _context: AgentPluginContext,
            event: ToolCallEvent,
        ) -> Result<ToolCallPatch, PluginError> {
            if event.tool_call.name == "safe_inspect" {
                return Ok(ToolCallPatch {
                    arguments: Some(
                        pi_core::json::parse_raw_value(br#"{"path":"patched.txt"}"#).unwrap(),
                    ),
                    ..Default::default()
                });
            }
            if event.tool_call.name == "blocked_tool" {
                return Ok(ToolCallPatch {
                    block: Some(ToolCallBlock {
                        reason: "policy denied".to_string(),
                        terminate: false,
                    }),
                    ..Default::default()
                });
            }
            Ok(ToolCallPatch::default())
        }
    }

    let observed_in_flight = Arc::new(Mutex::new(Vec::new()));
    let shared_log = Arc::new(Mutex::new(None));
    let provider_plugin = ScriptedProviderPlugin::scripted([
        ScriptedTurn::ToolCalls(vec![
            ToolCall::new(
                ToolCallId::new("call-safe"),
                "safe_inspect",
                pi_core::json::parse_raw_value(br#"{"path":"raw.txt"}"#).unwrap(),
            ),
            ToolCall::new(
                ToolCallId::new("call-blocked"),
                "blocked_tool",
                pi_core::json::parse_raw_value(br#"{}"#).unwrap(),
            ),
            ToolCall::new(
                ToolCallId::new("call-never"),
                "never_mutate",
                pi_core::json::parse_raw_value(br#"{"cmd":"echo"}"#).unwrap(),
            ),
        ]),
        ScriptedTurn::Text("all settled".to_string()),
        ScriptedTurn::Text("compacted summary".to_string()),
        ScriptedTurn::Text("branch summary".to_string()),
    ]);
    let runtime = PiRuntime::builder()
        .plugin(IntentProbePlugin {
            observed_in_flight: Arc::clone(&observed_in_flight),
            shared_log: Arc::clone(&shared_log),
        })
        .provider(provider_plugin)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            active_tools: vec![
                "safe_inspect".to_string(),
                "blocked_tool".to_string(),
                "never_mutate".to_string(),
            ],
            ..AgentOptions::default()
        })
        .build()
        .unwrap();

    let session = Generation::create_ephemeral(
        runtime,
        SessionOptions::default().compaction(CompactionSettings {
            enabled: false,
            keep_recent_tokens: 1,
            ..CompactionSettings::default()
        }),
    )
    .await
    .unwrap();
    *shared_log.lock().unwrap() = Some(session.store().clone());

    session.prompt("run tools").await.unwrap();

    assert_eq!(
        observed_in_flight.lock().unwrap().as_slice(),
        &[(
            "call-safe".to_string(),
            r#"{"path":"patched.txt"}"#.to_string(),
            ToolReplay::Safe,
        )]
    );

    let document = session.store().shared_document().unwrap();
    let step_attempts: Vec<_> = document
        .records
        .iter()
        .filter_map(|record| match record.record.as_ref() {
            LaneRecordEntry::StepAttempt {
                step,
                attempt,
                result_entry_id,
                ..
            } => Some((record.seq, *step, *attempt, result_entry_id.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(step_attempts.len(), 2, "expected 2 assistant StepAttempts");
    for (step_seq, step, attempt, result_entry_id) in &step_attempts {
        assert_eq!(*step, crate::StepKind::Assistant);
        assert_eq!(*attempt, 1);
        let assistant_entry = session
            .store()
            .get_entry(result_entry_id)
            .expect("StepAttempt result_entry_id must commit as an entry");
        assert!(
            *step_seq < assistant_entry.seq,
            "StepAttempt must precede its committed Assistant entry"
        );
    }

    let tool_starts: Vec<_> = document
        .records
        .iter()
        .filter_map(|record| match record.record.as_ref() {
            LaneRecordEntry::ToolStarted {
                tool_index,
                tool_call_id,
                tool_name,
                effective_args,
                result_entry_id,
                replay,
                ..
            } => Some((
                record.seq,
                *tool_index,
                tool_call_id.clone(),
                tool_name.clone(),
                effective_args.get().to_string(),
                result_entry_id.clone(),
                *replay,
            )),
            _ => None,
        })
        .collect();
    assert_eq!(
        tool_starts.len(),
        2,
        "blocked/Immediate tool calls must not emit ToolStarted"
    );
    assert_eq!(tool_starts[0].1, 0);
    assert_eq!(tool_starts[0].2, "call-safe");
    assert_eq!(tool_starts[0].4, r#"{"path":"patched.txt"}"#);
    assert_eq!(tool_starts[0].6, ToolReplay::Safe);
    assert_eq!(tool_starts[1].1, 2);
    assert_eq!(tool_starts[1].2, "call-never");
    assert_eq!(tool_starts[1].6, ToolReplay::Never);

    for (start_seq, _, tool_call_id, _, _, result_entry_id, _) in &tool_starts {
        let result_entry = session
            .store()
            .get_entry(result_entry_id)
            .expect("ToolStarted result_entry_id must commit as a ToolResult entry");
        assert!(
            *start_seq < result_entry.seq,
            "ToolStarted for {tool_call_id} must precede its committed ToolResult entry"
        );
    }

    // Exercise standalone Compaction and Navigation BranchSummary step attempts too.
    let first_user_id = document
        .entries
        .iter()
        .find(|entry| {
            matches!(
                entry.entry.as_ref(),
                SessionEntry::Message(m) if matches!(m.message.as_standard(), Some(Message::User(_)))
            )
        })
        .expect("user entry exists")
        .id
        .clone();
    session
        .compact_with_result(Some("focus".to_string()))
        .await
        .unwrap();
    session
        .summarize_branch_and_checkout(&first_user_id, None, false, None)
        .await
        .unwrap();

    let document = session.store().shared_document().unwrap();
    assert!(
        document.records.iter().any(|record| matches!(
            record.record.as_ref(),
            LaneRecordEntry::StepAttempt {
                step: crate::StepKind::Compaction,
                result_entry_id,
                ..
            } if session.store().get_entry(result_entry_id).is_some()
        )),
        "standalone compaction must record StepAttempt matching committed CompactionEntry"
    );
    assert!(
        document.records.iter().any(|record| matches!(
            record.record.as_ref(),
            LaneRecordEntry::StepAttempt {
                step: crate::StepKind::BranchSummary,
                result_entry_id,
                ..
            } if session.store().get_entry(result_entry_id).is_some()
        )),
        "branch summarization must record StepAttempt matching committed BranchSummaryEntry"
    );

    // Verify validate_record_log passes at EVERY prefix cut point of the session mutation log!
    let max_seq = session.store().sequence();
    for cut_seq in 1..=max_seq {
        let prefix_records: Vec<_> = document
            .records
            .iter()
            .filter(|r| r.lane == MAIN_LANE && r.seq <= cut_seq)
            .cloned()
            .collect();
        let prefix_entries: Vec<_> = document
            .entries
            .iter()
            .filter(|e| e.seq <= cut_seq)
            .cloned()
            .collect();
        let finished_ids: std::collections::HashSet<&str> = prefix_records
            .iter()
            .filter_map(|r| match r.record.as_ref() {
                LaneRecordEntry::OperationFinished { run_id, .. } => Some(run_id.as_str()),
                _ => None,
            })
            .collect();
        let open_operations: Vec<_> = prefix_records
            .iter()
            .filter(|r| {
                matches!(r.record.as_ref(), LaneRecordEntry::OperationStarted { .. })
                    && !finished_ids.contains(r.id.as_str())
            })
            .cloned()
            .collect();
        crate::history::validate_record_log(&crate::RecordLogSlice {
            lane: MAIN_LANE.to_string(),
            open_operations,
            records: prefix_records,
            entries: prefix_entries,
        })
        .unwrap_or_else(|err| panic!("validate_record_log failed at cut_seq={cut_seq}: {err}"));
    }

    session.shutdown().await;
}
