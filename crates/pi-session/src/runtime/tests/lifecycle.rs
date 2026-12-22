use super::*;

#[tokio::test]
async fn settled_open_restores_the_selected_context() {
    let repo = InMemorySessionRepository::new();
    let runtime = scripted_runtime([]);
    let state = runtime.agent().state();
    let log = create_repo_store(&repo, SessionHeader::new("settled-session")).await;
    log.append_batch([
        SessionEntry::ModelChange(ModelChangeEntry {
            provider: state.provider_id,
            model_id: state.model_id,
        }),
        SessionEntry::ThinkingLevelChange(ThinkingLevelEntry {
            thinking_level: state.thinking_level.as_str().to_string(),
        }),
        SessionEntry::ActiveToolsChange(ActiveToolsEntry {
            active_tool_names: state.active_tools,
        }),
        message_entry(Message::user(UserMessage::text("remember me", 1))),
    ])
    .await
    .unwrap();
    drop(log);

    let session = Generation::open_store(
        runtime,
        open_repo_store(&repo, "settled-session").await,
        Default::default(),
    )
    .await
    .unwrap();

    assert_eq!(session.runtime().agent().state().messages.len(), 1);
    assert_eq!(
        session
            .history()
            .context()
            .unwrap()
            .runtime_messages()
            .len(),
        1
    );
}
#[tokio::test]
async fn extension_messages_and_entries_update_live_and_resumed_session_state() {
    let repo = InMemorySessionRepository::new();
    let provider_plugin =
        ScriptedProviderPlugin::scripted([ScriptedTurn::Text("done".to_string())]);
    let provider = provider_plugin.provider();
    let runtime = PiRuntime::builder()
        .provider(provider_plugin)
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
    let custom = CustomMessage {
        custom_type: "fixture-context".to_string(),
        content: CustomMessageContent::Text("remember this".to_string()),
        display: true,
        details: Some(crate::test_raw_json(
            serde_json::json!({"source": "extension"}),
        )),
        timestamp_ms: 1,
    };

    let custom_id = session.append_custom_message(custom.clone()).await.unwrap();
    session
        .set_session_name(Some("  Core\r\n\n session  ".to_string()))
        .await
        .unwrap();
    assert_eq!(session.snapshot().name.as_deref(), Some("Core  session"));
    // The custom entry stores its payload, not the caller's timestamp.
    // Live/restored history uses the authoritative journal record timestamp.
    let record_timestamp = session
        .store()
        .load()
        .unwrap()
        .entries
        .iter()
        .find(|record| record.id == custom_id)
        .unwrap()
        .timestamp_ms;
    let custom = CustomMessage {
        timestamp_ms: record_timestamp,
        ..custom
    };
    assert!(
        session
            .runtime()
            .agent()
            .state()
            .messages
            .iter()
            .any(|message| matches!(message, Message::Custom(value) if value.as_ref() == &custom))
    );
    let state_id = session
        .append_custom_entry(
            "fixture-state",
            Some(crate::test_raw_json(serde_json::json!({"count": 1}))),
        )
        .await
        .unwrap();
    session
        .set_label(&custom_id, Some("checkpoint".to_string()))
        .await
        .unwrap();
    session.prompt("continue").await.unwrap();

    assert!(provider.requests()[0].messages.iter().any(|message| {
        matches!(message, Message::User(user)
            if user.content.iter().any(|block| matches!(block,
                ContentBlock::Text(text) if text.text == "remember this")))
    }));
    let document = session.store().load().unwrap();
    assert_eq!(document.name.as_deref(), Some("Core  session"));
    assert_eq!(
        document.labels.get(&custom_id).map(String::as_str),
        Some("checkpoint")
    );
    assert!(document.entries.iter().any(|record| {
        record.id == state_id
            && matches!(record.entry.as_ref(), SessionEntry::Custom(entry)
                if entry.custom_type == "fixture-state")
    }));

    let queued = Message::custom(CustomMessage {
        custom_type: "fixture-next".to_string(),
        content: CustomMessageContent::Text("next run".to_string()),
        display: false,
        details: None,
        timestamp_ms: now_ms(),
    });
    session
        .enqueue_message(queued, QueueKind::NextRun)
        .await
        .unwrap();
    drop(session);

    let resumed_plugin =
        ScriptedProviderPlugin::scripted([ScriptedTurn::Text("resumed".to_string())]);
    let resumed_provider = resumed_plugin.provider();
    let resumed_runtime = PiRuntime::builder()
        .provider(resumed_plugin)
        .build()
        .unwrap();
    let reopened = Generation::open_store(
        resumed_runtime,
        open_repo_store(&repo, "session").await,
        Default::default(),
    )
    .await
    .unwrap();
    // Custom/extension messages stay out of the user-editable queue snapshot,
    // while durable next-run recovery still restores them cleanly.
    assert!(reopened.snapshot().queue.follow_up.is_empty());
    assert!(reopened.has_pending_messages());
    let (_, recovered_msg) = reopened
        .activity
        .next_queued()
        .expect("recovered custom next-run message");
    assert!(matches!(
        recovered_msg,
        Message::Custom(ref custom)
            if custom.custom_type == "fixture-next"
                && matches!(custom.content, CustomMessageContent::Text(ref text) if text == "next run")
    ));
    reopened.prompt("continue again").await.unwrap();
    let requests = resumed_provider.requests();
    assert!(requests[0].messages.iter().any(|message| {
        matches!(message, Message::User(user)
                if user.content.iter().any(|block| matches!(block,
                    ContentBlock::Text(text) if text.text == "remember this")))
    }));
}

#[tokio::test]
async fn session_preserves_an_explicit_agent_message_converter() {
    let plugin = ScriptedProviderPlugin::scripted([ScriptedTurn::Text("done".to_string())]);
    let provider = plugin.provider();
    let runtime = PiRuntime::builder()
        .provider(plugin)
        .agent_options(AgentOptions {
            convert_to_llm: pi_agent::ConvertToLlm::new(|messages| async move {
                messages
                    .into_iter()
                    .filter(|message| !matches!(message, Message::Custom(_)))
                    .collect()
            }),
            ..AgentOptions::default()
        })
        .build()
        .unwrap();
    let session = Generation::create_ephemeral(runtime, Default::default())
        .await
        .unwrap();
    let custom = CustomMessage {
        custom_type: "notification".to_string(),
        content: CustomMessageContent::Text("internal notification".to_string()),
        display: false,
        details: None,
        timestamp_ms: 1,
    };
    session.append_custom_message(custom.clone()).await.unwrap();
    let stored = session.runtime().agent().state().messages[0].clone();
    session.prompt("hello").await.unwrap();

    let requests = provider.requests();
    assert!(matches!(&requests[0].messages[..], [Message::User(user)]
        if matches!(&user.content[..], [ContentBlock::Text(text)] if text.text == "hello")));
    assert_eq!(session.runtime().agent().state().messages[0], stored);
}

#[tokio::test]
async fn new_session_options_preserve_the_parent_session_id() {
    let repo = InMemorySessionRepository::new();
    let session = Generation::create_with_journal(
        scripted_runtime([]),
        repo.create(&SessionHeader::new("child")).await.unwrap(),
        SessionOptions {
            parent_session_id: Some("parent-id".to_string()),
            ..SessionOptions::default()
        },
    )
    .await
    .unwrap();

    assert_eq!(
        session.store().header().parent_session_id.as_deref(),
        Some("parent-id")
    );
    assert!(!session.history().is_materialized());
    assert!(repo.open("child").await.is_err());
}

#[tokio::test]
async fn new_session_options_preserve_an_exact_session_id_without_materializing() {
    let repo = InMemorySessionRepository::new();
    let session = Generation::create_with_journal(
        scripted_runtime([]),
        repo.create(&SessionHeader::new("botmux-session"))
            .await
            .unwrap(),
        SessionOptions {
            session_id: Some("botmux-session".to_string()),
            ..SessionOptions::default()
        },
    )
    .await
    .unwrap();

    assert_eq!(session.store().header().id, "botmux-session");
    session
        .set_name(Some("BotMux task".to_string()))
        .await
        .unwrap();
    assert_eq!(session.store().name().as_deref(), Some("BotMux task"));
    assert!(!session.history().is_materialized());
    assert!(repo.open("botmux-session").await.is_err());
}
#[tokio::test]
async fn new_session_is_saved_only_after_the_first_conversation_message() {
    let repo = InMemorySessionRepository::new();
    let session = Generation::create_with_journal(
        scripted_runtime([ScriptedTurn::Text("first answer".to_string())]),
        repo.create(&SessionHeader::new("session")).await.unwrap(),
        SessionOptions::default().shell_executor(Arc::new(FixtureShellExecutor)),
    )
    .await
    .unwrap();

    assert!(!session.history().is_materialized());
    assert!(repo.open("session").await.is_err());
    session
        .execute_shell("printf shell-only", ShellExecutionOptions::default())
        .await
        .unwrap();
    assert!(!session.history().is_materialized());
    assert!(repo.open("session").await.is_err());
    assert_eq!(
        session.snapshot().agent.messages.as_ref(),
        &session.history().context().unwrap().runtime_messages()
    );
    assert!(!session.snapshot().agent.messages.is_empty());

    // Materializes on the first user message (matching Legacy Pi PR #10000) so the prompt
    // survives in persistence even if the first turn never finishes.
    session
        .activity
        .message_ended(&Message::user(UserMessage::text("user first", 1)), None)
        .await
        .unwrap();
    assert!(session.history().is_materialized());
    assert!(repo.open("session").await.is_ok());

    session.prompt("hello").await.unwrap();

    assert!(session.history().is_materialized());
    assert!(repo.open("session").await.is_ok());
    let document = repo.read_document("session").await.unwrap();
    assert!(document.messages().iter().any(|message| {
        matches!(
            message.as_standard(),
            Some(Message::User(user))
                if matches!(
                    &user.content[0],
                    ContentBlock::Text(text) if text.text == "hello"
                )
        )
    }));
    assert!(
        document
            .messages()
            .iter()
            .any(|message| { matches!(message.as_standard(), Some(Message::Assistant(_))) })
    );
}

#[tokio::test]
async fn generic_session_requires_an_explicit_shell_executor() {
    let repo = InMemorySessionRepository::new();
    let session = Generation::create_with_journal(
        scripted_runtime([]),
        repo.create(&SessionHeader::new("session")).await.unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
    let before = session.store().load().unwrap().entries.len();
    let error = session
        .execute_shell("ignored", ShellExecutionOptions::default())
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("shell execution is not configured")
    );
    assert_eq!(session.store().load().unwrap().entries.len(), before);
    assert!(session.snapshot().bash.is_none());
    assert!(!session.history().is_materialized());
    assert!(repo.open("session").await.is_err());
}
#[tokio::test]
async fn isolated_seed_is_deferred_and_does_not_bill_ancestor_responses() {
    let repo = InMemorySessionRepository::new();
    let runtime = |tokens| {
        PiRuntime::builder()
            .provider(ScriptedProviderPlugin::scripted([text_turn_with_usage(
                "answer", tokens,
            )]))
            .agent_options(AgentOptions {
                provider_id: "scripted".into(),
                model_id: "test".into(),
                ..Default::default()
            })
            .build()
            .unwrap()
    };
    let parent = Generation::create_with_journal(
        runtime(100),
        repo.create(&SessionHeader::new("parent")).await.unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
    parent.prompt("parent request").await.unwrap();
    let small = Generation::prepare_create_with_persistence(
        runtime(7),
        crate::SessionPersistenceConfig::Journal(
            repo.create(&SessionHeader::new("too-small")).await.unwrap(),
        ),
        SessionOptions {
            context_window: Some(1),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let error = small
        .session()
        .initialize_isolated_context(parent.isolated_context_seed(None).unwrap())
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("compact the parent or use fresh")
    );
    assert!(!small.session().history().is_materialized());
    assert!(repo.open("too-small").await.is_err());
    assert!(
        small
            .session()
            .store()
            .append_session_record(SessionEntry::Custom(CustomEntry {
                custom_type: crate::history::ISOLATED_CONTEXT_TYPE.into(),
                data: Some(crate::test_raw_json(
                    serde_json::json!({"messages": "corrupt"}),
                )),
            }))
            .await
            .is_err()
    );
    assert!(
        small
            .session()
            .store()
            .load()
            .unwrap()
            .context()
            .unwrap()
            .messages
            .is_empty()
    );
    let prepared = Generation::prepare_create_with_persistence(
        runtime(7),
        crate::SessionPersistenceConfig::Journal(
            repo.create(&SessionHeader::new("child")).await.unwrap(),
        ),
        SessionOptions::default(),
    )
    .await
    .unwrap();
    let child = prepared.session();
    child
        .initialize_isolated_context(parent.isolated_context_seed(None).unwrap())
        .await
        .unwrap();
    assert!(!child.history().is_materialized());
    assert!(repo.open("child").await.is_err());
    assert_eq!(
        crate::aggregate_document_usage(&child.store().load().unwrap()).total_tokens,
        0
    );
    assert_eq!(child.runtime().agent().state().messages.len(), 2);
    assert_eq!(child.snapshot().agent.messages.len(), 2);
    let document = child.store().load().unwrap();
    let context = document.context().unwrap();
    let inherited_estimate =
        crate::estimate_session_context_tokens(&document.entries, &context.messages).unwrap();
    assert_eq!(inherited_estimate.usage_tokens, 0);
    assert!(
        crate::current_session_context_tokens(&document.entries, &context.messages)
            .unwrap()
            .is_none()
    );
    assert!(
        prepare_compaction(
            &document.entries,
            CompactionSettings::default(),
            &Default::default(),
            &GenericCompactionPolicy,
        )
        .unwrap()
        .is_none()
    );
    let child = prepared
        .activate(SessionStartEvent {
            reason: SessionStartReason::Startup,
            previous_session_file: None,
        })
        .await;
    let pi_session::PromptOutcome::Agent(outcome) = child.prompt("child request").await.unwrap()
    else {
        panic!("expected an agent run");
    };
    assert_eq!(outcome.new_messages.len(), 2);
    assert!(child.history().is_materialized());
    assert!(repo.open("child").await.is_ok());
    let document = repo.read_document("child").await.unwrap();
    let context = document.context().unwrap();
    let preparation = prepare_compaction(
        &document.entries,
        CompactionSettings {
            keep_recent_tokens: 1,
            ..Default::default()
        },
        &Default::default(),
        &GenericCompactionPolicy,
    )
    .unwrap()
    .unwrap();
    let compacted_messages = preparation
        .messages_to_summarize
        .iter()
        .chain(&preparation.turn_prefix_messages)
        .chain(&preparation.retained_tail)
        .collect::<Vec<_>>();
    assert_eq!(
        compacted_messages,
        context.messages.iter().collect::<Vec<_>>()
    );
    assert_eq!(document.context().unwrap().messages.len(), 4);
    assert_eq!(crate::aggregate_document_usage(&document).total_tokens, 7);
    assert_eq!(
        crate::aggregate_document_usage(&parent.store().load().unwrap()).total_tokens,
        100
    );
    child.shutdown().await;
    parent.shutdown().await;
}

#[tokio::test]
async fn create_records_only_v4_configuration_and_messages() {
    let repo = InMemorySessionRepository::new();
    let runtime = PiRuntime::builder()
        .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
            "done".to_string(),
        )]))
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            thinking_level: ThinkingLevel::High,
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

    let pi_session::PromptOutcome::Agent(outcome) = session.prompt("hello").await.unwrap() else {
        panic!("expected an agent run");
    };
    assert_eq!(outcome.new_messages.len(), 2);
    let document = session.store().load().unwrap();
    assert_eq!(document.header.version, 4);
    assert_eq!(document.messages().len(), 2);
    assert_eq!(document.context().unwrap().thinking_level, "high");

    let values = open_repo_store(&repo, "session")
        .await
        .encode_jsonl()
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(values[0]["version"], 4);
    assert_eq!(values[1]["type"], "model_change");
    assert_eq!(values[2]["type"], "thinking_level_change");
    assert_eq!(
        values[0]["metadata"]["pi-rs.initialToolSelection"],
        serde_json::json!({"schemaVersion": 1, "activeToolNames": []})
    );
    assert!(
        values
            .iter()
            .all(|value| value["type"] != "active_tools_change")
    );
}
#[tokio::test]
async fn lifecycle_hooks_can_replace_compaction_and_cancel_tree_navigation() {
    let builder = PiRuntime::builder().provider(ScriptedProviderPlugin::scripted([]));
    let contexts = Arc::new(Mutex::new(Vec::new()));
    let events = Arc::new(Mutex::new(Vec::new()));
    let runtime = builder
        .plugin(LifecyclePlugin {
            value: 1,
            contexts,
            events: Arc::clone(&events),
            cancel_tree: true,
            replace_compaction: true,
        })
        .build()
        .unwrap();
    let session = Generation::create_ephemeral(runtime, SessionOptions::default())
        .await
        .unwrap();
    let leaf = session
        .store()
        .append_message(Message::user(UserMessage::text("branch", 1)))
        .await
        .unwrap();

    let error = session.checkout(None).await.unwrap_err();
    assert!(matches!(error, SessionError::Cancelled(_)));
    assert_eq!(session.store().leaf_id().as_deref(), Some(leaf.as_str()));

    session
        .append_compaction(CompactionEntry {
            first_kept_entry_id: None,
            from_hook: None,
            system_message: None,
            retained_entry_ids: Vec::new(),
            summary: "default summary".to_string(),
            retained_tail: Vec::new(),
            tokens_before: 10,
            details: None,
            usage: None,
        })
        .await
        .unwrap();
    let document = session.store().load().unwrap();
    assert!(document.entries.iter().any(|record| {
        matches!(
            record.entry.as_ref(),
            SessionEntry::Compaction(entry) if entry.summary == "extension summary"
        )
    }));
    assert_eq!(
        *events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        vec![
            "start:1:Startup".to_string(),
            "before_tree:1".to_string(),
            "before_compact:1".to_string(),
            "compact:1:extension summary:true".to_string(),
        ]
    );
}
