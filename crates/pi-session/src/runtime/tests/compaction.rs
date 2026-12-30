use super::*;

#[tokio::test]
async fn compaction_uses_persisted_retained_tail() {
    let runtime = PiRuntime::builder()
        .provider(ScriptedProviderPlugin::scripted([]))
        .build()
        .unwrap();
    let session = Generation::create_ephemeral(runtime, Default::default())
        .await
        .unwrap();
    session
        .store()
        .append_message(Message::user(UserMessage::text("old", 1)))
        .await
        .unwrap();
    session
        .append_compaction(CompactionEntry {
            first_kept_entry_id: None,
            from_hook: None,
            system_message: None,
            retained_entry_ids: Vec::new(),
            summary: "short".to_string(),
            retained_tail: vec![agent_message(Message::user(UserMessage::text(
                "retained", 2,
            )))],
            tokens_before: 100,
            details: None,
            usage: None,
        })
        .await
        .unwrap();
    let messages = &session.runtime().agent().state().messages;
    assert_eq!(messages.len(), 2);
    assert!(matches!(&messages[0], Message::User(user)
        if matches!(&user.content[0], ContentBlock::Text(text) if text.text.contains("short"))));
}
#[tokio::test]
async fn manual_compaction_uses_an_isolated_tool_free_completion() {
    let provider_plugin = ScriptedProviderPlugin::scripted([
        ScriptedTurn::Text("answer".to_string()),
        ScriptedTurn::Text("## Original Request\nKeep going".to_string()),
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
        SessionOptions::default().compaction(CompactionSettings {
            keep_recent_tokens: 1,
            ..CompactionSettings::default()
        }),
    )
    .await
    .unwrap();

    session.prompt("do the work").await.unwrap();
    let compaction = session.compact(None).await.unwrap();

    assert!(compaction.summary.contains("Keep going"));
    assert!(!compaction.retained_tail.is_empty());
    let requests = provider.requests();
    assert_eq!(requests.len(), 2);
    assert!(requests[1].tools.is_empty());
    assert_eq!(requests[1].system_prompt, SUMMARIZATION_SYSTEM_PROMPT);
    assert_eq!(requests[1].max_output_tokens, None);
    assert!(
        session
            .store()
            .load()
            .unwrap()
            .entries
            .iter()
            .any(|record| matches!(record.entry.as_ref(), SessionEntry::Compaction(_)))
    );
}

#[tokio::test]
async fn manual_compaction_uses_active_model_reasoning_without_a_reserve_based_output_cap() {
    struct LimitedCatalog;

    #[pi_provider_core::provider_plugin]
    impl pi_provider_core::ProviderPlugin for LimitedCatalog {
        fn id(&self) -> pi_core::PluginId {
            pi_core::PluginId::new("limited-catalog")
        }

        fn register(
            &self,
            context: &mut pi_provider_core::ProviderRegisterContext<'_>,
        ) -> pi_plugin::Result<()> {
            let mut model = pi_core::ModelSpec::new("scripted", "limited", "Limited", "test");
            model.reasoning = false;
            model.max_tokens = 32;
            context.register_model(model)
        }
    }

    let provider_plugin = ScriptedProviderPlugin::scripted([
        ScriptedTurn::Text("answer".to_string()),
        ScriptedTurn::Text("## Original Request\nKeep going".to_string()),
    ]);
    let provider = provider_plugin.provider();
    let runtime = PiRuntime::builder()
        .provider(provider_plugin)
        .provider(LimitedCatalog)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("limited"),
            thinking_level: ThinkingLevel::High,
            ..AgentOptions::default()
        })
        .build()
        .unwrap();
    let session = Generation::create_ephemeral(
        runtime,
        SessionOptions::default().compaction(CompactionSettings {
            reserve_tokens: 1_000,
            keep_recent_tokens: 1,
            enabled: true,
        }),
    )
    .await
    .unwrap();

    session.prompt("do the work").await.unwrap();
    session.compact(None).await.unwrap();

    let requests = provider.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1].max_output_tokens, Some(32));
    assert_eq!(requests[1].thinking_level, ThinkingLevel::Off);
}

#[tokio::test]
async fn threshold_compaction_runs_after_a_completed_turn() {
    let provider_plugin = ScriptedProviderPlugin::scripted([
        text_turn_with_usage("large answer", 200),
        ScriptedTurn::Text("threshold summary".to_string()),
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
    let settings = CompactionSettings {
        reserve_tokens: 10,
        keep_recent_tokens: 1,
        ..CompactionSettings::default()
    };
    let session = Generation::create_ephemeral(
        runtime,
        SessionOptions::default()
            .compaction(settings)
            .context_window(100),
    )
    .await
    .unwrap();

    let pi_session::PromptOutcome::Agent(outcome) = session.prompt("large request").await.unwrap()
    else {
        panic!("expected an agent run");
    };

    assert_eq!(outcome.stop, AgentLoopStop::Completed);
    assert_eq!(provider.requests().len(), 2);
    assert!(
        session
            .store()
            .load()
            .unwrap()
            .entries
            .iter()
            .any(|record| {
                matches!(
                    record.entry.as_ref(),
                    SessionEntry::Compaction(entry) if entry.summary.contains("threshold summary")
                )
            })
    );
}

#[tokio::test]
async fn overflow_compaction_drops_the_failed_assistant_and_retries_once() {
    let agent_ends = Arc::new(AtomicUsize::new(0));
    let agent_settled = Arc::new(AtomicUsize::new(0));
    let provider_plugin = ScriptedProviderPlugin::scripted([
        ScriptedTurn::Text("previous answer".to_string()),
        ScriptedTurn::Error("context length exceeded".to_string()),
        ScriptedTurn::Text("overflow summary".to_string()),
        ScriptedTurn::Text("failed turn prefix summary".to_string()),
        ScriptedTurn::Text("recovered answer".to_string()),
    ]);
    let provider = provider_plugin.provider();
    let runtime = PiRuntime::builder()
        .plugin(CountingAgentLifecyclePlugin {
            ends: Arc::clone(&agent_ends),
            settled: Arc::clone(&agent_settled),
        })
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
        SessionOptions::default().compaction(CompactionSettings {
            keep_recent_tokens: 1,
            ..CompactionSettings::default()
        }),
    )
    .await
    .unwrap();

    session.prompt("previous request").await.unwrap();
    let pi_session::PromptOutcome::Agent(outcome) =
        session.prompt("recover this request").await.unwrap()
    else {
        panic!("expected an agent run");
    };

    assert_eq!(outcome.stop, AgentLoopStop::Completed);
    // Current Pi closes the omitted recovery suffix: history + turn-prefix summaries.
    assert_eq!(provider.requests().len(), 5);
    assert_eq!(agent_ends.load(Ordering::SeqCst), 3);
    assert_eq!(agent_settled.load(Ordering::SeqCst), 2);
    assert!(
        matches!(outcome.final_context.messages.last(), Some(Message::Assistant(message))
        if matches!(&message.content[0], ContentBlock::Text(text) if text.text == "recovered answer"))
    );
    let document = session.store().load().unwrap();
    let compaction = document
        .entries
        .iter()
        .find_map(|record| match record.entry.as_ref() {
            SessionEntry::Compaction(entry) => Some(entry),
            _ => None,
        });
    assert!(compaction.is_some());
    assert!(compaction.unwrap().retained_tail.iter().all(|message| {
        !matches!(message.as_standard(), Some(Message::Assistant(assistant)) if assistant.stop_reason == StopReason::Error)
    }));
}
#[tokio::test]
async fn manual_compaction_can_be_aborted_without_waiting_for_the_operation_gate() {
    let provider_plugin = ScriptedProviderPlugin::scripted([
        ScriptedTurn::Text("answer".to_string()),
        ScriptedTurn::WaitForAbort,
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
        SessionOptions::default().compaction(CompactionSettings {
            keep_recent_tokens: 1,
            ..CompactionSettings::default()
        }),
    )
    .await
    .unwrap();
    session.prompt("work").await.unwrap();

    let compacting = {
        let session = session.clone();
        tokio::spawn(async move { session.compact(None).await })
    };
    for _ in 0..100 {
        if provider.requests().len() == 2 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(provider.requests().len(), 2);
    session.abort_compaction();

    let error = compacting.await.unwrap().unwrap_err();
    assert!(matches!(
        error,
        SessionError::Cancelled("session compaction")
    ));
    assert!(
        !session
            .store()
            .load()
            .unwrap()
            .entries
            .iter()
            .any(|record| matches!(record.entry.as_ref(), SessionEntry::Compaction(_)))
    );
}

#[tokio::test]
async fn context_budget_uses_session_limits_and_clears_after_compaction_and_restore() {
    let repo = InMemorySessionRepository::new();
    let runtime = scripted_runtime([ScriptedTurn::Text("answer".into())]);
    let session = Generation::create_with_journal(
        runtime,
        repo.create(&SessionHeader::new("context-budget"))
            .await
            .unwrap(),
        SessionOptions {
            context_window: Some(100_000),
            compaction: CompactionSettings {
                reserve_tokens: 7_000,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(session.context_budget().is_none());
    assert!(!session.history().is_materialized());
    assert!(repo.open("context-budget").await.is_err());
    session.prompt("hello").await.unwrap();
    assert!(session.history().is_materialized());
    assert!(repo.open("context-budget").await.is_ok());
    let budget = session.context_budget().unwrap();
    assert_eq!(budget.context_window, Some(100_000));
    assert_eq!(budget.reserve_tokens, 7_000);
    assert_eq!(
        budget.free_tokens,
        Some(93_000 - budget.request.estimated_tokens)
    );
    session
        .config
        .compaction_settings
        .write()
        .unwrap()
        .reserve_tokens = 200_000;
    assert_eq!(session.context_budget().unwrap().free_tokens, Some(0));
    session.set_auto_compaction_enabled(false);
    let unreserved = session.context_budget().unwrap();
    assert_eq!(unreserved.reserve_tokens, 0);
    assert_eq!(
        unreserved.free_tokens,
        Some(100_000 - budget.request.estimated_tokens)
    );
    session
        .append_compaction(CompactionEntry {
            first_kept_entry_id: None,
            from_hook: None,
            system_message: None,
            retained_entry_ids: Vec::new(),
            summary: "short summary".into(),
            retained_tail: Vec::new(),
            tokens_before: 100,
            details: None,
            usage: None,
        })
        .await
        .unwrap();
    assert!(session.context_budget().is_none());
    session.shutdown().await;
    let reopened = Generation::open_store(
        scripted_runtime([]),
        open_repo_store(&repo, "context-budget").await,
        Default::default(),
    )
    .await
    .unwrap();
    assert!(reopened.context_budget().is_none());
    reopened.shutdown().await;
}

#[tokio::test]
async fn manual_compaction_persist_error_records_failed_operation_without_wedging_main_lane() {
    struct FailCompactionEntryJournal {
        inner: Box<dyn crate::SessionJournal>,
    }

    #[async_trait::async_trait]
    impl crate::SessionJournal for FailCompactionEntryJournal {
        fn location(&self) -> &crate::SessionLocation {
            self.inner.location()
        }

        fn is_materialized(&self) -> bool {
            self.inner.is_materialized()
        }

        async fn modified_at_ms(&self) -> Result<Option<f64>, crate::HistoryError> {
            self.inner.modified_at_ms().await
        }

        async fn materialize(
            &mut self,
            header: &SessionHeader,
            backlog: &[crate::SessionMutation],
        ) -> Result<bool, crate::HistoryError> {
            self.inner.materialize(header, backlog).await
        }

        async fn append(
            &mut self,
            batch: &[crate::SessionMutation],
            durability: crate::CommitDurability,
        ) -> Result<(), crate::HistoryError> {
            let has_compaction_entry = batch.iter().any(|mutation| {
                matches!(
                    mutation,
                    crate::SessionMutation::Entry { record, .. }
                        if matches!(record.entry.as_ref(), SessionEntry::Compaction(_))
                )
            });
            if has_compaction_entry {
                return Err(crate::HistoryError::Storage(
                    "simulated compaction entry write failure".to_string(),
                ));
            }
            self.inner.append(batch, durability).await
        }

        async fn sync(&mut self) -> Result<(), crate::HistoryError> {
            self.inner.sync().await
        }
    }

    let repo = InMemorySessionRepository::new();
    let runtime = scripted_runtime([
        ScriptedTurn::Text("first answer".into()),
        ScriptedTurn::Text("## Summary\nCompacted summary".into()),
        ScriptedTurn::Text("second answer".into()),
    ]);
    let inner_journal = repo
        .create(&SessionHeader::new("compaction-persist-fail"))
        .await
        .unwrap();
    let session = Generation::create_with_journal(
        runtime,
        Box::new(FailCompactionEntryJournal {
            inner: inner_journal,
        }),
        SessionOptions::default().compaction(CompactionSettings {
            keep_recent_tokens: 1,
            ..CompactionSettings::default()
        }),
    )
    .await
    .unwrap();

    session.prompt("first turn").await.unwrap();
    let err = session
        .compact(None)
        .await
        .expect_err("compaction entry append failure must surface error");
    assert!(
        err.to_string()
            .contains("simulated compaction entry write failure"),
        "unexpected compaction error: {err}"
    );

    let open_ops = session
        .store()
        .find_open_operations(crate::MAIN_LANE, None)
        .unwrap();
    assert!(
        open_ops.is_empty(),
        "failed compaction entry append must close OperationStarted with OperationFinished(Failed): {open_ops:#?}"
    );

    let finished_records = session
        .store()
        .find_records(&crate::RecordQuery {
            lane: Some(crate::MAIN_LANE.to_string()),
            record_type: Some(crate::LaneRecordType::OperationFinished),
            order: crate::EntryOrder::NewestFirst,
            limit: Some(1),
            ..Default::default()
        })
        .unwrap();
    assert!(
        matches!(
            finished_records.first().map(|r| r.record.as_ref()),
            Some(crate::LaneRecordEntry::OperationFinished {
                outcome: crate::OperationOutcome::Failed,
                ..
            })
        ),
        "expected OperationFinished(Failed) for failed standalone compaction, got {finished_records:#?}"
    );

    session.prompt("second turn").await.unwrap();
    session.shutdown().await;
}
