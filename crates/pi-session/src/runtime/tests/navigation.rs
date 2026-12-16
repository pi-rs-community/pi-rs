use super::*;

#[tokio::test]
async fn summarized_tree_navigation_uses_a_standalone_provider_completion() {
    let plugin = ScriptedProviderPlugin::scripted([
        ScriptedTurn::Text("root answer".to_string()),
        ScriptedTurn::Text("branch answer".to_string()),
        ScriptedTurn::Text("## Goal\nPreserve the branch".to_string()),
    ]);
    let provider = plugin.provider();
    let runtime = PiRuntime::builder()
        .provider(plugin)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .build()
        .unwrap();
    let session = Generation::create_ephemeral(runtime, Default::default())
        .await
        .unwrap();
    session.prompt("root").await.unwrap();
    let target = session.store().leaf_id().unwrap();
    session.prompt("branch work").await.unwrap();

    let summary_id = session
        .summarize_branch_and_checkout(
            &target,
            Some("Focus on decisions".to_string()),
            false,
            Some("abandoned work".to_string()),
        )
        .await
        .unwrap();
    let requests = provider.requests();
    assert_eq!(requests[2].max_output_tokens, None);
    assert!(requests[2].tools.is_empty());
    assert!(matches!(&requests[2].messages[..], [Message::User(user)]
        if matches!(&user.content[..], [ContentBlock::Text(text)]
            if text.text.starts_with("<conversation>\n[User]: branch work\n\n[Assistant]: branch answer\n</conversation>\n\n")
                && text.text.ends_with("Additional focus: Focus on decisions"))));
    let document = session.store().load().unwrap();
    assert_eq!(
        document.labels.get(&summary_id).map(String::as_str),
        Some("abandoned work")
    );
    assert!(document.entries.iter().any(|record| {
        record.id == summary_id
            && matches!(record.entry.as_ref(), SessionEntry::BranchSummary(summary)
                if summary.summary.starts_with(
                    "The user explored a different conversation branch"
                ) && summary.summary.contains("Preserve the branch"))
    }));
}

#[tokio::test]
async fn truncated_branch_summary_is_rejected_without_changing_the_branch() {
    let ScriptedTurn::Events(mut events) = text_turn_with_usage("unfinished checkpoint", 1) else {
        unreachable!("fixture yields events");
    };
    for event in &mut events {
        if let pi_core::StreamEvent::Done { reason, .. } = event {
            *reason = StopReason::Length;
        }
    }
    let session = Generation::create_ephemeral(
        scripted_runtime([
            ScriptedTurn::Text("root answer".to_string()),
            ScriptedTurn::Text("branch answer".to_string()),
            ScriptedTurn::Events(events),
        ]),
        Default::default(),
    )
    .await
    .unwrap();
    session.prompt("root").await.unwrap();
    let target = session.store().leaf_id().unwrap();
    session.prompt("branch work").await.unwrap();
    let previous_leaf = session.store().leaf_id();
    let error = session
        .summarize_branch_and_checkout(&target, None, false, None)
        .await
        .unwrap_err();
    assert!(error.to_string().contains(
        "Branch summarization failed: generation hit the token cap and the summary is incomplete"
    ));
    assert_eq!(session.store().leaf_id(), previous_leaf);
    assert!(
        !session
            .store()
            .load()
            .unwrap()
            .entries
            .iter()
            .any(|record| matches!(record.entry.as_ref(), SessionEntry::BranchSummary(_)))
    );
    session.shutdown().await;
}
#[tokio::test]
async fn tree_preparation_collects_only_the_abandoned_branch_in_chronological_order() {
    let repo = InMemorySessionRepository::new();
    let log = create_repo_store(&repo, SessionHeader::new("session")).await;
    let root = log
        .append_message(Message::User(UserMessage::text("root", 1)))
        .await
        .unwrap();
    let common = log
        .append_message(Message::User(UserMessage::text("common", 2)))
        .await
        .unwrap();
    let abandoned = [
        log.append_message(Message::User(UserMessage::text("abandoned one", 3)))
            .await
            .unwrap(),
        log.append_message(Message::User(UserMessage::text("abandoned two", 4)))
            .await
            .unwrap(),
    ];
    log.create_lane("target", Some(&common)).await.unwrap();
    let target = log
        .append_to_lane(
            message_entry(Message::User(UserMessage::text("target", 5))),
            "target",
        )
        .await
        .unwrap();

    let preparation = tree_preparation(&log.load().unwrap(), Some(&target), true).unwrap();
    assert_eq!(
        preparation.common_ancestor_id.as_deref(),
        Some(common.as_str())
    );
    assert_eq!(
        preparation
            .entries_to_summarize
            .iter()
            .map(|entry| entry.id.as_str())
            .collect::<Vec<_>>(),
        abandoned.iter().map(String::as_str).collect::<Vec<_>>()
    );
    assert!(
        !preparation
            .entries_to_summarize
            .iter()
            .any(|entry| entry.id == root)
    );
    assert!(preparation.user_wants_summary);

    let empty_log = create_repo_store(&repo, SessionHeader::new("empty")).await;
    empty_log.create_lane("target", None).await.unwrap();
    let only_target = empty_log
        .append_to_lane(
            message_entry(Message::User(UserMessage::text("target", 1))),
            "target",
        )
        .await
        .unwrap();
    let empty = tree_preparation(&empty_log.load().unwrap(), Some(&only_target), true).unwrap();
    assert!(empty.entries_to_summarize.is_empty());
    assert!(empty.common_ancestor_id.is_none());
}

#[test]
fn branch_summary_reserve_keeps_newest_messages_within_model_budget() {
    let selected = branch_summary_input_messages(
        vec![
            agent_message(Message::User(UserMessage::text("old ".repeat(200), 1))),
            agent_message(Message::User(UserMessage::text("new", 2))),
        ],
        100,
        90,
    );

    assert_eq!(selected.len(), 1);
    assert!(matches!(
        selected[0].as_standard(),
        Some(Message::User(user))
            if matches!(&user.content[0], ContentBlock::Text(text) if text.text == "new")
    ));
}
#[tokio::test]
async fn open_and_checkout_restore_the_selected_v4_branch() {
    let repo = InMemorySessionRepository::new();
    let runtime = PiRuntime::builder()
        .plugin(TestToolsPlugin::new())
        .provider(ScriptedProviderPlugin::scripted([
            ScriptedTurn::Text("first answer".to_string()),
            ScriptedTurn::Text("abandoned answer".to_string()),
        ]))
        .agent_options(AgentOptions {
            active_tools: vec!["echo".to_string()],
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
    session.prompt("first").await.unwrap();
    let first_assistant = session
        .store()
        .find_entries(&EntryQuery {
            entry_type: Some(SessionEntryType::Message),
            order: EntryOrder::OldestFirst,
            ..EntryQuery::default()
        })
        .unwrap()
        .into_iter()
        .find(|record| {
            matches!(
                record.entry.as_ref(),
                SessionEntry::Message(message)
                    if matches!(message.message.as_standard(), Some(Message::Assistant(_)))
            )
        })
        .unwrap()
        .id
        .clone();
    session.prompt("abandoned").await.unwrap();
    let context = session.checkout(Some(&first_assistant)).await.unwrap();
    assert_eq!(context.messages.len(), 3);
    assert_eq!(
        pi_core::SystemMessage::current_tools(
            context
                .messages
                .iter()
                .filter_map(AgentMessage::as_standard)
        )[0]
        .name,
        "echo"
    );

    drop(session);
    let runtime = PiRuntime::builder()
        .plugin(TestToolsPlugin::new())
        .provider(ScriptedProviderPlugin::scripted([]))
        .agent_options(AgentOptions {
            active_tools: vec!["echo".to_string()],
            ..AgentOptions::default()
        })
        .system_prompt(generic_system_prompt())
        .build()
        .unwrap();
    let reopened = Generation::open_store(
        runtime,
        open_repo_store(&repo, "session").await,
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(reopened.runtime().agent().state().messages.len(), 3);
    assert_eq!(
        reopened.store().leaf_id().as_deref(),
        Some(first_assistant.as_str())
    );
}
