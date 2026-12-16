use super::*;

#[tokio::test]
async fn queued_command_restores_the_original_text_after_process_recovery() {
    let repo = InMemorySessionRepository::new();
    let runtime = PiRuntime::builder()
        .plugin(ExpandingCommandPlugin)
        .provider(ScriptedProviderPlugin::scripted([
            ScriptedTurn::WaitForAbort,
        ]))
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
        repo.create(&SessionHeader::new("queued-command"))
            .await
            .unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
    let running = {
        let session = Arc::clone(&session);
        tokio::spawn(async move { session.prompt("first").await })
    };
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while !session.snapshot().agent.is_running {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    session.steer("/review accessibility").await.unwrap();
    assert_eq!(
        session.snapshot().queue.steering,
        vec!["/review accessibility".to_string()]
    );
    session.abort();
    running.await.unwrap().unwrap();
    session.shutdown().await;
    drop(session);

    let reopened = Generation::open_store(
        scripted_runtime([]),
        open_repo_store(&repo, "queued-command").await,
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        reopened.snapshot().queue.follow_up,
        vec!["/review accessibility".to_string()]
    );
}
#[tokio::test]
async fn durable_queue_revisions_survive_abort_and_process_recovery() {
    let repo = InMemorySessionRepository::new();
    let session = Generation::create_with_journal(
        scripted_runtime([ScriptedTurn::WaitForAbort]),
        repo.create(&SessionHeader::new("queued-session"))
            .await
            .unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
    let mut subscription = session.subscribe();
    let running = {
        let session = Arc::clone(&session);
        tokio::spawn(async move { session.prompt("first").await })
    };
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while !session.snapshot().agent.is_running {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let queued_image = ImageContent {
        data: "cXVldWVk".to_string(),
        mime_type: "image/webp".to_string(),
    };
    let queued = session
        .steer(SessionInput::new("keep this draft").with_images([queued_image.clone()]))
        .await
        .unwrap();
    assert!(matches!(
        queued,
        PromptOutcome::Queued {
            kind: QueueKind::Steer,
            ..
        }
    ));
    assert_eq!(
        session.snapshot().queue.steering,
        vec!["keep this draft".to_string()]
    );
    let document = session.store().load().unwrap();
    let queued_message = document.records.iter().find_map(|record| {
        let LaneRecordEntry::QueueEnqueued { target, .. } = record.record.as_ref() else {
            return None;
        };
        let SessionEntry::Message(message) = target.entry.as_ref() else {
            return None;
        };
        message.message.as_standard()
    });
    assert!(matches!(
        queued_message,
        Some(Message::User(user))
            if matches!(&user.content[..], [ContentBlock::Text(text), ContentBlock::Image(actual)]
                if text.text == "keep this draft" && actual == &queued_image)
    ));
    session.abort();
    let outcome = running.await.unwrap().unwrap();
    assert!(matches!(outcome, PromptOutcome::Agent(_)));
    assert_eq!(
        session.snapshot().queue.steering,
        vec!["keep this draft".to_string()]
    );

    let mut revisions = Vec::new();
    let mut saw_queue = false;
    let mut saw_settled = false;
    while let Ok(event) = subscription.events.try_recv() {
        if event.revision <= subscription.snapshot.revision {
            continue;
        }
        revisions.push(event.revision);
        saw_queue |= matches!(event.event, crate::AgentSessionEvent::QueueUpdate { .. });
        saw_settled |= matches!(event.event, crate::AgentSessionEvent::AgentSettled { .. });
    }
    assert!(revisions.windows(2).all(|pair| pair[0] < pair[1]));
    assert!(saw_queue && saw_settled);
    session.shutdown().await;
    drop(session);

    let reopened = Generation::open_store(
        scripted_runtime([]),
        open_repo_store(&repo, "queued-session").await,
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        reopened.snapshot().queue.follow_up,
        vec!["keep this draft".to_string()]
    );
    let restored = reopened.clear_queue().await.unwrap();
    assert_eq!(restored.follow_up, vec!["keep this draft".to_string()]);
    assert!(reopened.snapshot().queue.follow_up.is_empty());
    let document = reopened.store().load().unwrap();
    crate::validate_record_log(&crate::RecordLogSlice {
        lane: MAIN_LANE.to_string(),
        open_operations: reopened
            .store()
            .find_open_operations(MAIN_LANE, None)
            .unwrap(),
        records: document.records,
        entries: document.entries,
    })
    .unwrap();
}

#[tokio::test]
async fn clearing_multiple_queue_items_is_durable_and_failed_clears_publish_no_update() {
    for fail in [false, true] {
        let repo = InMemorySessionRepository::new();
        let fail_writes = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let session = Generation::create_with_journal(
            scripted_runtime([ScriptedTurn::Text("saved".into())]),
            fail_toggle_journal(&repo, "queue", Arc::clone(&fail_writes)).await,
            Default::default(),
        )
        .await
        .unwrap();
        session.prompt("start").await.unwrap();
        for index in 0..4 {
            session
                .enqueue_message(
                    Message::User(UserMessage::text(format!("queued-{index}"), index)),
                    QueueKind::NextRun,
                )
                .await
                .unwrap();
        }
        let before = session.snapshot().queue.clone();
        let before_clear = session.store().encode_jsonl().unwrap().into_bytes();
        let mut updates = session.subscribe();
        if fail {
            fail_writes.store(true, Ordering::Release);
        }
        let result = session.clear_queue().await;
        let queue_updates = std::iter::from_fn(|| updates.events.try_recv().ok())
            .filter(|update| matches!(update.event, crate::AgentSessionEvent::QueueUpdate { .. }))
            .count();
        if fail {
            assert!(result.is_err());
            assert_eq!(session.snapshot().queue.follow_up, before.follow_up);
            assert_eq!(queue_updates, 0);
        } else {
            assert_eq!(result.unwrap().follow_up, before.follow_up);
            assert!(session.snapshot().queue.follow_up.is_empty());
            assert_eq!(queue_updates, 1);
            let cancellations = session
                .store()
                .load()
                .unwrap()
                .records
                .into_iter()
                .filter(|record| {
                    matches!(
                        record.record.as_ref(),
                        LaneRecordEntry::QueueCancelled { .. }
                    )
                })
                .collect::<Vec<_>>();
            assert_eq!(cancellations.len(), 4);
            assert!(
                cancellations
                    .windows(2)
                    .all(|pair| pair[0].seq + 1 == pair[1].seq)
            );
            // One write is not a filesystem transaction. Recovery must accept
            // only the complete records preceding a torn batch suffix.
            let committed = session.store().encode_jsonl().unwrap().into_bytes();
            let mut prefix = before_clear;
            prefix.extend(
                committed[prefix.len()..]
                    .split_inclusive(|byte| *byte == b'\n')
                    .take(2)
                    .flatten(),
            );
            prefix.extend_from_slice(b"{\"kind\":\"record\",\"seq\":");
            let decoded = crate::decode_jsonl_bytes(Arc::from(prefix)).unwrap();
            assert!(matches!(
                decoded.tail_repair,
                crate::JsonlTailRepair::TruncateTo(_)
            ));
            let partial_log = SessionStore::from_ephemeral_state(
                decoded.header,
                decoded.state.into_state(),
                tokio::runtime::Handle::current(),
            )
            .unwrap();
            let partial =
                Generation::open_store(scripted_runtime([]), partial_log, Default::default())
                    .await
                    .unwrap();
            assert_eq!(partial.snapshot().queue.follow_up, before.follow_up[2..]);
            assert_eq!(
                partial.clear_queue().await.unwrap().follow_up,
                before.follow_up[2..]
            );
            partial.shutdown().await;
        }
        let restored = Generation::open_store(
            scripted_runtime([]),
            open_repo_store(&repo, "queue").await,
            Default::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            restored.snapshot().queue.follow_up.len(),
            if fail { 4 } else { 0 }
        );
        restored.shutdown().await;
        session.shutdown().await;
    }
}
