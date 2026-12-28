use super::*;

#[tokio::test]
async fn queue_copies_accepted_deep_user_values_on_the_default_stack() {
    let session = Generation::create_ephemeral(
        scripted_runtime([ScriptedTurn::Text("unused".into())]),
        Default::default(),
    )
    .await
    .unwrap();
    let agent = session.runtime.agent();
    let operation = session
        .activity
        .begin(crate::runtime::activity::ActivityPhase::Running)
        .await;
    let seed = Message::user(UserMessage::text("seed", 1));
    let run = session
        .activity
        .begin_messages(1, std::slice::from_ref(&seed))
        .await
        .unwrap();
    let arguments = (0..512).fold(serde_json::Value::Null, |value, _| {
        serde_json::Value::Array(vec![value])
    });
    let deep = Message::user(UserMessage {
        content: vec![ContentBlock::tool_call(pi_core::ToolCall::new(
            "call",
            "deep",
            crate::test_raw_json(arguments),
        ))],
        timestamp_ms: 2,
        display_text: None,
    });
    let PromptOutcome::Queued { entry_id, .. } = session
        .activity
        .enqueue_message(agent, deep, QueueKind::FollowUp)
        .await
        .unwrap()
    else {
        panic!("expected queued input")
    };
    // Even the no-op reorder path snapshots both sides of the editable queue.
    session
        .activity
        .edit_queue(agent, &entry_id, Some(Some(&entry_id)))
        .await
        .unwrap();

    session.clear_queue().await.unwrap();
    drop(run);
    drop(operation);
    session.shutdown().await;
}

#[tokio::test]
async fn started_delivery_keeps_its_journal_identity_until_commit_and_restores_only_if_uncommitted()
{
    for commit in [false, true] {
        let repo = InMemorySessionRepository::new();
        let session = Generation::create_with_journal(
            scripted_runtime([ScriptedTurn::Text("saved".into())]),
            repo.create(&SessionHeader::new("in-flight")).await.unwrap(),
            Default::default(),
        )
        .await
        .unwrap();
        session.prompt("materialize").await.unwrap();
        let mut events = session.subscribe();
        let agent = session.runtime.agent();
        let guard = session
            .activity
            .begin(crate::runtime::activity::ActivityPhase::Running)
            .await;
        let input = Message::user(UserMessage::text("original", 1));
        let run = session
            .activity
            .begin_messages(1, std::slice::from_ref(&input))
            .await
            .unwrap();
        session
            .activity
            .message_started(&input, &agent.downgrade())
            .await;
        session.activity.message_ended(&input, None).await.unwrap();
        let queued = Message::user(UserMessage::text("queued", 2));
        let other = Message::user(UserMessage::text("other", 3));
        let PromptOutcome::Queued { entry_id: id, .. } = session
            .activity
            .enqueue_message(agent, queued.clone(), QueueKind::FollowUp)
            .await
            .unwrap()
        else {
            panic!("queued")
        };
        let PromptOutcome::Queued {
            entry_id: other_id, ..
        } = session
            .activity
            .enqueue_message(agent, other.clone(), QueueKind::FollowUp)
            .await
            .unwrap()
        else {
            panic!("queued")
        };
        // Simulate the Agent's drain, keeping the second input live/editable.
        assert!(
            agent
                .replace_identified_queue(
                    pi_agent::QueueDestination::FollowUp,
                    &[id.clone(), other_id.clone()],
                    vec![(other_id, other)],
                    || async { Ok::<_, SessionError>(()) }
                )
                .await
                .unwrap()
        );
        let consumed = session
            .activity
            .message_started(&queued, &agent.downgrade())
            .await
            .unwrap();
        assert_eq!(consumed.follow_up, ["other"]);
        assert!(
            session.history().get_entry(&id).is_none(),
            "start must not persist an unpatched input"
        );
        session.clear_queue().await.unwrap();
        assert!(session.snapshot().queue.items.is_empty());
        if commit {
            let patched = Message::user(UserMessage::text("hook-patched delivery", 2));
            let result = session
                .activity
                .message_ended(&patched, None)
                .await
                .unwrap();
            assert_eq!(result.entry.id, id);
            assert!(
                result.queue.is_none(),
                "there must be no second consumption event"
            );
            assert_eq!(
                serde_json::to_value(&result.entry.entry).unwrap()["message"]["content"][0]["text"],
                "hook-patched delivery"
            );
        }
        session
            .activity
            .finish_run(
                agent,
                &run,
                &Err(SessionError::Runtime("delivery interrupted".into())),
                None,
            )
            .await
            .unwrap();
        drop(guard);
        let expected = if commit {
            Vec::<&str>::new()
        } else {
            vec!["queued"]
        };
        assert_eq!(session.snapshot().queue.follow_up, expected);
        if !commit {
            let mut restored = None;
            while let Ok(event) = events.events.try_recv() {
                if let AgentSessionEvent::QueueUpdate { origin, items, .. } = event.event {
                    restored = Some((origin, items));
                }
            }
            let (origin, items) = restored.unwrap();
            assert_eq!(origin, crate::QueueUpdateOrigin::Mutation);
            assert_eq!(items.len(), 1);
            assert_ne!(items[0].entry_id, id);
        }
        session.shutdown().await;
        drop(session);
        let reopened = Generation::open_store(
            scripted_runtime([]),
            open_repo_store(&repo, "in-flight").await,
            Default::default(),
        )
        .await
        .unwrap();
        assert_eq!(reopened.snapshot().queue.follow_up, expected);
        assert!(
            reopened
                .snapshot()
                .queue
                .items
                .iter()
                .all(|item| item.kind == QueueKind::NextRun)
        );
    }
}

#[tokio::test]
async fn aborted_follow_up_waits_for_an_explicit_prompt_then_keeps_its_delivery_mode() {
    let repo = InMemorySessionRepository::new();
    let plugin = ScriptedProviderPlugin::scripted([
        ScriptedTurn::WaitForAbort,
        ScriptedTurn::Text("resumed answer".into()),
        ScriptedTurn::Text("queued answer".into()),
    ]);
    let provider = plugin.provider();
    let runtime = PiRuntime::builder().provider(plugin).build().unwrap();
    let session = Generation::create_with_journal(
        runtime,
        repo.create(&SessionHeader::new("aborted-follow-up"))
            .await
            .unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
    let mut events = session.subscribe();
    let running = {
        let session = session.clone();
        tokio::spawn(async move { session.prompt("first prompt").await.unwrap() })
    };
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while provider.requests().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    session.follow_up("surviving follow-up").await.unwrap();
    let original_id = session.snapshot().queue.items[0].entry_id.clone();
    session.abort_and_wait().await;
    running.await.unwrap();
    assert!(!session.snapshot().agent.is_running);
    assert_eq!(
        provider.requests().len(),
        1,
        "abort must not implicitly restart a request"
    );
    assert_eq!(session.snapshot().queue.follow_up, ["surviving follow-up"]);
    assert_ne!(session.snapshot().queue.items[0].entry_id, original_id);
    let mut mutations = 0;
    let mut rebound = Vec::new();
    while let Ok(event) = events.events.try_recv() {
        if let AgentSessionEvent::QueueUpdate { origin, items, .. } = event.event {
            match origin {
                crate::QueueUpdateOrigin::Mutation => mutations += 1,
                crate::QueueUpdateOrigin::Retimed => rebound.push(items),
            }
        }
    }
    assert_eq!(
        mutations, 1,
        "only the explicit enqueue changes the Pi queue"
    );
    assert_eq!(
        rebound,
        [session.snapshot().queue.items],
        "native observers receive the new editable identities"
    );

    session.prompt("resume after abort").await.unwrap();
    assert_eq!(
        provider.requests().len(),
        3,
        "the explicit prompt must allow the queued follow-up turn"
    );
    assert!(session.snapshot().queue.items.is_empty());
    let mut origins = Vec::new();
    let mut consumption = Vec::new();
    while let Ok(event) = events.events.try_recv() {
        match event.event {
            AgentSessionEvent::QueueUpdate { origin, .. } => {
                if origin == crate::QueueUpdateOrigin::Mutation {
                    consumption.push("queue_empty");
                }
                origins.push(origin);
            }
            AgentSessionEvent::Agent(event) => match *event {
                AgentEvent::MessageStart {
                    message: Message::User(user),
                } if user.content
                    == pi_core::UserMessage::text("surviving follow-up", 0).content =>
                {
                    consumption.push("user_start");
                }
                AgentEvent::MessageEnd {
                    message: Message::User(user),
                } if user.content
                    == pi_core::UserMessage::text("surviving follow-up", 0).content =>
                {
                    consumption.push("user_end");
                }
                _ => {}
            },
            _ => {}
        }
    }
    assert_eq!(
        consumption,
        ["queue_empty", "user_start", "user_end"],
        "consumption is visible before the queued message starts"
    );
    assert_eq!(
        origins,
        [
            crate::QueueUpdateOrigin::Retimed,
            crate::QueueUpdateOrigin::Mutation
        ],
        "binding is not a second enqueue; consumption changes the queue"
    );
    let texts = session
        .snapshot()
        .agent
        .messages
        .iter()
        .filter_map(|message| match message {
            Message::User(user) => match user.content.first() {
                Some(ContentBlock::Text(text)) => Some(text.text.clone()),
                _ => None,
            },
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        texts,
        ["first prompt", "resume after abort", "surviving follow-up"]
    );
    assert!(
        matches!(provider.requests()[2].messages.last(), Some(Message::User(user)) if matches!(&user.content[0], ContentBlock::Text(text) if text.text == "surviving follow-up"))
    );
    session.shutdown().await;
    drop(session);
    let reopened = Generation::open_store(
        scripted_runtime([]),
        open_repo_store(&repo, "aborted-follow-up").await,
        Default::default(),
    )
    .await
    .unwrap();
    assert!(
        reopened.snapshot().queue.items.is_empty(),
        "delivered input must not replay on resume"
    );
}

#[tokio::test]
async fn aborted_live_queues_keep_modes_in_either_arrival_order_without_admitting_next_run() {
    for steer_first in [true, false] {
        let repo = InMemorySessionRepository::new();
        let plugin = ScriptedProviderPlugin::scripted([
            ScriptedTurn::WaitForAbort,
            ScriptedTurn::Text("resumed answer".into()),
            ScriptedTurn::Text("follow-up answer".into()),
        ]);
        let provider = plugin.provider();
        let session = Generation::create_with_journal(
            PiRuntime::builder().provider(plugin).build().unwrap(),
            repo.create(&SessionHeader::new("aborted-mixed-queue"))
                .await
                .unwrap(),
            Default::default(),
        )
        .await
        .unwrap();
        let running = {
            let session = session.clone();
            tokio::spawn(async move { session.prompt("first").await.unwrap() })
        };
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while provider.requests().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        // Equal payloads still represent two distinct user operations and modes.
        if steer_first {
            session.steer("same").await.unwrap();
            session.follow_up("same").await.unwrap();
        } else {
            session.follow_up("same").await.unwrap();
            session.steer("same").await.unwrap();
        }
        session.queue_next_run("parked explicitly").await.unwrap();
        let original = session.snapshot().queue;
        session.abort_and_wait().await;
        running.await.unwrap();
        assert_eq!(provider.requests().len(), 1);
        let retimed = session.snapshot().queue;
        assert_eq!(retimed.steering, ["same"]);
        assert_eq!(retimed.follow_up, ["parked explicitly", "same"]);
        for (old, new) in original.items.iter().zip(&retimed.items) {
            assert_eq!(old.kind, new.kind);
            if old.kind == QueueKind::NextRun {
                assert_eq!(old.entry_id, new.entry_id);
            } else {
                assert_ne!(old.entry_id, new.entry_id);
            }
        }
        let mut deliveries = session.subscribe();
        session.prompt("resume").await.unwrap();
        let mut consumption = Vec::new();
        while let Ok(event) = deliveries.events.try_recv() {
            if let AgentSessionEvent::QueueUpdate {
                origin: crate::QueueUpdateOrigin::Mutation,
                items,
                ..
            } = event.event
            {
                consumption.push(items);
            }
        }
        assert_eq!(consumption.len(), 2);
        assert_eq!(
            consumption[0]
                .iter()
                .filter(|item| item.kind == QueueKind::Steer)
                .count(),
            0,
            "steering consumes its own identity even if equal-text follow-up arrived first"
        );
        assert_eq!(
            consumption[0]
                .iter()
                .filter(|item| item.kind == QueueKind::FollowUp)
                .count(),
            1
        );
        assert_eq!(provider.requests().len(), 3);
        let snapshot = session.snapshot();
        assert_eq!(snapshot.queue.follow_up, ["parked explicitly"]);
        assert_eq!(snapshot.queue.items[0].kind, QueueKind::NextRun);
        let users = snapshot
            .agent
            .messages
            .iter()
            .filter_map(|message| match message {
                Message::User(user) => match user.content.first() {
                    Some(ContentBlock::Text(text)) => Some(text.text.as_str()),
                    _ => None,
                },
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(users, ["first", "resume", "same", "same"]);
        session.shutdown().await;
        drop(session);
        let replay_plugin = ScriptedProviderPlugin::scripted([ScriptedTurn::Text("fresh".into())]);
        let replay_provider = replay_plugin.provider();
        let reopened = Generation::open_store(
            PiRuntime::builder()
                .provider(replay_plugin)
                .build()
                .unwrap(),
            open_repo_store(&repo, "aborted-mixed-queue").await,
            Default::default(),
        )
        .await
        .unwrap();
        reopened.prompt("not a queue admission").await.unwrap();
        assert_eq!(replay_provider.requests().len(), 1);
        assert_eq!(reopened.snapshot().queue.follow_up, ["parked explicitly"]);
        assert_eq!(reopened.snapshot().queue.items[0].kind, QueueKind::NextRun);
    }
}

#[tokio::test]
async fn idle_user_queues_keep_delivery_modes_and_join_the_next_explicit_prompt() {
    use pi_contract::InputStreamingBehavior;
    let repo = InMemorySessionRepository::new();
    let session = Generation::create_with_journal(
        scripted_runtime([
            ScriptedTurn::Text("answer".into()),
            ScriptedTurn::Text("follow-up answer".into()),
        ]),
        repo.create(&SessionHeader::new("idle-queue"))
            .await
            .unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
    let mut events = session.subscribe();
    session
        .queue_user_input("steering", InputStreamingBehavior::Steer)
        .await
        .unwrap();
    session
        .queue_user_input("follow-up", InputStreamingBehavior::FollowUp)
        .await
        .unwrap();
    assert_eq!(session.snapshot().queue.steering, ["steering"]);
    assert_eq!(session.snapshot().queue.follow_up, ["follow-up"]);
    assert!(
        session
            .history()
            .load()
            .unwrap()
            .records
            .iter()
            .filter_map(|record| match record.record.as_ref() {
                LaneRecordEntry::QueueEnqueued { queue, run_id, .. } => Some((*queue, run_id)),
                _ => None,
            })
            .all(|(queue, run_id)| queue == QueueKind::NextRun && run_id.is_none())
    );
    assert!(
        !session.history().is_materialized(),
        "idle queue does not materialize a session"
    );
    assert!(
        repo.open("idle-queue").await.is_err(),
        "idle queue does not materialize a session"
    );
    session.prompt("start explicitly").await.unwrap();
    assert!(session.history().is_materialized());
    assert!(repo.open("idle-queue").await.is_ok());
    assert!(session.snapshot().queue.items.is_empty());
    let user_texts = session
        .snapshot()
        .agent
        .messages
        .iter()
        .filter_map(|message| match message {
            Message::User(user) => user.content.first().and_then(|block| match block {
                ContentBlock::Text(text) => Some(text.text.clone()),
                _ => None,
            }),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(user_texts, ["start explicitly", "steering", "follow-up"]);
    let mut settled = Vec::new();
    while let Ok(event) = events.events.try_recv() {
        if let AgentSessionEvent::AgentSettled { aborted } = event.event {
            settled.push(aborted);
        }
    }
    assert_eq!(settled, [false]);
    session.shutdown().await;
    drop(session);
    let reopened = Generation::open_store(
        scripted_runtime([]),
        open_repo_store(&repo, "idle-queue").await,
        Default::default(),
    )
    .await
    .unwrap();
    assert!(
        reopened.snapshot().queue.items.is_empty(),
        "consumed idle input must not reappear during recovery"
    );
}

#[tokio::test]
async fn idle_user_queue_clear_and_recovery_keep_v4_next_run_semantics() {
    use pi_contract::InputStreamingBehavior;
    let repo = InMemorySessionRepository::new();
    let session = Generation::create_with_journal(
        scripted_runtime([ScriptedTurn::Text("saved".into())]),
        repo.create(&SessionHeader::new("idle-recovery"))
            .await
            .unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
    session.prompt("save").await.unwrap();
    session
        .queue_user_input("steering", InputStreamingBehavior::Steer)
        .await
        .unwrap();
    session
        .queue_user_input("follow-up", InputStreamingBehavior::FollowUp)
        .await
        .unwrap();
    let cleared = session.clear_queue().await.unwrap();
    assert_eq!(cleared.steering, ["steering"]);
    assert_eq!(cleared.follow_up, ["follow-up"]);
    session
        .queue_user_input("recover explicitly", InputStreamingBehavior::Steer)
        .await
        .unwrap();
    session.shutdown().await;
    drop(session);
    let reopened = Generation::open_store(
        scripted_runtime([]),
        open_repo_store(&repo, "idle-recovery").await,
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(reopened.snapshot().queue.follow_up, ["recover explicitly"]);
    assert!(
        reopened
            .snapshot()
            .queue
            .items
            .iter()
            .all(|item| item.kind == QueueKind::NextRun)
    );
    assert_eq!(
        reopened
            .history()
            .load()
            .unwrap()
            .entries
            .iter()
            .filter(|entry| matches!(entry.entry.as_ref(), SessionEntry::Message(_)))
            .count(),
        2
    );
}

#[tokio::test]
async fn next_run_queue_edits_survive_resume_and_execute_only_on_request() {
    let repo = InMemorySessionRepository::new();
    let session = Generation::create_with_journal(
        scripted_runtime([ScriptedTurn::Text("saved".into())]),
        repo.create(&SessionHeader::new("queue")).await.unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
    session.prompt("save").await.unwrap();
    for text in ["same", "same", "last"] {
        session.queue_next_run(text).await.unwrap();
    }
    let items = session.snapshot().queue.items;
    assert!(items.iter().all(|item| item.kind == QueueKind::NextRun));
    assert_ne!(items[0].entry_id, items[1].entry_id);
    session.cancel_queued(&items[0].entry_id).await.unwrap();
    session
        .move_queued(&items[2].entry_id, Some(&items[1].entry_id))
        .await
        .unwrap();
    assert!(
        session.cancel_queued(&items[1].entry_id).await.is_err(),
        "reordered identities cannot cancel a newer queue"
    );
    let expected = session.snapshot().queue.items;
    assert_eq!(
        expected
            .iter()
            .map(|item| item.text.as_str())
            .collect::<Vec<_>>(),
        ["last", "same"]
    );
    let history_len = session.history().load().unwrap().entries.len();
    drop(session);
    let reopened = Generation::open_store(
        scripted_runtime([ScriptedTurn::Text("explicit queued response".into())]),
        open_repo_store(&repo, "queue").await,
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(reopened.snapshot().queue.items, expected);
    assert_eq!(
        reopened.history().load().unwrap().entries.len(),
        history_len,
        "resume must not run queued input"
    );
    reopened.run_next_queued().await.unwrap();
    assert!(
        reopened
            .history()
            .get_entry(&expected[0].entry_id)
            .is_some()
    );
    assert_eq!(reopened.snapshot().queue.items, expected[1..]);
    drop(reopened);
    let reopened = Generation::open_store(
        scripted_runtime([]),
        open_repo_store(&repo, "queue").await,
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        reopened.snapshot().queue.items,
        expected[1..],
        "consumed input must not reappear on recovery"
    );
}

#[tokio::test]
async fn live_queue_edits_keep_distinct_ids_and_publish_only_after_persistence() {
    let repo = InMemorySessionRepository::new();
    let fail_writes = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let session = Generation::create_with_journal(
        scripted_runtime([
            ScriptedTurn::Text("saved".into()),
            ScriptedTurn::WaitForAbort,
        ]),
        fail_toggle_journal(&repo, "live", Arc::clone(&fail_writes)).await,
        Default::default(),
    )
    .await
    .unwrap();
    session.prompt("save").await.unwrap();
    let running = {
        let session = session.clone();
        tokio::spawn(async move { session.prompt("wait").await })
    };
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while !session.snapshot().agent.is_running {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    for text in ["same", "same", "last"] {
        session.follow_up(text).await.unwrap();
    }
    let items = session.snapshot().queue.items;
    session.cancel_queued(&items[0].entry_id).await.unwrap();
    session
        .move_queued(&items[2].entry_id, Some(&items[1].entry_id))
        .await
        .unwrap();
    assert_eq!(session.snapshot().queue.follow_up, ["last", "same"]);
    let agent_queue = session.runtime().agent().peek_queued_messages();
    assert!(
        matches!(&agent_queue[0], Message::User(user) if matches!(&user.content[0], ContentBlock::Text(text) if text.text == "last"))
    );
    let before = session.snapshot();
    fail_writes.store(true, Ordering::Release);
    assert!(
        session
            .cancel_queued(&before.queue.items[0].entry_id)
            .await
            .is_err()
    );
    assert_eq!(session.snapshot().revision, before.revision);
    assert_eq!(session.snapshot().queue, before.queue);
    assert_eq!(
        session.runtime().agent().peek_queued_messages(),
        agent_queue
    );
    fail_writes.store(false, Ordering::Release);
    session.abort();
    running.await.unwrap().unwrap();
    assert!(
        session
            .snapshot()
            .queue
            .items
            .iter()
            .all(|item| item.kind == QueueKind::FollowUp),
        "the live queue retains its mode for the next explicit prompt"
    );
    drop(session);
    let reopened = Generation::open_store(
        scripted_runtime([]),
        open_repo_store(&repo, "live").await,
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(reopened.snapshot().queue.follow_up, ["last", "same"]);
    assert!(
        reopened
            .snapshot()
            .queue
            .items
            .iter()
            .all(|item| item.kind == QueueKind::NextRun)
    );
}

type AppendGate = Arc<
    Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
>;

struct GatedJournal {
    inner: Box<dyn SessionJournal>,
    gate: AppendGate,
}

#[async_trait]
impl SessionJournal for GatedJournal {
    fn location(&self) -> &SessionLocation {
        self.inner.location()
    }

    fn is_materialized(&self) -> bool {
        self.inner.is_materialized()
    }

    async fn materialize(
        &mut self,
        header: &SessionHeader,
        backlog: &[SessionMutation],
    ) -> Result<bool, crate::HistoryError> {
        self.inner.materialize(header, backlog).await
    }

    async fn append(
        &mut self,
        batch: &[SessionMutation],
        durability: crate::CommitDurability,
    ) -> Result<(), crate::HistoryError> {
        let gate = self.gate.lock().unwrap().take();
        if let Some((entered, release)) = gate {
            let _ = entered.send(());
            let _ = release.await;
        }
        self.inner.append(batch, durability).await
    }

    async fn sync(&mut self) -> Result<(), crate::HistoryError> {
        self.inner.sync().await
    }

    async fn modified_at_ms(&self) -> Result<Option<f64>, crate::HistoryError> {
        self.inner.modified_at_ms().await
    }
}

#[tokio::test]
async fn message_started_serializes_with_concurrent_edit_queue_and_never_commits_cancelled_id() {
    let repo = InMemorySessionRepository::new();
    let gate = Arc::new(Mutex::new(None));
    let journal = Box::new(GatedJournal {
        inner: repo
            .create(&SessionHeader::new("race-f1-s1"))
            .await
            .unwrap(),
        gate: Arc::clone(&gate),
    });
    let session = Generation::create_with_journal(
        scripted_runtime([ScriptedTurn::Text("seed".into())]),
        journal,
        Default::default(),
    )
    .await
    .unwrap();
    session.prompt("materialize").await.unwrap();

    let agent = session.runtime.agent();
    let _guard = session
        .activity
        .begin(crate::runtime::activity::ActivityPhase::Running)
        .await;
    let seed = Message::user(UserMessage::text("seed-turn", 1));
    let run_id = session
        .activity
        .begin_messages(1, std::slice::from_ref(&seed))
        .await
        .unwrap();
    session
        .activity
        .message_started(&seed, &agent.downgrade())
        .await;
    session.activity.message_ended(&seed, None).await.unwrap();

    let f1 = Message::user(UserMessage::text("follow-up-1", 2));
    let s1 = Message::user(UserMessage::text("steer-1", 3));
    let PromptOutcome::Queued {
        entry_id: id_f1, ..
    } = session
        .activity
        .enqueue_message(agent, f1, QueueKind::FollowUp)
        .await
        .unwrap()
    else {
        panic!("expected queued follow-up");
    };
    let PromptOutcome::Queued {
        entry_id: id_s1, ..
    } = session
        .activity
        .enqueue_message(agent, s1.clone(), QueueKind::Steer)
        .await
        .unwrap()
    else {
        panic!("expected queued steer");
    };

    // Simulate Agent draining S1 from steering before MessageStart(S1) runs.
    assert!(
        agent
            .replace_identified_queue(
                pi_agent::QueueDestination::Steering,
                std::slice::from_ref(&id_s1),
                Vec::new(),
                || async { Ok::<_, SessionError>(()) },
            )
            .await
            .unwrap()
    );

    // Pause journal append on cancel_queued(id_f1).
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    *gate.lock().unwrap() = Some((entered_tx, release_rx));

    let cancel_task = tokio::spawn({
        let session = session.clone();
        let id_f1 = id_f1.clone();
        async move { session.cancel_queued(&id_f1).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), entered_rx)
        .await
        .unwrap()
        .unwrap();

    // Concurrently deliver MessageStart(S1) while edit_queue is mid-journal-I/O.
    let start_task = tokio::spawn({
        let activity = Arc::clone(&session.activity);
        let weak_agent = agent.downgrade();
        let s1 = s1.clone();
        async move { activity.message_started(&s1, &weak_agent).await }
    });
    tokio::task::yield_now().await;
    assert!(
        !start_task.is_finished(),
        "message_started must wait on queue_gate during edit_queue journal I/O"
    );

    release_tx.send(()).unwrap();
    cancel_task.await.unwrap().unwrap();
    let start_snapshot = start_task.await.unwrap().unwrap();
    assert!(
        start_snapshot.items.is_empty(),
        "cancelled F1 must not survive alongside consumed S1"
    );

    let committed = session.activity.message_ended(&s1, None).await.unwrap();
    assert_eq!(
        committed.entry.id, id_s1,
        "S1 must commit under its own ID, never cancelled F1's ID"
    );
    assert!(session.history().get_entry(&id_f1).is_none());

    session
        .activity
        .finish_run(
            agent,
            &run_id,
            &Ok(pi_agent::AgentLoopOutcome {
                new_messages: Vec::new(),
                final_context: pi_core::AgentContext {
                    system_prompt: String::new(),
                    messages: Vec::new(),
                    active_tools: Vec::new(),
                },
                stop: AgentLoopStop::Completed,
                suspend_reason: None,
            }),
            None,
        )
        .await
        .unwrap();
    assert!(
        session.snapshot().queue.items.is_empty(),
        "S1 must not be falsely requeued to NextRun on finish_run"
    );
}

#[tokio::test]
async fn resume_existing_run_serializes_with_concurrent_clear_queue() {
    let repo = InMemorySessionRepository::new();
    let gate = Arc::new(Mutex::new(None));
    let journal = Box::new(GatedJournal {
        inner: repo
            .create(&SessionHeader::new("resume-clear"))
            .await
            .unwrap(),
        gate: Arc::clone(&gate),
    });
    let session = Generation::create_with_journal(
        scripted_runtime([ScriptedTurn::Text("seed".into())]),
        journal,
        Default::default(),
    )
    .await
    .unwrap();
    session.prompt("materialize").await.unwrap();
    session.queue_next_run("idle-n1").await.unwrap();

    let resumed_steer = ProvisionedEntry {
        id: "resumed-steer-id".into(),
        entry: Arc::new(message_entry(Message::user(UserMessage::text(
            "resumed-steer",
            10,
        )))),
    };
    let resumed_follow = ProvisionedEntry {
        id: "resumed-follow-id".into(),
        entry: Arc::new(message_entry(Message::user(UserMessage::text(
            "resumed-follow",
            11,
        )))),
    };
    let op = crate::LaneOperationState {
        id: "resumed-run-1".into(),
        kind: crate::OperationKind::Run,
        intent: OperationIntent::Run {
            original_prompt: Vec::new(),
            initial_messages: Vec::new(),
            system_prompt_override: None,
            resume_data: None,
        },
        aborting: false,
        step: None,
        tool_batch: None,
        missing_initial_messages: Vec::new(),
        pending_steer: vec![resumed_steer],
        pending_follow_up: vec![resumed_follow],
        pending_writes: Vec::new(),
        deferred: None,
        overflow_recovery_used: false,
        newest_own: None,
        targets: Default::default(),
    };

    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    *gate.lock().unwrap() = Some((entered_tx, release_rx));

    let clear_task = tokio::spawn({
        let session = session.clone();
        async move { session.clear_queue().await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), entered_rx)
        .await
        .unwrap()
        .unwrap();

    let resume_task = tokio::spawn({
        let activity = Arc::clone(&session.activity);
        let agent = session.runtime.agent().clone();
        let generation = session.runtime.generation();
        async move { activity.resume_existing_run(&op, generation, &agent).await }
    });
    tokio::task::yield_now().await;
    assert!(
        !resume_task.is_finished(),
        "resume_existing_run must wait on queue_gate while clear_queue commits"
    );

    release_tx.send(()).unwrap();
    let cleared = clear_task.await.unwrap().unwrap();
    assert_eq!(cleared.follow_up, ["idle-n1"]);
    resume_task.await.unwrap().unwrap();

    let snapshot = session.snapshot().queue;
    assert_eq!(snapshot.steering, ["resumed-steer"]);
    assert_eq!(snapshot.follow_up, ["resumed-follow"]);
    assert_eq!(session.runtime.agent().peek_queued_messages().len(), 2);
}

type ResultAppendGate = Arc<
    Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<Result<(), crate::HistoryError>>,
        )>,
    >,
>;

struct ResultGatedJournal {
    inner: Box<dyn SessionJournal>,
    gate: ResultAppendGate,
}

#[async_trait]
impl SessionJournal for ResultGatedJournal {
    fn location(&self) -> &SessionLocation {
        self.inner.location()
    }

    fn is_materialized(&self) -> bool {
        self.inner.is_materialized()
    }

    async fn materialize(
        &mut self,
        header: &SessionHeader,
        backlog: &[SessionMutation],
    ) -> Result<bool, crate::HistoryError> {
        self.inner.materialize(header, backlog).await
    }

    async fn append(
        &mut self,
        batch: &[SessionMutation],
        durability: crate::CommitDurability,
    ) -> Result<(), crate::HistoryError> {
        let gate = self.gate.lock().unwrap().take();
        if let Some((entered, release)) = gate {
            let _ = entered.send(());
            if let Ok(result) = release.await {
                result?;
            }
        }
        self.inner.append(batch, durability).await
    }

    async fn sync(&mut self) -> Result<(), crate::HistoryError> {
        self.inner.sync().await
    }

    async fn modified_at_ms(&self) -> Result<Option<f64>, crate::HistoryError> {
        self.inner.modified_at_ms().await
    }
}

#[tokio::test]
async fn finish_run_keeps_pending_messages_visible_during_slow_journal_io() {
    let repo = InMemorySessionRepository::new();
    let gate: ResultAppendGate = Arc::new(Mutex::new(None));
    let journal = Box::new(ResultGatedJournal {
        inner: repo
            .create(&SessionHeader::new("finish-run-slow-io"))
            .await
            .unwrap(),
        gate: Arc::clone(&gate),
    });
    let session = Generation::create_with_journal(
        scripted_runtime([ScriptedTurn::Text("seed".into())]),
        journal,
        Default::default(),
    )
    .await
    .unwrap();
    session.prompt("materialize").await.unwrap();

    let agent = session.runtime.agent();
    let _guard = session
        .activity
        .begin(crate::runtime::activity::ActivityPhase::Running)
        .await;
    let seed = Message::user(UserMessage::text("seed-turn", 1));
    let run_id = session
        .activity
        .begin_messages(1, std::slice::from_ref(&seed))
        .await
        .unwrap();
    session
        .activity
        .message_started(&seed, &agent.downgrade())
        .await;
    session.activity.message_ended(&seed, None).await.unwrap();

    let queued = Message::user(UserMessage::text("queued-during-finish", 2));
    session
        .activity
        .enqueue_message(agent, queued, QueueKind::FollowUp)
        .await
        .unwrap();
    assert!(session.has_pending_messages());
    assert!(session.accepts_live_messages());

    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    *gate.lock().unwrap() = Some((entered_tx, release_rx));

    let finish_task = tokio::spawn({
        let activity = Arc::clone(&session.activity);
        let agent = agent.clone();
        let run_id = run_id.clone();
        async move {
            activity
                .finish_run(
                    &agent,
                    &run_id,
                    &Err(SessionError::Runtime("interrupted".into())),
                    None,
                )
                .await
        }
    });

    tokio::time::timeout(std::time::Duration::from_secs(2), entered_rx)
        .await
        .unwrap()
        .unwrap();

    // While `finish_run` awaits slow journal requeue I/O, pending messages remain
    // visible to readers while settling refuses new live messages.
    assert!(
        session.has_pending_messages(),
        "has_pending_messages() must not transiently report false while finish_run awaits journal I/O"
    );
    assert!(
        !session.accepts_live_messages(),
        "settling run must not accept new live messages while finish_run awaits journal I/O"
    );

    release_tx.send(Ok(())).unwrap();
    finish_task.await.unwrap().unwrap();

    assert!(session.has_pending_messages());
    assert!(!session.accepts_live_messages());
    assert_eq!(session.snapshot().queue.follow_up, ["queued-during-finish"]);
    assert!(agent.peek_queued_messages().is_empty());
}

#[tokio::test]
async fn finish_run_publishes_cleared_queue_snapshot_when_requeue_write_fails() {
    let repo = InMemorySessionRepository::new();
    let gate: ResultAppendGate = Arc::new(Mutex::new(None));
    let journal = Box::new(ResultGatedJournal {
        inner: repo
            .create(&SessionHeader::new("finish-run-fail-io"))
            .await
            .unwrap(),
        gate: Arc::clone(&gate),
    });
    let session = Generation::create_with_journal(
        scripted_runtime([ScriptedTurn::Text("seed".into())]),
        journal,
        Default::default(),
    )
    .await
    .unwrap();
    session.prompt("materialize").await.unwrap();

    let agent = session.runtime.agent();
    let _guard = session
        .activity
        .begin(crate::runtime::activity::ActivityPhase::Running)
        .await;
    let seed = Message::user(UserMessage::text("seed-turn", 1));
    let run_id = session
        .activity
        .begin_messages(1, std::slice::from_ref(&seed))
        .await
        .unwrap();
    session
        .activity
        .message_started(&seed, &agent.downgrade())
        .await;
    session.activity.message_ended(&seed, None).await.unwrap();

    let queued = Message::user(UserMessage::text("queued-will-fail", 2));
    session
        .activity
        .enqueue_message(agent, queued, QueueKind::FollowUp)
        .await
        .unwrap();
    let mut events = session.subscribe();
    assert_eq!(session.snapshot().queue.follow_up, ["queued-will-fail"]);

    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    *gate.lock().unwrap() = Some((entered_tx, release_rx));

    let finish_task = tokio::spawn({
        let activity = Arc::clone(&session.activity);
        let agent = agent.clone();
        let run_id = run_id.clone();
        async move {
            activity
                .finish_run(
                    &agent,
                    &run_id,
                    &Err(SessionError::Runtime("interrupted".into())),
                    None,
                )
                .await
        }
    });

    tokio::time::timeout(std::time::Duration::from_secs(2), entered_rx)
        .await
        .unwrap()
        .unwrap();
    assert!(session.has_pending_messages());
    assert!(!session.accepts_live_messages());

    release_tx
        .send(Err(crate::HistoryError::Storage(
            "injected finish_run requeue failure".into(),
        )))
        .unwrap();
    let err = finish_task.await.unwrap().unwrap_err();
    assert!(
        err.to_string()
            .contains("injected finish_run requeue failure"),
        "expected injected journal error, got: {err}"
    );

    assert!(!session.has_pending_messages());
    assert!(!session.accepts_live_messages());
    assert!(session.snapshot().queue.items.is_empty());
    assert!(agent.peek_queued_messages().is_empty());

    let mut published = None;
    while let Ok(event) = events.events.try_recv() {
        if let AgentSessionEvent::QueueUpdate {
            origin,
            items,
            steering,
            follow_up,
        } = event.event
        {
            published = Some((origin, items, steering, follow_up));
        }
    }
    let (origin, items, steering, follow_up) =
        published.expect("finish_run failure must publish the cleared queue snapshot to frontends");
    assert_eq!(origin, crate::QueueUpdateOrigin::Mutation);
    assert!(items.is_empty());
    assert!(steering.is_empty());
    assert!(follow_up.is_empty());
}
