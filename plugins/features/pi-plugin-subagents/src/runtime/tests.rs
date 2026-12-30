use super::*;
use crate::profiles::builtin_profile;
use pi_core::CustomMessage;

fn runtime(max_depth: usize, max_spawns: usize, max_active: usize) -> SubagentRuntime {
    SubagentRuntime::with_limits_and_checkpointing(
        RuntimeLimits {
            max_depth,
            max_spawns_per_root: max_spawns,
            max_active_agents: max_active,
        },
        false,
    )
}

#[tokio::test]
async fn admission_enforces_depth_spawn_and_active_limits() {
    let runtime = runtime(2, 2, 1);
    let first = runtime
        .begin_launch("root", builtin_profile("delegate"), 2, false)
        .await
        .unwrap();
    let queued = runtime
        .begin_launch("root", builtin_profile("delegate"), 2, false)
        .await
        .unwrap();
    assert_eq!(first.state(), AgentState::Starting);
    assert_eq!(queued.state(), AgentState::Queued);
    assert!(matches!(
        runtime
            .begin_launch("root", builtin_profile("delegate"), 2, false)
            .await,
        Err(LaunchError::SpawnBudget { .. })
    ));
    runtime.cancel_launch(first.id()).await;
    runtime.cancel_launch(queued.id()).await;
}

#[tokio::test]
async fn active_capacity_is_isolated_per_root() {
    let runtime = runtime(2, 4, 1);
    let root_a = runtime
        .begin_launch("root-a", builtin_profile("delegate"), 2, false)
        .await
        .unwrap();
    let root_b = runtime
        .begin_launch("root-b", builtin_profile("delegate"), 2, false)
        .await
        .unwrap();
    let queued_a = runtime
        .begin_launch("root-a", builtin_profile("delegate"), 2, false)
        .await
        .unwrap();
    assert_eq!(root_a.state(), AgentState::Starting);
    assert_eq!(root_b.state(), AgentState::Starting);
    assert_eq!(queued_a.state(), AgentState::Queued);
}

#[test]
fn markers_are_exact_first_line_metadata() {
    let id = Uuid::now_v7().to_string();
    let prompt = format!("{}\nwork", marker(&id));
    assert_eq!(run_marker(&prompt), Some(id.as_str()));
    assert_eq!(run_marker("work"), None);
}

#[test]
fn an_uncommitted_wait_claim_never_hides_the_semantic_message() {
    let runtime = runtime(2, 2, 1);
    runtime
        .lock()
        .observed_messages
        .insert("root".into(), HashSet::from(["event-1".into()]));
    let projection = Message::custom(CustomMessage {
        custom_type: "agent_message".into(),
        content: CustomMessageContent::Text("ready".into()),
        display: true,
        details: Some(raw_json(&json!({"sourceRecordId":"event-1"}))),
        timestamp_ms: 1,
    });

    let projected = runtime.project_collaboration_context("root", vec![projection.clone()]);

    assert_eq!(projected, vec![projection]);
    assert!(!runtime.lock().observed_messages.contains_key("root"));
}

#[tokio::test]
async fn dropping_begin_launch_during_checkpoint_releases_budget_and_writes_tombstone() {
    use async_trait::async_trait;
    use pi_plugin::{
        CustomEntryInput, ModelsContextAccess, PluginContextEpoch, PluginContextResult,
        SessionContextAccess, UiContextAccess,
    };
    use tokio::sync::Notify;

    #[derive(Default)]
    struct DelayedInitAccess {
        writer_gate: Arc<tokio::sync::Mutex<()>>,
        init_entered: Arc<Notify>,
        init_release: Arc<Notify>,
        tombstone_written: Arc<Notify>,
        recorded_kinds: Arc<Mutex<Vec<String>>>,
    }

    impl ModelsContextAccess for DelayedInitAccess {}
    impl UiContextAccess for DelayedInitAccess {}

    #[async_trait]
    impl SessionContextAccess for DelayedInitAccess {
        async fn append_entries(
            &self,
            entries: Vec<CustomEntryInput>,
        ) -> PluginContextResult<Vec<String>> {
            let data: Value =
                serde_json::from_str(entries[0].data.as_ref().unwrap().get()).unwrap();
            let kind = data["kind"].as_str().unwrap_or_default().to_string();
            let writer_gate = Arc::clone(&self.writer_gate);
            let init_entered = Arc::clone(&self.init_entered);
            let init_release = Arc::clone(&self.init_release);
            let tombstone_written = Arc::clone(&self.tombstone_written);
            let recorded_kinds = Arc::clone(&self.recorded_kinds);
            // Match SessionStore::commit_with's cancel-safe spawned commit behavior.
            let task = tokio::spawn(async move {
                let _writer = writer_gate.lock().await;
                if kind == "init" {
                    init_entered.notify_one();
                    init_release.notified().await;
                }
                recorded_kinds.lock().unwrap().push(kind.clone());
                if kind == "tombstone" {
                    tombstone_written.notify_one();
                }
                Ok(vec!["entry-1".to_string()])
            });
            task.await.unwrap()
        }
    }

    let access = Arc::new(DelayedInitAccess::default());
    let epoch = PluginContextEpoch::new(access.clone());
    let runtime = SubagentRuntime::with_limits(RuntimeLimits {
        max_depth: 2,
        max_spawns_per_root: 1,
        max_active_agents: 1,
    });
    runtime.bind_session("root".to_string(), epoch.context().session);

    {
        let mut launch =
            Box::pin(runtime.begin_launch("root", builtin_profile("delegate"), 2, false));
        tokio::select! {
            _ = &mut launch => panic!("begin_launch must pause while init checkpoint is blocked"),
            () = access.init_entered.notified() => {}
        }
        // Simulate ToolScheduler cancellation dropping `begin_launch` before `SpawnGuard` exists.
        drop(launch);
    }

    assert!(
        runtime.lock().agents.is_empty(),
        "cancelled begin_launch must remove leaked AgentRecord immediately on drop"
    );
    assert_eq!(
        runtime.lock().roots.get("root").map(|budget| budget.spawns),
        Some(0),
        "cancelled begin_launch must release spawn budget immediately on drop"
    );

    access.init_release.notify_one();
    tokio::time::timeout(Duration::from_secs(2), access.tombstone_written.notified())
        .await
        .expect("cancelled begin_launch must write a tombstone after the in-flight init commits");

    assert_eq!(
        *access.recorded_kinds.lock().unwrap(),
        vec!["init".to_string(), "tombstone".to_string()],
        "tombstone must follow the cancel-safe init checkpoint in journal order"
    );

    // Subsequent launch succeeds with full budget and active capacity restored.
    access.init_release.notify_one();
    let next = runtime
        .begin_launch("root", builtin_profile("delegate"), 2, false)
        .await
        .expect("spawn budget and concurrency slot must be reusable after cancelled begin_launch");
    assert_eq!(next.state(), AgentState::Starting);
}

#[tokio::test]
async fn complete_turn_with_usage_does_not_wake_waiter_before_notify_check() {
    use std::sync::atomic::{AtomicBool, Ordering};

    use async_trait::async_trait;
    use pi_plugin::{
        CustomEntryInput, IsolatedSessionId, ModelsContextAccess, PluginContextEpoch,
        PluginContextResult, PluginContextScope, SessionContextAccess, UiContextAccess,
    };
    use tokio::sync::Notify;

    #[derive(Default)]
    struct DelayedUsageAccess {
        usage_entered: Arc<Notify>,
        usage_release: Arc<Notify>,
        usage_recorded: Arc<Mutex<Vec<Usage>>>,
        sent_messages: Arc<Mutex<Vec<CustomMessageInput>>>,
    }

    impl ModelsContextAccess for DelayedUsageAccess {}
    impl UiContextAccess for DelayedUsageAccess {}

    #[async_trait]
    impl SessionContextAccess for DelayedUsageAccess {
        fn session_id(&self) -> PluginContextResult<String> {
            Ok("root".to_string())
        }

        fn session_snapshot(&self) -> PluginContextResult<SessionSnapshot> {
            Ok(SessionSnapshot::new(
                "root".to_string(),
                PathBuf::new(),
                None,
                None,
                None,
                Vec::new(),
                Vec::new(),
                std::collections::BTreeMap::new(),
                raw_json(&json!({"id":"root","version":4})),
            ))
        }

        async fn append_entries(
            &self,
            _entries: Vec<CustomEntryInput>,
        ) -> PluginContextResult<Vec<String>> {
            Ok(vec!["checkpoint".to_string()])
        }

        async fn launch_isolated_session(
            &self,
            _scope: PluginContextScope,
            _request: IsolatedSessionRequest,
            _stops: Vec<pi_core::AbortSignal>,
        ) -> PluginContextResult<IsolatedSessionId> {
            Ok(IsolatedSessionId::new("isolated-child-1"))
        }

        async fn record_usage(
            &self,
            usage: Usage,
            _details: Option<Arc<serde_json::value::RawValue>>,
        ) -> PluginContextResult<()> {
            self.usage_entered.notify_one();
            self.usage_release.notified().await;
            self.usage_recorded.lock().unwrap().push(usage);
            Ok(())
        }

        async fn send_message(
            &self,
            message: CustomMessageInput,
            _options: SendMessageOptions,
            _stop: Option<pi_core::AbortSignal>,
        ) -> PluginContextResult<()> {
            self.sent_messages.lock().unwrap().push(message);
            Ok(())
        }
    }

    let access = Arc::new(DelayedUsageAccess::default());
    let epoch = PluginContextEpoch::new(access.clone());
    let session = epoch.context().session;
    let runtime = SubagentRuntime::default();
    runtime.bind_session("root".to_string(), session.clone());

    let ticket = runtime
        .begin_launch("root", builtin_profile("delegate"), 2, false)
        .await
        .unwrap();
    let agent_id = ticket.id().to_string();
    let handle = session
        .launch_isolated_session(IsolatedSessionRequest::new(CustomMessageContent::Text(
            "work".into(),
        )))
        .await
        .unwrap();
    let turn = runtime
        .attach_handle("root", &agent_id, handle)
        .await
        .unwrap();
    let turn_id = turn.id().as_str().to_string();

    // Simulate an active `wait_agent` caller holding `WaitRegistration`.
    let waiter_done = Arc::new(AtomicBool::new(false));
    let waiter_ready = Arc::new(Notify::new());
    let waiter_task = {
        let runtime = runtime.clone();
        let agent_id = agent_id.clone();
        let waiter_done = Arc::clone(&waiter_done);
        let waiter_ready = Arc::clone(&waiter_ready);
        tokio::spawn(async move {
            let _registration = runtime.register_wait("root").unwrap();
            let mut changed = runtime.subscribe();
            waiter_ready.notify_one();
            loop {
                match runtime
                    .evaluate_wait("root", std::slice::from_ref(&agent_id), WaitMode::All)
                    .unwrap()
                {
                    WaitEvaluation::Ready { .. } => {
                        waiter_done.store(true, Ordering::SeqCst);
                        return;
                    }
                    WaitEvaluation::Pending => {
                        changed.changed().await.unwrap();
                    }
                }
            }
        })
    };
    waiter_ready.notified().await;

    let completion = TurnCompletion {
        outcome: Some(IsolatedSessionOutcome {
            session_id: "child-session".into(),
            messages: Vec::new(),
            stop: IsolatedSessionStop::Completed,
            usage: Usage {
                input: 10,
                output: 5,
                total_tokens: 15,
                ..Usage::default()
            },
        }),
        state: AgentState::Idle,
        suspend_reason: None,
        text: "finished".into(),
    };
    let complete_task = {
        let runtime = runtime.clone();
        let agent_id = agent_id.clone();
        tokio::spawn(async move {
            runtime
                .complete_turn(&agent_id, &turn_id, Ok(completion))
                .await;
        })
    };

    // Wait until `complete_turn` is suspended inside `record_usage(...).await`.
    access.usage_entered.notified().await;
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert!(
        !waiter_done.load(Ordering::SeqCst),
        "wait_agent must not wake and drop WaitRegistration before record_usage and notify_parent_if_joined complete"
    );
    assert_eq!(runtime.lock().active_waits.get("root").copied(), Some(1));

    access.usage_release.notify_one();
    complete_task.await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), waiter_task)
        .await
        .expect("wait_agent must wake once complete_turn finishes")
        .unwrap();

    assert_eq!(access.usage_recorded.lock().unwrap().len(), 1);
    assert!(
        access.sent_messages.lock().unwrap().is_empty(),
        "complete_turn must not emit a duplicate agent_settled steering message when wait_agent was actively waiting"
    );
}

#[tokio::test]
async fn dropping_follow_up_during_checkpoint_restores_state_and_frees_concurrency_slot() {
    use std::sync::atomic::{AtomicBool, Ordering};

    use async_trait::async_trait;
    use pi_plugin::{
        CustomEntryInput, IsolatedSessionId, ModelsContextAccess, PluginContextEpoch,
        PluginContextResult, PluginContextScope, SessionContextAccess, UiContextAccess,
    };
    use tokio::sync::Notify;

    #[derive(Default)]
    struct DelayedFollowUpAccess {
        pause_next_checkpoint: Arc<AtomicBool>,
        checkpoint_entered: Arc<Notify>,
        checkpoint_release: Arc<Notify>,
    }

    impl ModelsContextAccess for DelayedFollowUpAccess {}
    impl UiContextAccess for DelayedFollowUpAccess {}

    #[async_trait]
    impl SessionContextAccess for DelayedFollowUpAccess {
        fn session_id(&self) -> PluginContextResult<String> {
            Ok("root".to_string())
        }

        fn session_snapshot(&self) -> PluginContextResult<SessionSnapshot> {
            Ok(SessionSnapshot::new(
                "root".to_string(),
                PathBuf::new(),
                None,
                None,
                None,
                Vec::new(),
                Vec::new(),
                std::collections::BTreeMap::new(),
                raw_json(&json!({"id":"root","version":4})),
            ))
        }

        async fn append_entries(
            &self,
            _entries: Vec<CustomEntryInput>,
        ) -> PluginContextResult<Vec<String>> {
            if self.pause_next_checkpoint.swap(false, Ordering::AcqRel) {
                self.checkpoint_entered.notify_one();
                self.checkpoint_release.notified().await;
            }
            Ok(vec!["checkpoint".to_string()])
        }

        async fn launch_isolated_session(
            &self,
            _scope: PluginContextScope,
            _request: IsolatedSessionRequest,
            _stops: Vec<pi_core::AbortSignal>,
        ) -> PluginContextResult<IsolatedSessionId> {
            Ok(IsolatedSessionId::new("isolated-child-1"))
        }
    }

    let access = Arc::new(DelayedFollowUpAccess::default());
    let epoch = PluginContextEpoch::new(access.clone());
    let session = epoch.context().session;
    let runtime = SubagentRuntime::with_limits(RuntimeLimits {
        max_depth: 2,
        max_spawns_per_root: 2,
        max_active_agents: 1,
    });
    runtime.bind_session("root".to_string(), session.clone());

    let ticket = runtime
        .begin_launch("root", builtin_profile("delegate"), 2, false)
        .await
        .unwrap();
    let agent_id = ticket.id().to_string();
    let handle = session
        .launch_isolated_session(IsolatedSessionRequest::new(CustomMessageContent::Text(
            "initial work".into(),
        )))
        .await
        .unwrap();
    let turn = runtime
        .attach_handle("root", &agent_id, handle)
        .await
        .unwrap();
    runtime
        .complete_turn(
            &agent_id,
            turn.id().as_str(),
            Ok(TurnCompletion {
                outcome: None,
                state: AgentState::Idle,
                suspend_reason: None,
                text: "done".into(),
            }),
        )
        .await;
    assert_eq!(
        runtime.lock().agents.get(&agent_id).unwrap().state,
        AgentState::Idle
    );
    assert_eq!(active_agents_for_root(&runtime.lock(), "root"), 0);

    // Pause `follow_up`'s admission checkpoint after `AgentState::Starting` is reserved.
    access.pause_next_checkpoint.store(true, Ordering::Release);
    let mut changed = runtime.subscribe();
    {
        let mut follow_up = Box::pin(runtime.follow_up("root", &agent_id, "next task".into()));
        tokio::select! {
            _ = &mut follow_up => panic!("follow_up must pause while admission checkpoint is blocked"),
            () = access.checkpoint_entered.notified() => {}
        }
        assert_eq!(
            runtime.lock().agents.get(&agent_id).unwrap().state,
            AgentState::Starting
        );
        assert_eq!(active_agents_for_root(&runtime.lock(), "root"), 1);
        // Acknowledge any earlier change notifications before testing drop wake.
        let _ = changed.borrow_and_update();
        drop(follow_up);
    }

    assert_eq!(
        runtime.lock().agents.get(&agent_id).unwrap().state,
        AgentState::Idle,
        "dropping follow_up mid-checkpoint must restore previous settled state"
    );
    assert_eq!(
        active_agents_for_root(&runtime.lock(), "root"),
        0,
        "dropping follow_up mid-checkpoint must free the active concurrency slot"
    );
    assert!(
        changed.has_changed().unwrap(),
        "dropping follow_up mid-checkpoint must wake runtime waiters"
    );

    access.checkpoint_release.notify_one();

    // A new launch immediately takes the freed concurrency slot as Starting (not Queued).
    let next = runtime
        .begin_launch("root", builtin_profile("delegate"), 2, false)
        .await
        .unwrap();
    assert_eq!(next.state(), AgentState::Starting);
}

#[tokio::test]
async fn close_owner_and_drain_monitors_allows_aborted_turn_to_record_usage() {
    use async_trait::async_trait;
    use pi_plugin::{
        CustomEntryInput, IsolatedSessionId, IsolatedSessionTurnId, ModelsContextAccess,
        PluginContextEpoch, PluginContextResult, PluginContextScope, SessionContextAccess,
        UiContextAccess,
    };
    use tokio::sync::Notify;

    #[derive(Default)]
    struct ShutdownUsageAccess {
        aborted: Arc<Notify>,
        usage_recorded: Arc<Mutex<Vec<Usage>>>,
        sent_messages: Arc<Mutex<Vec<CustomMessageInput>>>,
    }

    impl ModelsContextAccess for ShutdownUsageAccess {}
    impl UiContextAccess for ShutdownUsageAccess {}

    #[async_trait]
    impl SessionContextAccess for ShutdownUsageAccess {
        fn session_id(&self) -> PluginContextResult<String> {
            Ok("root".to_string())
        }

        fn session_snapshot(&self) -> PluginContextResult<SessionSnapshot> {
            Ok(SessionSnapshot::new(
                "root".to_string(),
                PathBuf::new(),
                None,
                None,
                None,
                Vec::new(),
                Vec::new(),
                std::collections::BTreeMap::new(),
                raw_json(&json!({"id":"root","version":4})),
            ))
        }

        async fn append_entries(
            &self,
            _entries: Vec<CustomEntryInput>,
        ) -> PluginContextResult<Vec<String>> {
            // Simulate disk write yield so close_owner races with complete_turn.
            tokio::task::yield_now().await;
            Ok(vec!["checkpoint".to_string()])
        }

        async fn launch_isolated_session(
            &self,
            _scope: PluginContextScope,
            _request: IsolatedSessionRequest,
            _stops: Vec<pi_core::AbortSignal>,
        ) -> PluginContextResult<IsolatedSessionId> {
            Ok(IsolatedSessionId::new("isolated-child-shutdown"))
        }

        async fn wait_for_isolated_session_turn(
            &self,
            _scope: PluginContextScope,
            _id: IsolatedSessionId,
            _turn_id: IsolatedSessionTurnId,
        ) -> PluginContextResult<IsolatedSessionOutcome> {
            self.aborted.notified().await;
            Ok(IsolatedSessionOutcome {
                session_id: "child-session".into(),
                messages: Vec::new(),
                stop: IsolatedSessionStop::Aborted,
                usage: Usage {
                    input: 3,
                    output: 200,
                    cache_read: 1_000,
                    cache_write: 4_000,
                    total_tokens: 5_203,
                    ..Usage::default()
                },
            })
        }

        fn abort_isolated_session_turn(
            &self,
            _scope: PluginContextScope,
            _id: IsolatedSessionId,
            _turn_id: IsolatedSessionTurnId,
        ) -> PluginContextResult<()> {
            self.aborted.notify_one();
            Ok(())
        }

        async fn record_usage(
            &self,
            usage: Usage,
            _details: Option<Arc<serde_json::value::RawValue>>,
        ) -> PluginContextResult<()> {
            tokio::task::yield_now().await;
            self.usage_recorded.lock().unwrap().push(usage);
            Ok(())
        }

        async fn send_message(
            &self,
            message: CustomMessageInput,
            _options: SendMessageOptions,
            _stop: Option<pi_core::AbortSignal>,
        ) -> PluginContextResult<()> {
            self.sent_messages.lock().unwrap().push(message);
            Ok(())
        }
    }

    let access = Arc::new(ShutdownUsageAccess::default());
    let epoch = PluginContextEpoch::new(access.clone());
    let session = epoch.context().session;
    let runtime = SubagentRuntime::default();
    runtime.bind_session("root".to_string(), session.clone());

    let ticket = runtime
        .begin_launch("root", builtin_profile("delegate"), 2, false)
        .await
        .unwrap();
    let agent_id = ticket.id().to_string();
    let handle = session
        .launch_isolated_session(IsolatedSessionRequest::new(CustomMessageContent::Text(
            "work".into(),
        )))
        .await
        .unwrap();
    let turn = runtime
        .attach_handle("root", &agent_id, handle)
        .await
        .unwrap();
    let tracked = runtime.own_admission(
        "root".to_string(),
        agent_id.clone(),
        None,
        None,
        async move { Ok(((), Some(turn))) },
    );
    tracked.await.unwrap().unwrap();
    tokio::task::yield_now().await;

    runtime.close_owner("root");
    runtime.drain_monitors("root").await;
    runtime.forget_session("root");

    let recorded = access.usage_recorded.lock().unwrap();
    assert_eq!(
        recorded.len(),
        1,
        "graceful shutdown must allow aborted turn monitor to finish record_usage"
    );
    assert_eq!(recorded[0].total_tokens, 5_203);
    assert!(
        access.sent_messages.lock().unwrap().is_empty(),
        "shutdown must not emit a joined completion message to a closing parent"
    );
}

#[tokio::test]
async fn parent_abort_suppresses_raced_completion_and_send_message_and_keeps_owner_reusable() {
    use std::sync::atomic::{AtomicBool, Ordering};

    use async_trait::async_trait;
    use pi_core::AbortHandle;
    use pi_plugin::{
        CustomEntryInput, CustomEntryReceipt, IsolatedSessionId, IsolatedSessionTurnId,
        ModelsContextAccess, PluginContextEpoch, PluginContextResult, PluginContextScope,
        SessionContextAccess, UiContextAccess,
    };
    use tokio::sync::Notify;

    #[derive(Default)]
    struct AbortRaceAccess {
        usage_entered: Arc<Notify>,
        usage_release: Arc<Notify>,
        block_usage: Arc<AtomicBool>,
        usage_recorded: Arc<Mutex<Vec<Usage>>>,
        sent_messages: Arc<Mutex<Vec<CustomMessageInput>>>,
        stop: Mutex<Option<AbortSignal>>,
        aborted_turns: Arc<Mutex<Vec<String>>>,
    }

    impl ModelsContextAccess for AbortRaceAccess {}
    impl UiContextAccess for AbortRaceAccess {}

    #[async_trait]
    impl SessionContextAccess for AbortRaceAccess {
        fn stop_signal(&self) -> Option<AbortSignal> {
            self.stop.lock().unwrap().clone()
        }

        fn session_id(&self) -> PluginContextResult<String> {
            Ok("root".to_string())
        }

        fn session_snapshot(&self) -> PluginContextResult<SessionSnapshot> {
            Ok(SessionSnapshot::new(
                "root".to_string(),
                PathBuf::new(),
                None,
                None,
                None,
                Vec::new(),
                Vec::new(),
                std::collections::BTreeMap::new(),
                raw_json(&json!({"id":"root","version":4})),
            ))
        }

        async fn append_entries(
            &self,
            _entries: Vec<CustomEntryInput>,
        ) -> PluginContextResult<Vec<String>> {
            Ok(vec!["checkpoint".to_string()])
        }

        async fn append_entry_with_receipt(
            &self,
            _entry: CustomEntryInput,
        ) -> PluginContextResult<CustomEntryReceipt> {
            Ok(CustomEntryReceipt {
                id: "evt-1".to_string(),
                sequence: 1,
                timestamp_ms: 1,
            })
        }

        async fn launch_isolated_session(
            &self,
            _scope: PluginContextScope,
            _request: IsolatedSessionRequest,
            _stops: Vec<pi_core::AbortSignal>,
        ) -> PluginContextResult<IsolatedSessionId> {
            Ok(IsolatedSessionId::new(format!(
                "isolated-{}",
                Uuid::now_v7()
            )))
        }

        async fn wait_for_isolated_session_turn(
            &self,
            _scope: PluginContextScope,
            _id: IsolatedSessionId,
            _turn_id: IsolatedSessionTurnId,
        ) -> PluginContextResult<IsolatedSessionOutcome> {
            Ok(IsolatedSessionOutcome {
                session_id: "child-session".into(),
                messages: Vec::new(),
                stop: IsolatedSessionStop::Completed,
                usage: Usage {
                    input: 5,
                    output: 25,
                    total_tokens: 30,
                    ..Usage::default()
                },
            })
        }

        fn abort_isolated_session_turn(
            &self,
            _scope: PluginContextScope,
            _id: IsolatedSessionId,
            turn_id: IsolatedSessionTurnId,
        ) -> PluginContextResult<()> {
            self.aborted_turns
                .lock()
                .unwrap()
                .push(turn_id.as_str().to_string());
            Ok(())
        }

        async fn record_usage(
            &self,
            usage: Usage,
            _details: Option<Arc<serde_json::value::RawValue>>,
        ) -> PluginContextResult<()> {
            if self.block_usage.load(Ordering::SeqCst) {
                self.usage_entered.notify_one();
                self.usage_release.notified().await;
            }
            self.usage_recorded.lock().unwrap().push(usage);
            Ok(())
        }

        async fn send_message(
            &self,
            message: CustomMessageInput,
            _options: SendMessageOptions,
            _stop: Option<pi_core::AbortSignal>,
        ) -> PluginContextResult<()> {
            self.sent_messages.lock().unwrap().push(message);
            Ok(())
        }
    }

    let access = Arc::new(AbortRaceAccess {
        block_usage: Arc::new(AtomicBool::new(true)),
        ..AbortRaceAccess::default()
    });
    let epoch = PluginContextEpoch::new(access.clone());
    let session = epoch.context().session;
    let runtime = SubagentRuntime::default();
    runtime.bind_session("root".to_string(), session.clone());

    let (run_abort, run_signal) = AbortHandle::new();
    *access.stop.lock().unwrap() = Some(run_signal);

    let ticket = runtime
        .begin_launch("root", builtin_profile("delegate"), 2, false)
        .await
        .unwrap();
    let agent_id = ticket.id().to_string();
    let handle = session
        .launch_isolated_session(IsolatedSessionRequest::new(CustomMessageContent::Text(
            "work".into(),
        )))
        .await
        .unwrap();
    let turn = runtime
        .attach_handle("root", &agent_id, handle)
        .await
        .unwrap();
    runtime
        .bind_child(&agent_id, "child-session")
        .await
        .unwrap();
    let turn_id = turn.id().as_str().to_string();

    // Simulate a child that finished with `Completed` right before the parent aborted
    // while `complete_turn` is mid-way through `record_usage`.
    let complete_task = tokio::spawn({
        let runtime = runtime.clone();
        let agent_id = agent_id.clone();
        async move {
            runtime
                .complete_turn(
                    &agent_id,
                    &turn_id,
                    Ok(TurnCompletion {
                        outcome: Some(IsolatedSessionOutcome {
                            session_id: "child-session".into(),
                            messages: Vec::new(),
                            stop: IsolatedSessionStop::Completed,
                            usage: Usage {
                                input: 5,
                                output: 25,
                                total_tokens: 30,
                                ..Usage::default()
                            },
                        }),
                        state: AgentState::Idle,
                        suspend_reason: None,
                        text: "raced answer".into(),
                    }),
                )
                .await;
        }
    });

    access.usage_entered.notified().await;
    // Parent aborts synchronously before `complete_turn` reaches `notify_parent_if_joined`.
    run_abort.abort();

    // Child attempting `send_message(target: "parent")` while parent is aborted must fail
    // without injecting an `agent_message`.
    let send_err = runtime
        .send_message("child-session", "parent", "late child update".into())
        .await
        .unwrap_err();
    assert!(send_err.contains("aborted"), "{send_err}");

    access.usage_release.notify_one();
    complete_task.await.unwrap();

    assert_eq!(access.usage_recorded.lock().unwrap().len(), 1);
    assert!(
        access.sent_messages.lock().unwrap().is_empty(),
        "raced child completion must not emit agent_settled after parent abort"
    );

    // Drain parent abort and start a fresh parent run: subsequent child completions work normally.
    access.block_usage.store(false, Ordering::SeqCst);
    let (_next_abort, next_signal) = AbortHandle::new();
    *access.stop.lock().unwrap() = Some(next_signal);

    let next_ticket = runtime
        .begin_launch("root", builtin_profile("delegate"), 2, false)
        .await
        .unwrap();
    let next_id = next_ticket.id().to_string();
    let next_handle = session
        .launch_isolated_session(IsolatedSessionRequest::new(CustomMessageContent::Text(
            "fresh work".into(),
        )))
        .await
        .unwrap();
    let next_turn = runtime
        .attach_handle("root", &next_id, next_handle)
        .await
        .unwrap();
    runtime
        .complete_turn(
            &next_id,
            next_turn.id().as_str(),
            Ok(TurnCompletion {
                outcome: Some(IsolatedSessionOutcome {
                    session_id: "child-session-2".into(),
                    messages: Vec::new(),
                    stop: IsolatedSessionStop::Completed,
                    usage: Usage::default(),
                }),
                state: AgentState::Idle,
                suspend_reason: None,
                text: "fresh report".into(),
            }),
        )
        .await;

    let sent = access.sent_messages.lock().unwrap();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].custom_type, "agent_settled");
}
