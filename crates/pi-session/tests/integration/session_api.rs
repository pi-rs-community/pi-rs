use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use pi_agent::AgentOptions;
use pi_contract::{
    CustomMessageContent, InputStreamingBehavior, IsolatedSessionRequest, NewSessionOptions,
};
use pi_core::{ModelId, ModelSpec, PluginId, ProviderId, ThinkingLevel};
use pi_provider_core::{ProviderPlugin, ProviderRegisterContext};
use pi_runtime::PiRuntime;
use pi_session::{
    AgentSessionEvent, CreateSessionOptions, ForkPosition, NoticeLevel, PreparedSessionGeneration,
    PromptOutcome, Session, SessionEntry, SessionError, SessionGenerationRequest, SessionLocation,
    SessionManager, SessionManagerError, SessionOptions,
};
use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn};

struct ApiCatalog;

#[pi_provider_core::provider_plugin]
impl ProviderPlugin for ApiCatalog {
    fn id(&self) -> PluginId {
        PluginId::new("session-api-catalog")
    }

    fn register(&self, context: &mut ProviderRegisterContext<'_>) -> pi_contract::Result<()> {
        let mut reasoning = ModelSpec::new("scripted", "reasoning", "Reasoning", "scripted");
        reasoning.reasoning = true;
        context.register_model(reasoning)?;
        context.register_model(ModelSpec::new("scripted", "plain", "Plain", "scripted"))
    }
}

fn scripted_runtime(turns: impl IntoIterator<Item = ScriptedTurn>) -> PiRuntime {
    PiRuntime::builder()
        .provider(ScriptedProviderPlugin::scripted(turns))
        .provider(ApiCatalog)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("reasoning"),
            thinking_level: ThinkingLevel::High,
            ..AgentOptions::default()
        })
        .build()
        .unwrap()
}

fn reloadable_manager() -> (SessionManager, Arc<AtomicU64>) {
    let builds = Arc::new(AtomicU64::new(0));
    let builds_for_factory = Arc::clone(&builds);
    let manager = SessionManager::new(move |_request: SessionGenerationRequest| {
        let builds = Arc::clone(&builds_for_factory);
        async move {
            let gen_num = builds.fetch_add(1, Ordering::AcqRel) + 1;
            let runtime = scripted_runtime([ScriptedTurn::Text(format!("reply gen {gen_num}"))]);
            Ok::<_, SessionError>(PreparedSessionGeneration::new(
                runtime,
                SessionOptions::default(),
            ))
        }
    });
    (manager, builds)
}

#[tokio::test]
async fn ephemeral_session_prompt_round_trip() {
    let session = Session::ephemeral(
        scripted_runtime([ScriptedTurn::Text("hello back".into())]),
        SessionOptions::default(),
    )
    .await
    .unwrap();

    assert_eq!(session.location(), SessionLocation::Ephemeral);
    assert!(session.is_idle());
    assert!(!session.is_closed());

    let outcome = session.prompt("hello").await.unwrap();
    let PromptOutcome::Agent(agent_outcome) = outcome else {
        panic!("expected agent outcome, got {outcome:?}");
    };
    let reply = agent_outcome
        .new_messages
        .iter()
        .find_map(|message| match message {
            pi_core::Message::Assistant(assistant) => Some(
                assistant
                    .content
                    .iter()
                    .filter_map(|block| match block {
                        pi_core::ContentBlock::Text(text) => Some(text.text.as_str()),
                        _ => None,
                    })
                    .collect::<String>(),
            ),
            _ => None,
        })
        .unwrap();
    assert_eq!(reply, "hello back");
    assert!(session.is_idle());

    let document = session.history().load().unwrap();
    assert_eq!(document.messages().len(), 2);

    session.close().await.unwrap();
    assert!(session.is_closed());
    // Closing an already closed standalone session is idempotent.
    session.close().await.unwrap();
}

#[tokio::test]
async fn config_set_model_records_model_then_thinking_change() {
    let session = Session::ephemeral(scripted_runtime([]), SessionOptions::default())
        .await
        .unwrap();

    assert_eq!(session.snapshot().agent.model_id, ModelId::new("reasoning"));
    assert_eq!(session.snapshot().agent.thinking_level, ThinkingLevel::High);

    let initial_len = session.history().branch_entries().unwrap().len();
    session
        .config()
        .set_model(ProviderId::new("scripted"), ModelId::new("plain"))
        .await
        .unwrap();

    let snapshot = session.snapshot();
    assert_eq!(snapshot.agent.model_id, ModelId::new("plain"));
    assert_eq!(snapshot.agent.thinking_level, ThinkingLevel::Off);

    let entries = session.history().branch_entries().unwrap();
    assert_eq!(entries.len(), initial_len + 2);
    match entries[initial_len].entry.as_ref() {
        SessionEntry::ModelChange(change) => {
            assert_eq!(change.provider, ProviderId::new("scripted"));
            assert_eq!(change.model_id, ModelId::new("plain"));
        }
        other => panic!("expected ModelChange first, got {other:?}"),
    }
    match entries[initial_len + 1].entry.as_ref() {
        SessionEntry::ThinkingLevelChange(change) => {
            assert_eq!(change.thinking_level, "off");
        }
        other => panic!("expected ThinkingLevelChange second, got {other:?}"),
    }
}

#[tokio::test]
async fn queue_clear_returns_snapshot() {
    let session = Session::ephemeral(scripted_runtime([]), SessionOptions::default())
        .await
        .unwrap();

    session
        .queue_user_input("first queued", InputStreamingBehavior::Steer)
        .await
        .unwrap();
    session
        .queue_user_input("second queued", InputStreamingBehavior::FollowUp)
        .await
        .unwrap();
    assert!(session.has_pending_messages());

    let cleared = session.queue().clear().await.unwrap();
    let cleared_texts: Vec<&str> = cleared
        .items
        .iter()
        .map(|item| item.text.as_str())
        .collect();
    assert_eq!(cleared_texts, vec!["first queued", "second queued"]);
    assert!(!session.has_pending_messages());
    assert!(session.snapshot().queue.items.is_empty());
}

#[tokio::test]
async fn history_view_reads_current_generation_after_reload() {
    let (manager, builds) = reloadable_manager();
    let session = manager
        .create_session(CreateSessionOptions::ephemeral())
        .await
        .unwrap();

    session.prompt("turn one").await.unwrap();
    let before_gen = session.current_generation();
    let before_messages = session.history().load().unwrap().messages().len();
    assert_eq!(before_messages, 2);
    assert_eq!(builds.load(Ordering::Acquire), 1);

    session.reload().await.unwrap();
    assert_eq!(builds.load(Ordering::Acquire), 2);
    assert!(!before_gen.ptr_eq(&session.current_generation()));

    // History view reads from the active generation after reload and sees new writes.
    assert_eq!(session.history().load().unwrap().messages().len(), 2);
    let custom_id = session
        .navigation()
        .append_custom_entry("after-reload", None)
        .await
        .unwrap();
    assert!(session.history().get_entry(&custom_id).is_some());

    session.prompt("turn two").await.unwrap();
    let doc = session.history().load().unwrap();
    assert_eq!(doc.messages().len(), 4);
    assert!(doc.entries.iter().any(|record| record.id == custom_id));

    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn subscribe_run_stays_pinned_after_reload() {
    let (manager, _) = reloadable_manager();
    let session = manager
        .create_session(CreateSessionOptions::ephemeral())
        .await
        .unwrap();

    let mut pinned = session.subscribe_run();
    session.notify_plugin("before reload".into(), NoticeLevel::Info);

    let first = tokio::time::timeout(Duration::from_secs(2), pinned.events.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        first.event,
        AgentSessionEvent::PluginNotice { ref message, .. } if message == "before reload"
    ));

    session.reload().await.unwrap();

    let mut fresh = session.subscribe_run();
    session.notify_plugin("after reload".into(), NoticeLevel::Info);

    // The fresh subscription on the new generation observes the post-reload notice.
    let next_fresh = tokio::time::timeout(Duration::from_secs(2), fresh.events.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        next_fresh.event,
        AgentSessionEvent::PluginNotice { ref message, .. } if message == "after reload"
    ));

    // The pre-reload subscription stayed pinned to the retired generation and never sees it.
    let pinned_result =
        tokio::time::timeout(Duration::from_millis(100), pinned.events.recv()).await;
    if let Ok(Ok(event)) = pinned_result {
        panic!("pinned subscription must not see post-reload event: {event:?}");
    }

    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn reload_on_ephemeral_without_manager_is_unsupported() {
    let session = Session::ephemeral(scripted_runtime([]), SessionOptions::default())
        .await
        .unwrap();

    assert!(matches!(
        session.reload().await,
        Err(SessionManagerError::Standalone)
    ));
    assert!(matches!(
        session.new_session(NewSessionOptions::default()).await,
        Err(SessionManagerError::Standalone)
    ));
    assert!(matches!(
        session
            .replace_session(CreateSessionOptions::ephemeral())
            .await,
        Err(SessionManagerError::Standalone)
    ));
    assert!(matches!(
        session.resume_session("missing").await,
        Err(SessionManagerError::Standalone)
    ));
    assert!(matches!(
        session.fork_session("entry-1", ForkPosition::At).await,
        Err(SessionManagerError::Standalone)
    ));
    assert!(matches!(
        session
            .children()
            .launch(IsolatedSessionRequest::new(CustomMessageContent::Text(
                "child".into()
            )))
            .await,
        Err(SessionManagerError::Standalone)
    ));

    session.close().await.unwrap();
}

#[tokio::test]
async fn concurrent_standalone_close_serializes_and_keeps_weak_upgrade_alive_during_shutdown_hook()
{
    use std::future::{Future, poll_fn};
    use std::sync::atomic::AtomicUsize;
    use std::task::Poll;

    use pi_contract::{
        Plugin, PluginContext, PluginError, PresentationMode, SessionPluginContext,
        SessionShutdownEvent,
    };
    use pi_session::{PiPluginContext, PluginContextBinding};
    use tokio::sync::Notify;

    struct BlockingShutdownPlugin {
        entered: Arc<Notify>,
        release: Arc<Notify>,
        calls: Arc<AtomicUsize>,
    }

    #[pi_contract::plugin]
    impl Plugin for BlockingShutdownPlugin {
        fn id(&self) -> PluginId {
            PluginId::new("blocking-standalone-shutdown")
        }

        async fn session_shutdown(
            &self,
            context: &SessionPluginContext,
            _event: &SessionShutdownEvent,
        ) -> Result<(), PluginError> {
            self.calls.fetch_add(1, Ordering::AcqRel);
            self.entered.notify_one();
            self.release.notified().await;
            // Must succeed even though a second concurrent `session.close()` is waiting:
            // the slot must not be marked closed until shutdown completes or is cancelled.
            context
                .session
                .append_entry("shutdown-checkpoint", None)
                .await?;
            Ok(())
        }
    }

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let binding = PluginContextBinding::new();
    let access = Arc::new(PiPluginContext::new(
        PresentationMode::Print,
        binding.clone(),
    ));
    let runtime = PiRuntime::builder()
        .provider(ScriptedProviderPlugin::scripted([]))
        .provider(ApiCatalog)
        .plugin(BlockingShutdownPlugin {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
            calls: Arc::clone(&calls),
        })
        .plugin_context(access as Arc<dyn PluginContext>)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("reasoning"),
            thinking_level: ThinkingLevel::High,
            ..AgentOptions::default()
        })
        .build()
        .unwrap();
    let session = Session::ephemeral(runtime, SessionOptions::default())
        .await
        .unwrap();
    binding.bind(session.clone());
    let weak = session.downgrade();
    let mut observation = session.observe();

    let close1 = tokio::spawn({
        let session = session.clone();
        async move { session.close().await }
    });
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .unwrap();

    // A second concurrent `close()` must serialize behind the first, not fail with Busy
    // and not mark the slot closed while the first is still running `session_shutdown`.
    let mut close2 = Box::pin(session.close());
    assert!(
        poll_fn(|cx| Poll::Ready(close2.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    assert!(!session.is_closed());
    assert!(weak.upgrade().is_some());
    assert!(
        tokio::time::timeout(Duration::from_millis(20), observation.recv())
            .await
            .is_err(),
        "observation stream must stay open while session_shutdown is running"
    );

    release.notify_one();
    tokio::time::timeout(Duration::from_secs(2), close1)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), close2)
        .await
        .unwrap()
        .unwrap();

    assert!(session.is_closed());
    assert!(weak.upgrade().is_none());
    assert_eq!(calls.load(Ordering::Acquire), 1);
    let entries = session.history().load().unwrap().entries;
    assert_eq!(
        entries
            .iter()
            .filter(|record| matches!(
                record.entry.as_ref(),
                SessionEntry::Custom(custom) if custom.custom_type == "shutdown-checkpoint"
            ))
            .count(),
        1
    );
    // Drain the EntryAppended event published during shutdown, then observe final EOF.
    let mut saw_none = false;
    for _ in 0..8 {
        if tokio::time::timeout(Duration::from_secs(2), observation.recv())
            .await
            .unwrap()
            .is_none()
        {
            saw_none = true;
            break;
        }
    }
    assert!(saw_none, "observation stream must terminate after close");
}

#[tokio::test]
async fn cancelled_standalone_close_during_begin_replacement_keeps_session_open() {
    use std::future::{Future, poll_fn};
    use std::sync::atomic::AtomicUsize;
    use std::task::Poll;

    use pi_contract::{
        AgentPluginContext, AgentSettledEvent, Plugin, PluginError, SessionPluginContext,
        SessionShutdownEvent,
    };
    use tokio::sync::Notify;

    struct BlockingSettledPlugin {
        entered_settled: Arc<Notify>,
        release_settled: Arc<Notify>,
        shutdown_calls: Arc<AtomicUsize>,
    }

    #[pi_contract::plugin]
    impl Plugin for BlockingSettledPlugin {
        fn id(&self) -> PluginId {
            PluginId::new("blocking-settled-close-cancel")
        }

        async fn agent_settled(
            &self,
            _context: AgentPluginContext,
            _event: AgentSettledEvent,
        ) -> Result<(), PluginError> {
            self.entered_settled.notify_one();
            self.release_settled.notified().await;
            Ok(())
        }

        async fn session_shutdown(
            &self,
            _context: &SessionPluginContext,
            _event: &SessionShutdownEvent,
        ) -> Result<(), PluginError> {
            self.shutdown_calls.fetch_add(1, Ordering::AcqRel);
            Ok(())
        }
    }

    let entered_settled = Arc::new(Notify::new());
    let release_settled = Arc::new(Notify::new());
    let shutdown_calls = Arc::new(AtomicUsize::new(0));
    let runtime = PiRuntime::builder()
        .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
            "done".into(),
        )]))
        .provider(ApiCatalog)
        .plugin(BlockingSettledPlugin {
            entered_settled: Arc::clone(&entered_settled),
            release_settled: Arc::clone(&release_settled),
            shutdown_calls: Arc::clone(&shutdown_calls),
        })
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("reasoning"),
            thinking_level: ThinkingLevel::High,
            ..AgentOptions::default()
        })
        .build()
        .unwrap();
    let session = Session::ephemeral(runtime, SessionOptions::default())
        .await
        .unwrap();
    let weak = session.downgrade();

    let run = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("work").await }
    });
    tokio::time::timeout(Duration::from_secs(2), entered_settled.notified())
        .await
        .unwrap();

    // Poll `session.close()` once so it enters `begin_replacement()` and awaits `wait_for_idle()`,
    // then cancel it before `current.shutdown()` is ever reached.
    let mut closing = Box::pin(session.close());
    assert!(
        poll_fn(|cx| Poll::Ready(closing.as_mut().poll(cx)))
            .await
            .is_pending()
    );
    drop(closing);

    assert!(!session.is_closed());
    assert!(weak.upgrade().is_some());
    assert_eq!(shutdown_calls.load(Ordering::Acquire), 0);

    release_settled.notify_one();
    tokio::time::timeout(Duration::from_secs(2), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    assert!(!session.is_closed());
    session.close().await.unwrap();
    assert!(session.is_closed());
    assert_eq!(shutdown_calls.load(Ordering::Acquire), 1);
}

#[tokio::test]
async fn managed_session_close_drains_isolated_children_and_is_idempotent() {
    use std::future::{Future, poll_fn};
    use std::sync::atomic::AtomicBool;
    use std::task::Poll;

    use pi_contract::{AgentPluginContext, AgentSettledEvent, Plugin, PluginError};
    use tokio::sync::Notify;

    #[derive(Clone, Default)]
    struct ChildSettledProbe {
        entered: Arc<Notify>,
        release: Arc<Notify>,
        finished: Arc<AtomicBool>,
    }

    #[pi_contract::plugin]
    impl Plugin for ChildSettledProbe {
        fn id(&self) -> PluginId {
            PluginId::new("managed-close-child-probe")
        }

        async fn agent_settled(
            &self,
            _context: AgentPluginContext,
            _event: AgentSettledEvent,
        ) -> Result<(), PluginError> {
            self.entered.notify_one();
            self.release.notified().await;
            self.finished.store(true, Ordering::Release);
            Ok(())
        }
    }

    let probe = ChildSettledProbe::default();
    let manager = SessionManager::new({
        let probe = probe.clone();
        move |request: SessionGenerationRequest| {
            let probe = probe.clone();
            async move {
                let runtime = request
                    .generation_overlay
                    .apply_to(PiRuntime::builder())
                    .provider(ScriptedProviderPlugin::scripted([
                        ScriptedTurn::WaitForAbort,
                    ]))
                    .provider(ApiCatalog)
                    .plugin(probe)
                    .agent_options(AgentOptions {
                        provider_id: ProviderId::new("scripted"),
                        model_id: ModelId::new("reasoning"),
                        thinking_level: ThinkingLevel::High,
                        ..AgentOptions::default()
                    })
                    .build()?;
                Ok::<_, SessionError>(PreparedSessionGeneration::new(
                    runtime,
                    SessionOptions::default(),
                ))
            }
        }
    });

    let session = manager
        .create_session(CreateSessionOptions::ephemeral())
        .await
        .unwrap();
    let child_id = session
        .children()
        .launch(IsolatedSessionRequest::new(CustomMessageContent::Text(
            "background work".into(),
        )))
        .await
        .unwrap();
    let children = session.children();
    let mut wait_child = Box::pin(children.wait(&child_id));
    assert!(
        poll_fn(|cx| Poll::Ready(wait_child.as_mut().poll(cx)))
            .await
            .is_pending()
    );

    let close_task = tokio::spawn({
        let session = session.clone();
        async move { session.close().await }
    });
    tokio::time::timeout(Duration::from_secs(2), probe.entered.notified())
        .await
        .unwrap();
    assert!(!probe.finished.load(Ordering::Acquire));

    probe.release.notify_one();
    tokio::time::timeout(Duration::from_secs(2), close_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    assert!(probe.finished.load(Ordering::Acquire));
    assert!(session.is_closed());
    assert!(manager.sessions().is_empty());
    let outcome = tokio::time::timeout(Duration::from_secs(2), wait_child)
        .await
        .unwrap()
        .unwrap();
    assert!(outcome.is_aborted());

    // Second close on an already-closed managed session is idempotent.
    session.close().await.unwrap();
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn children_restore_reports_standalone_and_dropped_manager_closed() {
    let standalone = Session::ephemeral(scripted_runtime([]), SessionOptions::default())
        .await
        .unwrap();
    assert!(matches!(
        standalone.children().restore("any/locator").await,
        Err(SessionManagerError::Standalone)
    ));
    standalone.close().await.unwrap();

    let (manager, _) = reloadable_manager();
    let managed = manager
        .create_session(CreateSessionOptions::ephemeral())
        .await
        .unwrap();
    drop(manager);
    assert!(matches!(
        managed.children().restore("any/locator").await,
        Err(SessionManagerError::Closed)
    ));
    managed.close().await.unwrap();
    assert!(managed.is_closed());
}

#[tokio::test]
async fn session_detach_active_tools_immediately_drains_queued_steering() {
    use async_trait::async_trait;
    use pi_contract::{Plugin, RegisterContext, Tool, ToolContext, ToolError, ToolUpdateSink};
    use pi_core::{ToolCall, ToolCallId, ToolExecutionMode, ToolResult, ToolSpec};
    use serde_json::value::RawValue;
    use tokio::sync::Notify;

    struct BlockingDetachTool {
        entered: Arc<Notify>,
    }

    #[async_trait]
    impl Tool for BlockingDetachTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                output_schema: None,
                constrained_sampling: None,
                name: "watch_ci".into(),
                label: "watch_ci".into(),
                description: "blocking watch".into(),
                parameters: pi_test_support::raw_json(r#"{"type":"object","properties":{}}"#),
                execution_mode: ToolExecutionMode::Parallel,
                prompt_snippet: None,
                prompt_guidelines: Vec::new(),
            }
        }

        async fn execute(
            &self,
            context: ToolContext,
            _id: ToolCallId,
            _input: Arc<RawValue>,
            _updates: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            self.entered.notify_waiters();
            tokio::select! {
                () = context.detach_signal().wait() => {
                    context.detach_signal().acknowledge_detached();
                    Ok(ToolResult::text("detached as bg-1"))
                }
                () = context.signal().wait() => Err(ToolError::Aborted),
            }
        }
    }

    struct WatchPlugin(Arc<Notify>);

    #[pi_contract::plugin]
    impl Plugin for WatchPlugin {
        fn id(&self) -> PluginId {
            PluginId::new("watch-ci-test")
        }

        fn register(&self, context: &mut RegisterContext<'_>) -> pi_contract::Result<()> {
            context.register_tool(Arc::new(BlockingDetachTool {
                entered: Arc::clone(&self.0),
            }))
        }
    }

    let entered = Arc::new(Notify::new());
    let runtime = PiRuntime::builder()
        .provider(ScriptedProviderPlugin::scripted([
            ScriptedTurn::ToolCalls(vec![ToolCall::new(
                "call-1",
                "watch_ci",
                pi_test_support::raw_json("{}"),
            )]),
            ScriptedTurn::Text("目前 CI 正在跑".into()),
        ]))
        .provider(ApiCatalog)
        .plugin(WatchPlugin(Arc::clone(&entered)))
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("reasoning"),
            thinking_level: ThinkingLevel::High,
            active_tools: vec!["watch_ci".into()],
            ..AgentOptions::default()
        })
        .build()
        .unwrap();
    let session = Session::ephemeral(runtime, SessionOptions::default())
        .await
        .unwrap();
    assert!(!session.detach_active_tools());

    let run = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("监控他").await }
    });
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .expect("watch_ci starts");
    session.steer("进度如何了").await.unwrap();
    assert!(session.detach_active_tools());

    let outcome = tokio::time::timeout(Duration::from_secs(2), run)
        .await
        .expect("prompt settles promptly after detach")
        .unwrap()
        .unwrap();
    let pi_session::PromptOutcome::Agent(agent_outcome) = outcome else {
        panic!("expected agent outcome");
    };
    let tool_results = agent_outcome
        .final_context
        .messages
        .iter()
        .filter(|m| matches!(m, pi_core::Message::ToolResult(_)))
        .count();
    assert_eq!(tool_results, 1, "zero dangling tool calls");
    let saw_steer = agent_outcome.final_context.messages.iter().any(|m| {
        matches!(
            m,
            pi_core::Message::User(u)
                if u.content.iter().any(|b| matches!(b, pi_core::ContentBlock::Text(t) if t.text == "进度如何了"))
        )
    });
    assert!(saw_steer, "queued steering must be drained after detach");
    let persisted_messages = session
        .history()
        .load()
        .unwrap()
        .entries
        .iter()
        .filter(|r| matches!(r.entry.as_ref(), SessionEntry::Message(_)))
        .count();
    assert!(persisted_messages >= 4);
    session.close().await.unwrap();
}
