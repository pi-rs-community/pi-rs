use std::future::{Future, poll_fn};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::Poll;
use std::time::Duration;

use pi_agent::AgentOptions;
use pi_contract::{
    AgentPluginContext, AgentSettledEvent, BeforeAgentStartEvent, BeforeAgentStartPatch,
    IsolatedSessionRequest, Plugin, PluginError,
};
use pi_core::{CustomMessageContent, ModelId, PluginId, ProviderId};
use pi_runtime::PiRuntime;
use pi_session::{
    InMemorySessionRepository, PreparedSessionGeneration, RepositorySessionFactory, Session,
    SessionGenerationRequest, SessionManager, SessionOptions,
};
use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn};
use tokio::sync::Notify;

#[derive(Clone, Default)]
struct LifecycleProbe {
    panic_on_start: bool,
    started: Arc<Notify>,
    settled: Arc<Notify>,
    settled_count: Arc<AtomicUsize>,
    release_settled: Arc<Notify>,
    settled_dropped: Arc<Notify>,
    finished: Arc<AtomicBool>,
}

struct NotifyOnDrop(Arc<Notify>);

impl Drop for NotifyOnDrop {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

#[derive(Clone)]
struct PrepareGate {
    started: Arc<AtomicUsize>,
    both_started: Arc<Notify>,
    release: Arc<Notify>,
}

#[derive(Clone, Default)]
struct PanickingProviderPlugin;

struct PanickingProvider;

#[async_trait::async_trait]
impl pi_provider_core::Provider for PanickingProvider {
    fn id(&self) -> ProviderId {
        ProviderId::new("scripted")
    }

    async fn stream(
        &self,
        _request: pi_provider_core::ProviderRequest,
        _context: pi_provider_core::ProviderCallContext,
        _signal: pi_core::AbortSignal,
    ) -> Result<pi_provider_core::ProviderStream, pi_contract::ProviderError> {
        panic!("isolated prompt panic fixture");
    }
}

#[pi_provider_core::provider_plugin]
impl pi_provider_core::ProviderPlugin for PanickingProviderPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("panicking-provider")
    }

    fn register(
        &self,
        context: &mut pi_provider_core::ProviderRegisterContext<'_>,
    ) -> pi_contract::Result<()> {
        context.register_provider(Arc::new(PanickingProvider))?;
        context.register_model(pi_core::ModelSpec::new(
            "scripted", "test", "Test", "scripted",
        ))
    }
}

#[pi_contract::plugin]
impl Plugin for LifecycleProbe {
    fn id(&self) -> PluginId {
        PluginId::new("isolated-lifecycle-probe")
    }

    async fn before_agent_start(
        &self,
        _context: AgentPluginContext,
        _event: BeforeAgentStartEvent,
    ) -> Result<BeforeAgentStartPatch, PluginError> {
        self.started.notify_one();
        Ok(BeforeAgentStartPatch::default())
    }

    async fn agent_settled(
        &self,
        _context: AgentPluginContext,
        _event: AgentSettledEvent,
    ) -> Result<(), PluginError> {
        let _dropped = NotifyOnDrop(Arc::clone(&self.settled_dropped));
        self.settled_count.fetch_add(1, Ordering::SeqCst);
        self.settled.notify_one();
        self.release_settled.notified().await;
        self.finished.store(true, Ordering::SeqCst);
        Ok(())
    }
}

fn manager(probe: LifecycleProbe) -> SessionManager {
    manager_with_prepare_gate(probe, None)
}

fn manager_with_prepare_gate(
    probe: LifecycleProbe,
    prepare_gate: Option<PrepareGate>,
) -> SessionManager {
    SessionManager::new(RepositorySessionFactory::new(
        InMemorySessionRepository::new(),
        move |request: SessionGenerationRequest| {
            let probe = probe.clone();
            let prepare_gate = prepare_gate.clone();
            async move {
                if request
                    .storage_key
                    .as_deref()
                    .is_some_and(|key| key.contains("/isolated/"))
                    && let Some(gate) = prepare_gate
                {
                    if gate.started.fetch_add(1, Ordering::SeqCst) + 1 == 2 {
                        gate.both_started.notify_one();
                    }
                    gate.release.notified().await;
                }
                let mut builder = request.generation_overlay.apply_to(PiRuntime::builder());
                if probe.panic_on_start {
                    builder = builder.provider(PanickingProviderPlugin);
                } else {
                    builder = builder.provider(ScriptedProviderPlugin::scripted([
                        ScriptedTurn::WaitForAbort,
                    ]));
                }
                let runtime = builder
                    .plugin(probe)
                    .agent_options(AgentOptions {
                        provider_id: ProviderId::new("scripted"),
                        model_id: ModelId::new("test"),
                        ..AgentOptions::default()
                    })
                    .build()?;
                Ok(PreparedSessionGeneration::new(
                    runtime,
                    SessionOptions::default(),
                ))
            }
        },
    ))
}

fn request() -> IsolatedSessionRequest {
    IsolatedSessionRequest::new(CustomMessageContent::Text("isolated lifecycle test".into()))
}

async fn bounded<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(2), future)
        .await
        .expect("isolated lifecycle must settle")
}

async fn owner(manager: &SessionManager) -> Session {
    manager
        .create_session(
            pi_session::CreateSessionOptions::repository().session_id(Some("owner".to_string())),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn parallel_isolated_launches_prepare_concurrently() {
    let gate = PrepareGate {
        started: Arc::new(AtomicUsize::new(0)),
        both_started: Arc::new(Notify::new()),
        release: Arc::new(Notify::new()),
    };
    let probe = LifecycleProbe::default();
    let manager = manager_with_prepare_gate(probe.clone(), Some(gate.clone()));
    let owner = owner(&manager).await;
    let first = tokio::spawn({
        let owner = owner.clone();
        async move { owner.children().launch(request()).await }
    });
    let second = tokio::spawn({
        let owner = owner.clone();
        async move { owner.children().launch(request()).await }
    });

    tokio::time::timeout(Duration::from_secs(2), gate.both_started.notified())
        .await
        .unwrap_or_else(|_| {
            panic!(
                "parallel prepares did not overlap; started={}",
                gate.started.load(Ordering::SeqCst)
            )
        });
    gate.release.notify_waiters();
    let first = bounded(first).await.unwrap().unwrap();
    let second = bounded(second).await.unwrap().unwrap();
    for id in [&first, &second] {
        owner.children().abort(id).unwrap();
    }
    bounded(async {
        while probe.settled_count.load(Ordering::SeqCst) != 2 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    probe.release_settled.notify_waiters();
    for id in [&first, &second] {
        assert!(
            bounded(owner.children().wait(id))
                .await
                .unwrap()
                .is_aborted()
        );
    }
    bounded(manager.shutdown()).await.unwrap();
}

#[tokio::test]
async fn isolated_prompt_panic_publishes_a_repeatable_terminal_failure() {
    let manager = manager(LifecycleProbe {
        panic_on_start: true,
        ..LifecycleProbe::default()
    });
    let owner = owner(&manager).await;
    let id = bounded(owner.children().launch(request())).await.unwrap();
    let first = bounded(owner.children().wait(&id)).await.unwrap_err();
    let second = bounded(owner.children().wait(&id)).await.unwrap_err();
    assert!(
        first.to_string().contains("isolated session turn panicked"),
        "{first}"
    );
    assert!(first.to_string().contains("isolated prompt panic fixture"));
    assert_eq!(first.to_string(), second.to_string());
    bounded(manager.shutdown()).await.unwrap();
}

#[tokio::test]
async fn cancelled_isolated_launch_drains_the_started_prompt_before_finishing() {
    let probe = LifecycleProbe::default();
    let manager = manager(probe.clone());
    let owner = owner(&manager).await;
    let children = owner.children();
    let mut launch = Box::pin(children.launch(request()));
    // Advance launch through async child-journal creation until `begin_launch`
    // has spawned the child prompt and suspended at `wait_until_live`, while
    // keeping `launch` pending (still holding its `LaunchGuard`) even after
    // the child prompt starts.
    let child = bounded(async {
        loop {
            poll_fn(|context| {
                assert!(launch.as_mut().poll(context).is_pending());
                Poll::Ready(())
            })
            .await;
            if let Some(child) = manager
                .sessions()
                .into_iter()
                .find(|session| session.id() != owner.id())
                && child.history().load().unwrap().entries.iter().any(|entry| {
                    matches!(
                        entry.entry.as_ref(),
                        pi_session::SessionEntry::Custom(custom)
                            if custom.custom_type == pi_session::ISOLATED_ORIGIN_TYPE
                    )
                })
            {
                break child;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    bounded(probe.started.notified()).await;
    drop(launch);
    bounded(probe.settled.notified()).await;
    assert!(!probe.finished.load(Ordering::SeqCst));
    probe.release_settled.notify_one();
    bounded(manager.shutdown()).await.unwrap();
    assert!(probe.finished.load(Ordering::SeqCst));
    assert!(!child.snapshot().agent.is_running);
    assert!(child.is_closed());
}

#[tokio::test]
async fn isolated_abort_waits_for_prompt_cleanup_and_preserves_the_terminal_outcome() {
    let probe = LifecycleProbe::default();
    let manager = manager(probe.clone());
    let owner = owner(&manager).await;
    let id = bounded(owner.children().launch(request())).await.unwrap();
    owner.children().abort(&id).unwrap();
    bounded(probe.settled.notified()).await;
    let children = owner.children();
    let mut wait = Box::pin(children.wait(&id));
    poll_fn(|context| {
        assert!(wait.as_mut().poll(context).is_pending());
        Poll::Ready(())
    })
    .await;
    probe.release_settled.notify_one();
    assert!(bounded(wait).await.unwrap().is_aborted());
    assert!(probe.finished.load(Ordering::SeqCst));
    assert!(
        bounded(owner.children().wait(&id))
            .await
            .unwrap()
            .is_aborted()
    );
    bounded(manager.shutdown()).await.unwrap();
}

#[tokio::test]
async fn isolated_shutdown_drains_cleanup_before_returning() {
    let probe = LifecycleProbe::default();
    let manager = manager(probe.clone());
    let owner = owner(&manager).await;
    let id = bounded(owner.children().launch(request())).await.unwrap();
    let observation = owner.children().observe(&id).unwrap();
    let mut shutdown = Box::pin(manager.shutdown());
    tokio::select! {
        biased;
        result = &mut shutdown => panic!("shutdown skipped active prompt: {result:?}"),
        () = bounded(probe.settled.notified()) => {}
    }
    assert!(!probe.finished.load(Ordering::SeqCst));
    probe.release_settled.notify_one();
    bounded(shutdown).await.unwrap();
    assert!(probe.finished.load(Ordering::SeqCst));
    assert!(!observation.snapshot().agent.is_running);
    assert!(manager.sessions().is_empty());
}

#[tokio::test]
async fn isolated_shutdown_signals_every_child_before_draining_any_prompt() {
    let probe = LifecycleProbe::default();
    let manager = manager(probe.clone());
    let owner = owner(&manager).await;
    let first = bounded(owner.children().launch(request())).await.unwrap();
    let second = bounded(owner.children().launch(request())).await.unwrap();
    let mut shutdown = Box::pin(manager.shutdown());
    tokio::select! {
        biased;
        result = &mut shutdown => panic!("shutdown skipped active prompts: {result:?}"),
        () = bounded(async {
            while probe.settled_count.load(Ordering::SeqCst) != 2 {
                tokio::task::yield_now().await;
            }
        }) => {}
    }
    probe.release_settled.notify_waiters();
    bounded(shutdown).await.unwrap();
    for id in [first, second] {
        assert!(
            bounded(owner.children().wait(&id))
                .await
                .unwrap()
                .is_aborted()
        );
    }
}

#[tokio::test]
async fn cancelled_isolated_shutdown_retains_the_task_for_a_second_drain() {
    let probe = LifecycleProbe::default();
    let manager = manager(probe.clone());
    let owner = owner(&manager).await;
    let id = bounded(owner.children().launch(request())).await.unwrap();
    let mut shutdown = Box::pin(manager.shutdown());
    tokio::select! {
        biased;
        result = &mut shutdown => panic!("shutdown skipped active prompt: {result:?}"),
        () = bounded(probe.settled.notified()) => {}
    }
    drop(shutdown);
    let mut retry = Box::pin(manager.shutdown());
    poll_fn(|context| {
        assert!(retry.as_mut().poll(context).is_pending());
        Poll::Ready(())
    })
    .await;
    probe.release_settled.notify_one();
    bounded(retry).await.unwrap();
    assert!(probe.finished.load(Ordering::SeqCst));
    assert!(
        bounded(owner.children().wait(&id))
            .await
            .unwrap()
            .is_aborted()
    );
    assert!(manager.sessions().is_empty());
}

#[tokio::test]
async fn closing_an_isolated_owner_drains_prompt_cleanup() {
    let probe = LifecycleProbe::default();
    let manager = manager(probe.clone());
    let owner = owner(&manager).await;
    let id = bounded(owner.children().launch(request())).await.unwrap();
    let children = owner.children();
    let mut wait = Box::pin(children.wait(&id));
    poll_fn(|context| {
        assert!(wait.as_mut().poll(context).is_pending());
        Poll::Ready(())
    })
    .await;
    let mut close = Box::pin(manager.close_session(&owner));
    tokio::select! {
        biased;
        result = &mut close => panic!("close skipped active prompt: {result:?}"),
        () = bounded(probe.settled.notified()) => {}
    }
    // Losing the close waiter must not cancel the admitted close transaction.
    // The detached transaction still drains the child before removing the tree.
    drop(close);
    probe.release_settled.notify_one();
    bounded(async {
        while !probe.finished.load(Ordering::SeqCst) || !manager.sessions().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(bounded(wait).await.unwrap().is_aborted());
    assert!(manager.sessions().is_empty());
    bounded(manager.shutdown()).await.unwrap();
}

#[tokio::test]
async fn dropping_the_isolated_manager_cancels_rather_than_detaches_tasks() {
    let probe = LifecycleProbe::default();
    let manager = manager(probe.clone());
    let owner = owner(&manager).await;
    let id = bounded(owner.children().launch(request())).await.unwrap();
    owner.children().abort(&id).unwrap();
    bounded(probe.settled.notified()).await;
    let children = owner.children();
    let mut wait = Box::pin(children.wait(&id));
    poll_fn(|context| {
        assert!(wait.as_mut().poll(context).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(manager);
    bounded(probe.settled_dropped.notified()).await;
    assert!(!probe.finished.load(Ordering::SeqCst));
    assert!(bounded(wait).await.is_err());
}

#[tokio::test]
async fn isolated_launch_succeeds_when_child_generation_becomes_stale_before_first_turn() {
    let revision = Arc::new(AtomicUsize::new(0));
    let child_builds = Arc::new(AtomicUsize::new(0));
    let probe = LifecycleProbe::default();
    let manager = {
        let revision = Arc::clone(&revision);
        let child_builds = Arc::clone(&child_builds);
        let probe = probe.clone();
        SessionManager::new(RepositorySessionFactory::new(
            InMemorySessionRepository::new(),
            move |request: SessionGenerationRequest| {
                let revision = Arc::clone(&revision);
                let child_builds = Arc::clone(&child_builds);
                let probe = probe.clone();
                async move {
                    let is_isolated = request
                        .storage_key
                        .as_deref()
                        .is_some_and(|key| key.contains("/isolated/"));
                    let baseline = revision.load(Ordering::SeqCst);
                    if is_isolated && child_builds.fetch_add(1, Ordering::SeqCst) == 0 {
                        // Simulate background MCP readiness advancing between child
                        // generation preparation and its first prompt admission.
                        revision.store(baseline + 1, Ordering::SeqCst);
                    }
                    let runtime = request
                        .generation_overlay
                        .apply_to(PiRuntime::builder())
                        .provider(ScriptedProviderPlugin::scripted([
                            ScriptedTurn::WaitForAbort,
                        ]))
                        .plugin(probe)
                        .agent_options(AgentOptions {
                            provider_id: ProviderId::new("scripted"),
                            model_id: ModelId::new("test"),
                            ..AgentOptions::default()
                        })
                        .build()?;
                    let mut options = SessionOptions::default();
                    if is_isolated {
                        let revision = Arc::clone(&revision);
                        options = options.generation_freshness(Arc::new(move || {
                            Ok(revision.load(Ordering::SeqCst) != baseline)
                        }));
                    }
                    Ok(PreparedSessionGeneration::new(runtime, options))
                }
            },
        ))
    };

    let owner = owner(&manager).await;
    let id = bounded(owner.children().launch(request())).await.unwrap();
    assert_eq!(child_builds.load(Ordering::SeqCst), 2);

    owner.children().abort(&id).unwrap();
    bounded(probe.settled.notified()).await;
    probe.release_settled.notify_one();
    assert!(
        bounded(owner.children().wait(&id))
            .await
            .unwrap()
            .is_aborted()
    );
    bounded(manager.shutdown()).await.unwrap();
}

#[tokio::test]
async fn isolated_follow_up_tracks_generation_refresh_before_turn_admission() {
    let revision = Arc::new(AtomicUsize::new(0));
    let child_builds = Arc::new(AtomicUsize::new(0));
    let probe = LifecycleProbe::default();
    let manager = {
        let revision = Arc::clone(&revision);
        let child_builds = Arc::clone(&child_builds);
        let probe = probe.clone();
        SessionManager::new(RepositorySessionFactory::new(
            InMemorySessionRepository::new(),
            move |request: SessionGenerationRequest| {
                let revision = Arc::clone(&revision);
                let child_builds = Arc::clone(&child_builds);
                let probe = probe.clone();
                async move {
                    let is_isolated = request
                        .storage_key
                        .as_deref()
                        .is_some_and(|key| key.contains("/isolated/"));
                    let baseline = revision.load(Ordering::SeqCst);
                    let build_index = if is_isolated {
                        child_builds.fetch_add(1, Ordering::SeqCst)
                    } else {
                        0
                    };
                    let turn = if build_index == 0 {
                        ScriptedTurn::Text("first turn complete".into())
                    } else {
                        ScriptedTurn::WaitForAbort
                    };
                    let runtime = request
                        .generation_overlay
                        .apply_to(PiRuntime::builder())
                        .provider(ScriptedProviderPlugin::scripted([turn]))
                        .plugin(probe)
                        .agent_options(AgentOptions {
                            provider_id: ProviderId::new("scripted"),
                            model_id: ModelId::new("test"),
                            ..AgentOptions::default()
                        })
                        .build()?;
                    let mut options = SessionOptions::default();
                    if is_isolated {
                        let revision = Arc::clone(&revision);
                        options = options.generation_freshness(Arc::new(move || {
                            Ok(revision.load(Ordering::SeqCst) != baseline)
                        }));
                    }
                    Ok(PreparedSessionGeneration::new(runtime, options))
                }
            },
        ))
    };

    let owner = owner(&manager).await;
    let id = bounded(owner.children().launch(request())).await.unwrap();
    bounded(probe.settled.notified()).await;
    probe.release_settled.notify_one();
    let first = bounded(owner.children().wait(&id)).await.unwrap();
    assert!(!first.is_aborted());
    assert_eq!(child_builds.load(Ordering::SeqCst), 1);

    revision.store(1, Ordering::SeqCst);
    let receipt = bounded(owner.children().follow_up(
        &id,
        CustomMessageContent::Text("second turn after refresh".into()),
    ))
    .await
    .unwrap();
    assert!(receipt.started);
    assert_eq!(child_builds.load(Ordering::SeqCst), 2);

    owner.children().abort_turn(&id, &receipt.turn_id).unwrap();
    bounded(probe.settled.notified()).await;
    probe.release_settled.notify_one();
    bounded(manager.shutdown()).await.unwrap();
    assert_eq!(probe.settled_count.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn activity_publish_and_clear_update_snapshot_and_broadcast_events() {
    use pi_contract::{
        ActivityId, ActivitySnapshot, ActivityStatus, PluginContext, PresentationMode,
    };
    use pi_session::{AgentSessionEvent, PiPluginContext, PluginContextBinding};

    let binding = PluginContextBinding::new();
    let manager = SessionManager::new(RepositorySessionFactory::new(
        InMemorySessionRepository::new(),
        {
            let binding = binding.clone();
            move |request: SessionGenerationRequest| {
                let binding = binding.clone();
                async move {
                    let plugin_context =
                        Arc::new(PiPluginContext::new(PresentationMode::Tui, binding));
                    let context_access: Arc<dyn PluginContext> = plugin_context.clone();
                    let runtime = request
                        .generation_overlay
                        .apply_to(PiRuntime::builder())
                        .plugin_context(context_access)
                        .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
                            "ok".into(),
                        )]))
                        .agent_options(AgentOptions {
                            provider_id: ProviderId::new("scripted"),
                            model_id: ModelId::new("test"),
                            ..AgentOptions::default()
                        })
                        .build()?;
                    Ok(
                        PreparedSessionGeneration::new(runtime, SessionOptions::default())
                            .bind_plugin_context(plugin_context),
                    )
                }
            }
        },
    ));
    let owner = owner(&manager).await;
    binding.bind(owner.clone());
    let mut subscription = owner.subscribe_run();

    let id = ActivityId::new("act-1");
    let activity = ActivitySnapshot {
        id: id.clone(),
        parent_id: None,
        linked_tool_call_id: None,
        kind: "subagent".to_string(),
        status: ActivityStatus::Running,
        status_bar_label: Some("scout: read".to_string()),
        status_bar_compact_label: Some("scout".to_string()),
        started_at_ms: Some(1_000),
        updated_at_ms: Some(1_500),
        detail: None,
    };
    let plugin_session =
        pi_contract::ContextParts::new(owner.plugin_context(pi_contract::PluginContextScope::Base))
            .session;
    plugin_session.publish_activity(activity.clone()).unwrap();
    assert_eq!(owner.snapshot().activities, vec![activity.clone()]);

    let updated = bounded(subscription.events.recv()).await.unwrap();
    assert!(matches!(
        updated.event,
        AgentSessionEvent::ActivityUpdated { activity: ref got } if got == &activity
    ));

    plugin_session.clear_activity(id.clone()).unwrap();
    assert!(owner.snapshot().activities.is_empty());

    let removed = bounded(subscription.events.recv()).await.unwrap();
    assert!(matches!(
        removed.event,
        AgentSessionEvent::ActivityRemoved { id: ref got } if got == &id
    ));

    bounded(manager.shutdown()).await.unwrap();
}

#[tokio::test]
async fn isolated_session_suspends_at_tool_safepoint_and_resumes_in_place() {
    use pi_contract::{
        IsolatedSessionStop, Plugin, RegisterContext, Tool, ToolContext, ToolError, ToolUpdateSink,
    };
    use pi_core::{SuspendReason, ToolCall, ToolCallId, ToolResult, ToolSpec};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    struct GateTool {
        entered: Arc<Notify>,
        release: Arc<Notify>,
        executions: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl Tool for GateTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                output_schema: None,
                constrained_sampling: None,
                name: "gate_work".into(),
                label: "gate_work".into(),
                description: "blocks until released".into(),
                parameters: pi_core::json::parse_raw_value(br#"{"type":"object","properties":{}}"#)
                    .unwrap(),
                execution_mode: pi_core::ToolExecutionMode::Sequential,
                prompt_snippet: None,
                prompt_guidelines: Vec::new(),
            }
        }

        async fn execute(
            &self,
            context: ToolContext,
            _call_id: ToolCallId,
            _args: Arc<serde_json::value::RawValue>,
            _updates: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            self.entered.notify_one();
            self.release.notified().await;
            assert!(
                !context.signal().is_aborted(),
                "cooperative suspend must not abort in-flight tools"
            );
            self.executions.fetch_add(1, Ordering::SeqCst);
            Ok(ToolResult::text("step-1-complete"))
        }
    }

    struct GatePlugin(Arc<GateTool>);

    #[pi_contract::plugin]
    impl Plugin for GatePlugin {
        fn id(&self) -> pi_core::PluginId {
            pi_core::PluginId::new("gate-tool-plugin")
        }

        fn register(&self, context: &mut RegisterContext<'_>) -> pi_contract::Result<()> {
            context.register_tool(self.0.clone())
        }
    }

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let executions = Arc::new(AtomicUsize::new(0));
    let tool = Arc::new(GateTool {
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
        executions: Arc::clone(&executions),
    });

    let manager = SessionManager::new(RepositorySessionFactory::new(
        InMemorySessionRepository::new(),
        {
            let tool = Arc::clone(&tool);
            move |request: SessionGenerationRequest| {
                let tool = Arc::clone(&tool);
                async move {
                    let runtime = request
                        .generation_overlay
                        .apply_to(PiRuntime::builder())
                        .plugin(GatePlugin(tool))
                        .provider(ScriptedProviderPlugin::scripted([
                            ScriptedTurn::ToolCalls(vec![ToolCall::new(
                                "tc-1",
                                "gate_work",
                                pi_core::json::parse_raw_value(b"{}").unwrap(),
                            )]),
                            ScriptedTurn::Text("resumed-final-answer".into()),
                        ]))
                        .agent_options(AgentOptions {
                            provider_id: ProviderId::new("scripted"),
                            model_id: ModelId::new("test"),
                            active_tools: vec!["gate_work".into()],
                            ..AgentOptions::default()
                        })
                        .build()?;
                    Ok(PreparedSessionGeneration::new(
                        runtime,
                        SessionOptions::default(),
                    ))
                }
            }
        },
    ));

    let owner = owner(&manager).await;
    let isolated_id = bounded(owner.children().launch(IsolatedSessionRequest::new(
        CustomMessageContent::Text("start work".into()),
    )))
    .await
    .unwrap();

    // Wait until the child is executing its tool, then request safepoint suspension.
    bounded(entered.notified()).await;
    let reason = SuspendReason::user_paused("Paused by parent").with_suspend_id("susp-iso-1");
    owner
        .children()
        .suspend(&isolated_id, reason.clone())
        .unwrap();
    release.notify_one();

    let paused = bounded(owner.children().wait(&isolated_id)).await.unwrap();
    assert_eq!(
        paused.stop,
        IsolatedSessionStop::Suspended {
            reason: reason.clone(),
        }
    );
    assert!(paused.is_suspended());
    assert!(!paused.is_aborted());
    assert_eq!(executions.load(Ordering::SeqCst), 1);

    // Resume the exact same child session in place (no new user message required).
    let receipt = bounded(owner.children().continue_suspended(&isolated_id))
        .await
        .unwrap();
    assert!(receipt.started);
    let resumed = bounded(owner.children().wait_turn(&isolated_id, &receipt.turn_id))
        .await
        .unwrap();
    assert_eq!(resumed.stop, IsolatedSessionStop::Completed);
    let final_text = resumed.messages.iter().rev().find_map(|m| match m {
        pi_core::Message::Assistant(a) => a.content.iter().find_map(|b| match b {
            pi_core::ContentBlock::Text(t) => Some(t.text.as_str()),
            _ => None,
        }),
        _ => None,
    });
    assert_eq!(final_text, Some("resumed-final-answer"));

    bounded(manager.shutdown()).await.unwrap();
}

#[tokio::test]
async fn owner_stop_invalidates_preparing_grandchild_of_idle_child() {
    let preparing = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let manager = SessionManager::new(RepositorySessionFactory::new(
        InMemorySessionRepository::new(),
        {
            let preparing = Arc::clone(&preparing);
            let release = Arc::clone(&release);
            move |request: SessionGenerationRequest| {
                let preparing = Arc::clone(&preparing);
                let release = Arc::clone(&release);
                async move {
                    if request.storage_key.as_deref().is_some_and(|key| {
                        key.split('/').filter(|part| *part == "isolated").count() == 2
                    }) {
                        preparing.notify_one();
                        release.notified().await;
                    }
                    let runtime = request
                        .generation_overlay
                        .apply_to(PiRuntime::builder())
                        .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
                            "done".into(),
                        )]))
                        .agent_options(AgentOptions {
                            provider_id: ProviderId::new("scripted"),
                            model_id: ModelId::new("test"),
                            ..AgentOptions::default()
                        })
                        .build()?;
                    Ok(PreparedSessionGeneration::new(
                        runtime,
                        SessionOptions::default(),
                    ))
                }
            }
        },
    ));
    let root = owner(&manager).await;
    let child_id = bounded(root.children().launch(request())).await.unwrap();
    bounded(root.children().wait(&child_id)).await.unwrap();
    let child = manager
        .sessions()
        .into_iter()
        .find(|session| session.id() != root.id())
        .unwrap();
    let launch = tokio::spawn({
        let child = child.clone();
        async move { child.children().launch(request()).await }
    });
    bounded(preparing.notified()).await;
    root.abort();
    release.notify_one();
    assert!(matches!(
        bounded(launch).await.unwrap(),
        Err(pi_session::SessionManagerError::Session(
            pi_session::SessionError::Cancelled(_)
        ))
    ));

    release.notify_one();
    let next = bounded(child.children().launch(request())).await.unwrap();
    assert!(
        !bounded(child.children().wait(&next))
            .await
            .unwrap()
            .is_aborted()
    );
    bounded(manager.shutdown()).await.unwrap();
}

#[tokio::test]
async fn owner_abort_cascades_to_active_isolated_children_and_grandchildren() {
    let manager = SessionManager::new(RepositorySessionFactory::new(
        InMemorySessionRepository::new(),
        |request: SessionGenerationRequest| async move {
            let runtime = request
                .generation_overlay
                .apply_to(PiRuntime::builder())
                .provider(ScriptedProviderPlugin::scripted([
                    ScriptedTurn::WaitForAbort,
                ]))
                .agent_options(AgentOptions {
                    provider_id: ProviderId::new("scripted"),
                    model_id: ModelId::new("test"),
                    ..AgentOptions::default()
                })
                .build()?;
            Ok(PreparedSessionGeneration::new(
                runtime,
                SessionOptions::default(),
            ))
        },
    ));
    let root = owner(&manager).await;
    let child_id = bounded(root.children().launch(request())).await.unwrap();
    let child_session = manager
        .sessions()
        .into_iter()
        .find(|session| session.id() != root.id())
        .expect("launched child session");
    let grandchild_id = bounded(child_session.children().launch(request()))
        .await
        .unwrap();

    let root_turn = tokio::spawn({
        let root = root.clone();
        async move { root.prompt("hold parent turn").await }
    });
    bounded(async {
        while !root.snapshot().agent.is_running {
            tokio::task::yield_now().await;
        }
    })
    .await;

    bounded(root.abort_and_wait()).await;
    bounded(root_turn).await.unwrap().unwrap();

    let child_outcome = bounded(root.children().wait(&child_id)).await.unwrap();
    let grandchild_outcome = bounded(child_session.children().wait(&grandchild_id))
        .await
        .unwrap();
    assert!(child_outcome.is_aborted());
    assert!(grandchild_outcome.is_aborted());
    assert!(!root.snapshot().agent.is_running);
    assert!(!child_session.snapshot().agent.is_running);

    bounded(manager.shutdown()).await.unwrap();
}
