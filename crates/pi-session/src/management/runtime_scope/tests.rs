//! Live ownership identity is independent of persisted paths and executable generations.
use std::collections::HashSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use pi_agent::AgentOptions;
use pi_core::{Message, ModelId, ProviderId, UserMessage};
use pi_runtime::PiRuntime;
use pi_session::{
    CreateSessionOptions, ForkPosition, InMemorySessionRepository, LiveRuntimeScopeId,
    PreparedSessionGeneration, RepositorySessionFactory, SessionError, SessionGenerationFactory,
    SessionGenerationRequest, SessionHeader, SessionManager, SessionOptions, SessionRepository,
    SessionStartReason, SessionStore,
};
use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn};
use tokio::sync::Notify;

#[derive(Clone, Debug)]
struct Request {
    scope: LiveRuntimeScopeId,
    storage_key: Option<String>,
    reason: SessionStartReason,
}

#[derive(Default)]
struct Factory {
    requests: Mutex<Vec<Request>>,
    revision: Arc<AtomicUsize>,
    failure: AtomicUsize,
    gate: Mutex<Option<Arc<Gate>>>,
}

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}

impl Factory {
    fn manager(self: &Arc<Self>, repo: &InMemorySessionRepository) -> SessionManager {
        // Multiple managers deliberately forward into the very same factory,
        // rather than relying on independent state in factory clones.
        let factory = self.clone();
        SessionManager::new(RepositorySessionFactory::new(
            repo.clone(),
            move |request: SessionGenerationRequest| {
                let factory = factory.clone();
                async move { factory.prepare_generation(request).await }
            },
        ))
    }

    fn requests(&self) -> Vec<Request> {
        self.requests.lock().unwrap().clone()
    }

    fn last_scope(&self) -> LiveRuntimeScopeId {
        self.requests.lock().unwrap().last().unwrap().scope
    }
}

#[async_trait]
impl SessionGenerationFactory for Factory {
    async fn prepare_generation(
        &self,
        request: SessionGenerationRequest,
    ) -> Result<PreparedSessionGeneration, SessionError> {
        self.requests.lock().unwrap().push(Request {
            scope: request.runtime_scope,
            storage_key: request.storage_key,
            reason: request.reason,
        });
        let gate = self.gate.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.entered.notify_one();
            gate.release.notified().await;
        }
        let failure = self.failure.load(Ordering::Acquire);
        if failure == 1 {
            return Err(SessionError::Runtime(
                "scope fixture rejected candidate".into(),
            ));
        }
        let runtime = PiRuntime::builder()
            .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
                "scope fixture response".into(),
            )]))
            .agent_options(AgentOptions {
                provider_id: ProviderId::new("scripted"),
                model_id: ModelId::new("test"),
                ..AgentOptions::default()
            })
            .build()?;
        let revision = self.revision.clone();
        let baseline = revision.load(Ordering::Acquire);
        let mut options = SessionOptions::default().generation_freshness(Arc::new(move || {
            Ok(revision.load(Ordering::Acquire) != baseline)
        }));
        if failure == 2 {
            // Return a complete candidate which fails the slot's later validation.
            options
                .header_wire_fields
                .insert("id".into(), crate::test_raw_json(serde_json::json!("bad")));
            options = options.initial_model(
                crate::InitialModelRequest::default()
                    .requested("missing-provider", "missing-model"),
            );
        }
        Ok(PreparedSessionGeneration::new(runtime, options))
    }
}

#[test]
fn runtime_scope_allocation_is_unique_under_concurrency() {
    let scopes = std::thread::scope(|scope| {
        let threads = (0..4)
            .map(|_| {
                scope.spawn(|| {
                    (0..128)
                        .map(|_| LiveRuntimeScopeId::new())
                        .collect::<Vec<_>>()
                })
            })
            .collect::<Vec<_>>();
        threads
            .into_iter()
            .flat_map(|thread| thread.join().unwrap())
            .collect::<HashSet<_>>()
    });
    assert_eq!(scopes.len(), 512);
    let fresh = LiveRuntimeScopeId::default();
    assert!(!scopes.contains(&fresh));
}

#[tokio::test]
async fn shared_factory_same_saved_path_isolates_managers_and_reopen() {
    let repo = InMemorySessionRepository::new();
    let header = SessionHeader::new("saved");
    let mut journal = repo.create(&header).await.unwrap();
    journal.materialize(&header, &[]).await.unwrap();
    let key = journal.location().storage_key().unwrap().to_owned();
    drop(journal);
    let factory = Arc::new(Factory::default());
    let first_manager = factory.manager(&repo);
    let second_manager = factory.manager(&repo);
    let first = first_manager
        .open_session(&key, Default::default())
        .await
        .unwrap();
    let first_scope = factory.last_scope();
    let second = second_manager
        .open_session(&key, Default::default())
        .await
        .unwrap();
    let second_scope = factory.last_scope();
    assert_ne!(first_scope, second_scope);
    assert_eq!(first.id(), second.id());
    assert!(
        factory
            .requests()
            .iter()
            .all(|request| request.storage_key.as_deref() == Some(key.as_str()))
    );

    first.reload().await.unwrap();
    assert_eq!(factory.last_scope(), first_scope);
    second.reload().await.unwrap();
    assert_eq!(factory.last_scope(), second_scope);
    first_manager.close_session(&first).await.unwrap();
    let reopened = first_manager
        .open_session(&key, Default::default())
        .await
        .unwrap();
    assert_ne!(factory.last_scope(), first_scope);
    assert_ne!(factory.last_scope(), second_scope);
    assert_eq!(reopened.location().storage_key(), Some(key.as_str()));
    second.reload().await.unwrap();
    assert_eq!(factory.last_scope(), second_scope);
    first_manager.shutdown().await.unwrap();
    second_manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn reload_and_automatic_refresh_preserve_scope_without_new_wire_records() {
    let repo = InMemorySessionRepository::new();
    let key = InMemorySessionRepository::storage_key_for("draft");
    let factory = Arc::new(Factory::default());
    let manager = factory.manager(&repo);
    let session = manager
        .create_session(CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("draft")).await.unwrap(),
        ))
        .await
        .unwrap();
    let scope = factory.last_scope();
    let conversation = session.id();
    session.reload().await.unwrap();
    assert_eq!(factory.last_scope(), scope);
    assert!(repo.read_document(&key).await.is_err());

    factory.revision.fetch_add(1, Ordering::AcqRel);
    session.prompt("refresh before submission").await.unwrap();
    assert_eq!(session.id(), conversation);
    assert_eq!(factory.requests().len(), 3);
    assert!(
        factory
            .requests()
            .iter()
            .all(|request| request.scope == scope)
    );
    assert_eq!(factory.requests()[2].reason, SessionStartReason::Reload);
    let journal = SessionStore::from_opened(
        repo.open(&key).await.unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap()
    .encode_jsonl()
    .unwrap();
    assert!(!journal.contains("runtime_scope"));
    assert!(!journal.contains("runtimeScope"));
    assert!(!journal.contains("LiveRuntimeScopeId"));
    assert_eq!(repo.read_document(&key).await.unwrap().header.version, 4);
    session.reload().await.unwrap();
    assert_eq!(
        SessionStore::from_opened(
            repo.open(&key).await.unwrap(),
            tokio::runtime::Handle::current(),
        )
        .unwrap()
        .encode_jsonl()
        .unwrap(),
        journal
    );
    manager.shutdown().await.unwrap();

    let resumed = manager_for_replay(&factory, &repo, &key).await;
    assert_ne!(resumed.1, scope);
    assert_eq!(
        SessionStore::from_opened(
            repo.open(&key).await.unwrap(),
            tokio::runtime::Handle::current(),
        )
        .unwrap()
        .encode_jsonl()
        .unwrap(),
        journal
    );
    resumed.0.shutdown().await.unwrap();
}

async fn manager_for_replay(
    factory: &Arc<Factory>,
    repo: &InMemorySessionRepository,
    locator: &str,
) -> (SessionManager, LiveRuntimeScopeId) {
    let manager = factory.manager(repo);
    manager
        .open_session(locator, Default::default())
        .await
        .unwrap();
    (manager, factory.last_scope())
}

#[tokio::test]
async fn new_resume_same_path_and_forks_allocate_fresh_scopes() {
    let repo = InMemorySessionRepository::new();
    let first_key = InMemorySessionRepository::storage_key_for("first");
    let second_key = InMemorySessionRepository::storage_key_for("second");
    let factory = Arc::new(Factory::default());
    let manager = factory.manager(&repo);
    let session = manager
        .create_session(CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("first")).await.unwrap(),
        ))
        .await
        .unwrap();
    let mut scopes = HashSet::from([factory.last_scope()]);
    session
        .replace_session(CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("second")).await.unwrap(),
        ))
        .await
        .unwrap();
    assert!(scopes.insert(factory.last_scope()));
    assert!(repo.read_document(&first_key).await.is_err());
    assert!(repo.read_document(&second_key).await.is_err());
    let id = session.id();
    session.resume_session(&second_key).await.unwrap();
    assert_eq!(session.id(), id);
    assert!(scopes.insert(factory.last_scope()));
    assert!(
        repo.read_document(&second_key).await.is_err(),
        "same-path resume must keep the unsaved store"
    );

    let user = session
        .current()
        .store()
        .append_message(Message::user(UserMessage::text("branch", 1)))
        .await
        .unwrap();
    session.current().store().materialize().await.unwrap();
    for position in [ForkPosition::At, ForkPosition::Before] {
        session.fork_session(&user, position).await.unwrap();
        let scope = factory.last_scope();
        assert!(scopes.insert(scope));
        session.reload().await.unwrap();
        assert_eq!(factory.last_scope(), scope);
    }
    session.resume_session(&second_key).await.unwrap();
    assert!(scopes.insert(factory.last_scope()));
    assert_eq!(scopes.len(), 6);
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn failed_preparation_and_post_factory_validation_keep_published_scope() {
    let repo = InMemorySessionRepository::new();
    let key = InMemorySessionRepository::storage_key_for("current");
    let factory = Arc::new(Factory::default());
    let manager = factory.manager(&repo);
    let session = manager
        .create_session(CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("current")).await.unwrap(),
        ))
        .await
        .unwrap();
    let scope = factory.last_scope();
    let user = session
        .current()
        .store()
        .append_message(Message::user(UserMessage::text("branch", 1)))
        .await
        .unwrap();
    session.current().store().materialize().await.unwrap();
    for failure in [1, 2] {
        for transition in 0..4 {
            let current = session.current();
            factory.failure.store(failure, Ordering::Release);
            let result = match transition {
                0 => session
                    .replace_session(CreateSessionOptions::journal(
                        repo.create(&SessionHeader::new("new")).await.unwrap(),
                    ))
                    .await
                    .map(|_| ()),
                1 => session.resume_session(&key).await.map(|_| ()),
                2 => session
                    .fork_session(&user, ForkPosition::At)
                    .await
                    .map(|_| ()),
                _ => session.reload().await,
            };
            assert!(result.is_err());
            let candidate = factory.last_scope();
            if transition == 3 {
                assert_eq!(candidate, scope);
            } else {
                assert_ne!(candidate, scope);
            }
            assert!(Arc::ptr_eq(&current, &session.current()));
            assert!(!current.is_closed());
            factory.failure.store(0, Ordering::Release);
            session.reload().await.unwrap();
            assert_eq!(factory.last_scope(), scope);
        }
    }
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn concurrent_replacements_publish_scopes_only_after_preparation() {
    let repo = InMemorySessionRepository::new();
    let first_key = InMemorySessionRepository::storage_key_for("first");
    let third_key = InMemorySessionRepository::storage_key_for("third");
    let factory = Arc::new(Factory::default());
    let manager = factory.manager(&repo);
    let session = manager
        .create_session(CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("first")).await.unwrap(),
        ))
        .await
        .unwrap();
    let original = session.current();
    let gate = Arc::new(Gate::default());
    *factory.gate.lock().unwrap() = Some(gate.clone());
    let first = tokio::spawn({
        let session = session.clone();
        let second_journal = repo.create(&SessionHeader::new("second")).await.unwrap();
        async move {
            session
                .replace_session(CreateSessionOptions::journal(second_journal))
                .await
        }
    });
    gate.entered.notified().await;
    assert!(Arc::ptr_eq(&original, &session.current()));
    assert_eq!(session.location().storage_key(), Some(first_key.as_str()));
    let second = tokio::spawn({
        let session = session.clone();
        let third_journal = repo.create(&SessionHeader::new("third")).await.unwrap();
        async move {
            session
                .replace_session(CreateSessionOptions::journal(third_journal))
                .await
        }
    });
    gate.release.notify_one();
    first.await.unwrap().unwrap();
    second.await.unwrap().unwrap();
    assert_eq!(session.location().storage_key(), Some(third_key.as_str()));
    let requests = factory.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(
        requests
            .iter()
            .map(|request| request.scope)
            .collect::<HashSet<_>>()
            .len(),
        3
    );
    session.reload().await.unwrap();
    assert_eq!(factory.last_scope(), requests[2].scope);
    assert!(repo.read_document(&first_key).await.is_err());
    assert!(repo.read_document(&third_key).await.is_err());
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn abrupt_slot_drop_then_same_path_creation_never_reuses_scope() {
    let repo = InMemorySessionRepository::new();
    let key = InMemorySessionRepository::storage_key_for("draft");
    let factory = Arc::new(Factory::default());
    let manager = factory.manager(&repo);
    let session = manager
        .create_session(CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("draft")).await.unwrap(),
        ))
        .await
        .unwrap();
    let scope = factory.last_scope();
    let retained_executable = session.current().runtime().clone();
    drop(session);
    drop(manager);
    let manager = factory.manager(&repo);
    let session = manager
        .create_session(CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("draft")).await.unwrap(),
        ))
        .await
        .unwrap();
    assert_ne!(factory.last_scope(), scope);
    assert!(repo.read_document(&key).await.is_err());
    session.reload().await.unwrap();
    assert_ne!(factory.last_scope(), scope);
    drop(retained_executable);
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn scope_context_survives_delayed_reload_while_plain_handle_retires_and_activities_inherit() {
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;

    use pi_contract::{
        ActivityId, ActivitySnapshot, ActivityStatus, Plugin, PluginContextError, PluginError,
        PresentationMode, ScopeContext, SessionContext, SessionPluginContext, SessionShutdownEvent,
        SessionShutdownReason, SessionStartEvent, SessionStartReason,
    };
    use pi_core::PluginId;
    use pi_session::{PiPluginContext, PluginContextBinding};

    #[derive(Default)]
    struct Shared {
        g1_session_ctx: Mutex<Option<SessionContext>>,
        scope_ctx: Mutex<Option<ScopeContext>>,
        shutdown_entered: Notify,
        release_shutdown: Notify,
        g2_started: AtomicBool,
        g1_registries_weak: Mutex<Option<std::sync::Weak<pi_contract::FrozenRegistries>>>,
    }

    struct ScopeProbePlugin {
        generation: usize,
        shared: Arc<Shared>,
    }

    #[pi_contract::plugin]
    impl Plugin for ScopeProbePlugin {
        fn id(&self) -> PluginId {
            PluginId::new("scope-probe")
        }

        async fn session_start(
            &self,
            ctx: &SessionPluginContext,
            event: &SessionStartEvent,
        ) -> Result<(), PluginError> {
            if self.generation == 1 && event.reason == SessionStartReason::Startup {
                *self.shared.g1_session_ctx.lock().unwrap() = Some(ctx.session.clone());
                let scope = ctx
                    .session
                    .upgrade_to_scope()
                    .expect("user session upgrades to ScopeContext");
                *self.shared.scope_ctx.lock().unwrap() = Some(scope);
                ctx.session
                    .publish_activity(ActivitySnapshot {
                        id: ActivityId::new("bg-1"),
                        parent_id: None,
                        linked_tool_call_id: None,
                        kind: "codemode".into(),
                        status: ActivityStatus::Running,
                        status_bar_label: Some("bg-1: codemode".into()),
                        status_bar_compact_label: Some("bg-1".into()),
                        started_at_ms: Some(1),
                        updated_at_ms: Some(1),
                        detail: None,
                    })
                    .unwrap();
            } else if self.generation == 2 && event.reason == SessionStartReason::Reload {
                self.shared.g2_started.store(true, Ordering::Release);
            }
            Ok(())
        }

        async fn session_shutdown(
            &self,
            _ctx: &SessionPluginContext,
            event: &SessionShutdownEvent,
        ) -> Result<(), PluginError> {
            if self.generation == 1 && event.reason == SessionShutdownReason::Reload {
                self.shared.shutdown_entered.notify_one();
                self.shared.release_shutdown.notified().await;
            }
            Ok(())
        }
    }

    let shared = Arc::new(Shared::default());
    let repo = InMemorySessionRepository::new();
    let gen_counter = Arc::new(AtomicUsize::new(0));
    let binding = PluginContextBinding::new();

    let manager = SessionManager::new(RepositorySessionFactory::new(repo.clone(), {
        let shared = Arc::clone(&shared);
        let gen_counter = Arc::clone(&gen_counter);
        let binding = binding.clone();
        move |request: SessionGenerationRequest| {
            let shared = Arc::clone(&shared);
            let gen_counter = Arc::clone(&gen_counter);
            let binding = binding.clone();
            async move {
                let generation = gen_counter.fetch_add(1, Ordering::AcqRel) + 1;
                let access = Arc::new(PiPluginContext::new(PresentationMode::Tui, binding));
                let runtime = request
                    .generation_overlay
                    .apply_to(PiRuntime::builder())
                    .plugin_context(Arc::clone(&access) as Arc<dyn pi_contract::PluginContext>)
                    .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
                        "ok".into(),
                    )]))
                    .plugin(ScopeProbePlugin {
                        generation,
                        shared: Arc::clone(&shared),
                    })
                    .agent_options(AgentOptions {
                        provider_id: ProviderId::new("scripted"),
                        model_id: ModelId::new("test"),
                        ..AgentOptions::default()
                    })
                    .build()?;
                if generation == 1 {
                    *shared.g1_registries_weak.lock().unwrap() =
                        Some(Arc::downgrade(&runtime.registries()));
                }
                Ok(
                    PreparedSessionGeneration::new(runtime, SessionOptions::default())
                        .bind_plugin_context(access),
                )
            }
        }
    }));

    let session = manager
        .create_session(CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("scope-reload"))
                .await
                .unwrap(),
        ))
        .await
        .unwrap();
    binding.bind(session.clone());

    let g1_session_ctx = shared.g1_session_ctx.lock().unwrap().take().unwrap();
    let scope_ctx = shared.scope_ctx.lock().unwrap().take().unwrap();
    let scope_signal = scope_ctx.scope_signal();
    assert!(!scope_signal.is_aborted());
    assert_eq!(session.snapshot().activities.len(), 1);
    assert_eq!(session.snapshot().activities[0].id.as_str(), "bg-1");

    // Start reload in background and pause inside G1's session_shutdown(Reload).
    let reload_task = tokio::spawn({
        let session = session.clone();
        async move { session.reload().await }
    });
    shared.shutdown_entered.notified().await;

    // Issue resolve_live() strictly inside the Reloading window.
    let resolve_task = tokio::spawn({
        let scope_ctx = scope_ctx.clone();
        async move { scope_ctx.resolve_live().await }
    });

    // Give resolve_task a moment to park on the Reloading watch barrier.
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert!(
        !resolve_task.is_finished(),
        "resolve_live must wait across the Reloading barrier until G2 publishes"
    );

    // Release G1 shutdown so G2 activates and publishes.
    shared.release_shutdown.notify_one();
    reload_task.await.unwrap().unwrap();

    // resolve_live() must succeed on live G2 AFTER G2's session_start ran.
    let live_parts = tokio::time::timeout(Duration::from_secs(2), resolve_task)
        .await
        .expect("resolve_live must wake once G2 publishes")
        .unwrap()
        .expect("resolve_live must return live G2 ContextParts");
    assert!(
        shared.g2_started.load(Ordering::Acquire),
        "G2 session_start must finish before resolve_live wakes"
    );
    assert_eq!(live_parts.session.id().unwrap(), session.id());

    // Plain single-generation handle from G1 must still be strictly Retired.
    assert!(matches!(
        g1_session_ctx.id(),
        Err(PluginContextError::Retired)
    ));
    assert!(matches!(
        g1_session_ctx.upgrade_to_scope(),
        Err(PluginContextError::Retired)
    ));

    // ActivitySnapshot from G1 must be inherited by G2's snapshot without flicker.
    let g2_activities = session.snapshot().activities;
    assert_eq!(g2_activities.len(), 1);
    assert_eq!(g2_activities[0].id.as_str(), "bg-1");
    assert!(!scope_signal.is_aborted());

    // G1's FrozenRegistries must be reclaimed once reload completes.
    drop(g1_session_ctx);
    let g1_weak = shared.g1_registries_weak.lock().unwrap().take().unwrap();
    assert!(
        g1_weak.upgrade().is_none(),
        "G1 registries must not be retained after reload"
    );

    manager.shutdown().await.unwrap();
    assert!(
        scope_signal.is_aborted(),
        "manager shutdown must abort scope_signal"
    );
    assert!(matches!(
        scope_ctx.resolve_live().await,
        Err(PluginContextError::Retired)
    ));
}

#[tokio::test]
async fn failed_reload_keeps_scope_live_while_new_session_closes_scope_and_clears_activities() {
    use std::sync::atomic::AtomicBool;

    use pi_contract::{
        ActivityId, ActivitySnapshot, ActivityStatus, Plugin, PluginContextError, PluginError,
        PresentationMode, ScopeContext, SessionPluginContext, SessionStartEvent,
    };
    use pi_core::PluginId;
    use pi_session::{PiPluginContext, PluginContextBinding};

    #[derive(Default)]
    struct ProbeState {
        scopes: Mutex<Vec<ScopeContext>>,
    }

    struct CapturePlugin {
        publish_activity: bool,
        state: Arc<ProbeState>,
    }

    #[pi_contract::plugin]
    impl Plugin for CapturePlugin {
        fn id(&self) -> PluginId {
            PluginId::new("capture-scope")
        }

        async fn session_start(
            &self,
            ctx: &SessionPluginContext,
            _event: &SessionStartEvent,
        ) -> Result<(), PluginError> {
            let scope = ctx.session.upgrade_to_scope().unwrap();
            self.state.scopes.lock().unwrap().push(scope);
            if self.publish_activity {
                ctx.session
                    .publish_activity(ActivitySnapshot {
                        id: ActivityId::new("bg-9"),
                        parent_id: None,
                        linked_tool_call_id: None,
                        kind: "shell".into(),
                        status: ActivityStatus::Running,
                        status_bar_label: Some("bg-9".into()),
                        status_bar_compact_label: Some("bg-9".into()),
                        started_at_ms: Some(1),
                        updated_at_ms: Some(1),
                        detail: None,
                    })
                    .unwrap();
            }
            Ok(())
        }
    }

    let state = Arc::new(ProbeState::default());
    let fail_next = Arc::new(AtomicBool::new(false));
    let call_num = Arc::new(AtomicUsize::new(0));
    let repo = InMemorySessionRepository::new();
    let binding = PluginContextBinding::new();

    let manager = SessionManager::new(RepositorySessionFactory::new(repo.clone(), {
        let state = Arc::clone(&state);
        let fail_next = Arc::clone(&fail_next);
        let call_num = Arc::clone(&call_num);
        let binding = binding.clone();
        move |request: SessionGenerationRequest| {
            let state = Arc::clone(&state);
            let fail_next = Arc::clone(&fail_next);
            let call_num = Arc::clone(&call_num);
            let binding = binding.clone();
            async move {
                if fail_next.load(Ordering::Acquire) {
                    return Err(SessionError::Runtime("injected reload failure".into()));
                }
                let n = call_num.fetch_add(1, Ordering::AcqRel);
                let access = Arc::new(PiPluginContext::new(PresentationMode::Tui, binding));
                let runtime = request
                    .generation_overlay
                    .apply_to(PiRuntime::builder())
                    .plugin_context(Arc::clone(&access) as Arc<dyn pi_contract::PluginContext>)
                    .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
                        "ok".into(),
                    )]))
                    .plugin(CapturePlugin {
                        publish_activity: n == 0,
                        state: Arc::clone(&state),
                    })
                    .agent_options(AgentOptions {
                        provider_id: ProviderId::new("scripted"),
                        model_id: ModelId::new("test"),
                        ..AgentOptions::default()
                    })
                    .build()?;
                Ok(
                    PreparedSessionGeneration::new(runtime, SessionOptions::default())
                        .bind_plugin_context(access),
                )
            }
        }
    }));

    let session = manager
        .create_session(CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("first-scope"))
                .await
                .unwrap(),
        ))
        .await
        .unwrap();
    binding.bind(session.clone());

    let s1 = state.scopes.lock().unwrap()[0].clone();
    let s1_signal = s1.scope_signal();
    assert_eq!(session.snapshot().activities.len(), 1);

    // Failing reload must leave S1 live and untouched.
    fail_next.store(true, Ordering::Release);
    assert!(session.reload().await.is_err());
    assert!(!s1_signal.is_aborted());
    assert!(s1.resolve_live().await.is_ok());
    assert_eq!(session.snapshot().activities.len(), 1);

    // Switching to a new session must close S1, abort s1_signal, and start with empty activities.
    fail_next.store(false, Ordering::Release);
    session
        .replace_session(CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("second-scope"))
                .await
                .unwrap(),
        ))
        .await
        .unwrap();
    assert!(s1_signal.is_aborted());
    assert!(matches!(
        s1.resolve_live().await,
        Err(PluginContextError::Retired)
    ));
    assert!(
        session.snapshot().activities.is_empty(),
        "new session must not inherit activities from previous scope"
    );

    let s2 = state.scopes.lock().unwrap()[1].clone();
    assert_ne!(s1.scope_id(), s2.scope_id());
    assert!(!s2.scope_signal().is_aborted());
    assert!(s2.resolve_live().await.is_ok());

    manager.shutdown().await.unwrap();
    assert!(s2.scope_signal().is_aborted());
}
