use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use pi_agent::AgentOptions;
use pi_contract::{Plugin, RegisterContext};
use pi_core::{Message, ModelId, PluginId, ProviderId, UserMessage};
use pi_runtime::PiRuntime;
use pi_test_support::ScriptedProviderPlugin;

use super::*;
use crate::{
    InMemorySessionRepository, PluginError, RepositorySessionFactory, SessionGenerationActivation,
    SessionManager, SessionManagerError, SessionOptions, SessionPluginContext, SessionReplacement,
    SessionRepository,
};
use pi_contract::PluginContextError;

#[derive(Clone)]
struct TestFactory {
    events: Arc<StdMutex<Vec<String>>>,
    requests: Arc<StdMutex<Vec<GenerationRequestSnapshot>>>,
    cancel_switch: Arc<AtomicBool>,
    fail_prepare: Arc<AtomicBool>,
    fail_session_plugin_load: Arc<AtomicBool>,
    prepare_count: Arc<AtomicUsize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct GenerationRequestSnapshot {
    storage_key: Option<String>,
    session_file: Option<PathBuf>,
    reason: SessionStartReason,
    reload_model: Option<ModelSelection>,
    has_initial_state: bool,
}

impl TestFactory {
    fn new() -> Self {
        Self {
            events: Arc::new(StdMutex::new(Vec::new())),
            requests: Arc::new(StdMutex::new(Vec::new())),
            cancel_switch: Arc::new(AtomicBool::new(false)),
            fail_prepare: Arc::new(AtomicBool::new(false)),
            fail_session_plugin_load: Arc::new(AtomicBool::new(false)),
            prepare_count: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn events(&self) -> Vec<String> {
        self.events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn record(&self, event: impl Into<String>) {
        self.events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(event.into());
    }

    fn requests(&self) -> Vec<GenerationRequestSnapshot> {
        self.requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

struct LifecyclePlugin {
    events: Arc<StdMutex<Vec<String>>>,
    cancel_switch: Arc<AtomicBool>,
}

struct OverlayPlugin;

struct StagedActivation {
    committed: Arc<AtomicBool>,
    rolled_back: Arc<AtomicBool>,
    armed: bool,
}

impl StagedActivation {
    fn new(committed: Arc<AtomicBool>, rolled_back: Arc<AtomicBool>) -> Self {
        Self {
            committed,
            rolled_back,
            armed: true,
        }
    }

    fn commit(mut self) {
        self.committed.store(true, Ordering::Release);
        self.armed = false;
    }
}

impl Drop for StagedActivation {
    fn drop(&mut self) {
        if self.armed {
            self.rolled_back.store(true, Ordering::Release);
        }
    }
}

struct RecordedActivation {
    factory: TestFactory,
    label: &'static str,
    staged: Option<StagedActivation>,
}

impl SessionGenerationActivation for RecordedActivation {
    fn commit(mut self: Box<Self>) {
        if let Some(staged) = self.staged.take() {
            staged.commit();
        }
        self.factory.record(self.label);
    }
}

#[derive(Clone)]
struct ActivationFactory {
    inner: TestFactory,
    committed: Arc<AtomicBool>,
    rolled_back: Arc<AtomicBool>,
}

struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

#[derive(Clone)]
struct BlockingReloadFactory {
    inner: TestFactory,
    started: Arc<tokio::sync::Notify>,
    dropped: Arc<AtomicBool>,
}

#[derive(Clone)]
struct BlockingResumeFactory {
    inner: TestFactory,
    started: Arc<tokio::sync::Notify>,
}

struct VirtualFileJournal {
    location: crate::SessionLocation,
    materialized: bool,
}

#[async_trait]
impl crate::SessionJournal for VirtualFileJournal {
    fn location(&self) -> &crate::SessionLocation {
        &self.location
    }

    fn is_materialized(&self) -> bool {
        self.materialized
    }

    async fn materialize(
        &mut self,
        _header: &crate::SessionHeader,
        _mutations: &[crate::SessionMutation],
    ) -> Result<bool, crate::HistoryError> {
        let was_unmaterialized = !self.materialized;
        self.materialized = true;
        Ok(was_unmaterialized)
    }

    async fn append(
        &mut self,
        _mutations: &[crate::SessionMutation],
        _durability: crate::CommitDurability,
    ) -> Result<(), crate::HistoryError> {
        Ok(())
    }

    async fn modified_at_ms(&self) -> Result<Option<f64>, crate::HistoryError> {
        Ok(None)
    }
}

struct PreparedSwitchProbe {
    path: PathBuf,
    log: crate::SessionStore,
    committed: Arc<AtomicBool>,
    rolled_back: Arc<AtomicBool>,
    publication_error: Option<&'static str>,
    armed: bool,
}

impl PreparedSwitchProbe {
    fn new(path: PathBuf, committed: Arc<AtomicBool>, rolled_back: Arc<AtomicBool>) -> Self {
        Self::with_publication_error(path, committed, rolled_back, None)
    }

    fn invalid(path: PathBuf, committed: Arc<AtomicBool>, rolled_back: Arc<AtomicBool>) -> Self {
        Self::with_publication_error(
            path,
            committed,
            rolled_back,
            Some("injected publication identity mismatch"),
        )
    }

    fn with_publication_error(
        path: PathBuf,
        committed: Arc<AtomicBool>,
        rolled_back: Arc<AtomicBool>,
        publication_error: Option<&'static str>,
    ) -> Self {
        let location = crate::SessionLocation::File {
            key: path.to_string_lossy().into_owned(),
            path: path.clone(),
        };
        let log = crate::SessionStore::deferred(
            SessionHeader::new("prepared"),
            Box::new(VirtualFileJournal {
                location,
                materialized: true,
            }),
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        Self {
            path,
            log,
            committed,
            rolled_back,
            publication_error,
            armed: true,
        }
    }
}

impl pi_contract::PreparedSessionSwitch for PreparedSwitchProbe {
    fn path(&self) -> &std::path::Path {
        &self.path
    }

    fn prepared_session_resource(&self) -> &(dyn std::any::Any + Send + Sync) {
        &self.log
    }

    fn validate_publication(&self) -> Result<(), PluginContextError> {
        match self.publication_error {
            Some(message) => Err(PluginContextError::Failed(message.to_string())),
            None => Ok(()),
        }
    }

    fn commit(mut self: Box<Self>) {
        self.committed.store(true, Ordering::Release);
        self.armed = false;
    }
}

impl Drop for PreparedSwitchProbe {
    fn drop(&mut self) {
        if self.armed {
            self.rolled_back.store(true, Ordering::Release);
        }
    }
}

#[async_trait]
impl SessionGenerationFactory for BlockingReloadFactory {
    async fn prepare_generation(
        &self,
        request: SessionGenerationRequest,
    ) -> Result<PreparedSessionGeneration, SessionError> {
        if request.reason == SessionStartReason::Reload {
            let _drop = DropFlag(Arc::clone(&self.dropped));
            self.started.notify_one();
            std::future::pending::<()>().await;
            unreachable!("cancelled reload preparation must never complete")
        }
        self.inner.prepare_generation(request).await
    }
}

#[async_trait]
impl SessionGenerationFactory for BlockingResumeFactory {
    async fn prepare_generation(
        &self,
        request: SessionGenerationRequest,
    ) -> Result<PreparedSessionGeneration, SessionError> {
        if request.reason == SessionStartReason::Resume {
            self.started.notify_one();
            std::future::pending::<()>().await;
            unreachable!("cancelled resume preparation must never complete")
        }
        self.inner.prepare_generation(request).await
    }
}

#[async_trait]
impl SessionGenerationFactory for ActivationFactory {
    async fn prepare_generation(
        &self,
        request: SessionGenerationRequest,
    ) -> Result<PreparedSessionGeneration, SessionError> {
        let generation = self.inner.prepare_generation(request).await?;
        Ok(generation
            .with_activation(RecordedActivation {
                factory: self.inner.clone(),
                label: "commit:first",
                staged: None,
            })
            .with_activation(RecordedActivation {
                factory: self.inner.clone(),
                label: "commit:second",
                staged: Some(StagedActivation::new(
                    Arc::clone(&self.committed),
                    Arc::clone(&self.rolled_back),
                )),
            }))
    }
}

#[pi_contract::plugin]
impl Plugin for OverlayPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("session-overlay")
    }

    fn register(&self, _context: &mut RegisterContext<'_>) -> pi_contract::Result<()> {
        Ok(())
    }
}

impl LifecyclePlugin {
    fn record(&self, event: impl Into<String>) {
        self.events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(event.into());
    }
}

#[pi_contract::plugin]
impl Plugin for LifecyclePlugin {
    fn id(&self) -> PluginId {
        PluginId::new("runtime-lifecycle")
    }

    async fn session_start(
        &self,
        _context: &SessionPluginContext,
        event: &SessionStartEvent,
    ) -> Result<(), PluginError> {
        self.record(format!("start:{:?}", event.reason));
        Ok(())
    }

    async fn session_before_switch(
        &self,
        _context: &SessionPluginContext,
        event: &SessionBeforeSwitchEvent,
    ) -> Result<Option<crate::SessionBeforeSwitchResult>, PluginError> {
        self.record(format!("before:{:?}", event.reason));
        Ok(Some(crate::SessionBeforeSwitchResult {
            cancel: self.cancel_switch.load(Ordering::Acquire),
        }))
    }

    async fn session_shutdown(
        &self,
        _context: &SessionPluginContext,
        event: &SessionShutdownEvent,
    ) -> Result<(), PluginError> {
        self.record(format!("shutdown:{:?}", event.reason));
        Ok(())
    }
}

#[async_trait]
impl SessionGenerationFactory for TestFactory {
    async fn prepare_generation(
        &self,
        request: SessionGenerationRequest,
    ) -> Result<PreparedSessionGeneration, SessionError> {
        self.prepare_count.fetch_add(1, Ordering::AcqRel);
        self.record(format!("prepare:{:?}", request.reason));
        self.requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(GenerationRequestSnapshot {
                storage_key: request.storage_key.clone(),
                session_file: request.session_file.clone(),
                reason: request.reason,
                reload_model: request.reload_model.clone(),
                has_initial_state: request.initial_state.is_some(),
            });
        if self.fail_prepare.load(Ordering::Acquire) {
            return Err(SessionError::Runtime(
                "fixture preparation failed".to_string(),
            ));
        }

        let generation_overlay = request.generation_overlay;
        let mut builder = PiRuntime::builder()
            .provider(ScriptedProviderPlugin::scripted([]))
            .agent_options(AgentOptions {
                provider_id: ProviderId::new("scripted"),
                model_id: ModelId::new("test"),
                ..AgentOptions::default()
            });
        builder = generation_overlay.apply_to(builder);
        let plugin_events = Arc::clone(&self.events);
        let cancel_switch = Arc::clone(&self.cancel_switch);
        let fail_session_plugin_load = Arc::clone(&self.fail_session_plugin_load);
        let runtime = builder
            .try_plugin_arc(move || {
                if fail_session_plugin_load.load(Ordering::Acquire) {
                    return Err("fixture session plugin load failed");
                }
                Ok(Arc::new(LifecyclePlugin {
                    events: Arc::clone(&plugin_events),
                    cancel_switch: Arc::clone(&cancel_switch),
                }) as Arc<dyn Plugin>)
            })
            .build()?;
        Ok(PreparedSessionGeneration::new(
            runtime,
            SessionOptions::default(),
        ))
    }
}

#[tokio::test]
async fn factory_receives_resolved_generation_context_without_owning_session_storage() {
    let repo = InMemorySessionRepository::new();
    let key = InMemorySessionRepository::storage_key_for("session");
    let factory = TestFactory::new();
    let manager = SessionManager::new(RepositorySessionFactory::new(repo.clone(), factory.clone()));
    let session = manager
        .create_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("session")).await.unwrap(),
        ))
        .await
        .unwrap();

    assert_eq!(session.location().storage_key(), Some(key.as_str()));
    assert_eq!(
        factory.requests(),
        [GenerationRequestSnapshot {
            storage_key: Some(key.clone()),
            session_file: None,
            reason: SessionStartReason::Startup,
            reload_model: None,
            has_initial_state: false,
        }]
    );

    session.reload().await.unwrap();

    assert_eq!(session.location().storage_key(), Some(key.as_str()));
    assert_eq!(
        factory.requests()[1],
        GenerationRequestSnapshot {
            storage_key: Some(key),
            session_file: None,
            reason: SessionStartReason::Reload,
            reload_model: Some(ModelSelection::new("scripted", "test")),
            has_initial_state: false,
        }
    );
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn prepared_session_defers_external_state_until_activation() {
    let repo = InMemorySessionRepository::new();
    let inner = TestFactory::new();
    let committed = Arc::new(AtomicBool::new(false));
    let rolled_back = Arc::new(AtomicBool::new(false));
    let factory = ActivationFactory {
        inner: inner.clone(),
        committed: Arc::clone(&committed),
        rolled_back: Arc::clone(&rolled_back),
    };
    let start_event = SessionStartEvent {
        reason: SessionStartReason::Startup,
        previous_session_file: None,
    };
    let prepared = SessionSlot::prepare_session(
        &factory,
        SessionTarget::Create {
            persistence: SessionPersistenceConfig::Journal(
                repo.create(&SessionHeader::new("session")).await.unwrap(),
            ),
            metadata: None,
            wire_fields: BTreeMap::new(),
            parent_session_id: None,
            session_id: None,
            created_at: None,
        },
        start_event.reason,
        SessionGenerationOverlay::default(),
        None,
        None,
        LiveRuntimeScopeId::new(),
        None,
    )
    .await
    .unwrap();

    assert!(!committed.load(Ordering::Acquire));
    assert!(!rolled_back.load(Ordering::Acquire));
    assert_eq!(inner.events(), ["prepare:Startup"]);

    let session = prepared.activate(start_event).await;

    assert!(committed.load(Ordering::Acquire));
    assert!(!rolled_back.load(Ordering::Acquire));
    assert_eq!(
        inner.events(),
        [
            "prepare:Startup",
            "commit:first",
            "commit:second",
            "start:Startup",
        ]
    );
    session.shutdown().await;
}

#[tokio::test]
async fn dropping_a_prepared_session_rolls_back_staged_external_state() {
    let repo = InMemorySessionRepository::new();
    let inner = TestFactory::new();
    let committed = Arc::new(AtomicBool::new(false));
    let rolled_back = Arc::new(AtomicBool::new(false));
    let factory = ActivationFactory {
        inner: inner.clone(),
        committed: Arc::clone(&committed),
        rolled_back: Arc::clone(&rolled_back),
    };
    let prepared = SessionSlot::prepare_session(
        &factory,
        SessionTarget::Create {
            persistence: SessionPersistenceConfig::Journal(
                repo.create(&SessionHeader::new("session")).await.unwrap(),
            ),
            metadata: None,
            wire_fields: BTreeMap::new(),
            parent_session_id: None,
            session_id: None,
            created_at: None,
        },
        SessionStartReason::Startup,
        SessionGenerationOverlay::default(),
        None,
        None,
        LiveRuntimeScopeId::new(),
        None,
    )
    .await
    .unwrap();

    drop(prepared);

    assert!(!committed.load(Ordering::Acquire));
    assert!(rolled_back.load(Ordering::Acquire));
    assert_eq!(inner.events(), ["prepare:Startup"]);
}

#[tokio::test]
async fn transient_generation_overlay_is_rebuilt_across_reload_and_replacement() {
    let repo = InMemorySessionRepository::new();
    let loads = Arc::new(AtomicUsize::new(0));
    let factory_loads = Arc::clone(&loads);
    let overlay = SessionGenerationOverlay::new().with_plugin(move || {
        factory_loads.fetch_add(1, Ordering::AcqRel);
        Arc::new(OverlayPlugin)
    });
    let manager = SessionManager::new(TestFactory::new());
    let session = manager
        .create_session(pi_session::CreateSessionOptions {
            generation_overlay: overlay,
            ..pi_session::CreateSessionOptions::journal(
                repo.create(&SessionHeader::new("first")).await.unwrap(),
            )
        })
        .await
        .unwrap();

    assert!(
        session
            .current()
            .runtime()
            .plugin_order()
            .contains(&PluginId::new("session-overlay"))
    );
    assert_eq!(loads.load(Ordering::Acquire), 1);

    session.reload().await.unwrap();
    assert!(
        session
            .current()
            .runtime()
            .plugin_order()
            .contains(&PluginId::new("session-overlay"))
    );
    assert_eq!(loads.load(Ordering::Acquire), 2);

    session
        .replace_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("second")).await.unwrap(),
        ))
        .await
        .unwrap();
    assert!(
        session
            .current()
            .runtime()
            .plugin_order()
            .contains(&PluginId::new("session-overlay"))
    );
    assert_eq!(loads.load(Ordering::Acquire), 3);
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn new_and_resume_publish_only_after_ordered_lifecycle_transition() {
    let repo = InMemorySessionRepository::new();
    let first_key = InMemorySessionRepository::storage_key_for("first");
    let second_key = InMemorySessionRepository::storage_key_for("second");
    let factory = TestFactory::new();
    let manager = SessionManager::new(RepositorySessionFactory::new(repo.clone(), factory.clone()));
    let session = manager
        .create_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("first")).await.unwrap(),
        ))
        .await
        .unwrap();
    let mut changes = session.subscribe();
    let first = session.current();
    first.store().materialize().await.unwrap();

    let outcome = session
        .replace_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("second")).await.unwrap(),
        ))
        .await
        .unwrap();

    assert_eq!(outcome, SessionReplacement::Replaced);
    changes.changed().await.unwrap();
    let second = session.current();
    assert!(!Arc::ptr_eq(&first, &second));
    assert!(first.is_closed());
    assert!(matches!(
        first.set_name(Some("stale".to_string())).await,
        Err(SessionError::Closed)
    ));
    assert_eq!(second.store().storage_key(), Some(second_key.as_str()));
    assert_eq!(
        factory.events(),
        vec![
            "prepare:Startup",
            "start:Startup",
            "before:New",
            "prepare:New",
            "shutdown:New",
            "start:New",
        ]
    );

    let outcome = session.resume_session(&first_key).await.unwrap();

    assert_eq!(outcome, SessionReplacement::Replaced);
    assert_eq!(session.location().storage_key(), Some(first_key.as_str()));
    assert_eq!(
        &factory.events()[6..],
        [
            "before:Resume",
            "prepare:Resume",
            "shutdown:Resume",
            "start:Resume",
        ]
    );
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn current_resume_uses_the_selected_source_directly() {
    let repo = InMemorySessionRepository::new();
    let source_header = SessionHeader::new("native-resume");
    let source_journal = repo.create(&source_header).await.unwrap();
    let source_log = crate::SessionStore::deferred(
        source_header,
        source_journal,
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let source_key = source_log.storage_key().unwrap().to_owned();
    source_log
        .append_message(Message::user(UserMessage::text("native", 1)))
        .await
        .unwrap();
    drop(source_log);
    let factory = TestFactory::new();
    let manager = SessionManager::new(RepositorySessionFactory::new(repo.clone(), factory.clone()));
    let session = manager
        .create_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("current")).await.unwrap(),
        ))
        .await
        .unwrap();

    let outcome = session.resume_session(&source_key).await.unwrap();

    assert_eq!(outcome, SessionReplacement::Replaced);
    assert_eq!(session.location().storage_key(), Some(source_key.as_str()));
    assert_eq!(
        factory.requests()[1].storage_key.as_deref(),
        Some(source_key.as_str())
    );
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn new_session_resolves_an_unsaved_parent_path_to_its_id() {
    let repo = InMemorySessionRepository::new();
    let parent_key = InMemorySessionRepository::storage_key_for("parent");
    let child_key = InMemorySessionRepository::storage_key_for("child");
    let manager = SessionManager::new(RepositorySessionFactory::new(
        repo.clone(),
        TestFactory::new(),
    ));
    let session = manager
        .create_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("parent")).await.unwrap(),
        ))
        .await
        .unwrap();
    let parent_id = session.id();

    session
        .replace_session(
            pi_session::CreateSessionOptions::journal(
                repo.create(&SessionHeader::new("child")).await.unwrap(),
            )
            .parent_locator(&parent_key),
        )
        .await
        .unwrap();
    session.reload().await.unwrap();

    assert_eq!(
        session.current().store().header().parent_session_id,
        Some(parent_id.clone())
    );
    assert!(repo.read_document(&parent_key).await.is_err());
    assert!(repo.read_document(&child_key).await.is_err());
    session.current().store().materialize().await.unwrap();
    assert_eq!(
        repo.read_document(&child_key)
            .await
            .unwrap()
            .header
            .parent_session_id,
        Some(parent_id)
    );
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn new_session_reads_a_saved_parent_id_without_rewriting_its_file() {
    let repo = InMemorySessionRepository::new();
    let parent_header = SessionHeader::new("saved-parent-id");
    let parent_journal = repo.create(&parent_header).await.unwrap();
    let parent_log = crate::SessionStore::deferred(
        parent_header,
        parent_journal,
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    parent_log.materialize().await.unwrap();
    let parent_key = parent_log.storage_key().unwrap().to_owned();
    let original = parent_log.encode_jsonl().unwrap();
    drop(parent_log);
    let manager = SessionManager::new(RepositorySessionFactory::new(
        repo.clone(),
        TestFactory::new(),
    ));
    let session = manager
        .create_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("initial")).await.unwrap(),
        ))
        .await
        .unwrap();

    session
        .replace_session(
            pi_session::CreateSessionOptions::journal(
                repo.create(&SessionHeader::new("child")).await.unwrap(),
            )
            .parent_locator(&parent_key),
        )
        .await
        .unwrap();

    assert_eq!(
        session
            .current()
            .store()
            .header()
            .parent_session_id
            .as_deref(),
        Some("saved-parent-id")
    );
    assert_eq!(
        crate::SessionStore::from_opened(
            repo.open(&parent_key).await.unwrap(),
            tokio::runtime::Handle::current(),
        )
        .unwrap()
        .encode_jsonl()
        .unwrap(),
        original
    );
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn new_session_rejects_an_unknown_parent_without_replacing_the_current_session() {
    let repo = InMemorySessionRepository::new();
    let child_key = InMemorySessionRepository::storage_key_for("child");
    let factory = TestFactory::new();
    let manager = SessionManager::new(RepositorySessionFactory::new(repo.clone(), factory.clone()));
    let session = manager
        .create_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("initial")).await.unwrap(),
        ))
        .await
        .unwrap();
    let current = session.current();

    assert!(
        session
            .replace_session(
                pi_session::CreateSessionOptions::journal(
                    repo.create(&SessionHeader::new("child")).await.unwrap(),
                )
                .parent_locator(InMemorySessionRepository::storage_key_for("missing")),
            )
            .await
            .is_err()
    );

    assert!(Arc::ptr_eq(&current, &session.current()));
    assert!(!current.is_closed());
    assert!(repo.read_document(&child_key).await.is_err());
    assert_eq!(factory.prepare_count.load(Ordering::Acquire), 1);
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn fork_copies_the_selected_branch_and_replaces_with_fork_lifecycle() {
    let repo = InMemorySessionRepository::new();
    let first_key = InMemorySessionRepository::storage_key_for("first");
    let factory = TestFactory::new();
    let manager = SessionManager::new(RepositorySessionFactory::new(repo.clone(), factory.clone()));
    let session = manager
        .create_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("first")).await.unwrap(),
        ))
        .await
        .unwrap();
    let first = session.current();
    let user = first
        .store()
        .append_message(Message::user(UserMessage::text("fork here", 1)))
        .await
        .unwrap();
    first.store().materialize().await.unwrap();

    let outcome = session
        .fork_session(&user, ForkPosition::Before)
        .await
        .unwrap();

    assert_eq!(outcome, SessionReplacement::Replaced);
    assert!(first.is_closed());
    let fork = session.current();
    assert!(fork.store().storage_key().is_some());
    assert_ne!(fork.store().storage_key(), Some(first_key.as_str()));
    assert_eq!(
        fork.store().header().parent_session_id.as_deref(),
        Some(first.store().header().id.as_str())
    );
    assert!(fork.store().get_entry(&user).is_none());
    assert_eq!(
        &factory.events()[2..],
        ["prepare:Fork", "shutdown:Fork", "start:Fork"]
    );
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn cancelled_switch_does_not_prepare_or_replace() {
    let repo = InMemorySessionRepository::new();
    let factory = TestFactory::new();
    let manager = SessionManager::new(factory.clone());
    let session = manager
        .create_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("first")).await.unwrap(),
        ))
        .await
        .unwrap();
    let first = session.current();
    factory.cancel_switch.store(true, Ordering::Release);

    let outcome = session
        .replace_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("second")).await.unwrap(),
        ))
        .await
        .unwrap();

    assert_eq!(outcome, SessionReplacement::Cancelled);
    assert!(Arc::ptr_eq(&first, &session.current()));
    assert_eq!(factory.prepare_count.load(Ordering::Acquire), 1);
    assert_eq!(
        factory.events(),
        vec!["prepare:Startup", "start:Startup", "before:New"]
    );
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn preparation_failure_keeps_current_session_active() {
    let repo = InMemorySessionRepository::new();
    let factory = TestFactory::new();
    let manager = SessionManager::new(factory.clone());
    let session = manager
        .create_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("first")).await.unwrap(),
        ))
        .await
        .unwrap();
    let first = session.current();
    factory.fail_prepare.store(true, Ordering::Release);

    let error = session
        .replace_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("second")).await.unwrap(),
        ))
        .await
        .unwrap_err();

    assert!(matches!(error, SessionManagerError::Session(_)));
    assert!(Arc::ptr_eq(&first, &session.current()));
    assert!(!first.is_closed());
    first
        .set_name(Some("still active".to_string()))
        .await
        .unwrap();
    assert_eq!(
        factory.events(),
        vec![
            "prepare:Startup",
            "start:Startup",
            "before:New",
            "prepare:New",
        ]
    );
    factory.fail_prepare.store(false, Ordering::Release);
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn prepared_resume_rolls_back_publication_on_preparation_failure() {
    let repo = InMemorySessionRepository::new();
    let prepared_path = PathBuf::from("virtual/prepared.jsonl");
    let factory = TestFactory::new();
    let manager = SessionManager::new(factory.clone());
    let session = manager
        .create_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("first")).await.unwrap(),
        ))
        .await
        .unwrap();
    let current = session.current();
    let committed = Arc::new(AtomicBool::new(false));
    let rolled_back = Arc::new(AtomicBool::new(false));
    factory.fail_prepare.store(true, Ordering::Release);

    let error = session
        .resume_prepared_session(Box::new(PreparedSwitchProbe::new(
            prepared_path,
            Arc::clone(&committed),
            Arc::clone(&rolled_back),
        )))
        .await
        .unwrap_err();

    assert!(matches!(error, SessionManagerError::Session(_)));
    assert!(!committed.load(Ordering::Acquire));
    assert!(rolled_back.load(Ordering::Acquire));
    assert!(Arc::ptr_eq(&current, &session.current()));
    assert!(!current.is_closed());
    factory.fail_prepare.store(false, Ordering::Release);
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn prepared_resume_validation_failure_aborts_before_publication() {
    let repo = InMemorySessionRepository::new();
    let prepared_path = PathBuf::from("virtual/prepared.jsonl");
    let inner = TestFactory::new();
    let generation_committed = Arc::new(AtomicBool::new(false));
    let generation_rolled_back = Arc::new(AtomicBool::new(false));
    let manager = SessionManager::new(ActivationFactory {
        inner: inner.clone(),
        committed: Arc::clone(&generation_committed),
        rolled_back: Arc::clone(&generation_rolled_back),
    });
    let session = manager
        .create_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("first")).await.unwrap(),
        ))
        .await
        .unwrap();
    let current = session.current();
    let baseline_events = inner.events().len();
    generation_committed.store(false, Ordering::Release);
    generation_rolled_back.store(false, Ordering::Release);
    let publication_committed = Arc::new(AtomicBool::new(false));
    let publication_rolled_back = Arc::new(AtomicBool::new(false));

    let error = session
        .resume_prepared_session(Box::new(PreparedSwitchProbe::invalid(
            prepared_path,
            Arc::clone(&publication_committed),
            Arc::clone(&publication_rolled_back),
        )))
        .await
        .unwrap_err();

    assert!(
        error
            .to_string()
            .contains("injected publication identity mismatch")
    );
    assert!(!publication_committed.load(Ordering::Acquire));
    assert!(publication_rolled_back.load(Ordering::Acquire));
    assert!(!generation_committed.load(Ordering::Acquire));
    assert!(generation_rolled_back.load(Ordering::Acquire));
    assert!(Arc::ptr_eq(&current, &session.current()));
    assert!(!current.is_closed());
    current
        .set_name(Some("still active".to_string()))
        .await
        .unwrap();
    assert_eq!(
        &inner.events()[baseline_events..],
        ["before:Resume", "prepare:Resume"]
    );
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn close_cancels_prepared_resume_and_rolls_back_publication() {
    let repo = InMemorySessionRepository::new();
    let prepared_path = PathBuf::from("virtual/prepared.jsonl");
    let started = Arc::new(tokio::sync::Notify::new());
    let manager = SessionManager::new(BlockingResumeFactory {
        inner: TestFactory::new(),
        started: Arc::clone(&started),
    });
    let session = manager
        .create_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("first")).await.unwrap(),
        ))
        .await
        .unwrap();
    let committed = Arc::new(AtomicBool::new(false));
    let rolled_back = Arc::new(AtomicBool::new(false));
    let replacement = tokio::spawn({
        let session = session.clone();
        let committed = Arc::clone(&committed);
        let rolled_back = Arc::clone(&rolled_back);
        async move {
            session
                .resume_prepared_session(Box::new(PreparedSwitchProbe::new(
                    prepared_path,
                    committed,
                    rolled_back,
                )))
                .await
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(1), started.notified())
        .await
        .expect("resume preparation started");

    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        manager.close_session(&session),
    )
    .await
    .expect("close must cancel resume preparation")
    .unwrap();

    assert!(matches!(
        replacement.await.unwrap(),
        Err(SessionManagerError::Session(SessionError::Closed))
    ));
    assert!(!committed.load(Ordering::Acquire));
    assert!(rolled_back.load(Ordering::Acquire));
    assert!(session.current().is_closed());
    assert!(manager.sessions().is_empty());
}

#[tokio::test]
async fn session_plugin_load_failure_keeps_whole_generation_active() {
    let repo = InMemorySessionRepository::new();
    let factory = TestFactory::new();
    let manager = SessionManager::new(factory.clone());
    let session = manager
        .create_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("session")).await.unwrap(),
        ))
        .await
        .unwrap();
    let current = session.current();
    factory
        .fail_session_plugin_load
        .store(true, Ordering::Release);

    let error = session.reload().await.unwrap_err();

    assert!(
        error
            .to_string()
            .contains("fixture session plugin load failed")
    );
    assert!(Arc::ptr_eq(&current, &session.current()));
    assert!(!current.is_closed());
    assert_eq!(
        factory.events(),
        ["prepare:Startup", "start:Startup", "prepare:Reload"]
    );
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn close_session_cancels_an_unpublished_reload_without_closing_the_manager() {
    let repo = InMemorySessionRepository::new();
    let started = Arc::new(tokio::sync::Notify::new());
    let dropped = Arc::new(AtomicBool::new(false));
    let factory = BlockingReloadFactory {
        inner: TestFactory::new(),
        started: Arc::clone(&started),
        dropped: Arc::clone(&dropped),
    };
    let manager = SessionManager::new(factory);
    let session = manager
        .create_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("first")).await.unwrap(),
        ))
        .await
        .unwrap();
    let reload = tokio::spawn({
        let session = session.clone();
        async move { session.reload().await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(1), started.notified())
        .await
        .expect("reload preparation started");

    let (first_close, duplicate_close) =
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            tokio::join!(
                manager.close_session(&session),
                manager.close_session(&session)
            )
        })
        .await
        .expect("duplicate closes must not wait forever behind reload");
    assert!(
        (first_close.is_ok()
            && matches!(duplicate_close, Err(SessionManagerError::UnknownSession)))
            || (duplicate_close.is_ok()
                && matches!(first_close, Err(SessionManagerError::UnknownSession)))
    );
    assert!(dropped.load(Ordering::Acquire));
    assert!(matches!(
        reload.await.unwrap(),
        Err(SessionManagerError::Session(SessionError::Closed))
    ));
    assert!(session.current().is_closed());
    assert!(manager.sessions().is_empty());

    let second = manager
        .create_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("second")).await.unwrap(),
        ))
        .await
        .expect("per-session close must leave the manager open");
    manager.close_session(&second).await.unwrap();
}

#[tokio::test]
async fn owner_close_cancels_unpublished_descendant_reload_before_lifecycle_gate() {
    let repo = InMemorySessionRepository::new();
    let started = Arc::new(tokio::sync::Notify::new());
    let dropped = Arc::new(AtomicBool::new(false));
    let factory = BlockingReloadFactory {
        inner: TestFactory::new(),
        started: Arc::clone(&started),
        dropped: Arc::clone(&dropped),
    };
    let manager = SessionManager::new(factory);
    let owner = manager
        .create_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("owner")).await.unwrap(),
        ))
        .await
        .unwrap();
    let child = manager
        .create_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("child")).await.unwrap(),
        ))
        .await
        .unwrap();
    let grandchild = manager
        .create_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("grandchild"))
                .await
                .unwrap(),
        ))
        .await
        .unwrap();
    manager
        .inner
        .isolated_sessions
        .restore(owner.registration_id().to_owned(), child.clone());
    manager
        .inner
        .isolated_sessions
        .restore(child.registration_id().to_owned(), grandchild.clone());
    let reload = tokio::spawn({
        let grandchild = grandchild.clone();
        async move { grandchild.reload().await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(1), started.notified())
        .await
        .expect("grandchild reload preparation started");

    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        manager.close_session(&owner),
    )
    .await
    .expect("owner close must not wait forever behind a descendant reload")
    .unwrap();
    assert!(dropped.load(Ordering::Acquire));
    assert!(matches!(
        reload.await.unwrap(),
        Err(SessionManagerError::Session(SessionError::Closed))
    ));
    assert!(owner.current().is_closed());
    assert!(child.current().is_closed());
    assert!(grandchild.current().is_closed());
    assert!(manager.sessions().is_empty());

    let sibling = manager
        .create_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("sibling")).await.unwrap(),
        ))
        .await
        .expect("tree close must leave the manager open");
    manager.close_session(&sibling).await.unwrap();
}

#[tokio::test]
async fn manager_shutdown_cancels_an_unpublished_reload_before_waiting_for_the_lifecycle_gate() {
    let repo = InMemorySessionRepository::new();
    let started = Arc::new(tokio::sync::Notify::new());
    let dropped = Arc::new(AtomicBool::new(false));
    let factory = BlockingReloadFactory {
        inner: TestFactory::new(),
        started: Arc::clone(&started),
        dropped: Arc::clone(&dropped),
    };
    let manager = SessionManager::new(factory);
    let session = manager
        .create_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("session")).await.unwrap(),
        ))
        .await
        .unwrap();
    let reload = tokio::spawn({
        let session = session.clone();
        async move { session.reload().await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(1), started.notified())
        .await
        .expect("reload preparation started");

    tokio::time::timeout(std::time::Duration::from_secs(1), manager.shutdown())
        .await
        .expect("shutdown must not wait forever behind reload")
        .unwrap();
    assert!(dropped.load(Ordering::Acquire));
    assert!(matches!(
        reload.await.unwrap(),
        Err(SessionManagerError::Closed)
    ));
    assert!(session.current().is_closed());
}

#[tokio::test]
async fn reload_rebuilds_the_whole_session_and_manager_shutdown_is_idempotent() {
    let repo = InMemorySessionRepository::new();
    let key = InMemorySessionRepository::storage_key_for("session");
    let factory = TestFactory::new();
    let manager = SessionManager::new(factory.clone());
    let session = manager
        .create_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("session")).await.unwrap(),
        ))
        .await
        .unwrap();
    let first = session.current();
    assert!(repo.read_document(&key).await.is_err());

    session.reload().await.unwrap();

    assert!(!Arc::ptr_eq(&first, &session.current()));
    assert_eq!(session.location().storage_key(), Some(key.as_str()));
    assert!(repo.read_document(&key).await.is_err());
    assert!(!session.current().store().is_materialized());
    assert_eq!(
        factory.events(),
        vec![
            "prepare:Startup",
            "start:Startup",
            "prepare:Reload",
            "shutdown:Reload",
            "start:Reload",
        ]
    );

    manager.shutdown().await.unwrap();
    manager.shutdown().await.unwrap();
    assert_eq!(
        factory.events().last().map(String::as_str),
        Some("shutdown:Quit")
    );
    assert!(matches!(
        session.reload().await.unwrap_err(),
        SessionManagerError::Closed
    ));
}

#[tokio::test]
async fn plugin_call_before_first_publication_waits_then_succeeds() {
    use pi_contract::{
        IsolatedSessionOptions, IsolatedSessionRequest, PresentationMode, SessionContextAccess,
    };
    use pi_test_support::ScriptedTurn;

    type LaunchedChildHandle =
        tokio::task::JoinHandle<Result<pi_contract::IsolatedSessionId, PluginContextError>>;

    struct StartupLaunchPlugin {
        access: Arc<crate::PiPluginContext>,
        entered_start: Arc<tokio::sync::Notify>,
        release_start: Arc<tokio::sync::Notify>,
        launched: Arc<StdMutex<Option<LaunchedChildHandle>>>,
    }

    #[pi_contract::plugin]
    impl Plugin for StartupLaunchPlugin {
        fn id(&self) -> PluginId {
            PluginId::new("startup-launch")
        }

        async fn session_start(
            &self,
            _context: &SessionPluginContext,
            event: &SessionStartEvent,
        ) -> Result<(), PluginError> {
            if event.reason != SessionStartReason::Startup {
                return Ok(());
            }
            let access = Arc::clone(&self.access);
            let task = tokio::spawn(async move {
                access
                    .launch_isolated_session(
                        pi_contract::PluginContextScope::Base,
                        IsolatedSessionRequest {
                            input: pi_core::CustomMessageContent::Text("hello child".into()),
                            options: IsolatedSessionOptions::default(),
                        },
                        Vec::new(),
                    )
                    .await
            });
            *self
                .launched
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(task);
            self.entered_start.notify_one();
            self.release_start.notified().await;
            Ok(())
        }
    }

    let entered_start = Arc::new(tokio::sync::Notify::new());
    let release_start = Arc::new(tokio::sync::Notify::new());
    let launched = Arc::new(StdMutex::new(None));
    let observed_handles = Arc::new(StdMutex::new(Vec::<GenerationHandle>::new()));
    let binding = crate::PluginContextBinding::new();

    let manager = SessionManager::new({
        let entered_start = Arc::clone(&entered_start);
        let release_start = Arc::clone(&release_start);
        let launched = Arc::clone(&launched);
        let observed_handles = Arc::clone(&observed_handles);
        let binding = binding.clone();
        move |request: SessionGenerationRequest| {
            let entered_start = Arc::clone(&entered_start);
            let release_start = Arc::clone(&release_start);
            let launched = Arc::clone(&launched);
            let observed_handles = Arc::clone(&observed_handles);
            let binding = binding.clone();
            async move {
                let access = Arc::new(crate::PiPluginContext::new(
                    PresentationMode::Print,
                    binding,
                ));
                let mut builder = request
                    .generation_overlay
                    .apply_to(PiRuntime::builder())
                    .plugin_context(Arc::clone(&access) as Arc<dyn pi_contract::PluginContext>)
                    .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
                        "child answer".into(),
                    )]))
                    .agent_options(AgentOptions {
                        provider_id: ProviderId::new("scripted"),
                        model_id: ModelId::new("test"),
                        ..AgentOptions::default()
                    });
                if request.generation_overlay.execution_origin()
                    == pi_contract::SessionExecutionOrigin::User
                {
                    builder = builder.plugin(StartupLaunchPlugin {
                        access: Arc::clone(&access),
                        entered_start,
                        release_start,
                        launched,
                    });
                }
                let runtime = builder.build()?;
                Ok(
                    PreparedSessionGeneration::new(runtime, SessionOptions::default())
                        .bind_plugin_context(access)
                        .bind_generation(move |handle| {
                            observed_handles
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner)
                                .push(handle);
                        }),
                )
            }
        }
    });

    let create = tokio::spawn({
        let manager = manager.clone();
        async move {
            manager
                .create_session(pi_session::CreateSessionOptions::ephemeral())
                .await
        }
    });

    tokio::time::timeout(std::time::Duration::from_secs(2), entered_start.notified())
        .await
        .expect("session_start entered");

    // Yield to confirm the spawned launch stays pending on ManagedOwnerLatch before publication.
    tokio::task::yield_now().await;
    {
        let guard = launched
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        assert!(
            !guard.as_ref().expect("launch task spawned").is_finished(),
            "plugin call must wait for initial owner publication instead of failing unbound"
        );
    }

    release_start.notify_one();
    let session = tokio::time::timeout(std::time::Duration::from_secs(2), create)
        .await
        .expect("create_session finished")
        .unwrap()
        .unwrap();

    let task = launched
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take()
        .expect("launch task");
    let child_id = tokio::time::timeout(std::time::Duration::from_secs(2), task)
        .await
        .expect("waiting plugin launch completed after publication")
        .unwrap()
        .expect("isolated child launch succeeded");

    let outcome = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        session.children().wait(&child_id),
    )
    .await
    .expect("child completed")
    .unwrap();
    assert!(!outcome.is_aborted());

    {
        let handles = observed_handles
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        assert!(handles[0].ptr_eq(&session.current_generation()));
    }

    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn owner_latch_drop_without_publish_unblocks_waiter() {
    use pi_contract::{
        IsolatedSessionOptions, IsolatedSessionRequest, PresentationMode, SessionContextAccess,
    };

    let access = Arc::new(crate::PiPluginContext::new(
        PresentationMode::Print,
        crate::PluginContextBinding::new(),
    ));
    let runtime = PiRuntime::builder()
        .plugin_context(Arc::clone(&access) as Arc<dyn pi_contract::PluginContext>)
        .provider(ScriptedProviderPlugin::scripted([]))
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .build()
        .unwrap();
    let generation = Generation::create_ephemeral(runtime, SessionOptions::default())
        .await
        .unwrap();
    let (latch, guard) = crate::management::OwnerLatchGuard::new();
    access.bind_generation(Arc::clone(&generation), Some(latch));

    let waiting = tokio::spawn({
        let access = Arc::clone(&access);
        async move {
            access
                .launch_isolated_session(
                    pi_contract::PluginContextScope::Base,
                    IsolatedSessionRequest {
                        input: pi_core::CustomMessageContent::Text("never runs".into()),
                        options: IsolatedSessionOptions::default(),
                    },
                    Vec::new(),
                )
                .await
        }
    });

    tokio::task::yield_now().await;
    assert!(!waiting.is_finished());

    // Simulate preparation failure/rollback by dropping the guard without publishing.
    drop(guard);

    let result = tokio::time::timeout(std::time::Duration::from_secs(2), waiting)
        .await
        .expect("dropping OwnerLatchGuard must unblock waiters")
        .unwrap();
    assert!(matches!(result, Err(PluginContextError::Unbound)));
    generation.shutdown().await;
}

#[tokio::test]
async fn plugin_call_during_replacement_targets_published_generation() {
    use pi_contract::{
        CustomEntryInput, IsolatedSessionOptions, IsolatedSessionRequest, PluginContextScope,
        PresentationMode, SessionContextAccess,
    };
    use pi_test_support::ScriptedTurn;

    struct PauseReloadStartPlugin {
        entered_reload_start: Arc<tokio::sync::Notify>,
        release_reload_start: Arc<tokio::sync::Notify>,
    }

    #[pi_contract::plugin]
    impl Plugin for PauseReloadStartPlugin {
        fn id(&self) -> PluginId {
            PluginId::new("pause-reload-start")
        }

        async fn session_start(
            &self,
            _context: &SessionPluginContext,
            event: &SessionStartEvent,
        ) -> Result<(), PluginError> {
            if event.reason == SessionStartReason::Reload {
                self.entered_reload_start.notify_one();
                self.release_reload_start.notified().await;
            }
            Ok(())
        }
    }

    let entered_reload_start = Arc::new(tokio::sync::Notify::new());
    let release_reload_start = Arc::new(tokio::sync::Notify::new());
    let contexts = Arc::new(StdMutex::new(Vec::<Arc<crate::PiPluginContext>>::new()));
    let handles = Arc::new(StdMutex::new(Vec::<GenerationHandle>::new()));
    let binding = crate::PluginContextBinding::new();

    let manager = SessionManager::new({
        let entered_reload_start = Arc::clone(&entered_reload_start);
        let release_reload_start = Arc::clone(&release_reload_start);
        let contexts = Arc::clone(&contexts);
        let handles = Arc::clone(&handles);
        let binding = binding.clone();
        move |request: SessionGenerationRequest| {
            let entered_reload_start = Arc::clone(&entered_reload_start);
            let release_reload_start = Arc::clone(&release_reload_start);
            let contexts = Arc::clone(&contexts);
            let handles = Arc::clone(&handles);
            let binding = binding.clone();
            async move {
                let access = Arc::new(crate::PiPluginContext::new(
                    PresentationMode::Print,
                    binding,
                ));
                let mut builder = request
                    .generation_overlay
                    .apply_to(PiRuntime::builder())
                    .plugin_context(Arc::clone(&access) as Arc<dyn pi_contract::PluginContext>)
                    .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
                        "isolated answer".into(),
                    )]))
                    .agent_options(AgentOptions {
                        provider_id: ProviderId::new("scripted"),
                        model_id: ModelId::new("test"),
                        ..AgentOptions::default()
                    });
                if request.generation_overlay.execution_origin()
                    == pi_contract::SessionExecutionOrigin::User
                {
                    builder = builder.plugin(PauseReloadStartPlugin {
                        entered_reload_start,
                        release_reload_start,
                    });
                    contexts
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .push(Arc::clone(&access));
                }
                let runtime = builder.build()?;
                let record_handle = request.generation_overlay.execution_origin()
                    == pi_contract::SessionExecutionOrigin::User;
                let prepared = PreparedSessionGeneration::new(runtime, SessionOptions::default())
                    .bind_plugin_context(access);
                if record_handle {
                    Ok(prepared.bind_generation(move |handle| {
                        handles
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .push(handle);
                    }))
                } else {
                    Ok(prepared)
                }
            }
        }
    });

    let session = manager
        .create_session(pi_session::CreateSessionOptions::ephemeral())
        .await
        .unwrap();
    let gen1_handle = session.current_generation();
    let gen1_plugin_handle = pi_contract::CommandContextParts::new(
        session
            .current()
            .plugin_context(PluginContextScope::Command),
    );

    let reload = tokio::spawn({
        let session = session.clone();
        async move { session.reload().await }
    });

    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        entered_reload_start.notified(),
    )
    .await
    .expect("reload entered new generation session_start");

    let (gen1_ctx, gen2_ctx) = {
        let list = contexts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        assert_eq!(list.len(), 2);
        (Arc::clone(&list[0]), Arc::clone(&list[1]))
    };

    // Old generation is already closed and retired; neither its PluginContextHandle
    // nor its underlying PiPluginContext may write into the closed generation.
    assert!(gen1_handle.is_closed());
    assert!(matches!(
        gen1_plugin_handle
            .session
            .append_entry("stale-handle", None)
            .await,
        Err(PluginContextError::Retired)
    ));
    assert!(matches!(
        gen1_ctx
            .append_entry_with_receipt(CustomEntryInput {
                custom_type: "stale-direct".into(),
                data: None,
            })
            .await,
        Err(PluginContextError::Retired)
    ));

    // New generation's context writes cleanly into the incoming generation, and a
    // managed call waits for replacement publication to finish before targeting it.
    let gen2_receipt = gen2_ctx
        .append_entry_with_receipt(CustomEntryInput {
            custom_type: "during-reload".into(),
            data: None,
        })
        .await
        .expect("new generation context accepts writes during activation");
    let launch_during_reload = tokio::spawn({
        let gen2_ctx = Arc::clone(&gen2_ctx);
        async move {
            gen2_ctx
                .launch_isolated_session(
                    PluginContextScope::Base,
                    IsolatedSessionRequest {
                        input: pi_core::CustomMessageContent::Text("after publish".into()),
                        options: IsolatedSessionOptions::default(),
                    },
                    Vec::new(),
                )
                .await
        }
    });

    release_reload_start.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(2), reload)
        .await
        .expect("reload completed")
        .unwrap()
        .unwrap();

    let gen2_handle = session.current_generation();
    assert!(!gen1_handle.ptr_eq(&gen2_handle));
    assert!(
        handles
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)[1]
            .ptr_eq(&gen2_handle)
    );
    assert!(gen2_handle.history().get_entry(&gen2_receipt.id).is_some());

    // After gen2 is published, even a retained direct context resolves to the
    // newly published generation rather than the closed old one.
    let post_publish = gen1_ctx
        .append_entry_with_receipt(CustomEntryInput {
            custom_type: "after-publish".into(),
            data: None,
        })
        .await
        .expect("post-publish fallback targets published generation");
    assert!(gen2_handle.history().get_entry(&post_publish.id).is_some());

    let child_id = tokio::time::timeout(std::time::Duration::from_secs(2), launch_during_reload)
        .await
        .expect("managed call completed after publication")
        .unwrap()
        .expect("child launched against published session");
    let outcome = session.children().wait(&child_id).await.unwrap();
    assert!(!outcome.is_aborted());

    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn session_outer_loop_refreshes_stale_generation_and_respects_abort_epoch() {
    use pi_test_support::ScriptedTurn;

    let revision = Arc::new(AtomicUsize::new(0));
    let builds = Arc::new(AtomicUsize::new(0));
    let pause_next = Arc::new(AtomicBool::new(false));
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());

    let manager = SessionManager::new({
        let revision = Arc::clone(&revision);
        let builds = Arc::clone(&builds);
        let pause_next = Arc::clone(&pause_next);
        let entered = Arc::clone(&entered);
        let release = Arc::clone(&release);
        move |_request: SessionGenerationRequest| {
            let revision = Arc::clone(&revision);
            let builds = Arc::clone(&builds);
            let pause_next = Arc::clone(&pause_next);
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            async move {
                let build_index = builds.fetch_add(1, Ordering::AcqRel);
                if build_index > 0 && pause_next.swap(false, Ordering::AcqRel) {
                    entered.notify_one();
                    release.notified().await;
                }
                let baseline = revision.load(Ordering::Acquire);
                let runtime = PiRuntime::builder()
                    .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
                        format!("rev-{baseline}"),
                    )]))
                    .agent_options(AgentOptions {
                        provider_id: ProviderId::new("scripted"),
                        model_id: ModelId::new("test"),
                        ..AgentOptions::default()
                    })
                    .build()?;
                Ok(PreparedSessionGeneration::new(
                    runtime,
                    SessionOptions::default().generation_freshness(Arc::new(move || {
                        Ok(revision.load(Ordering::Acquire) != baseline)
                    })),
                ))
            }
        }
    });

    let session = manager
        .create_session(pi_session::CreateSessionOptions::ephemeral())
        .await
        .unwrap();
    let gen0 = session.current_generation();

    revision.store(1, Ordering::Release);
    pause_next.store(true, Ordering::Release);
    let cancelled = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("cancel while refreshing").await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), entered.notified())
        .await
        .expect("refresh entered");
    session.abort();
    release.notify_one();
    let result = tokio::time::timeout(std::time::Duration::from_secs(2), cancelled)
        .await
        .expect("aborted prompt finished")
        .unwrap();
    assert!(matches!(result, Err(SessionError::Cancelled(_))));
    assert!(!gen0.ptr_eq(&session.current_generation()));
    assert!(
        session
            .current_generation()
            .history()
            .load()
            .unwrap()
            .messages()
            .is_empty()
    );

    let outcome = session.prompt("after cancel").await.unwrap();
    assert!(matches!(outcome, crate::PromptOutcome::Agent(_)));
    assert_eq!(builds.load(Ordering::Acquire), 2);
    let doc = session.current_generation().history().load().unwrap();
    let text = serde_json::to_string(&doc.messages()).unwrap();
    assert!(text.contains("rev-1"));
    assert!(!text.contains("cancel while refreshing"));

    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn generation_handle_exposes_read_only_identity_location_and_observers() {
    let repo = InMemorySessionRepository::new();
    let key = InMemorySessionRepository::storage_key_for("handle-test");
    let manager = SessionManager::new(RepositorySessionFactory::new(
        repo.clone(),
        TestFactory::new(),
    ));
    let session = manager
        .create_session(pi_session::CreateSessionOptions::journal(
            repo.create(&SessionHeader::new("handle-test"))
                .await
                .unwrap(),
        ))
        .await
        .unwrap();

    let handle = session.current_generation();
    let weak = handle.downgrade();
    assert_eq!(handle.id(), session.id());
    assert_eq!(
        handle.location(),
        crate::SessionLocation::Memory { key: key.clone() }
    );
    assert_eq!(handle.location(), session.location());
    assert_eq!(handle.history().id(), session.id());
    assert_eq!(
        handle.catalog().generation(),
        session.current().catalog().generation()
    );
    assert!(handle.desired_active_tools().unwrap().is_empty());
    assert!(!handle.is_closed());
    assert!(
        weak.upgrade()
            .is_some_and(|upgraded| upgraded.ptr_eq(&handle))
    );
    assert!(weak.ptr_eq(&handle.downgrade()));

    let seen = Arc::new(AtomicUsize::new(0));
    struct CountObserver(Arc<AtomicUsize>);
    impl crate::SessionEventObserver for CountObserver {
        fn on_event(&self, _event: &crate::RevisionedAgentSessionEvent) -> Result<(), String> {
            self.0.fetch_add(1, Ordering::AcqRel);
            Ok(())
        }
    }
    let _guard = handle.observe_events(Arc::new(CountObserver(Arc::clone(&seen))));
    session
        .current()
        .notify_plugin("ping".into(), crate::NoticeLevel::Info);
    assert_eq!(seen.load(Ordering::Acquire), 1);

    manager.shutdown().await.unwrap();
    assert!(handle.is_closed());
    drop(handle);
    drop(session);
    assert!(weak.upgrade().is_none());
}

#[tokio::test]
async fn explicit_replacement_cancels_submission_waiting_on_activity_gate() {
    use pi_test_support::ScriptedTurn;

    let builds = Arc::new(AtomicUsize::new(0));
    let manager = SessionManager::new({
        let builds = Arc::clone(&builds);
        move |_request: SessionGenerationRequest| {
            let builds = Arc::clone(&builds);
            async move {
                let build_index = builds.fetch_add(1, Ordering::AcqRel);
                let turns = if build_index == 0 {
                    vec![ScriptedTurn::WaitForAbort]
                } else {
                    vec![ScriptedTurn::Text("unexpected gen2 reply".into())]
                };
                let runtime = PiRuntime::builder()
                    .provider(ScriptedProviderPlugin::scripted(turns))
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
    });

    let session = manager
        .create_session(pi_session::CreateSessionOptions::ephemeral())
        .await
        .unwrap();
    let gen1 = session.current_generation();
    let started = Arc::new(tokio::sync::Notify::new());
    struct AgentStartObserver(Arc<tokio::sync::Notify>);
    impl crate::SessionEventObserver for AgentStartObserver {
        fn on_event(&self, event: &crate::RevisionedAgentSessionEvent) -> Result<(), String> {
            if matches!(
                &event.event,
                crate::AgentSessionEvent::Agent(agent)
                    if matches!(agent.as_ref(), pi_core::AgentEvent::AgentStart)
            ) {
                self.0.notify_one();
            }
            Ok(())
        }
    }
    let _observer = gen1.observe_events(Arc::new(AgentStartObserver(Arc::clone(&started))));

    let active_run = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("hold gen1 busy").await }
    });

    tokio::time::timeout(std::time::Duration::from_secs(2), started.notified())
        .await
        .expect("gen1 started active run");

    let waiting_submission = tokio::spawn({
        let session = session.clone();
        async move {
            session
                .run_messages(vec![Message::user(UserMessage::text(
                    "stale-conversation-message",
                    2,
                ))])
                .await
        }
    });

    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert!(
        !waiting_submission.is_finished(),
        "submission must be waiting on gen1's activity gate before replacement"
    );

    let outcome = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        session.replace_session(pi_session::CreateSessionOptions::ephemeral()),
    )
    .await
    .expect("replacement completed")
    .unwrap();
    assert_eq!(outcome, SessionReplacement::Replaced);
    assert!(!gen1.ptr_eq(&session.current_generation()));

    let waiting_result =
        tokio::time::timeout(std::time::Duration::from_secs(2), waiting_submission)
            .await
            .expect("waiting submission completed")
            .unwrap();
    assert!(
        matches!(waiting_result, Err(SessionError::Cancelled(_))),
        "expected waiting submission to be cancelled across explicit replacement, got {waiting_result:?}"
    );
    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), active_run)
        .await
        .expect("aborted active run finished");

    assert!(
        session
            .current_generation()
            .history()
            .load()
            .unwrap()
            .messages()
            .is_empty(),
        "aborted pre-replacement submission must never execute against the new generation"
    );

    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn shutdown_cancels_submission_waiting_on_activity_gate() {
    use pi_test_support::ScriptedTurn;

    let manager = SessionManager::new(|_request: SessionGenerationRequest| async {
        let runtime = PiRuntime::builder()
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
    });

    let session = manager
        .create_session(pi_session::CreateSessionOptions::ephemeral())
        .await
        .unwrap();
    let started = Arc::new(tokio::sync::Notify::new());
    struct AgentStartObserver(Arc<tokio::sync::Notify>);
    impl crate::SessionEventObserver for AgentStartObserver {
        fn on_event(&self, event: &crate::RevisionedAgentSessionEvent) -> Result<(), String> {
            if matches!(
                &event.event,
                crate::AgentSessionEvent::Agent(agent)
                    if matches!(agent.as_ref(), pi_core::AgentEvent::AgentStart)
            ) {
                self.0.notify_one();
            }
            Ok(())
        }
    }
    let _observer = session
        .current_generation()
        .observe_events(Arc::new(AgentStartObserver(Arc::clone(&started))));

    let active_run = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("hold busy until shutdown").await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), started.notified())
        .await
        .expect("active run started");

    let waiting_submission = tokio::spawn({
        let session = session.clone();
        async move {
            session
                .run_messages(vec![Message::user(UserMessage::text(
                    "cancelled-by-shutdown",
                    2,
                ))])
                .await
        }
    });
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert!(!waiting_submission.is_finished());

    manager.close_session(&session).await.unwrap();
    let waiting_result =
        tokio::time::timeout(std::time::Duration::from_secs(2), waiting_submission)
            .await
            .expect("waiting submission completed after shutdown")
            .unwrap();
    assert!(
        matches!(waiting_result, Err(SessionError::Cancelled(_))),
        "expected waiting submission to be cancelled by shutdown, got {waiting_result:?}"
    );
    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), active_run)
        .await
        .expect("aborted active run finished");
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn command_switching_session_and_transforming_input_is_not_cancelled() {
    use pi_contract::{Command, CommandContext, CommandError, CommandOutcome, CommandSpec};
    use pi_test_support::ScriptedTurn;

    struct SwitchAndTransformCommand;

    #[async_trait]
    impl Command for SwitchAndTransformCommand {
        fn spec(&self) -> CommandSpec {
            CommandSpec {
                name: "switch-run".into(),
                description: "Reload session then transform input".into(),
                argument_hint: None,
            }
        }

        async fn execute(
            &self,
            context: CommandContext,
            _arguments: String,
        ) -> Result<CommandOutcome, CommandError> {
            context.session.reload().await?;
            Ok(CommandOutcome::TransformInput(
                "transformed after reload".into(),
            ))
        }
    }

    struct SwitchCommandPlugin;

    #[pi_contract::plugin]
    impl Plugin for SwitchCommandPlugin {
        fn id(&self) -> PluginId {
            PluginId::new("switch-command-plugin")
        }

        fn register(
            &self,
            context: &mut pi_contract::RegisterContext<'_>,
        ) -> pi_contract::Result<()> {
            context.register_command(Arc::new(SwitchAndTransformCommand))?;
            Ok(())
        }
    }

    let builds = Arc::new(AtomicUsize::new(0));
    let binding = crate::PluginContextBinding::new();
    let manager = SessionManager::new({
        let builds = Arc::clone(&builds);
        let binding = binding.clone();
        move |request: SessionGenerationRequest| {
            let builds = Arc::clone(&builds);
            let binding = binding.clone();
            async move {
                let build_index = builds.fetch_add(1, Ordering::AcqRel);
                let access = Arc::new(crate::PiPluginContext::new(
                    pi_contract::PresentationMode::Print,
                    binding,
                ));
                let runtime = request
                    .generation_overlay
                    .apply_to(PiRuntime::builder())
                    .plugin_context(Arc::clone(&access) as Arc<dyn pi_contract::PluginContext>)
                    .plugin(SwitchCommandPlugin)
                    .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
                        format!("reply-from-gen-{build_index}"),
                    )]))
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
    });

    let session = manager
        .create_session(pi_session::CreateSessionOptions::ephemeral())
        .await
        .unwrap();
    let gen0 = session.current_generation();

    let outcome = session
        .prompt("/switch-run")
        .await
        .expect("command switching session and transforming input must not self-cancel");
    assert!(matches!(outcome, crate::PromptOutcome::Agent(_)));
    assert!(!gen0.ptr_eq(&session.current_generation()));
    assert_eq!(builds.load(Ordering::Acquire), 2);

    let messages = session
        .current_generation()
        .history()
        .load()
        .unwrap()
        .messages();
    let serialized = serde_json::to_string(&messages).unwrap();
    assert!(serialized.contains("transformed after reload"));
    assert!(serialized.contains("reply-from-gen-1"));

    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn plugin_message_delivery_refreshes_stale_generation_and_respects_abort_epoch() {
    use pi_contract::{
        PluginContextScope, PresentationMode, SendMessageOptions, SendUserMessageOptions,
        SessionContextAccess,
    };
    use pi_core::{CustomMessageContent, CustomMessageInput};
    use pi_test_support::ScriptedTurn;

    struct AgentEndNotifyPlugin(tokio::sync::watch::Sender<usize>);

    #[pi_contract::plugin]
    impl Plugin for AgentEndNotifyPlugin {
        fn id(&self) -> PluginId {
            PluginId::new("agent-end-notify")
        }

        async fn agent_end(
            &self,
            _context: pi_contract::AgentPluginContext,
            _event: pi_contract::AgentEndEvent,
        ) -> Result<(), PluginError> {
            self.0.send_modify(|count| *count += 1);
            Ok(())
        }
    }

    struct ErrorNoticeObserver(tokio::sync::watch::Sender<usize>);

    impl crate::SessionEventObserver for ErrorNoticeObserver {
        fn on_event(&self, event: &crate::RevisionedAgentSessionEvent) -> Result<(), String> {
            if matches!(
                event.event,
                crate::AgentSessionEvent::PluginNotice {
                    level: crate::NoticeLevel::Error,
                    ..
                }
            ) {
                self.0.send_modify(|count| *count += 1);
            }
            Ok(())
        }
    }

    let revision = Arc::new(AtomicUsize::new(0));
    let builds = Arc::new(AtomicUsize::new(0));
    let pause_next = Arc::new(AtomicBool::new(false));
    let entered_refresh = Arc::new(tokio::sync::Notify::new());
    let release_refresh = Arc::new(tokio::sync::Notify::new());
    let (agent_end_tx, mut agent_end_rx) = tokio::sync::watch::channel(0usize);
    let (error_notice_tx, mut error_notice_rx) = tokio::sync::watch::channel(0usize);
    let observer_guards = Arc::new(StdMutex::new(Vec::<crate::SessionEventObserverGuard>::new()));
    let contexts = Arc::new(StdMutex::new(Vec::<Arc<crate::PiPluginContext>>::new()));
    let binding = crate::PluginContextBinding::new();

    let manager = SessionManager::new({
        let revision = Arc::clone(&revision);
        let builds = Arc::clone(&builds);
        let pause_next = Arc::clone(&pause_next);
        let entered_refresh = Arc::clone(&entered_refresh);
        let release_refresh = Arc::clone(&release_refresh);
        let agent_end_tx = agent_end_tx.clone();
        let error_notice_tx = error_notice_tx.clone();
        let observer_guards = Arc::clone(&observer_guards);
        let contexts = Arc::clone(&contexts);
        let binding = binding.clone();
        move |request: SessionGenerationRequest| {
            let revision = Arc::clone(&revision);
            let builds = Arc::clone(&builds);
            let pause_next = Arc::clone(&pause_next);
            let entered_refresh = Arc::clone(&entered_refresh);
            let release_refresh = Arc::clone(&release_refresh);
            let agent_end_tx = agent_end_tx.clone();
            let error_notice_tx = error_notice_tx.clone();
            let observer_guards = Arc::clone(&observer_guards);
            let contexts = Arc::clone(&contexts);
            let binding = binding.clone();
            async move {
                let build_index = builds.fetch_add(1, Ordering::AcqRel);
                if build_index > 0 && pause_next.swap(false, Ordering::AcqRel) {
                    entered_refresh.notify_one();
                    release_refresh.notified().await;
                }
                let baseline = revision.load(Ordering::Acquire);
                let access = Arc::new(crate::PiPluginContext::new(
                    PresentationMode::Print,
                    binding,
                ));
                let runtime = request
                    .generation_overlay
                    .apply_to(PiRuntime::builder())
                    .plugin_context(Arc::clone(&access) as Arc<dyn pi_contract::PluginContext>)
                    .plugin(AgentEndNotifyPlugin(agent_end_tx))
                    .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
                        format!("delivered-rev-{baseline}"),
                    )]))
                    .agent_options(AgentOptions {
                        provider_id: ProviderId::new("scripted"),
                        model_id: ModelId::new("test"),
                        ..AgentOptions::default()
                    })
                    .build()?;
                contexts
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(Arc::clone(&access));
                Ok(PreparedSessionGeneration::new(
                    runtime,
                    SessionOptions::default().generation_freshness(Arc::new(move || {
                        Ok(revision.load(Ordering::Acquire) != baseline)
                    })),
                )
                .bind_plugin_context(access)
                .bind_generation(move |handle| {
                    let guard =
                        handle.observe_events(Arc::new(ErrorNoticeObserver(error_notice_tx)));
                    observer_guards
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .push(guard);
                }))
            }
        }
    });

    let session = manager
        .create_session(pi_session::CreateSessionOptions::ephemeral())
        .await
        .unwrap();
    let ctx = || {
        Arc::clone(
            contexts
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .last()
                .expect("latest context"),
        )
    };

    // 1. send_message_and_wait refreshes stale generation before running (DeliveryPlan::Run).
    let gen0 = session.current_generation();
    revision.store(1, Ordering::Release);
    ctx()
        .send_message_and_wait(
            PluginContextScope::Command,
            CustomMessageInput {
                custom_type: "note".into(),
                content: CustomMessageContent::Text("trigger-custom".into()),
                display: true,
                details: None,
            },
            SendMessageOptions {
                trigger_turn: Some(true),
                deliver_as: None,
            },
        )
        .await
        .unwrap();
    let gen1 = session.current_generation();
    assert!(!gen0.ptr_eq(&gen1));
    let serialized = serde_json::to_string(&gen1.history().load().unwrap().messages()).unwrap();
    assert!(serialized.contains("delivered-rev-1"));

    // 2. send_user_message_and_wait with expand_prompt_templates refreshes stale generation (DeliveryPlan::Submit).
    revision.store(2, Ordering::Release);
    ctx()
        .send_user_message_and_wait(
            PluginContextScope::Command,
            CustomMessageContent::Text("trigger-user".into()),
            SendUserMessageOptions {
                deliver_as: None,
                expand_prompt_templates: true,
            },
        )
        .await
        .unwrap();
    let gen2 = session.current_generation();
    assert!(!gen1.ptr_eq(&gen2));
    let serialized = serde_json::to_string(&gen2.history().load().unwrap().messages()).unwrap();
    assert!(serialized.contains("delivered-rev-2"));
    assert_eq!(*agent_end_rx.borrow(), 2);

    // 3. Async send_message respects submission_abort_epoch when aborted mid-refresh.
    revision.store(3, Ordering::Release);
    pause_next.store(true, Ordering::Release);
    ctx()
        .send_message(
            CustomMessageInput {
                custom_type: "aborted".into(),
                content: CustomMessageContent::Text("cancelled-async".into()),
                display: true,
                details: None,
            },
            SendMessageOptions {
                trigger_turn: Some(true),
                deliver_as: None,
            },
            None,
        )
        .await
        .unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        entered_refresh.notified(),
    )
    .await
    .expect("async send_message entered stale refresh");
    session.abort();
    release_refresh.notify_one();
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        error_notice_rx.wait_for(|count| *count >= 1),
    )
    .await
    .expect("aborted async send_message reported cancellation error notice")
    .unwrap();
    let gen3 = session.current_generation();
    assert!(!gen2.ptr_eq(&gen3));
    assert_eq!(*agent_end_rx.borrow(), 2);
    let serialized = serde_json::to_string(&gen3.history().load().unwrap().messages()).unwrap();
    assert!(!serialized.contains("delivered-rev-3"));
    assert!(!serialized.contains("cancelled-async"));

    // 4. Async send_user_message refreshes stale generation and executes on the fresh generation.
    revision.store(4, Ordering::Release);
    ctx()
        .send_user_message(
            CustomMessageContent::Text("async-user-fresh".into()),
            SendUserMessageOptions {
                deliver_as: None,
                expand_prompt_templates: false,
            },
        )
        .await
        .unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        agent_end_rx.wait_for(|count| *count >= 3),
    )
    .await
    .expect("async send_user_message ran on refreshed generation")
    .unwrap();
    let gen4 = session.current_generation();
    assert!(!gen3.ptr_eq(&gen4));
    let serialized = serde_json::to_string(&gen4.history().load().unwrap().messages()).unwrap();
    assert!(serialized.contains("delivered-rev-4"));

    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn plugin_abort_cancels_submission_waiting_on_stale_refresh() {
    use pi_contract::{PresentationMode, SessionContextAccess};
    use pi_test_support::ScriptedTurn;

    let revision = Arc::new(AtomicUsize::new(0));
    let builds = Arc::new(AtomicUsize::new(0));
    let pause_next = Arc::new(AtomicBool::new(false));
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let contexts = Arc::new(StdMutex::new(Vec::<Arc<crate::PiPluginContext>>::new()));
    let binding = crate::PluginContextBinding::new();

    let manager = SessionManager::new({
        let revision = Arc::clone(&revision);
        let builds = Arc::clone(&builds);
        let pause_next = Arc::clone(&pause_next);
        let entered = Arc::clone(&entered);
        let release = Arc::clone(&release);
        let contexts = Arc::clone(&contexts);
        let binding = binding.clone();
        move |request: SessionGenerationRequest| {
            let revision = Arc::clone(&revision);
            let builds = Arc::clone(&builds);
            let pause_next = Arc::clone(&pause_next);
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            let contexts = Arc::clone(&contexts);
            let binding = binding.clone();
            async move {
                let build_index = builds.fetch_add(1, Ordering::AcqRel);
                if build_index > 0 && pause_next.swap(false, Ordering::AcqRel) {
                    entered.notify_one();
                    release.notified().await;
                }
                let baseline = revision.load(Ordering::Acquire);
                let access = Arc::new(crate::PiPluginContext::new(
                    PresentationMode::Print,
                    binding,
                ));
                let runtime = request
                    .generation_overlay
                    .apply_to(PiRuntime::builder())
                    .plugin_context(Arc::clone(&access) as Arc<dyn pi_contract::PluginContext>)
                    .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
                        format!("rev-{baseline}"),
                    )]))
                    .agent_options(AgentOptions {
                        provider_id: ProviderId::new("scripted"),
                        model_id: ModelId::new("test"),
                        ..AgentOptions::default()
                    })
                    .build()?;
                contexts
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(Arc::clone(&access));
                Ok(PreparedSessionGeneration::new(
                    runtime,
                    SessionOptions::default().generation_freshness(Arc::new(move || {
                        Ok(revision.load(Ordering::Acquire) != baseline)
                    })),
                )
                .bind_plugin_context(access))
            }
        }
    });

    let session = manager
        .create_session(pi_session::CreateSessionOptions::ephemeral())
        .await
        .unwrap();
    let gen0_ctx = Arc::clone(
        &contexts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)[0],
    );

    revision.store(1, Ordering::Release);
    pause_next.store(true, Ordering::Release);
    let waiting_prompt = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("cancel via plugin abort").await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), entered.notified())
        .await
        .expect("refresh entered");

    gen0_ctx.abort().expect("plugin abort succeeded");
    release.notify_one();

    let result = tokio::time::timeout(std::time::Duration::from_secs(2), waiting_prompt)
        .await
        .expect("prompt finished after plugin abort")
        .unwrap();
    assert!(matches!(result, Err(SessionError::Cancelled(_))));
    assert!(
        session
            .current_generation()
            .history()
            .load()
            .unwrap()
            .messages()
            .is_empty(),
        "prompt cancelled by PiPluginContext::abort must not execute on refreshed generation"
    );

    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn managed_plugin_context_does_not_fall_through_to_other_session_in_shared_binding() {
    use pi_contract::{
        CustomEntryInput, IsolatedSessionOptions, IsolatedSessionRequest, PluginContextScope,
        PresentationMode, SessionContextAccess,
    };
    use pi_core::CustomMessageContent;
    use pi_test_support::ScriptedTurn;

    type LaunchedChildHandle =
        tokio::task::JoinHandle<Result<pi_contract::IsolatedSessionId, PluginContextError>>;

    struct StartupWaitLaunchPlugin {
        access: Arc<crate::PiPluginContext>,
        entered_start: Arc<tokio::sync::Notify>,
        release_start: Arc<tokio::sync::Notify>,
        launched: Arc<StdMutex<Option<LaunchedChildHandle>>>,
    }

    #[pi_contract::plugin]
    impl Plugin for StartupWaitLaunchPlugin {
        fn id(&self) -> PluginId {
            PluginId::new("startup-wait-launch-shared-binding")
        }

        async fn session_start(
            &self,
            _context: &SessionPluginContext,
            event: &SessionStartEvent,
        ) -> Result<(), PluginError> {
            if event.reason != SessionStartReason::Startup {
                return Ok(());
            }
            let access = Arc::clone(&self.access);
            let task = tokio::spawn(async move {
                access
                    .launch_isolated_session(
                        PluginContextScope::Base,
                        IsolatedSessionRequest {
                            input: CustomMessageContent::Text("child of session2".into()),
                            options: IsolatedSessionOptions::default(),
                        },
                        Vec::new(),
                    )
                    .await
            });
            *self
                .launched
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(task);
            self.entered_start.notify_one();
            self.release_start.notified().await;
            Ok(())
        }
    }

    let binding = crate::PluginContextBinding::new();
    let user_session_count = Arc::new(AtomicUsize::new(0));
    let entered_start = Arc::new(tokio::sync::Notify::new());
    let release_start = Arc::new(tokio::sync::Notify::new());
    let launched = Arc::new(StdMutex::new(None));
    let contexts = Arc::new(StdMutex::new(Vec::<Arc<crate::PiPluginContext>>::new()));

    let manager = SessionManager::new({
        let binding = binding.clone();
        let user_session_count = Arc::clone(&user_session_count);
        let entered_start = Arc::clone(&entered_start);
        let release_start = Arc::clone(&release_start);
        let launched = Arc::clone(&launched);
        let contexts = Arc::clone(&contexts);
        move |request: SessionGenerationRequest| {
            let binding = binding.clone();
            let user_session_count = Arc::clone(&user_session_count);
            let entered_start = Arc::clone(&entered_start);
            let release_start = Arc::clone(&release_start);
            let launched = Arc::clone(&launched);
            let contexts = Arc::clone(&contexts);
            async move {
                let access = Arc::new(crate::PiPluginContext::new(
                    PresentationMode::Print,
                    binding,
                ));
                let mut builder = request
                    .generation_overlay
                    .apply_to(PiRuntime::builder())
                    .plugin_context(Arc::clone(&access) as Arc<dyn pi_contract::PluginContext>)
                    .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
                        "ok".into(),
                    )]))
                    .agent_options(AgentOptions {
                        provider_id: ProviderId::new("scripted"),
                        model_id: ModelId::new("test"),
                        ..AgentOptions::default()
                    });
                if request.generation_overlay.execution_origin()
                    == pi_contract::SessionExecutionOrigin::User
                {
                    let ordinal = user_session_count.fetch_add(1, Ordering::AcqRel);
                    contexts
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .push(Arc::clone(&access));
                    if ordinal == 1 {
                        builder = builder.plugin(StartupWaitLaunchPlugin {
                            access: Arc::clone(&access),
                            entered_start,
                            release_start,
                            launched,
                        });
                    }
                }
                let runtime = builder.build()?;
                Ok(
                    PreparedSessionGeneration::new(runtime, SessionOptions::default())
                        .bind_plugin_context(access),
                )
            }
        }
    });

    // Keep session1 registered as the sole live session in the shared PluginContextBinding.
    let session1 = manager
        .create_session(pi_session::CreateSessionOptions::ephemeral())
        .await
        .unwrap();
    binding.bind(session1.clone());

    // 1. Pending owner_latch on session2 must wait for session2 publication, NOT fall through to session1.
    let create_session2 = tokio::spawn({
        let manager = manager.clone();
        async move {
            manager
                .create_session(pi_session::CreateSessionOptions::ephemeral())
                .await
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), entered_start.notified())
        .await
        .expect("session2 entered session_start");
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    {
        let guard = launched
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        assert!(
            !guard.as_ref().expect("launch task spawned").is_finished(),
            "session2's pending owner_latch must not fall through to session1 in shared binding"
        );
    }

    release_start.notify_one();
    let session2 = tokio::time::timeout(std::time::Duration::from_secs(2), create_session2)
        .await
        .expect("session2 created")
        .unwrap()
        .unwrap();
    let launch_task = launched
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take()
        .expect("launch task");
    let child_id = tokio::time::timeout(std::time::Duration::from_secs(2), launch_task)
        .await
        .expect("launch completed after session2 published")
        .unwrap()
        .expect("child launched on session2");

    // Child must belong to session2, not session1.
    let outcome = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        session2.children().wait(&child_id),
    )
    .await
    .expect("session2 owns isolated child")
    .unwrap();
    assert!(!outcome.is_aborted());
    assert!(session1.children().wait(&child_id).await.is_err());

    // 2. Dropped pending OwnerLatchGuard with session1 live in shared binding must return Unbound.
    let failed_ctx = Arc::new(crate::PiPluginContext::new(
        PresentationMode::Print,
        binding.clone(),
    ));
    let failed_runtime = PiRuntime::builder()
        .plugin_context(Arc::clone(&failed_ctx) as Arc<dyn pi_contract::PluginContext>)
        .provider(ScriptedProviderPlugin::scripted([]))
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .build()
        .unwrap();
    let failed_gen = Generation::create_ephemeral(failed_runtime, SessionOptions::default())
        .await
        .unwrap();
    let (failed_latch, failed_guard) = crate::management::OwnerLatchGuard::new();
    failed_ctx.bind_generation(Arc::clone(&failed_gen), Some(failed_latch));
    drop(failed_guard);
    let failed_launch = failed_ctx
        .launch_isolated_session(
            PluginContextScope::Base,
            IsolatedSessionRequest {
                input: CustomMessageContent::Text("must fail unbound".into()),
                options: IsolatedSessionOptions::default(),
            },
            Vec::new(),
        )
        .await;
    assert!(
        matches!(failed_launch, Err(PluginContextError::Unbound)),
        "dropped OwnerLatchGuard must return Unbound instead of targeting session1, got {failed_launch:?}"
    );
    failed_gen.shutdown().await;

    // 3. Closed session2 must return Retired / Unbound instead of falling through to session1.
    let session2_ctx = Arc::clone(
        &contexts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)[1],
    );
    let session1_entries_before = session1
        .current_generation()
        .history()
        .load()
        .unwrap()
        .entries
        .len();
    manager.close_session(&session2).await.unwrap();

    assert!(matches!(
        session2_ctx
            .append_entry_with_receipt(CustomEntryInput {
                custom_type: "closed-write".into(),
                data: None,
            })
            .await,
        Err(PluginContextError::Retired)
    ));
    drop(session2);
    assert!(matches!(
        session2_ctx
            .append_entry_with_receipt(CustomEntryInput {
                custom_type: "dropped-write".into(),
                data: None,
            })
            .await,
        Err(PluginContextError::Retired)
    ));
    assert!(matches!(
        session2_ctx.abort_isolated_session(PluginContextScope::Base, child_id),
        Err(PluginContextError::Unbound)
    ));
    assert_eq!(
        session1
            .current_generation()
            .history()
            .load()
            .unwrap()
            .entries
            .len(),
        session1_entries_before,
        "closed session2 context must never write into session1"
    );

    manager.shutdown().await.unwrap();
}
