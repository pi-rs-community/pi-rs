//! Atomic session replacement transactions and slot publication.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use pi_agent::PiRuntime;
use pi_core::{AbortHandle, AbortSignal, ModelSelection};
use serde_json::value::RawValue;
use tokio::sync::watch;

use super::LiveRuntimeScopeId;
use super::generation::{
    PreparedSessionGeneration, SessionGenerationFactory, SessionGenerationOverlay,
    SessionGenerationRequest, SessionPersistenceSnapshot,
};
use super::latch::{ManagedOwnerLatch, SessionStop};
use super::options::SessionPersistenceConfig;
use super::runtime_scope::LiveRuntimeScope;
use crate::runtime::{Generation, PreparedGeneration, SessionRecoveryPlan};
use crate::{
    ForkOptions, ForkPosition, GenerationHandle, OpenedJournal, SessionBeforeForkEvent,
    SessionBeforeSwitchEvent, SessionError, SessionHeader, SessionInitialState, SessionOptions,
    SessionShutdownEvent, SessionShutdownReason, SessionStartEvent, SessionStartReason,
    SessionStore, SessionSwitchReason,
};

#[derive(Debug)]
pub(crate) enum SessionTarget {
    Create {
        persistence: SessionPersistenceConfig,
        metadata: Option<Arc<RawValue>>,
        wire_fields: BTreeMap<String, Arc<RawValue>>,
        parent_session_id: Option<String>,
        session_id: Option<String>,
        created_at: Option<i64>,
    },
    Open {
        locator: String,
        storage_key: String,
    },
    Reuse {
        log: SessionStore,
    },
}

impl SessionTarget {
    pub(crate) fn open(locator: impl Into<String>, storage_key: impl Into<String>) -> Self {
        Self::Open {
            locator: locator.into(),
            storage_key: storage_key.into(),
        }
    }

    pub(crate) fn reuse_store(log: SessionStore) -> Self {
        Self::Reuse { log }
    }

    pub(crate) fn storage_key(&self) -> Option<&str> {
        match self {
            Self::Create { persistence, .. } => persistence.storage_key(),
            Self::Open { storage_key, .. } => (!storage_key.is_empty()).then_some(storage_key),
            Self::Reuse { log } => log.storage_key(),
        }
    }

    pub(crate) fn session_file(&self) -> Option<&Path> {
        match self {
            Self::Create { persistence, .. } => persistence.session_file(),
            Self::Open { .. } => None,
            Self::Reuse { log } => log.session_file(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionReplacement {
    Replaced,
    Cancelled,
}

struct SessionReplacementEvents {
    start: SessionStartEvent,
    shutdown: SessionShutdownEvent,
}

pub(crate) enum ResolvedSessionTransition {
    New {
        target: SessionTarget,
    },
    Resume {
        locator: String,
        storage_key: String,
        log: Option<SessionStore>,
        publication: Option<Box<dyn pi_contract::PreparedSessionSwitch>>,
    },
    Fork {
        entry_id: String,
        position: ForkPosition,
    },
    Reload,
    Refresh,
}

/// Owns the replaceable current [`Generation`].
///
/// Managed replacement is serialized by [`super::SessionManager`]. The current
/// generation is first settled, then the factory prepares the next product
/// generation and this module binds it to the target journal. A preparation
/// failure leaves the current generation active. A successful transition emits
/// old `session_shutdown`, then new `session_start`, then publishes the new
/// handle to subscribers.
#[derive(Clone)]
pub(crate) struct SessionSlot {
    inner: Arc<SessionSlotInner>,
}

pub(crate) struct SessionSlotInner {
    current: watch::Sender<Arc<Generation>>,
    ring: Arc<crate::EventRingBuffer>,
    runtime_scope: std::sync::Mutex<Arc<LiveRuntimeScope>>,
    persistence: std::sync::Mutex<SessionPersistenceSnapshot>,
    owner_latch: Option<Arc<ManagedOwnerLatch>>,
    stop: Arc<SessionStop>,
    state: Arc<SessionSlotState>,
    shutdown_gate: tokio::sync::Mutex<()>,
    factory: Option<Arc<dyn SessionGenerationFactory>>,
    generation_overlay: SessionGenerationOverlay,
}

impl Drop for SessionSlotInner {
    fn drop(&mut self) {
        self.runtime_scope
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .close();
    }
}

#[derive(Default)]
pub(super) struct SessionSlotState {
    pub(super) epoch: AtomicU64,
    submission_abort_epoch: Arc<AtomicU64>,
    pub(super) closed: AtomicBool,
    replacement: std::sync::Mutex<ReplacementCancellationState>,
}

#[derive(Default)]
struct ReplacementCancellationState {
    closing: bool,
    sequence: u64,
    active: Option<(u64, AbortHandle)>,
}

pub(super) struct ReplacementCancellation {
    state: Arc<SessionSlotState>,
    sequence: u64,
    signal: AbortSignal,
}

impl ReplacementCancellation {
    pub(super) fn signal(&self) -> &AbortSignal {
        &self.signal
    }
}

impl Drop for ReplacementCancellation {
    fn drop(&mut self) {
        let mut replacement = self
            .state
            .replacement
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if replacement
            .active
            .as_ref()
            .is_some_and(|(sequence, _)| *sequence == self.sequence)
        {
            replacement.active = None;
        }
    }
}

struct CloseObservation<'a>(&'a SessionSlot);

impl Drop for CloseObservation<'_> {
    fn drop(&mut self) {
        // Wake observers and close the live runtime scope even when shutdown
        // is cancelled while awaiting a hook.
        self.0.runtime_scope_handle().close();
        self.0.inner.current.send_modify(|_| {
            self.0.inner.state.closed.store(true, Ordering::Release);
        });
        self.0.inner.ring.close();
    }
}

struct ScopeTransitionGuard {
    scope: Option<Arc<LiveRuntimeScope>>,
}

impl ScopeTransitionGuard {
    fn new(scope: Arc<LiveRuntimeScope>) -> Self {
        Self { scope: Some(scope) }
    }

    fn disarm(&mut self) {
        self.scope = None;
    }
}

impl Drop for ScopeTransitionGuard {
    fn drop(&mut self) {
        if let Some(scope) = self.scope.take() {
            scope.close();
        }
    }
}

enum ResolvedSessionTarget {
    Create {
        persistence: SessionPersistenceConfig,
        parent_session_id: Option<String>,
        session_id: Option<String>,
        created_at: Option<i64>,
        metadata: Option<Arc<RawValue>>,
        wire_fields: BTreeMap<String, Arc<RawValue>>,
    },
    Existing {
        log: SessionStore,
        recovery: Box<SessionRecoveryPlan>,
    },
}

struct PreparedSessionCandidate {
    session: PreparedGeneration,
    persistence: SessionPersistenceSnapshot,
}

impl PreparedSessionCandidate {
    #[cfg(test)]
    async fn activate(self, event: SessionStartEvent) -> Arc<Generation> {
        self.session.activate(event).await
    }
}

fn snapshot_for_persistence(persistence: &SessionPersistenceConfig) -> SessionPersistenceSnapshot {
    match persistence {
        SessionPersistenceConfig::Ephemeral | SessionPersistenceConfig::Repository => {
            SessionPersistenceSnapshot::Ephemeral
        }
        SessionPersistenceConfig::Journal(journal) => {
            let location = journal.location().clone();
            if location.is_persistent() {
                SessionPersistenceSnapshot::Persistent(location)
            } else {
                SessionPersistenceSnapshot::Ephemeral
            }
        }
    }
}

fn snapshot_for_existing_store(log: &SessionStore) -> SessionPersistenceSnapshot {
    let location = log.location();
    if location.is_persistent() {
        SessionPersistenceSnapshot::Persistent(location)
    } else {
        SessionPersistenceSnapshot::Ephemeral
    }
}

impl ResolvedSessionTarget {
    async fn resolve(
        factory: &dyn SessionGenerationFactory,
        target: SessionTarget,
        reason: SessionStartReason,
        generation_overlay: SessionGenerationOverlay,
        initial_state: Option<SessionInitialState>,
        runtime_scope: LiveRuntimeScopeId,
    ) -> Result<(Self, SessionGenerationRequest, SessionPersistenceSnapshot), SessionError> {
        if initial_state.is_some() && !matches!(&target, SessionTarget::Create { .. }) {
            return Err(SessionError::Runtime(
                "initial runtime state is valid only for a fresh session".to_string(),
            ));
        }
        match target {
            SessionTarget::Create {
                mut persistence,
                metadata,
                wire_fields,
                parent_session_id,
                mut session_id,
                mut created_at,
            } => {
                if matches!(persistence, SessionPersistenceConfig::Repository) {
                    let Some(repo) = factory.session_repository() else {
                        return Err(SessionError::storage(
                            "no session repository configured for persistent session creation",
                        ));
                    };
                    if let Some(id) = &session_id {
                        crate::history::validate_session_id(id)?;
                    }
                    let resolved_id = session_id
                        .clone()
                        .unwrap_or_else(|| crate::next_unique_id("session"));
                    let mut prelim_header = SessionHeader::new(resolved_id.clone());
                    if let Some(ts) = created_at {
                        prelim_header.created_at = ts;
                    }
                    prelim_header.metadata = metadata.clone();
                    for (key, value) in &wire_fields {
                        prelim_header.set_wire_field(key.clone(), Some(Arc::clone(value)))?;
                    }
                    let journal = repo.create(&prelim_header).await?;
                    created_at = Some(prelim_header.created_at);
                    session_id = Some(resolved_id);
                    persistence = SessionPersistenceConfig::Journal(journal);
                }
                let snapshot = snapshot_for_persistence(&persistence);
                let storage_key = persistence.storage_key().map(str::to_owned);
                let session_file = persistence.session_file().map(Path::to_path_buf);
                let request = SessionGenerationRequest {
                    runtime_scope,
                    storage_key,
                    session_file,
                    reason,
                    generation_overlay,
                    initial_state,
                    reload_model: None,
                    reload_registered_tools: None,
                    restored_configuration: None,
                    header_metadata: metadata.clone(),
                    header_wire_fields: wire_fields.clone(),
                };
                Ok((
                    Self::Create {
                        persistence,
                        parent_session_id,
                        session_id,
                        created_at,
                        metadata,
                        wire_fields,
                    },
                    request,
                    snapshot,
                ))
            }
            SessionTarget::Open { locator, .. } => {
                let log = factory.open_session_store(&locator).await?;
                Self::resolve_existing(log, reason, generation_overlay, runtime_scope)
            }
            SessionTarget::Reuse { log } => {
                Self::resolve_existing(log, reason, generation_overlay, runtime_scope)
            }
        }
    }

    fn resolve_existing(
        log: SessionStore,
        reason: SessionStartReason,
        generation_overlay: SessionGenerationOverlay,
        runtime_scope: LiveRuntimeScopeId,
    ) -> Result<(Self, SessionGenerationRequest, SessionPersistenceSnapshot), SessionError> {
        let reload_model = reload_model(&log, reason)?;
        let recovery = SessionRecoveryPlan::prepare(&log)?;
        let restored_configuration = Some(recovery.configuration(&log)?);
        let header = log.header();
        let snapshot = snapshot_for_existing_store(&log);
        let request = SessionGenerationRequest {
            runtime_scope,
            storage_key: log.storage_key().map(str::to_owned),
            session_file: log.session_file().map(Path::to_path_buf),
            reason,
            generation_overlay,
            initial_state: None,
            reload_model,
            reload_registered_tools: None,
            restored_configuration,
            header_metadata: header.metadata,
            header_wire_fields: header.extra,
        };
        Ok((
            Self::Existing {
                log,
                recovery: Box::new(recovery),
            },
            request,
            snapshot,
        ))
    }
}

fn reload_model(
    log: &SessionStore,
    reason: SessionStartReason,
) -> Result<Option<ModelSelection>, SessionError> {
    if reason != SessionStartReason::Reload {
        return Ok(None);
    }
    Ok(log
        .context()?
        .model
        .map(|model| ModelSelection::new(model.provider, model.model_id)))
}

impl SessionSlot {
    pub(crate) async fn create_with_overlay_and_initial_state(
        factory: Arc<dyn SessionGenerationFactory>,
        initial_target: SessionTarget,
        generation_overlay: SessionGenerationOverlay,
        initial_state: Option<SessionInitialState>,
        initial_context: Option<crate::history::IsolatedContextSeed>,
        owner_latch: Arc<ManagedOwnerLatch>,
    ) -> Result<Self, SessionError> {
        let start_event = SessionStartEvent {
            reason: SessionStartReason::Startup,
            previous_session_file: None,
        };
        let runtime_scope = LiveRuntimeScope::new();
        let candidate = Self::prepare_session(
            factory.as_ref(),
            initial_target,
            start_event.reason,
            generation_overlay.clone(),
            initial_state,
            None,
            runtime_scope.id(),
            Some(Arc::clone(&owner_latch)),
        )
        .await?;
        let PreparedSessionCandidate {
            session: prepared,
            persistence,
        } = candidate;
        if let Some(seed) = initial_context {
            prepared.session().initialize_isolated_context(seed).await?;
        }
        runtime_scope.attach_to_generation(&prepared.session());
        let session = prepared.activate(start_event).await;
        let slot = Self::from_parts(
            session,
            Some(factory),
            Some(owner_latch),
            generation_overlay,
            runtime_scope,
            persistence,
        );
        Ok(slot)
    }

    pub(super) async fn create_standalone(
        runtime: PiRuntime,
        persistence: SessionPersistenceConfig,
        options: SessionOptions,
    ) -> Result<Self, SessionError> {
        let snapshot = snapshot_for_persistence(&persistence);
        let runtime_scope = LiveRuntimeScope::new();
        let prepared =
            Generation::prepare_create_with_persistence(runtime, persistence, options).await?;
        runtime_scope.attach_to_generation(&prepared.session());
        let generation = prepared
            .activate(SessionStartEvent {
                reason: SessionStartReason::Startup,
                previous_session_file: None,
            })
            .await;
        Ok(Self::from_parts(
            generation,
            None,
            None,
            SessionGenerationOverlay::default(),
            runtime_scope,
            snapshot,
        ))
    }

    pub(super) async fn open_standalone(
        runtime: PiRuntime,
        opened: OpenedJournal,
        options: SessionOptions,
    ) -> Result<Self, SessionError> {
        let log = SessionStore::from_opened(opened, tokio::runtime::Handle::current())?;
        Self::open_store(runtime, log, options).await
    }

    pub(super) async fn open_store(
        runtime: PiRuntime,
        log: SessionStore,
        options: SessionOptions,
    ) -> Result<Self, SessionError> {
        let snapshot = snapshot_for_existing_store(&log);
        let recovery = SessionRecoveryPlan::prepare(&log)?;
        let runtime_scope = LiveRuntimeScope::new();
        let prepared =
            Generation::prepare_reuse_with_recovery(runtime, log, options, recovery).await?;
        runtime_scope.attach_to_generation(&prepared.session());
        let generation = prepared
            .activate(SessionStartEvent {
                reason: SessionStartReason::Startup,
                previous_session_file: None,
            })
            .await;
        Ok(Self::from_parts(
            generation,
            None,
            None,
            SessionGenerationOverlay::default(),
            runtime_scope,
            snapshot,
        ))
    }

    fn from_parts(
        session: Arc<Generation>,
        factory: Option<Arc<dyn SessionGenerationFactory>>,
        owner_latch: Option<Arc<ManagedOwnerLatch>>,
        generation_overlay: SessionGenerationOverlay,
        runtime_scope: Arc<LiveRuntimeScope>,
        persistence: SessionPersistenceSnapshot,
    ) -> Self {
        session.events.mark_slot_managed();
        let ring = session.events.ring();
        runtime_scope.enter_live(Arc::clone(&session));
        let (current, _) = watch::channel(session);
        Self {
            inner: Arc::new(SessionSlotInner {
                current,
                ring,
                runtime_scope: std::sync::Mutex::new(runtime_scope),
                persistence: std::sync::Mutex::new(persistence),
                stop: owner_latch
                    .as_ref()
                    .map_or_else(Arc::default, |latch| Arc::clone(&latch.stop)),
                owner_latch,
                state: Arc::default(),
                shutdown_gate: tokio::sync::Mutex::new(()),
                factory,
                generation_overlay,
            }),
        }
    }

    pub(crate) fn downgrade(&self) -> Weak<SessionSlotInner> {
        Arc::downgrade(&self.inner)
    }

    pub(crate) fn from_inner(inner: Arc<SessionSlotInner>) -> Self {
        Self { inner }
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.inner.state.closed.load(Ordering::Acquire) || self.session().is_closed()
    }

    pub(crate) fn session(&self) -> Arc<Generation> {
        Arc::clone(&self.inner.current.borrow())
    }

    pub(crate) fn persistence_snapshot(&self) -> SessionPersistenceSnapshot {
        self.inner
            .persistence
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    #[cfg(test)]
    pub(crate) fn subscribe(&self) -> watch::Receiver<Arc<Generation>> {
        self.inner.current.subscribe()
    }

    pub(crate) fn subscribe_ring(
        &self,
        mode: crate::CursorDeliveryMode,
    ) -> crate::SessionEventCursor {
        let cursor = self.inner.ring.subscribe(mode);
        self.session().publish_initial_fallback_notice();
        cursor
    }

    pub(super) fn observe(&self) -> super::SessionObservation {
        super::SessionObservation::from_cursor(
            self.subscribe_ring(crate::CursorDeliveryMode::LossyUiReset),
            self.session(),
        )
    }

    pub(super) fn observe_lossless(&self) -> super::SessionObservation {
        super::SessionObservation::from_cursor(
            self.subscribe_ring(crate::CursorDeliveryMode::LosslessBackpressured {
                high_watermark: 2_048,
            }),
            self.session(),
        )
    }

    pub(crate) fn submission_abort_epoch(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.inner.state.submission_abort_epoch)
    }

    pub(crate) fn stop_signal(&self) -> AbortSignal {
        self.inner.stop.signal()
    }

    fn runtime_scope_handle(&self) -> Arc<LiveRuntimeScope> {
        Arc::clone(
            &self
                .inner
                .runtime_scope
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    fn require_factory(&self) -> Result<&dyn SessionGenerationFactory, SessionError> {
        self.inner
            .factory
            .as_deref()
            .ok_or_else(|| SessionError::Runtime("operation requires a managed session".into()))
    }

    fn replacement_owner_latch(&self) -> Option<Arc<ManagedOwnerLatch>> {
        let latch = self.inner.owner_latch.as_ref()?;
        match latch.weak_owner() {
            Some(owner) => Some(Arc::new(ManagedOwnerLatch::published(
                owner,
                Arc::clone(&self.inner.stop),
            ))),
            None => Some(Arc::clone(latch)),
        }
    }

    pub(super) fn begin_managed_replacement(
        &self,
    ) -> Result<ReplacementCancellation, SessionError> {
        let mut replacement = self
            .inner
            .state
            .replacement
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if replacement.closing || self.inner.state.closed.load(Ordering::Acquire) {
            return Err(SessionError::Closed);
        }
        replacement.sequence = replacement.sequence.saturating_add(1);
        let sequence = replacement.sequence;
        let (abort, signal) = AbortHandle::new();
        replacement.active = Some((sequence, abort));
        Ok(ReplacementCancellation {
            state: Arc::clone(&self.inner.state),
            sequence,
            signal,
        })
    }

    pub(super) fn request_close(&self) {
        let mut replacement = self
            .inner
            .state
            .replacement
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        replacement.closing = true;
        if let Some((_, abort)) = &replacement.active {
            abort.abort();
        }
    }

    fn publish(
        &self,
        next: Arc<Generation>,
        runtime_scope: Arc<LiveRuntimeScope>,
        persistence: SessionPersistenceSnapshot,
    ) {
        self.inner.current.send_modify(|current| {
            *self
                .inner
                .runtime_scope
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::clone(&runtime_scope);
            *self
                .inner
                .persistence
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = persistence;
            *current = Arc::clone(&next);
            let next_epoch = self.inner.state.epoch.fetch_add(1, Ordering::AcqRel) + 1;
            next.events.adopt_shared_ring(
                &self.inner.ring,
                next_epoch,
                GenerationHandle::new(Arc::clone(&next)),
            );
        });
        runtime_scope.enter_live(next);
    }

    pub(crate) async fn transition(
        &self,
        transition: ResolvedSessionTransition,
    ) -> Result<SessionReplacement, SessionError> {
        // SessionManager holds its lifecycle write guard across this
        // entire call. Generation::begin_replacement remains the inner gate
        // against live mutations of the captured generation.
        let current = self.session();
        if current.is_closed() {
            return Err(SessionError::Closed);
        }
        match transition {
            transition @ (ResolvedSessionTransition::New { .. }
            | ResolvedSessionTransition::Resume { .. }) => {
                self.replace_with_switch(current, transition).await
            }
            ResolvedSessionTransition::Fork { entry_id, position } => {
                self.replace_with_fork(current, entry_id, position).await
            }
            ResolvedSessionTransition::Reload => self.replace_with_reload(current, false).await,
            ResolvedSessionTransition::Refresh => self.replace_with_reload(current, true).await,
        }
    }

    /// Executes the shared Pi switch transaction for new and resume.
    async fn replace_with_switch(
        &self,
        current: Arc<Generation>,
        transition: ResolvedSessionTransition,
    ) -> Result<SessionReplacement, SessionError> {
        let before_event = match &transition {
            ResolvedSessionTransition::New { .. } => SessionBeforeSwitchEvent {
                reason: SessionSwitchReason::New,
                target_session_file: None,
            },
            ResolvedSessionTransition::Resume { locator, log, .. } => SessionBeforeSwitchEvent {
                reason: SessionSwitchReason::Resume,
                target_session_file: log
                    .as_ref()
                    .and_then(|log| log.session_file().map(Path::to_path_buf))
                    .or_else(|| (!locator.is_empty()).then(|| PathBuf::from(locator))),
            },
            ResolvedSessionTransition::Fork { .. }
            | ResolvedSessionTransition::Reload
            | ResolvedSessionTransition::Refresh => {
                unreachable!("fork and reload have dedicated replacement transactions")
            }
        };
        let before = current
            .plugin_driver()
            .session_before_switch(current.session_dispatch_context(), &before_event)
            .await;
        if before.is_some_and(|result| result.cancel) {
            return Ok(SessionReplacement::Cancelled);
        }

        let previous_session_file = current.store().session_file().map(Path::to_path_buf);
        let (target, start_reason, shutdown_reason, target_session_file, publication) =
            match transition {
                ResolvedSessionTransition::New { target } => {
                    let target_session_file = target.session_file().map(Path::to_path_buf);
                    (
                        target,
                        SessionStartReason::New,
                        SessionShutdownReason::New,
                        target_session_file,
                        None,
                    )
                }
                ResolvedSessionTransition::Resume {
                    locator,
                    storage_key,
                    log,
                    publication,
                } => {
                    let target_session_file = log
                        .as_ref()
                        .and_then(|log| log.session_file().map(Path::to_path_buf))
                        .or_else(|| (!locator.is_empty()).then(|| PathBuf::from(&locator)));
                    let target = if let Some(log) = log {
                        SessionTarget::reuse_store(log)
                    } else if current.store().storage_key() == Some(storage_key.as_str()) {
                        SessionTarget::reuse_store(current.store().clone())
                    } else {
                        SessionTarget::open(locator, storage_key)
                    };
                    (
                        target,
                        SessionStartReason::Resume,
                        SessionShutdownReason::Resume,
                        target_session_file,
                        publication,
                    )
                }
                ResolvedSessionTransition::Fork { .. }
                | ResolvedSessionTransition::Reload
                | ResolvedSessionTransition::Refresh => {
                    unreachable!("fork and reload have dedicated replacement transactions")
                }
            };
        self.replace_current(
            current,
            target,
            SessionReplacementEvents {
                start: SessionStartEvent {
                    reason: start_reason,
                    previous_session_file,
                },
                shutdown: SessionShutdownEvent {
                    reason: shutdown_reason,
                    target_session_file,
                },
            },
            None,
            publication,
            false,
        )
        .await?;
        Ok(SessionReplacement::Replaced)
    }

    /// Forks the current session at a message and atomically switches to the fork.
    /// `Before` is Pi's `/fork` behavior; `At` is `/clone`.
    async fn replace_with_fork(
        &self,
        current: Arc<Generation>,
        entry_id: String,
        position: ForkPosition,
    ) -> Result<SessionReplacement, SessionError> {
        let before = current
            .plugin_driver()
            .session_before_fork(
                current.session_dispatch_context(),
                &SessionBeforeForkEvent {
                    entry_id: entry_id.clone(),
                    position,
                },
            )
            .await;
        if before.is_some_and(|result| result.cancel) {
            return Ok(SessionReplacement::Cancelled);
        }

        current.abandon_interrupted().await?;
        self.bump_submission_abort_epoch();
        let session_transition = current.begin_replacement().await?;
        let source = current.store().header();
        let id = uuid::Uuid::now_v7().to_string();
        let mut header = SessionHeader::new(id);
        header.metadata = source.metadata;
        header.extra = source.extra;
        if let Some(parent) = current
            .store()
            .session_file()
            .map(|path| path.to_string_lossy().into_owned())
            .or_else(|| current.store().storage_key().map(str::to_owned))
        {
            header.set_metadata_value("pi.coding-agent.parentSession", Some(&parent))?;
        } else {
            header.set_metadata_value::<String>("pi.coding-agent.parentSession", None)?;
        }
        header.parent_session_id = Some(source.id);

        if current.store().is_persistent() && !current.store().is_materialized() {
            return Err(SessionError::storage(
                "session has not been saved yet; wait for the first assistant response",
            ));
        }

        let prepared_fork = current.store().prepare_fork(
            header,
            &ForkOptions::Branch {
                entry_id: Some(entry_id),
                position: Some(position),
            },
        )?;
        let factory = self.require_factory()?;
        let executor = tokio::runtime::Handle::current();

        // Declare `publication_guard` BEFORE `fork_log` and `candidate` so any
        // error or cancellation drops the journal handle before rollback runs.
        let mut publication_guard = None;
        let fork = if current.store().is_persistent()
            && let Some(repo) = factory.session_repository()
        {
            let staged = repo.fork(prepared_fork).await?;
            let (opened, guard) = staged.into_parts();
            publication_guard = Some(guard);
            SessionStore::from_opened(opened, executor)?
        } else {
            let (fork_header, _, fork_state) = prepared_fork.into_parts();
            SessionStore::from_ephemeral_state(fork_header, fork_state, executor)?
        };

        let target_session_file = fork.session_file().map(Path::to_path_buf);
        let previous_session_file = current.store().session_file().map(Path::to_path_buf);
        let start_event = SessionStartEvent {
            reason: SessionStartReason::Fork,
            previous_session_file,
        };
        let current_scope = self.runtime_scope_handle();
        let next_scope = LiveRuntimeScope::new();
        let candidate = Self::prepare_session(
            factory,
            SessionTarget::reuse_store(fork),
            start_event.reason,
            self.inner.generation_overlay.clone(),
            None,
            None,
            next_scope.id(),
            self.replacement_owner_latch(),
        )
        .await?;
        if let Some(guard) = &publication_guard
            && let Err(error) = guard.validate_publication()
        {
            drop(candidate);
            return Err(error.into());
        }
        let PreparedSessionCandidate {
            session: prepared,
            persistence,
        } = candidate;
        let mut scope_guard = ScopeTransitionGuard::new(Arc::clone(&next_scope));
        current_scope.close();
        session_transition
            .commit_shutdown_with(
                &current,
                SessionShutdownEvent {
                    reason: SessionShutdownReason::Fork,
                    target_session_file,
                },
            )
            .await;
        next_scope.attach_to_generation(&prepared.session());
        let next = prepared.activate(start_event).await;
        self.publish(next, next_scope, persistence);
        scope_guard.disarm();
        if let Some(guard) = publication_guard {
            guard.commit();
        }
        Ok(SessionReplacement::Replaced)
    }

    /// Rebuilds the entire current session through the factory. This reloads
    /// runtime, provider, feature, resource, and session plugin generations as
    /// one product-level transition.
    async fn replace_with_reload(
        &self,
        current: Arc<Generation>,
        idle_only: bool,
    ) -> Result<SessionReplacement, SessionError> {
        // Both generations refer to the same conversation. Sharing its journal
        // includes final shutdown-hook writes and preserves one mutation sequence,
        // including when the file has already materialized.
        let target = SessionTarget::reuse_store(current.store().clone());
        self.replace_current(
            current,
            target,
            SessionReplacementEvents {
                start: SessionStartEvent {
                    reason: SessionStartReason::Reload,
                    previous_session_file: None,
                },
                shutdown: SessionShutdownEvent {
                    reason: SessionShutdownReason::Reload,
                    target_session_file: None,
                },
            },
            None,
            None,
            idle_only,
        )
        .await?;
        Ok(SessionReplacement::Replaced)
    }

    pub(crate) fn bump_submission_abort_epoch(&self) {
        self.inner
            .state
            .submission_abort_epoch
            .fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn abort(&self) {
        self.inner.stop.rotate(|| {
            self.bump_submission_abort_epoch();
            let session = self.session();
            session.abort();
            session.abort_compaction();
            session.abort_shell();
        });
    }

    pub(crate) async fn shutdown(&self) -> Result<(), SessionError> {
        // Standalone and dropped-manager sessions call shutdown() without
        // SessionManager's operation_gate. Serialize per-slot shutdown here;
        // managed callers still acquire operation_gate first, keeping the
        // strict lock order: operation_gate -> shutdown_gate -> activity.
        let _shutdown = self.inner.shutdown_gate.lock().await;
        let current = self.session();
        if current.is_closed() {
            let _close = CloseObservation(self);
            return Ok(());
        }
        self.inner
            .stop
            .rotate(|| self.bump_submission_abort_epoch());
        let transition = current.begin_replacement().await?;
        let _close = CloseObservation(self);
        self.runtime_scope_handle().close();
        transition.commit_shutdown(&current).await;
        Ok(())
    }

    async fn replace_current(
        &self,
        current: Arc<Generation>,
        target: SessionTarget,
        events: SessionReplacementEvents,
        initial_state: Option<SessionInitialState>,
        publication: Option<Box<dyn pi_contract::PreparedSessionSwitch>>,
        idle_only: bool,
    ) -> Result<(), SessionError> {
        let session_transition = if idle_only {
            current.begin_idle_replacement()?
        } else {
            self.bump_submission_abort_epoch();
            current.begin_replacement().await?
        };
        let SessionReplacementEvents { start, shutdown } = events;
        let reload_registered_tools = (start.reason == SessionStartReason::Reload).then(|| {
            current
                .runtime()
                .tool_specs()
                .into_iter()
                .map(|tool| tool.name)
                .collect()
        });
        let is_reload = start.reason == SessionStartReason::Reload;
        let current_scope = self.runtime_scope_handle();
        let next_scope = if is_reload {
            Arc::clone(&current_scope)
        } else {
            LiveRuntimeScope::new()
        };
        let candidate = Self::prepare_session(
            self.require_factory()?,
            target,
            start.reason,
            self.inner.generation_overlay.clone(),
            initial_state,
            reload_registered_tools,
            next_scope.id(),
            self.replacement_owner_latch(),
        )
        .await?;
        if let Some(publication) = publication.as_deref() {
            publication.validate_publication().map_err(|error| {
                SessionError::Runtime(format!(
                    "prepared session publication validation failed: {error}"
                ))
            })?;
        }
        // Validation is the last fallible step before lifecycle transition.
        // Shutdown closes the current session, while activation commits the
        // candidate generation and emits session_start. The lifecycle APIs
        // expose only forward execution. Directory writers can still replace a
        // validated pathname during those asynchronous hooks, which is the
        // documented portable publication-identity residual.
        let PreparedSessionCandidate {
            session: prepared,
            persistence,
        } = candidate;
        let mut scope_guard = ScopeTransitionGuard::new(Arc::clone(&next_scope));
        if is_reload {
            current_scope.enter_reloading();
        } else {
            current_scope.close();
        }
        session_transition
            .commit_shutdown_with(&current, shutdown)
            .await;
        next_scope.attach_to_generation(&prepared.session());
        let next = prepared.activate(start).await;
        self.publish(next, next_scope, persistence);
        scope_guard.disarm();
        if let Some(publication) = publication {
            publication.commit();
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn prepare_session(
        factory: &dyn SessionGenerationFactory,
        target: SessionTarget,
        reason: SessionStartReason,
        generation_overlay: SessionGenerationOverlay,
        initial_state: Option<SessionInitialState>,
        reload_registered_tools: Option<Vec<String>>,
        runtime_scope: LiveRuntimeScopeId,
        owner_latch: Option<Arc<ManagedOwnerLatch>>,
    ) -> Result<PreparedSessionCandidate, SessionError> {
        let (target, mut request, persistence_snapshot) = ResolvedSessionTarget::resolve(
            factory,
            target,
            reason,
            generation_overlay,
            initial_state.clone(),
            runtime_scope,
        )
        .await?;
        request.reload_registered_tools = reload_registered_tools;
        let generation = factory.prepare_generation(request).await?;
        let PreparedSessionGeneration {
            runtime,
            mut options,
            plugin_contexts,
            generation_bindings,
            activations,
        } = generation;

        if let Some(initial_state) = initial_state
            && let Err(error) = initial_state.apply_to(&runtime)
        {
            return Err(PreparedSessionGeneration::rollback(activations, error));
        }

        let prepared = match target {
            ResolvedSessionTarget::Create {
                persistence,
                parent_session_id,
                session_id,
                created_at,
                metadata,
                wire_fields,
            } => {
                options.parent_session_id = parent_session_id;
                options.session_id = session_id;
                if options.header_metadata.is_none() {
                    options.header_metadata = metadata;
                }
                if options.header_wire_fields.is_empty() {
                    options.header_wire_fields = wire_fields;
                } else {
                    for (key, value) in wire_fields {
                        options.header_wire_fields.entry(key).or_insert(value);
                    }
                }
                Generation::prepare_create_with_header(runtime, persistence, options, created_at)
                    .await
            }
            ResolvedSessionTarget::Existing { log, recovery } => {
                options.parent_session_id = None;
                options.session_id = None;
                Generation::prepare_reuse_with_recovery(runtime, log, options, *recovery).await
            }
        };
        let prepared = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                return Err(PreparedSessionGeneration::rollback(activations, error));
            }
        };
        let session = prepared.session();
        for context in plugin_contexts {
            context.bind_generation(Arc::clone(&session), owner_latch.clone());
        }
        for binding in generation_bindings {
            binding(GenerationHandle::new(Arc::clone(&session)));
        }
        if activations.is_empty() {
            Ok(PreparedSessionCandidate {
                session: prepared,
                persistence: persistence_snapshot,
            })
        } else {
            Ok(PreparedSessionCandidate {
                session: prepared.with_activation_commit(move || {
                    for activation in activations {
                        activation.commit();
                    }
                }),
                persistence: persistence_snapshot,
            })
        }
    }
}

#[cfg(test)]
mod tests;
