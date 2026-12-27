//! Managed session ownership, replacement and child lifetime.
mod generation;
mod handles;
mod latch;
mod observation;
mod options;
mod replacement;
mod runtime_scope;
mod session;
pub use generation::{
    AllocatedSessionTarget, NewSessionAllocationRequest, PreparedSessionGeneration,
    RepositorySessionFactory, SessionGenerationActivation, SessionGenerationFactory,
    SessionGenerationOverlay, SessionGenerationRequest, SessionPersistenceSnapshot,
    default_allocate_new_session,
};
pub use handles::{
    IsolatedSessions, SessionCompaction, SessionConfig, SessionNavigation, SessionQueue,
};
pub(crate) use latch::{ManagedOwnerLatch, OwnerLatchGuard};
pub use observation::{SessionObservation, SessionResetReason, SessionUpdate, SessionVersion};
pub use options::{
    CreateSessionOptions, IntoSessionLocator, OpenSessionOptions, SessionPersistenceConfig,
    SessionSource,
};
pub use runtime_scope::LiveRuntimeScopeId;
mod isolated;
pub use isolated::{IsolatedSessionObservation, IsolatedSessionUsageSnapshot};
pub use replacement::SessionReplacement;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
#[cfg(test)]
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};

use crate::SessionHeader;

use crate::{ForkPosition, SessionError, SessionInitialState, SessionStore};
use isolated::IsolatedSessionRegistry;
use pi_core::{AbortHandle, AbortSignal};
use replacement::{
    ReplacementCancellation, ResolvedSessionTransition, SessionSlot, SessionSlotInner,
    SessionTarget,
};

/// Owns and coordinates multiple active Pi sessions.
///
/// The active-session table is intentionally private. Frontends keep the
/// returned [`Session`] handles and do not coordinate a separate registry.
#[derive(Clone)]
pub struct SessionManager {
    inner: Arc<SessionManagerInner>,
}

struct SessionManagerInner {
    factory: Arc<dyn SessionGenerationFactory>,
    sessions: parking_lot::Mutex<HashMap<String, Session>>,
    /// Sharded per-`StorageKey` async reservation locks. The `parking_lot::Mutex`
    /// is held only for `O(1)` map lookup/insertion and never across `.await`.
    key_reservations: parking_lot::Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>,
    isolated_sessions: IsolatedSessionRegistry,
    /// Shared read lock for all session lifecycle operations; exclusive write lock
    /// is acquired ONLY during `SessionManager::shutdown()` so independent sessions
    /// never stall each other across async I/O or plugin hooks.
    shutdown_gate: Arc<tokio::sync::RwLock<()>>,
    closed: AtomicBool,
    shutdown: AbortHandle,
    shutdown_signal: AbortSignal,
}

/// A cloneable handle to one frontend-owned Pi session.
///
/// New, resume, fork, and reload replace the handle's current generation
/// atomically while preserving the handle itself.
#[derive(Clone)]
pub struct Session {
    registration_id: Arc<str>,
    slot: SessionSlot,
    /// Per-session-tree lifecycle gate shared by this root session and its isolated
    /// descendants, isolating replacements and tree-closes from unrelated sessions.
    tree_gate: Arc<tokio::sync::RwLock<()>>,
    manager: Option<Weak<SessionManagerInner>>,
}

/// A non-owning handle to a [`Session`].
///
/// For managed sessions, upgrading succeeds while the owning [`SessionManager`]
/// still has the session registered. For standalone sessions, upgrading succeeds
/// while the session remains open and alive.
#[derive(Clone)]
pub struct WeakSession {
    registration_id: Arc<str>,
    inner: WeakSessionInner,
}

#[derive(Clone)]
enum WeakSessionInner {
    Managed(Weak<SessionManagerInner>),
    Standalone(Weak<SessionSlotInner>),
}

#[derive(Debug, thiserror::Error)]
pub enum SessionManagerError {
    #[error(transparent)]
    Session(#[from] SessionError),
    #[error("session manager is closed")]
    Closed,
    #[error("operation requires a managed session")]
    Standalone,
    #[error("session is not managed by this session manager")]
    UnknownSession,
    #[error("session is already active: {0}")]
    SessionAlreadyActive(String),
    #[error("invalid isolated session request: {0}")]
    InvalidIsolatedRequest(String),
}

enum SessionReplacementRequest {
    New {
        options: pi_contract::NewSessionOptions,
    },
    Replace {
        options: Box<CreateSessionOptions>,
    },
    Resume {
        locator: String,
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

impl SessionReplacementRequest {
    async fn resolve(
        self,
        owner: &Session,
        manager: &SessionManagerInner,
    ) -> Result<ResolvedSessionTransition, SessionManagerError> {
        match self {
            Self::New { options } => {
                let current = owner.current();
                let header = current.store().header();
                let allocated = manager
                    .factory
                    .allocate_new_session(NewSessionAllocationRequest {
                        current_store: current.store(),
                        current_header: &header,
                        current_env: current.runtime().env(),
                        current_persistence: owner.slot.persistence_snapshot(),
                        requested_metadata: options.metadata.as_ref(),
                        has_repository: manager.factory.session_repository().is_some(),
                    })
                    .await?;
                let (persistence, session_id, created_at) = manager
                    .resolve_create_persistence(
                        allocated.persistence,
                        allocated.session_id,
                        &allocated.metadata,
                        &allocated.wire_fields,
                    )
                    .await?;
                if let Some(key) = persistence.storage_key() {
                    manager.ensure_storage_key_available(owner, key)?;
                }
                let parent_session_id = match options.parent_session.as_deref() {
                    Some(locator) => Some(manager.resolve_parent_session_id(locator).await?),
                    None => None,
                };
                Ok(ResolvedSessionTransition::New {
                    target: SessionTarget::Create {
                        persistence,
                        metadata: allocated.metadata,
                        wire_fields: allocated.wire_fields,
                        parent_session_id,
                        session_id,
                        created_at,
                    },
                })
            }
            Self::Replace { options } => {
                let target = manager
                    .create_target_from_options(Some(owner), *options)
                    .await?;
                Ok(ResolvedSessionTransition::New { target })
            }
            Self::Resume {
                locator,
                log,
                publication,
            } => {
                let storage_key = log
                    .as_ref()
                    .and_then(|log| log.storage_key().map(str::to_owned))
                    .unwrap_or_else(|| manager.factory.normalize_storage_key(&locator));
                manager.ensure_storage_key_available(owner, &storage_key)?;
                Ok(ResolvedSessionTransition::Resume {
                    locator,
                    storage_key,
                    log,
                    publication,
                })
            }
            Self::Fork { entry_id, position } => {
                Ok(ResolvedSessionTransition::Fork { entry_id, position })
            }
            Self::Reload => Ok(ResolvedSessionTransition::Reload),
            Self::Refresh => Ok(ResolvedSessionTransition::Refresh),
        }
    }
}

/// Owns every manager-level capability for one session replacement until the
/// nested runtime transaction either commits or returns an error.
struct ManagedSessionReplacement {
    owner: Session,
    manager: Arc<SessionManagerInner>,
    _shutdown_read: tokio::sync::OwnedRwLockReadGuard<()>,
    _tree_write: tokio::sync::OwnedRwLockWriteGuard<()>,
    cancellation: ReplacementCancellation,
}

/// Polls a lifecycle transaction in place and detaches only its unfinished
/// remainder when the requesting future is dropped.
struct CompleteOnDrop<T: Send + 'static> {
    future: Option<Pin<Box<dyn Future<Output = T> + Send>>>,
    runtime: tokio::runtime::Handle,
    polling: bool,
}

#[derive(Clone, Copy)]
enum UnclaimedSessionPolicy {
    Retain,
    Close,
}

struct SessionAcquisition {
    target: SessionTarget,
    existing: ExistingSessionPolicy,
    generation_overlay: SessionGenerationOverlay,
    initial_state: Option<SessionInitialState>,
    initial_context: Option<crate::history::IsolatedContextSeed>,
    tree_gate: Arc<tokio::sync::RwLock<()>>,
    unclaimed: UnclaimedSessionPolicy,
}

struct AcquiredSession<G: Send + 'static> {
    session: Option<Session>,
    operation: Option<G>,
    manager: Arc<SessionManagerInner>,
    policy: UnclaimedSessionPolicy,
    runtime: tokio::runtime::Handle,
}

impl<G: Send + 'static> AcquiredSession<G> {
    fn claim(mut self) -> (Session, G) {
        (
            self.session
                .take()
                .expect("acquired session must be available until claimed"),
            self.operation
                .take()
                .expect("acquisition guard must be available until claimed"),
        )
    }
}

impl<G: Send + 'static> Drop for AcquiredSession<G> {
    fn drop(&mut self) {
        if !matches!(self.policy, UnclaimedSessionPolicy::Close) {
            return;
        }
        let Some(session) = self.session.take() else {
            return;
        };
        // Release the shared acquisition guard before waiting for exclusive
        // cleanup. The registered path remains owned by the manager meanwhile.
        drop(self.operation.take());
        let manager = Arc::clone(&self.manager);
        drop(self.runtime.spawn(async move {
            let _shutdown = Arc::clone(&manager.shutdown_gate).read_owned().await;
            let _tree = Arc::clone(&session.tree_gate).write_owned().await;
            if manager.ensure_managed(&session).is_ok() {
                let _ = manager.close_session_tree_locked(&session).await;
            }
        }));
    }
}

impl<T: Send + 'static> Unpin for CompleteOnDrop<T> {}

impl<T: Send + 'static> Future for CompleteOnDrop<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        this.polling = true;
        let result = this
            .future
            .as_mut()
            .expect("completed lifecycle future must not be polled again")
            .as_mut()
            .poll(context);
        this.polling = false;
        if result.is_ready() {
            this.future.take();
        }
        result
    }
}

impl<T: Send + 'static> Drop for CompleteOnDrop<T> {
    fn drop(&mut self) {
        // A panic while polling must unwind normally; repolling a panicked
        // future is invalid. Ordinary cancellation happens between polls.
        if self.polling {
            return;
        }
        if let Some(future) = self.future.take() {
            drop(self.runtime.spawn(future));
        }
    }
}

fn complete_on_drop<T>(future: impl Future<Output = T> + Send + 'static) -> CompleteOnDrop<T>
where
    T: Send + 'static,
{
    CompleteOnDrop {
        future: Some(Box::pin(future)),
        runtime: tokio::runtime::Handle::current(),
        polling: false,
    }
}

impl SessionManager {
    pub fn new<F>(factory: F) -> Self
    where
        F: SessionGenerationFactory + 'static,
    {
        let (shutdown, shutdown_signal) = AbortHandle::new();
        Self {
            inner: Arc::new(SessionManagerInner {
                factory: Arc::new(factory),
                sessions: parking_lot::Mutex::new(HashMap::new()),
                key_reservations: parking_lot::Mutex::new(HashMap::new()),
                isolated_sessions: IsolatedSessionRegistry::default(),
                shutdown_gate: Arc::new(tokio::sync::RwLock::new(())),
                closed: AtomicBool::new(false),
                shutdown,
                shutdown_signal,
            }),
        }
    }

    /// Creates and activates a new session, rejecting already-active storage keys.
    pub async fn create_session(
        &self,
        options: CreateSessionOptions,
    ) -> Result<Session, SessionManagerError> {
        let overlay = options.generation_overlay.clone();
        let target = self.inner.create_target_from_options(None, options).await?;
        self.acquire(target, ExistingSessionPolicy::Reject, overlay)
            .await
    }

    /// Opens a storage locator, opened journal, or preloaded log, reusing its handle
    /// if it is already active. Options apply only when constructing a new handle.
    pub async fn open_session(
        &self,
        source: impl Into<SessionSource>,
        options: OpenSessionOptions,
    ) -> Result<Session, SessionManagerError> {
        let target = match source.into() {
            SessionSource::Locator(locator) => {
                let storage_key = self.inner.factory.normalize_storage_key(&locator);
                SessionTarget::open(locator, storage_key)
            }
            SessionSource::Store(log) => SessionTarget::Reuse { log },
            SessionSource::Opened(opened) => {
                let log = SessionStore::from_opened(opened, tokio::runtime::Handle::current())
                    .map_err(SessionError::from)?;
                SessionTarget::Reuse { log }
            }
        };
        self.acquire(
            target,
            ExistingSessionPolicy::Reuse,
            options.generation_overlay,
        )
        .await
    }

    /// Returns the currently managed handles. Ordering is unspecified.
    pub fn sessions(&self) -> Vec<Session> {
        self.inner.sessions.lock().values().cloned().collect()
    }

    pub async fn close_session(&self, session: &Session) -> Result<(), SessionManagerError> {
        self.inner.ensure_open()?;
        self.inner.ensure_managed(session)?;
        self.inner.request_close_session_tree(session);
        let manager = Arc::clone(&self.inner);
        let session = session.clone();
        complete_on_drop(async move {
            let _shutdown = manager.shutdown_gate.read().await;
            let _tree = session.tree_gate.write().await;
            manager.ensure_open()?;
            manager.close_session_tree_locked(&session).await
        })
        .await
    }

    pub async fn shutdown(&self) -> Result<(), SessionManagerError> {
        self.inner.closed.store(true, Ordering::Release);
        self.inner.shutdown.abort();
        let _operation = self.inner.shutdown_gate.write().await;
        self.inner.isolated_sessions.drain_all().await;
        let sessions = self
            .inner
            .sessions
            .lock()
            .drain()
            .map(|(_, session)| session)
            .collect::<Vec<_>>();
        self.inner.key_reservations.lock().clear();
        let mut first_error = None;
        for session in sessions {
            if let Err(error) = session.slot.shutdown().await
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }
        first_error.map_or(Ok(()), |error| Err(error.into()))
    }

    async fn acquire(
        &self,
        target: SessionTarget,
        existing: ExistingSessionPolicy,
        generation_overlay: SessionGenerationOverlay,
    ) -> Result<Session, SessionManagerError> {
        let manager = Arc::clone(&self.inner);
        let shutdown_read = Arc::clone(&manager.shutdown_gate).read_owned().await;
        manager.ensure_open()?;
        let tree_gate = Arc::new(tokio::sync::RwLock::new(()));
        let tree_write = Arc::clone(&tree_gate).write_owned().await;
        let key_guard = match target.storage_key() {
            Some(key) => Some(manager.lock_storage_key(key).await),
            None => None,
        };
        let acquired = manager
            .acquire_with_guard(
                (shutdown_read, tree_write, key_guard),
                SessionAcquisition {
                    target,
                    existing,
                    generation_overlay,
                    initial_state: None,
                    initial_context: None,
                    tree_gate,
                    unclaimed: UnclaimedSessionPolicy::Retain,
                },
            )
            .await?;
        let (session, _guards) = acquired.claim();
        Ok(session)
    }
}

impl SessionManagerInner {
    pub(crate) async fn lock_storage_key(&self, key: &str) -> tokio::sync::OwnedMutexGuard<()> {
        let mutex = {
            let mut table = self.key_reservations.lock();
            table.retain(|_, weak| weak.strong_count() > 0);
            if let Some(existing) = table.get(key).and_then(Weak::upgrade) {
                existing
            } else {
                let created = Arc::new(tokio::sync::Mutex::new(()));
                table.insert(key.to_owned(), Arc::downgrade(&created));
                created
            }
        };
        mutex.lock_owned().await
    }

    /// Once the lifecycle guard has been acquired, construction, activation,
    /// and registration finish together even if the requesting future is
    /// dropped.
    async fn acquire_with_guard<G>(
        self: Arc<Self>,
        operation: G,
        acquisition: SessionAcquisition,
    ) -> Result<AcquiredSession<G>, SessionManagerError>
    where
        G: Send + 'static,
    {
        complete_on_drop(async move {
            let SessionAcquisition {
                target,
                existing,
                generation_overlay,
                initial_state,
                initial_context,
                tree_gate,
                unclaimed,
            } = acquisition;
            let manager = Arc::clone(&self);
            let session = self
                .acquire_locked(
                    target,
                    existing,
                    generation_overlay,
                    initial_state,
                    initial_context,
                    tree_gate,
                )
                .await?;
            Ok(AcquiredSession {
                session: Some(session),
                operation: Some(operation),
                manager,
                policy: unclaimed,
                runtime: tokio::runtime::Handle::current(),
            })
        })
        .await
    }

    async fn acquire_locked(
        self: &Arc<Self>,
        target: SessionTarget,
        existing: ExistingSessionPolicy,
        generation_overlay: SessionGenerationOverlay,
        initial_state: Option<SessionInitialState>,
        initial_context: Option<crate::history::IsolatedContextSeed>,
        tree_gate: Arc<tokio::sync::RwLock<()>>,
    ) -> Result<Session, SessionManagerError> {
        if let Some(target_key) = target.storage_key()
            && let Some(active) = self.session_by_storage_key(target_key)
        {
            return match existing {
                ExistingSessionPolicy::Reuse => Ok(active),
                ExistingSessionPolicy::Reject => Err(SessionManagerError::SessionAlreadyActive(
                    target_key.to_string(),
                )),
            };
        }
        let (owner_latch, owner_latch_guard) = OwnerLatchGuard::new();
        let runtime = SessionSlot::create_with_overlay_and_initial_state(
            Arc::clone(&self.factory),
            target,
            generation_overlay,
            initial_state,
            initial_context,
            owner_latch,
        )
        .await?;
        let registration_id: Arc<str> = Arc::from(uuid::Uuid::now_v7().to_string());
        let session = Session {
            registration_id: Arc::clone(&registration_id),
            slot: runtime,
            tree_gate,
            manager: Some(Arc::downgrade(self)),
        };
        self.sessions
            .lock()
            .insert(registration_id.to_string(), session.clone());
        owner_latch_guard.publish(session.downgrade());
        self.factory.session_registered(&session);
        Ok(session)
    }

    fn request_close_session_tree(&self, root: &Session) {
        let mut pending = vec![root.clone()];
        let mut seen = HashSet::new();
        while let Some(session) = pending.pop() {
            if !seen.insert(session.registration_id().to_owned()) {
                continue;
            }
            session.slot.request_close();
            pending.extend(
                self.isolated_sessions
                    .owned_sessions(session.registration_id()),
            );
        }
    }

    async fn close_session_tree_locked(&self, root: &Session) -> Result<(), SessionManagerError> {
        if !self.sessions.lock().contains_key(root.registration_id()) {
            return Err(SessionManagerError::UnknownSession);
        }
        let mut pending = vec![root.clone()];
        let mut sessions = Vec::new();
        while let Some(session) = pending.pop() {
            let children = self
                .isolated_sessions
                .owned_sessions(session.registration_id());
            pending.extend(children);
            sessions.push(session);
        }
        self.isolated_sessions.drain_sessions(&sessions).await;
        for session in &sessions {
            self.isolated_sessions
                .remove_session(session.registration_id());
            self.sessions.lock().remove(session.registration_id());
        }
        let mut first_error = None;
        for session in sessions.into_iter().rev() {
            let _descendant_gate = if !Arc::ptr_eq(&session.tree_gate, &root.tree_gate) {
                Some(session.tree_gate.write().await)
            } else {
                None
            };
            if let Err(error) = session.slot.shutdown().await
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }
        first_error.map_or(Ok(()), |error| Err(error.into()))
    }
}

impl ManagedSessionReplacement {
    async fn begin(owner: Session) -> Result<Self, SessionManagerError> {
        let manager = owner.manager()?;
        let shutdown_read = Arc::clone(&manager.shutdown_gate).read_owned().await;
        let tree_write = Arc::clone(&owner.tree_gate).write_owned().await;
        manager.ensure_open()?;
        manager.ensure_managed(&owner)?;
        let cancellation = owner.slot.begin_managed_replacement()?;
        Ok(Self {
            owner,
            manager,
            _shutdown_read: shutdown_read,
            _tree_write: tree_write,
            cancellation,
        })
    }

    async fn run(
        self,
        request: SessionReplacementRequest,
    ) -> Result<SessionReplacement, SessionManagerError> {
        complete_on_drop(self.execute(request)).await
    }

    async fn execute(
        self,
        request: SessionReplacementRequest,
    ) -> Result<SessionReplacement, SessionManagerError> {
        let transition = request.resolve(&self.owner, &self.manager).await?;
        let current_key = self.owner.location().storage_key().map(str::to_owned);
        let next_key = match &transition {
            ResolvedSessionTransition::New { target } => target.storage_key().map(str::to_owned),
            ResolvedSessionTransition::Resume { storage_key, .. } => {
                (!storage_key.is_empty()).then(|| storage_key.clone())
            }
            ResolvedSessionTransition::Fork { .. }
            | ResolvedSessionTransition::Reload
            | ResolvedSessionTransition::Refresh => None,
        };
        let _new_key_guard = match next_key {
            Some(ref key) if current_key.as_deref() != Some(key.as_str()) => {
                let guard = self.manager.lock_storage_key(key).await;
                self.manager
                    .ensure_storage_key_available(&self.owner, key)?;
                Some(guard)
            }
            _ => None,
        };
        let replacement = tokio::select! {
            result = self.owner.slot.transition(transition) => result?,
            () = self.manager.shutdown_signal.wait() => {
                return Err(SessionManagerError::Closed);
            }
            () = self.cancellation.signal().wait() => {
                return Err(SessionError::Closed.into());
            }
        };
        if replacement == SessionReplacement::Replaced {
            self.manager.factory.session_registered(&self.owner);
        }
        Ok(replacement)
    }
}

impl SessionManagerInner {
    fn ensure_open(&self) -> Result<(), SessionManagerError> {
        if self.closed.load(Ordering::Acquire) {
            Err(SessionManagerError::Closed)
        } else {
            Ok(())
        }
    }

    fn session_by_storage_key(&self, key: &str) -> Option<Session> {
        self.sessions
            .lock()
            .values()
            .find(|session| session.location().storage_key() == Some(key))
            .cloned()
    }

    async fn resolve_create_persistence(
        &self,
        persistence: SessionPersistenceConfig,
        session_id: Option<String>,
        metadata: &Option<Arc<serde_json::value::RawValue>>,
        wire_fields: &std::collections::BTreeMap<String, Arc<serde_json::value::RawValue>>,
    ) -> Result<(SessionPersistenceConfig, Option<String>, Option<i64>), SessionManagerError> {
        if !matches!(persistence, SessionPersistenceConfig::Repository) {
            return Ok((persistence, session_id, None));
        }
        let Some(repo) = self.factory.session_repository() else {
            return Err(SessionError::storage(
                "no session repository configured for persistent session creation",
            )
            .into());
        };
        if let Some(id) = &session_id {
            crate::history::validate_session_id(id).map_err(SessionError::from)?;
        }
        let resolved_id = session_id.unwrap_or_else(|| crate::next_unique_id("session"));
        let mut header = SessionHeader::new(resolved_id.clone());
        header.metadata = metadata.clone();
        for (key, value) in wire_fields {
            header
                .set_wire_field(key.clone(), Some(Arc::clone(value)))
                .map_err(SessionError::from)?;
        }
        let journal = repo.create(&header).await.map_err(SessionError::from)?;
        Ok((
            SessionPersistenceConfig::Journal(journal),
            Some(resolved_id),
            Some(header.created_at),
        ))
    }

    async fn create_target_from_options(
        &self,
        owner: Option<&Session>,
        options: CreateSessionOptions,
    ) -> Result<SessionTarget, SessionManagerError> {
        let mut metadata =
            SessionHeader::metadata_from_map(options.metadata).map_err(SessionError::from)?;
        if let Some(parent_reference) = options.parent_reference.as_ref() {
            SessionHeader::update_metadata_value(
                &mut metadata,
                "pi.coding-agent.parentSession",
                Some(parent_reference),
            )
            .map_err(SessionError::from)?;
        }
        let parent_session_id = match (options.parent_session_id, options.parent_locator) {
            (Some(id), _) => Some(id),
            (None, Some(locator)) => Some(self.resolve_parent_session_id(&locator).await?),
            (None, None) => None,
        };
        let (persistence, session_id, created_at) = self
            .resolve_create_persistence(
                options.persistence,
                options.session_id,
                &metadata,
                &options.wire_fields,
            )
            .await?;
        let target = SessionTarget::Create {
            persistence,
            metadata,
            wire_fields: options.wire_fields,
            parent_session_id,
            session_id,
            created_at,
        };
        if let Some(owner) = owner
            && let Some(key) = target.storage_key()
        {
            self.ensure_storage_key_available(owner, key)?;
        }
        Ok(target)
    }

    async fn resolve_parent_session_id(
        &self,
        locator: &str,
    ) -> Result<String, SessionManagerError> {
        let normalized = self.factory.normalize_storage_key(locator);
        if let Some(session) = self.session_by_storage_key(&normalized) {
            return Ok(session.id());
        }
        Ok(self.factory.resolve_parent_session_id(locator).await?)
    }

    fn ensure_managed(&self, session: &Session) -> Result<(), SessionManagerError> {
        self.sessions
            .lock()
            .contains_key(session.registration_id())
            .then_some(())
            .ok_or(SessionManagerError::UnknownSession)
    }

    fn ensure_storage_key_available(
        &self,
        owner: &Session,
        key: &str,
    ) -> Result<(), SessionManagerError> {
        let occupied = self.sessions.lock().values().any(|session| {
            session.registration_id != owner.registration_id
                && session.location().storage_key() == Some(key)
        });
        if occupied {
            Err(SessionManagerError::SessionAlreadyActive(key.to_string()))
        } else {
            Ok(())
        }
    }
}

#[derive(Clone, Copy)]
enum ExistingSessionPolicy {
    Reuse,
    Reject,
}

#[cfg(test)]
mod tests;
