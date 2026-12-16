//! Async storage journal port, location classification, and staged publication contracts.

use std::path::{Path, PathBuf};

use async_trait::async_trait;

use crate::{
    DecodedJsonl, HistoryError, PreparedFork, SessionDocument, SessionHeader, SessionMutation,
    SessionState,
};

/// Storage location and persistence classification of a session journal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionLocation {
    Ephemeral,
    Memory { key: String },
    File { key: String, path: PathBuf },
    Opaque { key: String },
}

impl SessionLocation {
    pub fn storage_key(&self) -> Option<&str> {
        match self {
            Self::Ephemeral => None,
            Self::Memory { key } | Self::File { key, .. } | Self::Opaque { key } => {
                (!key.is_empty()).then_some(key.as_str())
            }
        }
    }

    pub fn file_path(&self) -> Option<&Path> {
        match self {
            Self::File { path, .. } => Some(path.as_path()),
            Self::Ephemeral | Self::Memory { .. } | Self::Opaque { .. } => None,
        }
    }

    pub fn is_persistent(&self) -> bool {
        !matches!(self, Self::Ephemeral)
    }
}

/// Persisted header and mutation log loaded from an existing session journal.
#[derive(Debug, Clone)]
pub struct LoadedSessionJournal {
    pub header: SessionHeader,
    pub mutations: Vec<SessionMutation>,
    pub modified_at_ms: Option<f64>,
}

/// Durability expectation for a single [`SessionJournal::append`] call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CommitDurability {
    /// Write and synchronously flush to stable storage before returning.
    #[default]
    Durable,
    /// Write to the OS page cache without forcing an immediate fsync;
    /// survives process crashes and is flushed by the next `Durable` commit or [`SessionJournal::sync`].
    Buffered,
}

/// Async durable storage port for one Pi v4 session journal.
///
/// Newly created journals start deferred (`is_materialized() == false`) and do not
/// create external storage until [`Self::materialize`] is called on the first
/// conversation turn (a user or assistant message). Once materialized, subsequent
/// validated commits are written via [`Self::append`].
#[async_trait]
pub trait SessionJournal: Send + Sync {
    /// Typed storage location and canonical deduplication identity for this journal.
    fn location(&self) -> &SessionLocation;

    /// Whether external storage has already been created (or opened existing).
    fn is_materialized(&self) -> bool;

    /// Optional modified timestamp (`ms` since UNIX epoch) reported in summary queries.
    async fn modified_at_ms(&self) -> Result<Option<f64>, HistoryError> {
        Ok(None)
    }

    /// Materializes external storage with `header` and the complete initial `backlog`
    /// of validated mutations. Returns `Ok(true)` when this call newly materialized
    /// storage, or `Ok(false)` if already materialized.
    async fn materialize(
        &mut self,
        header: &SessionHeader,
        backlog: &[SessionMutation],
    ) -> Result<bool, HistoryError>;

    /// Appends a newly validated batch of mutations to an already-materialized journal.
    async fn append(
        &mut self,
        batch: &[SessionMutation],
        durability: CommitDurability,
    ) -> Result<(), HistoryError>;

    /// Flushes any prior [`CommitDurability::Buffered`] writes to stable storage.
    async fn sync(&mut self) -> Result<(), HistoryError> {
        Ok(())
    }
}

/// Decomposed parts returned by [`OpenedJournal::into_state_and_journal`].
pub type OpenedJournalParts = (
    SessionHeader,
    SessionState,
    Option<f64>,
    Box<dyn SessionJournal>,
);

enum JournalContent {
    Loaded(LoadedSessionJournal),
    Prevalidated {
        header: SessionHeader,
        state: Box<SessionState>,
        modified_at_ms: Option<f64>,
    },
}

impl JournalContent {
    fn header(&self) -> &SessionHeader {
        match self {
            Self::Loaded(loaded) => &loaded.header,
            Self::Prevalidated { header, .. } => header,
        }
    }

    fn modified_at_ms(&self) -> Option<f64> {
        match self {
            Self::Loaded(loaded) => loaded.modified_at_ms,
            Self::Prevalidated { modified_at_ms, .. } => *modified_at_ms,
        }
    }

    fn is_prevalidated(&self) -> bool {
        matches!(self, Self::Prevalidated { .. })
    }

    fn document(&self) -> Result<SessionDocument, HistoryError> {
        match self {
            Self::Loaded(loaded) => Ok(SessionState::from_loaded(loaded)?.document(&loaded.header)),
            Self::Prevalidated { header, state, .. } => Ok(state.document(header)),
        }
    }

    fn prevalidated_state(&self) -> Option<&SessionState> {
        match self {
            Self::Loaded(_) => None,
            Self::Prevalidated { state, .. } => Some(state.as_ref()),
        }
    }

    fn into_parts(self) -> Result<(SessionHeader, SessionState, Option<f64>), HistoryError> {
        match self {
            Self::Loaded(loaded) => {
                let state = SessionState::from_loaded(&loaded)?;
                Ok((loaded.header, state, loaded.modified_at_ms))
            }
            Self::Prevalidated {
                header,
                state,
                modified_at_ms,
            } => Ok((header, *state, modified_at_ms)),
        }
    }

    fn entry_count_hint(&self) -> usize {
        match self {
            Self::Loaded(loaded) => loaded.mutations.len(),
            Self::Prevalidated { state, .. } => state.sequence() as usize,
        }
    }
}

/// Result of opening an existing persisted session journal from a [`crate::SessionRepository`].
pub struct OpenedJournal {
    content: JournalContent,
    journal: Box<dyn SessionJournal>,
}

impl OpenedJournal {
    /// Wraps raw persisted mutations returned by an external repository.
    ///
    /// Mutations are validated and replayed into a [`SessionState`] when consumed
    /// via [`Self::into_state`] or [`Self::into_state_and_journal`].
    pub fn from_loaded(loaded: LoadedSessionJournal, journal: Box<dyn SessionJournal>) -> Self {
        Self {
            content: JournalContent::Loaded(loaded),
            journal,
        }
    }

    /// Wraps an already-validated [`DecodedJsonl`] without re-extracting or
    /// replaying its mutations a second time.
    pub fn from_decoded(
        decoded: DecodedJsonl,
        modified_at_ms: Option<f64>,
        journal: Box<dyn SessionJournal>,
    ) -> Self {
        let (header, state, _) = decoded.into_parts();
        Self {
            content: JournalContent::Prevalidated {
                header,
                state: Box::new(state),
                modified_at_ms,
            },
            journal,
        }
    }

    /// Wraps an already-validated [`PreparedFork`] without replaying its
    /// mutations a second time.
    pub fn from_prepared_fork(
        fork: PreparedFork,
        modified_at_ms: Option<f64>,
        journal: Box<dyn SessionJournal>,
    ) -> Self {
        let (header, state) = fork.into_header_and_state();
        Self {
            content: JournalContent::Prevalidated {
                header,
                state: Box::new(state),
                modified_at_ms,
            },
            journal,
        }
    }

    pub fn header(&self) -> &SessionHeader {
        self.content.header()
    }

    pub fn modified_at_ms(&self) -> Option<f64> {
        self.content.modified_at_ms()
    }

    pub fn location(&self) -> &SessionLocation {
        self.journal.location()
    }

    pub fn journal(&self) -> &dyn SessionJournal {
        self.journal.as_ref()
    }

    pub fn journal_mut(&mut self) -> &mut dyn SessionJournal {
        self.journal.as_mut()
    }

    /// Returns `true` when this handle already carries a pre-validated
    /// [`SessionState`] and will skip replay when consumed.
    pub fn is_prevalidated(&self) -> bool {
        self.content.is_prevalidated()
    }

    /// Borrows the pre-validated [`SessionState`] when available without replaying.
    pub fn prevalidated_state(&self) -> Option<&SessionState> {
        self.content.prevalidated_state()
    }

    /// Projects a [`SessionDocument`] snapshot without consuming this handle.
    pub fn document(&self) -> Result<SessionDocument, HistoryError> {
        self.content.document()
    }

    /// Consumes this handle and returns its validated [`SessionHeader`] and
    /// [`SessionState`], dropping the journal handle.
    pub fn into_state(self) -> Result<(SessionHeader, SessionState), HistoryError> {
        let (header, state, _) = self.content.into_parts()?;
        Ok((header, state))
    }

    /// Consumes this handle and returns its validated header, state, optional
    /// modified timestamp, and attached [`SessionJournal`].
    pub fn into_state_and_journal(self) -> Result<OpenedJournalParts, HistoryError> {
        let (header, state, modified_at_ms) = self.content.into_parts()?;
        Ok((header, state, modified_at_ms, self.journal))
    }
}

impl std::fmt::Debug for OpenedJournal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OpenedJournal")
            .field("session_id", &self.content.header().id)
            .field("location", self.journal.location())
            .field("materialized", &self.journal.is_materialized())
            .field("prevalidated", &self.content.is_prevalidated())
            .field("mutations", &self.content.entry_count_hint())
            .finish()
    }
}

type PublicationValidator = Box<dyn Fn() -> Result<(), HistoryError> + Send + Sync>;

/// Rollback and publication-validation guard split out of a [`StagedJournal`]
/// via [`StagedJournal::into_parts`].
///
/// Dropping this guard before [`Self::commit`] invokes the staged rollback
/// after releasing any captured publication validator handles.
pub struct StagedPublicationGuard {
    rollback: Option<Box<dyn FnOnce() + Send>>,
    validate_publication: Option<PublicationValidator>,
}

impl std::fmt::Debug for StagedPublicationGuard {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StagedPublicationGuard")
            .field("armed", &self.rollback.is_some())
            .field("has_validator", &self.validate_publication.is_some())
            .finish()
    }
}

impl StagedPublicationGuard {
    /// Validates staged publication state immediately before committing.
    pub fn validate_publication(&self) -> Result<(), HistoryError> {
        match &self.validate_publication {
            Some(validator) => validator(),
            None => Ok(()),
        }
    }

    /// Disarms rollback and releases any publication validator handles.
    pub fn commit(mut self) {
        self.rollback = None;
        drop(self.validate_publication.take());
    }
}

impl Drop for StagedPublicationGuard {
    fn drop(&mut self) {
        if let Some(rollback) = self.rollback.take() {
            // Release any validator-owned handles before running rollback cleanup.
            drop(self.validate_publication.take());
            rollback();
        }
    }
}

/// A staged destination (for example from [`crate::SessionRepository::fork`] or
/// [`crate::SessionRepository::import`]) that rolls itself back on drop unless
/// explicitly converted via [`Self::commit`].
pub struct StagedJournal {
    content: Option<JournalContent>,
    journal: Option<Box<dyn SessionJournal>>,
    rollback: Option<Box<dyn FnOnce() + Send>>,
    validate_publication: Option<PublicationValidator>,
}

impl std::fmt::Debug for StagedJournal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StagedJournal")
            .field("session_id", &self.content.as_ref().map(|c| &c.header().id))
            .field("location", &self.journal.as_ref().map(|j| j.location()))
            .field(
                "prevalidated",
                &self
                    .content
                    .as_ref()
                    .is_some_and(JournalContent::is_prevalidated),
            )
            .field("armed", &self.rollback.is_some())
            .field("has_validator", &self.validate_publication.is_some())
            .finish()
    }
}

impl StagedJournal {
    pub fn new(
        loaded: LoadedSessionJournal,
        journal: Box<dyn SessionJournal>,
        rollback: impl FnOnce() + Send + 'static,
    ) -> Self {
        Self {
            content: Some(JournalContent::Loaded(loaded)),
            journal: Some(journal),
            rollback: Some(Box::new(rollback)),
            validate_publication: None,
        }
    }

    /// Creates a staged journal carrying an already-validated [`DecodedJsonl`]
    /// so committing or splitting it avoids replaying mutations a second time.
    pub fn from_decoded(
        decoded: DecodedJsonl,
        modified_at_ms: Option<f64>,
        journal: Box<dyn SessionJournal>,
        rollback: impl FnOnce() + Send + 'static,
    ) -> Self {
        let (header, state, _) = decoded.into_parts();
        Self {
            content: Some(JournalContent::Prevalidated {
                header,
                state: Box::new(state),
                modified_at_ms,
            }),
            journal: Some(journal),
            rollback: Some(Box::new(rollback)),
            validate_publication: None,
        }
    }

    /// Creates a staged journal carrying an already-validated [`PreparedFork`]
    /// so committing or splitting it adopts the fork state with zero replay.
    pub fn from_prepared_fork(
        fork: PreparedFork,
        modified_at_ms: Option<f64>,
        journal: Box<dyn SessionJournal>,
        rollback: impl FnOnce() + Send + 'static,
    ) -> Self {
        let (header, state) = fork.into_header_and_state();
        Self {
            content: Some(JournalContent::Prevalidated {
                header,
                state: Box::new(state),
                modified_at_ms,
            }),
            journal: Some(journal),
            rollback: Some(Box::new(rollback)),
            validate_publication: None,
        }
    }

    pub fn with_publication_validator(
        mut self,
        validator: impl Fn() -> Result<(), HistoryError> + Send + Sync + 'static,
    ) -> Self {
        self.validate_publication = Some(Box::new(validator));
        self
    }

    pub fn header(&self) -> &SessionHeader {
        self.content
            .as_ref()
            .expect("staged journal content is present until commit")
            .header()
    }

    pub fn modified_at_ms(&self) -> Option<f64> {
        self.content
            .as_ref()
            .expect("staged journal content is present until commit")
            .modified_at_ms()
    }

    pub fn is_prevalidated(&self) -> bool {
        self.content
            .as_ref()
            .expect("staged journal content is present until commit")
            .is_prevalidated()
    }

    pub fn prevalidated_state(&self) -> Option<&SessionState> {
        self.content
            .as_ref()
            .expect("staged journal content is present until commit")
            .prevalidated_state()
    }

    pub fn document(&self) -> Result<SessionDocument, HistoryError> {
        self.content
            .as_ref()
            .expect("staged journal content is present until commit")
            .document()
    }

    pub fn location(&self) -> &SessionLocation {
        self.journal
            .as_ref()
            .expect("staged journal handle is present until commit")
            .location()
    }

    pub fn validate_publication(&self) -> Result<(), HistoryError> {
        match &self.validate_publication {
            Some(validator) => validator(),
            None => Ok(()),
        }
    }

    /// Splits this staged destination into its [`OpenedJournal`] and an armed
    /// [`StagedPublicationGuard`] so callers can build runtime state from the
    /// journal while retaining rollback-on-drop semantics until publication.
    pub fn into_parts(mut self) -> (OpenedJournal, StagedPublicationGuard) {
        let opened = OpenedJournal {
            content: self
                .content
                .take()
                .expect("staged journal content is present until commit or into_parts"),
            journal: self
                .journal
                .take()
                .expect("staged journal handle is present until commit or into_parts"),
        };
        let guard = StagedPublicationGuard {
            rollback: self.rollback.take(),
            validate_publication: self.validate_publication.take(),
        };
        (opened, guard)
    }

    /// Disarms rollback and converts this staged destination into an [`OpenedJournal`].
    pub fn commit(mut self) -> OpenedJournal {
        self.rollback = None;
        drop(self.validate_publication.take());
        OpenedJournal {
            content: self
                .content
                .take()
                .expect("staged journal content is present until commit"),
            journal: self
                .journal
                .take()
                .expect("staged journal handle is present until commit"),
        }
    }
}

impl Drop for StagedJournal {
    fn drop(&mut self) {
        if let Some(rollback) = self.rollback.take() {
            // Release the journal and validator handles before running rollback so
            // file-backed journals close open descriptors prior to cleanup.
            drop(self.journal.take());
            drop(self.content.take());
            drop(self.validate_publication.take());
            rollback();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use super::*;

    struct StubJournal {
        location: SessionLocation,
        dropped: Option<Arc<AtomicBool>>,
    }

    #[async_trait]
    impl SessionJournal for StubJournal {
        fn location(&self) -> &SessionLocation {
            &self.location
        }

        fn is_materialized(&self) -> bool {
            true
        }

        async fn materialize(
            &mut self,
            _header: &SessionHeader,
            _backlog: &[SessionMutation],
        ) -> Result<bool, HistoryError> {
            Ok(false)
        }

        async fn append(
            &mut self,
            _batch: &[SessionMutation],
            _durability: CommitDurability,
        ) -> Result<(), HistoryError> {
            Ok(())
        }
    }

    impl Drop for StubJournal {
        fn drop(&mut self) {
            if let Some(dropped) = &self.dropped {
                dropped.store(true, Ordering::SeqCst);
            }
        }
    }

    fn loaded(id: &str) -> LoadedSessionJournal {
        LoadedSessionJournal {
            header: SessionHeader::new(id),
            mutations: Vec::new(),
            modified_at_ms: None,
        }
    }

    #[test]
    fn journal_handles_satisfy_async_send_bounds() {
        fn assert_send<T: Send>() {}
        fn assert_send_sync<T: Send + Sync>() {}

        assert_send_sync::<OpenedJournal>();
        assert_send::<StagedJournal>();
        assert_send::<StagedPublicationGuard>();
    }

    #[test]
    fn staged_journal_drop_runs_rollback_and_commit_disarms() {
        let rollback_count = Arc::new(AtomicUsize::new(0));
        let journal_dropped_before_rollback = Arc::new(AtomicBool::new(false));
        let journal_dropped = Arc::new(AtomicBool::new(false));

        let staged = StagedJournal::new(
            loaded("stage-1"),
            Box::new(StubJournal {
                location: SessionLocation::Memory {
                    key: "memory://stage-1".to_string(),
                },
                dropped: Some(Arc::clone(&journal_dropped)),
            }),
            {
                let rollback_count = Arc::clone(&rollback_count);
                let journal_dropped = Arc::clone(&journal_dropped);
                let journal_dropped_before_rollback = Arc::clone(&journal_dropped_before_rollback);
                move || {
                    journal_dropped_before_rollback
                        .store(journal_dropped.load(Ordering::SeqCst), Ordering::SeqCst);
                    rollback_count.fetch_add(1, Ordering::SeqCst);
                }
            },
        );
        assert_eq!(staged.header().id, "stage-1");
        assert_eq!(
            staged.location(),
            &SessionLocation::Memory {
                key: "memory://stage-1".to_string(),
            }
        );
        assert!(staged.validate_publication().is_ok());

        drop(staged);
        assert_eq!(rollback_count.load(Ordering::SeqCst), 1);
        assert!(
            journal_dropped_before_rollback.load(Ordering::SeqCst),
            "journal handle should drop before rollback cleanup runs"
        );

        let committed_staged = StagedJournal::new(
            loaded("stage-2"),
            Box::new(StubJournal {
                location: SessionLocation::Memory {
                    key: "memory://stage-2".to_string(),
                },
                dropped: None,
            }),
            {
                let rollback_count = Arc::clone(&rollback_count);
                move || {
                    rollback_count.fetch_add(1, Ordering::SeqCst);
                }
            },
        );
        let opened = committed_staged.commit();
        assert_eq!(opened.header().id, "stage-2");
        assert_eq!(
            opened.location(),
            &SessionLocation::Memory {
                key: "memory://stage-2".to_string(),
            }
        );
        drop(opened);
        assert_eq!(rollback_count.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn staged_journal_publication_validator_runs_before_commit() {
        let checks = Arc::new(AtomicUsize::new(0));
        let staged = StagedJournal::new(
            loaded("validated"),
            Box::new(StubJournal {
                location: SessionLocation::Opaque {
                    key: "sqlite://sessions/validated".to_string(),
                },
                dropped: None,
            }),
            || {},
        )
        .with_publication_validator({
            let checks = Arc::clone(&checks);
            move || {
                let count = checks.fetch_add(1, Ordering::SeqCst);
                if count == 0 {
                    Ok(())
                } else {
                    Err(HistoryError::Storage("destination replaced".to_string()))
                }
            }
        });

        assert!(staged.validate_publication().is_ok());
        assert!(matches!(
            staged.validate_publication(),
            Err(HistoryError::Storage(message)) if message == "destination replaced"
        ));
    }

    #[test]
    fn staged_journal_into_parts_rolls_back_until_guard_commits() {
        let rollback_count = Arc::new(AtomicUsize::new(0));
        let validator_checks = Arc::new(AtomicUsize::new(0));

        let staged_drop = StagedJournal::new(
            loaded("parts-drop"),
            Box::new(StubJournal {
                location: SessionLocation::Memory {
                    key: "memory://parts-drop".to_string(),
                },
                dropped: None,
            }),
            {
                let rollback_count = Arc::clone(&rollback_count);
                move || {
                    rollback_count.fetch_add(1, Ordering::SeqCst);
                }
            },
        )
        .with_publication_validator({
            let validator_checks = Arc::clone(&validator_checks);
            move || {
                let count = validator_checks.fetch_add(1, Ordering::SeqCst);
                if count == 0 {
                    Ok(())
                } else {
                    Err(HistoryError::Storage("stale publication".to_string()))
                }
            }
        });

        let (opened, guard) = staged_drop.into_parts();
        assert_eq!(opened.header().id, "parts-drop");
        assert_eq!(rollback_count.load(Ordering::SeqCst), 0);
        assert!(guard.validate_publication().is_ok());
        assert!(matches!(
            guard.validate_publication(),
            Err(HistoryError::Storage(message)) if message == "stale publication"
        ));
        assert!(format!("{guard:?}").contains("armed: true"));
        drop(opened);
        assert_eq!(rollback_count.load(Ordering::SeqCst), 0);
        drop(guard);
        assert_eq!(rollback_count.load(Ordering::SeqCst), 1);

        let staged_commit = StagedJournal::new(
            loaded("parts-commit"),
            Box::new(StubJournal {
                location: SessionLocation::Memory {
                    key: "memory://parts-commit".to_string(),
                },
                dropped: None,
            }),
            {
                let rollback_count = Arc::clone(&rollback_count);
                move || {
                    rollback_count.fetch_add(1, Ordering::SeqCst);
                }
            },
        )
        .with_publication_validator(|| Ok(()));

        let (opened_commit, guard_commit) = staged_commit.into_parts();
        assert_eq!(opened_commit.header().id, "parts-commit");
        assert!(guard_commit.validate_publication().is_ok());
        guard_commit.commit();
        drop(opened_commit);
        assert_eq!(rollback_count.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn staged_journal_drop_releases_validator_before_running_rollback() {
        // Direct drop on StagedJournal releases the validator closure before rollback runs.
        let direct_validator_handle = Arc::new(());
        let direct_strong_count_in_rollback = Arc::new(AtomicUsize::new(usize::MAX));
        let staged_direct = StagedJournal::new(
            loaded("validator-drop-direct"),
            Box::new(StubJournal {
                location: SessionLocation::Memory {
                    key: "memory://validator-drop-direct".to_string(),
                },
                dropped: None,
            }),
            {
                let handle = Arc::clone(&direct_validator_handle);
                let observed = Arc::clone(&direct_strong_count_in_rollback);
                move || {
                    // Only `direct_validator_handle` + this closure's `handle` remain (2);
                    // the validator closure's clone must already be dropped.
                    observed.store(Arc::strong_count(&handle), Ordering::SeqCst);
                }
            },
        )
        .with_publication_validator({
            let handle = Arc::clone(&direct_validator_handle);
            move || {
                let _keep_alive = &handle;
                Ok(())
            }
        });
        assert_eq!(Arc::strong_count(&direct_validator_handle), 3);
        drop(staged_direct);
        assert_eq!(direct_strong_count_in_rollback.load(Ordering::SeqCst), 2);
        assert_eq!(Arc::strong_count(&direct_validator_handle), 1);

        // Drop on StagedPublicationGuard (from into_parts) also releases the validator first.
        let guard_validator_handle = Arc::new(());
        let guard_strong_count_in_rollback = Arc::new(AtomicUsize::new(usize::MAX));
        let staged_guard = StagedJournal::new(
            loaded("validator-drop-guard"),
            Box::new(StubJournal {
                location: SessionLocation::Memory {
                    key: "memory://validator-drop-guard".to_string(),
                },
                dropped: None,
            }),
            {
                let handle = Arc::clone(&guard_validator_handle);
                let observed = Arc::clone(&guard_strong_count_in_rollback);
                move || {
                    observed.store(Arc::strong_count(&handle), Ordering::SeqCst);
                }
            },
        )
        .with_publication_validator({
            let handle = Arc::clone(&guard_validator_handle);
            move || {
                let _keep_alive = &handle;
                Ok(())
            }
        });
        let (_opened, guard) = staged_guard.into_parts();
        assert_eq!(Arc::strong_count(&guard_validator_handle), 3);
        drop(guard);
        assert_eq!(guard_strong_count_in_rollback.load(Ordering::SeqCst), 2);
        assert_eq!(Arc::strong_count(&guard_validator_handle), 1);
    }

    #[test]
    fn session_location_classifies_ephemeral_memory_file_and_opaque_stores() {
        let ephemeral = SessionLocation::Ephemeral;
        assert_eq!(ephemeral.storage_key(), None);
        assert_eq!(ephemeral.file_path(), None);
        assert!(!ephemeral.is_persistent());

        let memory = SessionLocation::Memory {
            key: "memory://mem-1".to_string(),
        };
        assert_eq!(memory.storage_key(), Some("memory://mem-1"));
        assert_eq!(memory.file_path(), None);
        assert!(memory.is_persistent());

        let file_path = PathBuf::from("/tmp/sessions/file-1.jsonl");
        let file = SessionLocation::File {
            key: "canonical:/tmp/sessions/file-1.jsonl".to_string(),
            path: file_path.clone(),
        };
        assert_eq!(
            file.storage_key(),
            Some("canonical:/tmp/sessions/file-1.jsonl")
        );
        assert_eq!(file.file_path(), Some(file_path.as_path()));
        assert!(file.is_persistent());

        let opaque = SessionLocation::Opaque {
            key: "sqlite://sessions/opaque-1".to_string(),
        };
        assert_eq!(opaque.storage_key(), Some("sqlite://sessions/opaque-1"));
        assert_eq!(opaque.file_path(), None);
        assert!(opaque.is_persistent());

        let keyless_opaque = SessionLocation::Opaque { key: String::new() };
        assert_eq!(keyless_opaque.storage_key(), None);
        assert_eq!(keyless_opaque.file_path(), None);
        assert!(keyless_opaque.is_persistent());
    }

    #[test]
    fn prevalidated_opened_and_staged_journals_preserve_state_across_handoff() {
        let mut state = SessionState::new();
        let (first_id, batch) = state
            .prepare_append_message(pi_core::Message::user(pi_core::UserMessage::text(
                "hello", 1,
            )))
            .unwrap();
        state.apply(batch);
        let source_header = SessionHeader::new("source");

        // DecodedJsonl -> OpenedJournal::from_decoded stays prevalidated.
        let encoded = state.encode_jsonl(&source_header).unwrap();
        let decoded = crate::decode_jsonl_bytes(Arc::from(encoded.into_bytes())).unwrap();
        let opened = OpenedJournal::from_decoded(
            decoded,
            Some(42.0),
            Box::new(StubJournal {
                location: SessionLocation::Memory {
                    key: "memory://source".to_string(),
                },
                dropped: None,
            }),
        );
        assert!(opened.is_prevalidated());
        assert_eq!(opened.header().id, "source");
        assert_eq!(opened.modified_at_ms(), Some(42.0));
        let (header, restored_state, modified_at_ms, _journal) =
            opened.into_state_and_journal().unwrap();
        assert_eq!(header.id, "source");
        assert_eq!(modified_at_ms, Some(42.0));
        assert_eq!(restored_state.sequence(), 1);
        assert_eq!(restored_state.document(&header).messages().len(), 1);

        // PreparedFork -> StagedJournal::from_prepared_fork stays prevalidated across commit and into_parts.
        let fork = state
            .prepare_fork(
                &source_header,
                SessionHeader::new("fork-prevalidated"),
                &crate::ForkOptions::Branch {
                    entry_id: Some(first_id),
                    position: Some(crate::ForkPosition::At),
                },
            )
            .unwrap();
        let staged = StagedJournal::from_prepared_fork(
            fork,
            Some(99.0),
            Box::new(StubJournal {
                location: SessionLocation::Memory {
                    key: "memory://fork-prevalidated".to_string(),
                },
                dropped: None,
            }),
            || {},
        );
        assert!(staged.is_prevalidated());
        assert_eq!(staged.header().id, "fork-prevalidated");
        assert_eq!(staged.modified_at_ms(), Some(99.0));
        let (opened_fork, guard) = staged.into_parts();
        assert!(opened_fork.is_prevalidated());
        let (fork_header, fork_state) = opened_fork.into_state().unwrap();
        assert_eq!(fork_header.id, "fork-prevalidated");
        assert_eq!(fork_state.document(&fork_header).messages().len(), 1);
        guard.commit();
    }
}
