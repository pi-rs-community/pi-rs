//! Async local `.jsonl` implementation of [`pi_session_core::SessionJournal`]
//! and staged publication helpers.

use std::fs::OpenOptions;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use pi_session_core::{
    CommitDurability, DecodedJsonl, HistoryError, PreparedFork, SessionHeader, SessionJournal,
    SessionLocation, SessionMutation, StagedJournal, encode_mutations_jsonl, validate_header,
    write_json_line, write_mutations_jsonl,
};

use crate::jsonl::import::{OwnedDestination, remove_file_if_owned, rename_noreplace};
use crate::jsonl::paths::comparable_path;
use crate::jsonl::store::{file_modified_at, metadata_modified_at, sibling_temporary_path};
use crate::jsonl::writer::JournalWriter;

pub(crate) type SharedJournalState = Arc<Mutex<JsonlJournalState>>;

pub(crate) enum JsonlJournalState {
    Deferred,
    Materialized(JournalWriter),
}

/// Controls when [`JsonlJournal`] invokes `File::sync_data()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SyncPolicy {
    /// Every append invokes `sync_data()`, ignoring [`CommitDurability::Buffered`].
    Strict,
    /// [`CommitDurability::Buffered`] writes to the OS page cache and defers
    /// `sync_data()` until the next [`CommitDurability::Durable`] commit or
    /// explicit [`SessionJournal::sync`].
    #[default]
    Boundary,
}

/// First-party local `.jsonl` file implementation of [`SessionJournal`].
///
/// Newly created journals start deferred (`is_materialized() == false`) and perform
/// zero filesystem writes until [`SessionJournal::materialize`] runs. All blocking
/// file operations in async trait methods execute on Tokio's blocking thread pool.
pub struct JsonlJournal {
    location: SessionLocation,
    path: PathBuf,
    sync_policy: SyncPolicy,
    materialized: Arc<AtomicBool>,
    state: SharedJournalState,
}

impl std::fmt::Debug for JsonlJournal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("JsonlJournal")
            .field("location", &self.location)
            .field("sync_policy", &self.sync_policy)
            .field("materialized", &self.is_materialized())
            .finish()
    }
}

impl JsonlJournal {
    /// Creates a deferred JSONL journal whose file is created only when
    /// [`SessionJournal::materialize`] runs (defaulting to [`SyncPolicy::Boundary`]).
    ///
    /// Rejects paths that already exist with [`HistoryError::AlreadyExists`].
    pub fn deferred(path: impl Into<PathBuf>) -> Result<Self, HistoryError> {
        Self::deferred_with_sync_policy(path, SyncPolicy::Boundary)
    }

    /// Creates a deferred JSONL journal configured with an explicit [`SyncPolicy`].
    ///
    /// Rejects paths that already exist with [`HistoryError::AlreadyExists`].
    pub fn deferred_with_sync_policy(
        path: impl Into<PathBuf>,
        sync_policy: SyncPolicy,
    ) -> Result<Self, HistoryError> {
        let path = path.into();
        if path.exists() {
            return Err(HistoryError::AlreadyExists(path.display().to_string()));
        }
        let location = file_location(&path);
        Ok(Self {
            location,
            path,
            sync_policy,
            materialized: Arc::new(AtomicBool::new(false)),
            state: Arc::new(Mutex::new(JsonlJournalState::Deferred)),
        })
    }

    /// Overrides the [`SyncPolicy`] used for subsequent appends on this journal.
    pub fn with_sync_policy(mut self, sync_policy: SyncPolicy) -> Self {
        self.sync_policy = sync_policy;
        self
    }

    /// Returns the active [`SyncPolicy`] for this journal.
    pub fn sync_policy(&self) -> SyncPolicy {
        self.sync_policy
    }

    /// Filesystem path backing this JSONL journal.
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn materialized_with_sync_policy(
        path: PathBuf,
        writer: JournalWriter,
        sync_policy: SyncPolicy,
    ) -> Self {
        let location = file_location(&path);
        Self {
            location,
            path,
            sync_policy,
            materialized: Arc::new(AtomicBool::new(true)),
            state: Arc::new(Mutex::new(JsonlJournalState::Materialized(writer))),
        }
    }

    pub(crate) fn shared_state(&self) -> SharedJournalState {
        Arc::clone(&self.state)
    }

    #[cfg(test)]
    pub(crate) fn test_writer_state(&self) -> (bool, usize) {
        shared_writer_state(&self.state)
    }

    #[cfg(test)]
    pub(crate) fn test_sync_count(&self) -> usize {
        shared_sync_count(&self.state)
    }

    #[cfg(test)]
    pub(crate) fn test_needs_sync(&self) -> bool {
        shared_needs_sync(&self.state)
    }

    #[cfg(test)]
    pub(crate) fn test_set_fail_sync(&self) {
        set_shared_fail_sync(&self.state);
    }
}

#[async_trait]
impl SessionJournal for JsonlJournal {
    fn location(&self) -> &SessionLocation {
        &self.location
    }

    fn is_materialized(&self) -> bool {
        self.materialized.load(Ordering::Acquire)
    }

    async fn modified_at_ms(&self) -> Result<Option<f64>, HistoryError> {
        if !self.is_materialized() {
            return Ok(None);
        }
        let path = self.path.clone();
        tokio::task::spawn_blocking(move || file_modified_at(&path).map(Some))
            .await
            .map_err(|error| {
                HistoryError::Storage(format!("JSONL metadata task failed: {error}"))
            })?
    }

    async fn materialize(
        &mut self,
        header: &SessionHeader,
        backlog: &[SessionMutation],
    ) -> Result<bool, HistoryError> {
        if self.is_materialized() {
            return Ok(false);
        }
        validate_header(header)?;
        let mut encoded =
            Vec::with_capacity(256usize.saturating_add(backlog.len().saturating_mul(256)));
        write_json_line(&mut encoded, header, 1)?;
        write_mutations_jsonl(&mut encoded, backlog)?;

        let path = self.path.clone();
        let state = Arc::clone(&self.state);
        let materialized = Arc::clone(&self.materialized);
        tokio::task::spawn_blocking(move || {
            let mut guard = state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if matches!(*guard, JsonlJournalState::Materialized(_)) {
                materialized.store(true, Ordering::Release);
                return Ok(false);
            }
            if let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
            {
                std::fs::create_dir_all(parent)?;
            }
            let mut created = false;
            let mut created_identity: Option<same_file::Handle> = None;
            let result = (|| {
                let mut file = match OpenOptions::new().create_new(true).append(true).open(&path) {
                    Ok(file) => file,
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                        return Err(HistoryError::AlreadyExists(path.display().to_string()));
                    }
                    Err(error) => return Err(error.into()),
                };
                created = true;
                created_identity = file.try_clone().and_then(same_file::Handle::from_file).ok();
                file.write_all(&encoded)?;
                file.sync_all()?;
                Ok::<_, HistoryError>(JournalWriter::created(file)?)
            })();
            match result {
                Ok(writer) => {
                    *guard = JsonlJournalState::Materialized(writer);
                    materialized.store(true, Ordering::Release);
                    Ok(true)
                }
                Err(error) => {
                    if let Some(identity) = created_identity {
                        let _ = remove_file_if_owned(&path, identity);
                    } else if created {
                        let _ = std::fs::remove_file(&path);
                    }
                    Err(error)
                }
            }
        })
        .await
        .map_err(|error| {
            HistoryError::Storage(format!("JSONL materialization task failed: {error}"))
        })?
    }

    async fn append(
        &mut self,
        batch: &[SessionMutation],
        durability: CommitDurability,
    ) -> Result<(), HistoryError> {
        if !self.is_materialized() {
            return Err(HistoryError::Storage(
                "cannot append to unmaterialized JSONL journal".to_string(),
            ));
        }
        if batch.is_empty() {
            return Ok(());
        }
        let should_sync =
            self.sync_policy == SyncPolicy::Strict || durability == CommitDurability::Durable;
        let encoded = encode_mutations_jsonl(batch)?;
        let path = self.path.clone();
        let state = Arc::clone(&self.state);
        tokio::task::spawn_blocking(move || {
            let mut guard = state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let JsonlJournalState::Materialized(writer) = &mut *guard else {
                return Err(HistoryError::Storage(
                    "cannot append to unmaterialized JSONL journal".to_string(),
                ));
            };
            writer.append(&path, &encoded, should_sync)?;
            Ok(())
        })
        .await
        .map_err(|error| HistoryError::Storage(format!("JSONL append task failed: {error}")))?
    }

    async fn sync(&mut self) -> Result<(), HistoryError> {
        if !self.is_materialized() {
            return Ok(());
        }
        let path = self.path.clone();
        let state = Arc::clone(&self.state);
        tokio::task::spawn_blocking(move || {
            let mut guard = state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let JsonlJournalState::Materialized(writer) = &mut *guard else {
                return Ok(());
            };
            writer.sync(&path)?;
            Ok(())
        })
        .await
        .map_err(|error| HistoryError::Storage(format!("JSONL sync task failed: {error}")))?
    }
}

pub(crate) fn file_location(path: &Path) -> SessionLocation {
    SessionLocation::File {
        key: comparable_path(path).to_string_lossy().into_owned(),
        path: path.to_path_buf(),
    }
}

pub(crate) fn retire_shared_state(state: &SharedJournalState) {
    let mut guard = state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let JsonlJournalState::Materialized(writer) = &mut *guard {
        writer.retire();
    }
}

pub(crate) fn validate_shared_staged_identity(
    state: &SharedJournalState,
    path: &Path,
    expected_identity: &same_file::Handle,
) -> Result<(), HistoryError> {
    let guard = state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let JsonlJournalState::Materialized(writer) = &*guard else {
        return Err(HistoryError::Storage(
            "staged session writer is not materialized".to_string(),
        ));
    };
    writer.validate_staged_identity(path, expected_identity)?;
    Ok(())
}

/// Wraps a freshly staged [`JsonlJournal`] into a [`StagedJournal`] whose
/// publication validator verifies both writer and destination identity and whose
/// rollback retires the shared writer and removes only the created file identity.
pub(crate) fn build_staged_journal_from_decoded(
    decoded: DecodedJsonl,
    modified_at_ms: f64,
    journal: JsonlJournal,
    destination: PathBuf,
    identity: same_file::Handle,
) -> StagedJournal {
    let shared_state = journal.shared_state();
    let shared_identity = Arc::new(Mutex::new(Some(identity)));

    let validator_state = Arc::clone(&shared_state);
    let validator_identity = Arc::clone(&shared_identity);
    let validator_path = destination.clone();

    let rollback_state = shared_state;
    let rollback_identity = shared_identity;
    let rollback_path = destination;

    StagedJournal::from_decoded(
        decoded,
        Some(modified_at_ms),
        Box::new(journal),
        move || {
            retire_shared_state(&rollback_state);
            let identity = rollback_identity
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            if let Some(identity) = identity {
                let _ = remove_file_if_owned(&rollback_path, identity);
            }
        },
    )
    .with_publication_validator(move || {
        let identity_guard = validator_identity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let identity = identity_guard.as_ref().ok_or_else(|| {
            HistoryError::Storage(
                "staged session destination is no longer publication-owned".into(),
            )
        })?;
        validate_shared_staged_identity(&validator_state, &validator_path, identity)
    })
}

fn build_staged_journal_from_fork(
    fork: PreparedFork,
    modified_at_ms: f64,
    journal: JsonlJournal,
    destination: PathBuf,
    identity: same_file::Handle,
) -> StagedJournal {
    let shared_state = journal.shared_state();
    let shared_identity = Arc::new(Mutex::new(Some(identity)));

    let validator_state = Arc::clone(&shared_state);
    let validator_identity = Arc::clone(&shared_identity);
    let validator_path = destination.clone();

    let rollback_state = shared_state;
    let rollback_identity = shared_identity;
    let rollback_path = destination;

    StagedJournal::from_prepared_fork(fork, Some(modified_at_ms), Box::new(journal), move || {
        retire_shared_state(&rollback_state);
        let identity = rollback_identity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(identity) = identity {
            let _ = remove_file_if_owned(&rollback_path, identity);
        }
    })
    .with_publication_validator(move || {
        let identity_guard = validator_identity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let identity = identity_guard.as_ref().ok_or_else(|| {
            HistoryError::Storage(
                "staged session destination is no longer publication-owned".into(),
            )
        })?;
        validate_shared_staged_identity(&validator_state, &validator_path, identity)
    })
}

/// Atomically writes a [`PreparedFork`] via a sibling temporary file using a
/// 64 KiB streaming [`BufWriter`] and stages it with identity-verified rollback
/// and publication validation.
pub(crate) fn stage_fork_to_path_sync(
    target_path: PathBuf,
    fork: PreparedFork,
    sync_policy: SyncPolicy,
) -> Result<StagedJournal, HistoryError> {
    validate_header(fork.header())?;
    if target_path.exists() {
        return Err(HistoryError::AlreadyExists(
            target_path.display().to_string(),
        ));
    }
    if let Some(parent) = target_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }

    let temporary = sibling_temporary_path(&target_path);
    let write_result = (|| {
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&temporary)?;
        let mut buffered = BufWriter::with_capacity(64 * 1024, file);
        write_json_line(&mut buffered, fork.header(), 1)?;
        write_mutations_jsonl(&mut buffered, fork.mutations())?;
        buffered.flush()?;
        let file = buffered
            .into_inner()
            .map_err(|error| HistoryError::Io(error.into_error()))?;
        file.sync_all()?;
        let identity = same_file::Handle::from_file(file.try_clone()?)?;
        let modified_at = metadata_modified_at(&file.metadata()?);
        drop(file);
        match rename_noreplace(&temporary, &target_path) {
            Ok(()) => Ok((identity, modified_at)),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => Err(
                HistoryError::AlreadyExists(target_path.display().to_string()),
            ),
            Err(error) => Err(error.into()),
        }
    })();
    if write_result.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    let (identity, modified_at) = write_result?;

    // Guard the published file until the StagedJournal takes over rollback ownership.
    let ownership = OwnedDestination::from_existing(target_path.clone(), identity);
    let writer = JournalWriter::unopened(&target_path)?;
    writer.validate_staged_identity(&target_path, ownership.identity())?;
    let journal =
        JsonlJournal::materialized_with_sync_policy(target_path.clone(), writer, sync_policy);
    Ok(build_staged_journal_from_fork(
        fork,
        modified_at,
        journal,
        target_path,
        ownership.disarm(),
    ))
}

#[cfg(test)]
pub(crate) fn shared_writer_state(state: &SharedJournalState) -> (bool, usize) {
    let guard = state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    match &*guard {
        JsonlJournalState::Materialized(writer) => (writer.has_handle(), writer.append_opens),
        JsonlJournalState::Deferred => (false, 0),
    }
}

#[cfg(test)]
pub(crate) fn shared_sync_count(state: &SharedJournalState) -> usize {
    let guard = state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    match &*guard {
        JsonlJournalState::Materialized(writer) => writer.sync_count,
        JsonlJournalState::Deferred => 0,
    }
}

#[cfg(test)]
pub(crate) fn shared_needs_sync(state: &SharedJournalState) -> bool {
    let guard = state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    match &*guard {
        JsonlJournalState::Materialized(writer) => writer.needs_sync(),
        JsonlJournalState::Deferred => false,
    }
}

#[cfg(test)]
pub(crate) fn set_shared_fail_sync(state: &SharedJournalState) {
    let mut guard = state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let JsonlJournalState::Materialized(writer) = &mut *guard else {
        panic!("expected materialized writer");
    };
    writer.fail_sync = true;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jsonl::JsonlSessionRepo;

    #[test]
    fn jsonl_handles_satisfy_async_send_sync_bounds() {
        fn assert_send_sync<T: Send + Sync>() {}

        assert_send_sync::<JsonlJournal>();
        assert_send_sync::<JsonlSessionRepo>();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropped_materialize_future_updates_materialized_flag_for_subsequent_append() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dropped-materialize.jsonl");
        let mut journal = JsonlJournal::deferred(&path).unwrap();
        let header = SessionHeader::new("dropped-materialize");
        let shared = journal.shared_state();

        // Hold the shared journal mutex so the first poll of `materialize` schedules
        // `spawn_blocking` and returns `Poll::Pending`, then drop the future before
        // releasing the mutex so completion happens entirely after cancellation.
        let guard = shared.lock().unwrap();
        {
            let mut fut = journal.materialize(&header, &[]);
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(fut.as_mut().poll(&mut cx).is_pending());
        }
        drop(guard);

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !matches!(*shared.lock().unwrap(), JsonlJournalState::Materialized(_)) {
            assert!(
                std::time::Instant::now() < deadline,
                "detached materialize blocking task should finish"
            );
            tokio::task::yield_now().await;
        }

        assert!(
            journal.is_materialized(),
            "materialized flag must be updated inside spawn_blocking even when the caller drops the future"
        );
        assert!(path.exists());

        let mut state = pi_session_core::SessionState::new();
        let (_, batch) = state
            .prepare_append_custom_entry("after-drop".to_string(), None)
            .unwrap();
        let mutations = batch.mutations().to_vec();
        state.apply(batch);
        journal
            .append(&mutations, CommitDurability::Durable)
            .await
            .unwrap();

        let bytes = std::fs::read(&path).unwrap();
        let decoded = pi_session_core::decode_jsonl_bytes(Arc::from(bytes)).unwrap();
        let loaded = decoded.into_loaded(None);
        assert_eq!(loaded.header.id, "dropped-materialize");
        assert_eq!(loaded.mutations.len(), 1);
    }

    #[tokio::test]
    async fn boundary_sync_policy_defers_sync_data_until_durable_or_explicit_sync() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("boundary.jsonl");
        let header = SessionHeader::new("boundary");
        let mut journal =
            JsonlJournal::deferred_with_sync_policy(&path, SyncPolicy::Boundary).unwrap();
        let mut state = pi_session_core::SessionState::new();

        let (_, b1) = state
            .prepare_append_custom_entry("seed".to_string(), None)
            .unwrap();
        assert!(journal.materialize(&header, b1.mutations()).await.unwrap());
        state.apply(b1);
        assert_eq!(journal.test_sync_count(), 0);
        assert!(!journal.test_needs_sync());

        // Buffered write hits OS page cache immediately without invoking sync_data.
        let (_, b2) = state
            .prepare_append_custom_entry("buffered-1".to_string(), None)
            .unwrap();
        journal
            .append(b2.mutations(), CommitDurability::Buffered)
            .await
            .unwrap();
        state.apply(b2);
        assert_eq!(journal.test_sync_count(), 0);
        assert!(journal.test_needs_sync());
        // Readable immediately by a fresh reader (survives process crash).
        assert_eq!(crate::jsonl::read_jsonl(&path).unwrap().entries.len(), 2);

        // Durable write flushes the buffered write and clears needs_sync.
        let (_, b3) = state
            .prepare_append_custom_entry("durable-1".to_string(), None)
            .unwrap();
        journal
            .append(b3.mutations(), CommitDurability::Durable)
            .await
            .unwrap();
        state.apply(b3);
        assert_eq!(journal.test_sync_count(), 1);
        assert!(!journal.test_needs_sync());

        // Explicit sync() on a clean journal is a no-op.
        journal.sync().await.unwrap();
        assert_eq!(journal.test_sync_count(), 1);

        // Explicit sync() after a Buffered write flushes once and clears needs_sync.
        let (_, b4) = state
            .prepare_append_custom_entry("buffered-2".to_string(), None)
            .unwrap();
        journal
            .append(b4.mutations(), CommitDurability::Buffered)
            .await
            .unwrap();
        state.apply(b4);
        assert_eq!(journal.test_sync_count(), 1);
        assert!(journal.test_needs_sync());

        journal.sync().await.unwrap();
        assert_eq!(journal.test_sync_count(), 2);
        assert!(!journal.test_needs_sync());
        assert_eq!(crate::jsonl::read_jsonl(&path).unwrap().entries.len(), 4);
    }

    #[tokio::test]
    async fn strict_sync_policy_syncs_even_on_buffered_durability() {
        let dir = tempfile::tempdir().unwrap();
        let default_journal = JsonlJournal::deferred(dir.path().join("default.jsonl")).unwrap();
        assert_eq!(default_journal.sync_policy(), SyncPolicy::Boundary);

        let path = dir.path().join("strict.jsonl");
        let header = SessionHeader::new("strict");
        let mut journal =
            JsonlJournal::deferred_with_sync_policy(&path, SyncPolicy::Strict).unwrap();
        assert_eq!(journal.sync_policy(), SyncPolicy::Strict);
        let mut state = pi_session_core::SessionState::new();

        let (_, b1) = state
            .prepare_append_custom_entry("seed".to_string(), None)
            .unwrap();
        assert!(journal.materialize(&header, b1.mutations()).await.unwrap());
        state.apply(b1);

        let (_, b2) = state
            .prepare_append_custom_entry("buffered-under-strict".to_string(), None)
            .unwrap();
        journal
            .append(b2.mutations(), CommitDurability::Buffered)
            .await
            .unwrap();
        state.apply(b2);
        assert_eq!(journal.test_sync_count(), 1);
        assert!(!journal.test_needs_sync());
        assert_eq!(
            journal.test_writer_state(),
            (true, 0),
            "materialized JsonlJournal must reuse its single persistent writer handle across appends"
        );
    }

    #[tokio::test]
    async fn pending_tail_repair_still_syncs_before_buffered_append() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("torn-boundary.jsonl");
        let header = SessionHeader::new("torn-boundary");
        let mut initial = JsonlJournal::deferred(&path).unwrap();
        let mut state = pi_session_core::SessionState::new();
        let (_, b1) = state
            .prepare_append_custom_entry("seed".to_string(), None)
            .unwrap();
        initial.materialize(&header, b1.mutations()).await.unwrap();
        state.apply(b1);
        drop(initial);

        // Append torn bytes without trailing newline.
        let mut file = OpenOptions::new().append(true).open(&path).unwrap();
        file.write_all(b"{\"kind\":\"entry\"").unwrap();
        drop(file);

        let (decoded, _modified, mut journal) =
            crate::jsonl::store::open_jsonl_journal_parts_with_policy(
                path.clone(),
                true,
                SyncPolicy::Boundary,
            )
            .unwrap();
        let mut reopened_state = decoded.into_state();
        let (_, b2) = reopened_state
            .prepare_append_custom_entry("after-repair".to_string(), None)
            .unwrap();
        journal
            .append(b2.mutations(), CommitDurability::Buffered)
            .await
            .unwrap();
        reopened_state.apply(b2);

        // Tail repair synced once before the buffered append; the buffered append itself stays dirty.
        assert_eq!(journal.test_sync_count(), 1);
        assert!(journal.test_needs_sync());
        assert_eq!(crate::jsonl::read_jsonl(&path).unwrap().entries.len(), 2);
    }

    #[tokio::test]
    async fn sync_failure_clears_handle_and_preserves_dirty_state() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sync-fail.jsonl");
        let header = SessionHeader::new("sync-fail");
        let mut journal =
            JsonlJournal::deferred_with_sync_policy(&path, SyncPolicy::Boundary).unwrap();
        let mut state = pi_session_core::SessionState::new();
        let (_, b1) = state
            .prepare_append_custom_entry("seed".to_string(), None)
            .unwrap();
        journal.materialize(&header, b1.mutations()).await.unwrap();
        state.apply(b1);

        let (_, b2) = state
            .prepare_append_custom_entry("buffered".to_string(), None)
            .unwrap();
        journal
            .append(b2.mutations(), CommitDurability::Buffered)
            .await
            .unwrap();
        state.apply(b2);
        assert!(journal.test_needs_sync());

        journal.test_set_fail_sync();
        let err = journal.sync().await.unwrap_err();
        assert!(err.to_string().contains("injected journal sync failure"));
        assert!(!journal.test_writer_state().0);
        assert!(journal.test_needs_sync());

        // Subsequent retry reopens handle and succeeds.
        journal.sync().await.unwrap();
        assert!(!journal.test_needs_sync());
        assert_eq!(journal.test_sync_count(), 1);
    }
}
