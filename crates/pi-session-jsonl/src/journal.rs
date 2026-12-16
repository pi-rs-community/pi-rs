//! Async local `.jsonl` implementation of [`pi_session_store::SessionJournal`]
//! and staged publication helpers.

use std::fs::OpenOptions;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use pi_session_store::{
    HistoryError, LoadedSessionJournal, SessionHeader, SessionJournal, SessionLocation,
    SessionMutation, StagedJournal, encode_header_line, encode_mutations_jsonl, validate_header,
    write_json_line,
};

use crate::import::{OwnedDestination, remove_file_if_owned, rename_noreplace};
use crate::paths::comparable_path;
use crate::store::{file_modified_at, metadata_modified_at, sibling_temporary_path};
use crate::writer::JournalWriter;

pub(crate) type SharedJournalState = Arc<Mutex<JsonlJournalState>>;

pub(crate) enum JsonlJournalState {
    Deferred,
    Materialized(JournalWriter),
}

/// First-party local `.jsonl` file implementation of [`SessionJournal`].
///
/// Newly created journals start deferred (`is_materialized() == false`) and perform
/// zero filesystem writes until [`SessionJournal::materialize`] runs. All blocking
/// file operations in async trait methods execute on Tokio's blocking thread pool.
pub struct JsonlJournal {
    location: SessionLocation,
    path: PathBuf,
    materialized: Arc<AtomicBool>,
    state: SharedJournalState,
}

impl std::fmt::Debug for JsonlJournal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("JsonlJournal")
            .field("location", &self.location)
            .field("materialized", &self.is_materialized())
            .finish()
    }
}

impl JsonlJournal {
    /// Creates a deferred JSONL journal whose file is created only when
    /// [`SessionJournal::materialize`] runs.
    ///
    /// Rejects paths that already exist with [`HistoryError::AlreadyExists`].
    pub fn deferred(path: impl Into<PathBuf>) -> Result<Self, HistoryError> {
        let path = path.into();
        if path.exists() {
            return Err(HistoryError::AlreadyExists(path.display().to_string()));
        }
        let location = file_location(&path);
        Ok(Self {
            location,
            path,
            materialized: Arc::new(AtomicBool::new(false)),
            state: Arc::new(Mutex::new(JsonlJournalState::Deferred)),
        })
    }

    /// Filesystem path backing this JSONL journal.
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn materialized(path: PathBuf, writer: JournalWriter) -> Self {
        let location = file_location(&path);
        Self {
            location,
            path,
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
        let mut encoded = encode_header_line(header)?;
        encoded.extend_from_slice(&encode_mutations_jsonl(backlog)?);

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

    async fn append(&mut self, batch: &[SessionMutation]) -> Result<(), HistoryError> {
        if !self.is_materialized() {
            return Err(HistoryError::Storage(
                "cannot append to unmaterialized JSONL journal".to_string(),
            ));
        }
        if batch.is_empty() {
            return Ok(());
        }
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
            writer.append(&path, &encoded)?;
            Ok(())
        })
        .await
        .map_err(|error| HistoryError::Storage(format!("JSONL append task failed: {error}")))?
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
pub(crate) fn build_staged_journal(
    loaded: LoadedSessionJournal,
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

    StagedJournal::new(loaded, Box::new(journal), move || {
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

/// Atomically writes a fork snapshot via a sibling temporary file and stages it
/// with identity-verified rollback and publication validation.
pub(crate) fn stage_fork_to_path_sync(
    target_path: PathBuf,
    header: SessionHeader,
    snapshot: Vec<SessionMutation>,
) -> Result<StagedJournal, HistoryError> {
    validate_header(&header)?;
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

    let encoded_mutations = encode_mutations_jsonl(&snapshot)?;
    let temporary = sibling_temporary_path(&target_path);
    let write_result = (|| {
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&temporary)?;
        let mut buffered = BufWriter::with_capacity(64 * 1024, file);
        write_json_line(&mut buffered, &header, 1)?;
        buffered.write_all(&encoded_mutations)?;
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
    let loaded = LoadedSessionJournal {
        header,
        mutations: snapshot,
        modified_at_ms: Some(modified_at),
    };
    let journal = JsonlJournal::materialized(target_path.clone(), writer);
    Ok(build_staged_journal(
        loaded,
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
    use crate::JsonlSessionRepo;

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

        let mut state = pi_session_store::SessionState::new();
        let (_, batch) = state
            .prepare_append_custom_entry("after-drop".to_string(), None)
            .unwrap();
        let mutations = batch.mutations().to_vec();
        state.apply(batch);
        journal.append(&mutations).await.unwrap();

        let bytes = std::fs::read(&path).unwrap();
        let decoded = pi_session_store::decode_jsonl_bytes(Arc::from(bytes)).unwrap();
        let loaded = decoded.into_loaded(None);
        assert_eq!(loaded.header.id, "dropped-materialize");
        assert_eq!(loaded.mutations.len(), 1);
    }
}
