//! Cancel-safe, write-ahead, non-blocking-read async owner of one Pi v4 session journal.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};

use serde_json::value::RawValue;

use crate::history::{
    BranchQuery, CommitDurability, EntryQuery, ForkOptions, HistoryError, IntoJournalMessage,
    LanePointer, LoadedSessionJournal, LogItem, MAIN_LANE, NewLaneRecord, OpenedJournal,
    PreparedFork, ProvisionedEntry, RecordQuery, SessionContext, SessionContextBuildOptions,
    SessionDocument, SessionEntry, SessionHeader, SessionJournal, SessionLocation, SessionMutation,
    SessionState, SessionStats, SessionSummary, SharedLaneRecord, SharedSessionEntry,
    SharedSessionRecord, ValidatedBatch, validate_header,
};

/// Durable acknowledgement returned after a [`SessionStore`] commit succeeds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitReceipt {
    pub sequence: u64,
    pub materialized_now: bool,
}

/// Shared async owner of one Pi v4 session's validated in-memory [`SessionState`]
/// and optional durable [`SessionJournal`].
///
/// - **Non-blocking reads**: all synchronous queries acquire only a short-lived
///   `RwLock` read guard on `SessionState` and never wait on journal I/O.
/// - **Write-ahead**: journal persistence (`materialize` or `append`) completes
///   before `SessionState::apply` runs. A failed write leaves in-memory state
///   unchanged and retryable.
/// - **Cancel-safe**: commits run inside a spawned task on the store's Tokio
///   executor so dropping the caller's future mid-`.await` still finishes
///   applying any acknowledged write to memory, preventing disk/memory drift.
#[derive(Clone)]
pub struct SessionStore {
    inner: Arc<SessionStoreInner>,
}

struct SessionStoreInner {
    header: SessionHeader,
    location: SessionLocation,
    has_journal: bool,
    materialized: AtomicBool,
    initial_modified_at_ms: f64,
    state: RwLock<SessionState>,
    writer: tokio::sync::Mutex<Option<Box<dyn SessionJournal>>>,
    executor: tokio::runtime::Handle,
}

impl std::fmt::Debug for SessionStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SessionStore")
            .field("session_id", &self.inner.header.id)
            .field("location", &self.inner.location)
            .field("materialized", &self.is_materialized())
            .field("sequence", &self.sequence())
            .finish()
    }
}

impl SessionStore {
    /// Creates an in-memory ephemeral session store with no external journal.
    pub fn ephemeral(
        header: SessionHeader,
        executor: tokio::runtime::Handle,
    ) -> Result<Self, HistoryError> {
        validate_header(&header)?;
        let initial_modified_at_ms = header.created_at as f64;
        Ok(Self {
            inner: Arc::new(SessionStoreInner {
                header,
                location: SessionLocation::Ephemeral,
                has_journal: false,
                materialized: AtomicBool::new(false),
                initial_modified_at_ms,
                state: RwLock::new(SessionState::new()),
                writer: tokio::sync::Mutex::new(None),
                executor,
            }),
        })
    }

    /// Creates an in-memory ephemeral session store initialized from an already-validated
    /// [`SessionState`] (for example an ephemeral fork).
    pub fn from_ephemeral_state(
        header: SessionHeader,
        state: SessionState,
        executor: tokio::runtime::Handle,
    ) -> Result<Self, HistoryError> {
        validate_header(&header)?;
        let initial_modified_at_ms = header.created_at as f64;
        Ok(Self {
            inner: Arc::new(SessionStoreInner {
                header,
                location: SessionLocation::Ephemeral,
                has_journal: false,
                materialized: AtomicBool::new(false),
                initial_modified_at_ms,
                state: RwLock::new(state),
                writer: tokio::sync::Mutex::new(None),
                executor,
            }),
        })
    }

    /// Replays a [`LoadedSessionJournal`] into an ephemeral (non-persistent) session store.
    pub fn from_loaded_ephemeral(
        loaded: LoadedSessionJournal,
        executor: tokio::runtime::Handle,
    ) -> Result<Self, HistoryError> {
        let state = SessionState::from_loaded(&loaded)?;
        let initial_modified_at_ms = loaded
            .modified_at_ms
            .unwrap_or(loaded.header.created_at as f64);
        Ok(Self {
            inner: Arc::new(SessionStoreInner {
                header: loaded.header,
                location: SessionLocation::Ephemeral,
                has_journal: false,
                materialized: AtomicBool::new(false),
                initial_modified_at_ms,
                state: RwLock::new(state),
                writer: tokio::sync::Mutex::new(None),
                executor,
            }),
        })
    }

    /// Creates a persistent session store backed by a newly allocated (typically deferred)
    /// [`SessionJournal`].
    pub fn deferred(
        header: SessionHeader,
        journal: Box<dyn SessionJournal>,
        executor: tokio::runtime::Handle,
    ) -> Result<Self, HistoryError> {
        validate_header(&header)?;
        let location = journal.location().clone();
        let materialized = journal.is_materialized();
        let initial_modified_at_ms = header.created_at as f64;
        Ok(Self {
            inner: Arc::new(SessionStoreInner {
                header,
                location,
                has_journal: true,
                materialized: AtomicBool::new(materialized),
                initial_modified_at_ms,
                state: RwLock::new(SessionState::new()),
                writer: tokio::sync::Mutex::new(Some(journal)),
                executor,
            }),
        })
    }

    /// Attaches an already-opened [`OpenedJournal`], adopting its pre-validated
    /// [`SessionState`] directly when available or replaying its mutations once.
    pub fn from_opened(
        opened: OpenedJournal,
        executor: tokio::runtime::Handle,
    ) -> Result<Self, HistoryError> {
        let (header, state, modified_at_ms, journal) = opened.into_state_and_journal()?;
        let location = journal.location().clone();
        let materialized = journal.is_materialized();
        let initial_modified_at_ms = modified_at_ms.unwrap_or(header.created_at as f64);
        Ok(Self {
            inner: Arc::new(SessionStoreInner {
                header,
                location,
                has_journal: true,
                materialized: AtomicBool::new(materialized),
                initial_modified_at_ms,
                state: RwLock::new(state),
                writer: tokio::sync::Mutex::new(Some(journal)),
                executor,
            }),
        })
    }

    /// Validates, durably persists (write-ahead), and applies a batch of mutations.
    pub async fn commit(
        &self,
        mutations: Vec<SessionMutation>,
    ) -> Result<CommitReceipt, HistoryError> {
        let ((), receipt) = self
            .commit_with(move |state| Ok(((), state.validate(mutations)?)))
            .await?;
        Ok(receipt)
    }

    /// Atomically prepares, persists (write-ahead), and applies a [`ValidatedBatch`]
    /// with [`CommitDurability::Durable`] semantics.
    ///
    /// For persistent stores, execution runs inside a spawned task on the store's
    /// executor so caller cancellation never leaves external storage ahead of
    /// in-memory state. Ephemeral stores (with no attached journal) commit
    /// synchronously under the state write lock with zero task-spawning overhead.
    pub async fn commit_with<T, F>(&self, prepare: F) -> Result<(T, CommitReceipt), HistoryError>
    where
        T: Send + 'static,
        F: FnOnce(&SessionState) -> Result<(T, ValidatedBatch), HistoryError> + Send + 'static,
    {
        self.commit_with_durability(CommitDurability::Durable, prepare)
            .await
    }

    /// Atomically prepares, persists (write-ahead), and applies a [`ValidatedBatch`]
    /// using the requested [`CommitDurability`].
    ///
    /// Initial materialization of a deferred journal always invokes
    /// [`SessionJournal::materialize`] regardless of `durability`.
    pub async fn commit_with_durability<T, F>(
        &self,
        durability: CommitDurability,
        prepare: F,
    ) -> Result<(T, CommitReceipt), HistoryError>
    where
        T: Send + 'static,
        F: FnOnce(&SessionState) -> Result<(T, ValidatedBatch), HistoryError> + Send + 'static,
    {
        if !self.inner.has_journal {
            let mut state = self
                .inner
                .state
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let (value, batch) = prepare(&state)?;
            if !batch.is_empty() {
                state.apply(batch);
            }
            return Ok((
                value,
                CommitReceipt {
                    sequence: state.sequence(),
                    materialized_now: false,
                },
            ));
        }

        let inner = Arc::clone(&self.inner);
        let handle = self.inner.executor.spawn(async move {
            let mut writer = inner.writer.lock().await;
            let (value, batch, materialize_backlog) = {
                let state = inner
                    .state
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let (value, batch) = prepare(&state)?;
                if batch.is_empty() {
                    return Ok((
                        value,
                        CommitReceipt {
                            sequence: state.sequence(),
                            materialized_now: false,
                        },
                    ));
                }
                let materialize_backlog = if let Some(journal) = writer.as_ref() {
                    if !journal.is_materialized()
                        && (state.has_conversation() || batch.contains_conversation())
                    {
                        let mut backlog = state.mutations();
                        backlog.extend_from_slice(batch.mutations());
                        Some(backlog)
                    } else {
                        None
                    }
                } else {
                    None
                };
                (value, batch, materialize_backlog)
            };

            let mut materialized_now = false;
            if let Some(journal) = writer.as_mut() {
                if !journal.is_materialized() {
                    if let Some(backlog) = materialize_backlog {
                        materialized_now = journal.materialize(&inner.header, &backlog).await?;
                    }
                } else {
                    journal.append(batch.mutations(), durability).await?;
                }
            }

            let sequence = {
                let mut state = inner
                    .state
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state.apply(batch);
                if let Some(journal) = writer.as_ref() {
                    inner
                        .materialized
                        .store(journal.is_materialized(), Ordering::Release);
                }
                state.sequence()
            };
            Ok((
                value,
                CommitReceipt {
                    sequence,
                    materialized_now,
                },
            ))
        });
        handle
            .await
            .map_err(|err| HistoryError::Storage(format!("session commit task failed: {err}")))?
    }

    /// Flushes any prior [`CommitDurability::Buffered`] writes on an attached
    /// materialized journal to stable storage.
    pub async fn sync(&self) -> Result<(), HistoryError> {
        if !self.inner.has_journal || !self.is_materialized() {
            return Ok(());
        }
        let inner = Arc::clone(&self.inner);
        let handle = self.inner.executor.spawn(async move {
            let mut writer = inner.writer.lock().await;
            let Some(journal) = writer.as_mut() else {
                return Ok(());
            };
            if journal.is_materialized() {
                journal.sync().await?;
            }
            Ok(())
        });
        handle
            .await
            .map_err(|err| HistoryError::Storage(format!("session sync task failed: {err}")))?
    }

    /// Explicitly materializes a deferred persistent journal with its current backlog.
    /// Returns `Ok(true)` if storage was newly materialized by this call.
    pub async fn materialize(&self) -> Result<bool, HistoryError> {
        if !self.is_persistent() || self.is_materialized() {
            return Ok(false);
        }
        let inner = Arc::clone(&self.inner);
        let handle = self.inner.executor.spawn(async move {
            let mut writer = inner.writer.lock().await;
            let Some(journal) = writer.as_mut() else {
                return Ok(false);
            };
            if journal.is_materialized() {
                inner.materialized.store(true, Ordering::Release);
                return Ok(false);
            }
            let backlog = {
                let state = inner
                    .state
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                state.mutations()
            };
            let materialized_now = journal.materialize(&inner.header, &backlog).await?;
            inner
                .materialized
                .store(journal.is_materialized(), Ordering::Release);
            Ok(materialized_now)
        });
        handle.await.map_err(|err| {
            HistoryError::Storage(format!("session materialize task failed: {err}"))
        })?
    }

    /// Runs a synchronous read closure against the in-memory [`SessionState`]
    /// without waiting for any in-flight journal I/O.
    pub fn read<R>(&self, f: impl FnOnce(&SessionState) -> R) -> R {
        let state = self
            .inner
            .state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f(&state)
    }

    // ---- Identity & location queries ----

    pub fn id(&self) -> &str {
        &self.inner.header.id
    }

    pub fn header(&self) -> SessionHeader {
        self.inner.header.clone()
    }

    pub fn location(&self) -> SessionLocation {
        self.inner.location.clone()
    }

    pub fn storage_key(&self) -> Option<&str> {
        self.inner.location.storage_key()
    }

    pub fn session_file(&self) -> Option<&Path> {
        self.inner.location.file_path()
    }

    pub fn materialized_file_path(&self) -> Option<PathBuf> {
        self.is_materialized()
            .then(|| self.session_file().map(Path::to_path_buf))
            .flatten()
    }

    pub fn is_persistent(&self) -> bool {
        self.inner.location.is_persistent()
    }

    pub fn is_materialized(&self) -> bool {
        self.inner.materialized.load(Ordering::Acquire)
    }

    /// Returns the Tokio runtime handle used to spawn cancel-safe journal tasks.
    pub fn executor(&self) -> &tokio::runtime::Handle {
        &self.inner.executor
    }

    // ---- Synchronous state queries ----

    pub fn sequence(&self) -> u64 {
        self.read(SessionState::sequence)
    }

    pub fn leaf_id(&self) -> Option<String> {
        self.read(SessionState::leaf_id)
    }

    pub fn leaf_id_for_lane(&self, lane: &str) -> Result<Option<String>, HistoryError> {
        self.read(|state| state.leaf_id_for_lane(lane))
    }

    pub fn get_entry(&self, id: &str) -> Option<SharedSessionRecord> {
        self.read(|state| state.get_entry(id))
    }

    pub fn lanes(&self) -> Vec<LanePointer> {
        self.read(SessionState::lanes)
    }

    pub fn branch_entries(&self) -> Result<Vec<SharedSessionRecord>, HistoryError> {
        self.read(SessionState::branch_entries)
    }

    pub fn branch_entries_for_lane(
        &self,
        lane: &str,
    ) -> Result<Vec<SharedSessionRecord>, HistoryError> {
        self.read(|state| state.branch_entries_for_lane(lane))
    }

    pub fn branch_entries_at(
        &self,
        leaf_id: Option<&str>,
    ) -> Result<Vec<SharedSessionRecord>, HistoryError> {
        self.read(|state| state.branch_entries_at(leaf_id))
    }

    pub fn find_entries(
        &self,
        query: &EntryQuery,
    ) -> Result<Vec<SharedSessionRecord>, HistoryError> {
        self.read(|state| state.find_entries(query))
    }

    pub fn find_entries_on_branch(
        &self,
        query: &BranchQuery,
    ) -> Result<Vec<SharedSessionRecord>, HistoryError> {
        self.read(|state| state.find_entries_on_branch(query))
    }

    pub fn find_entries_on_lane_branch(
        &self,
        lane: &str,
        query: &BranchQuery,
    ) -> Result<Vec<SharedSessionRecord>, HistoryError> {
        self.read(|state| state.find_entries_on_lane_branch(lane, query))
    }

    pub fn context(&self) -> Result<SessionContext, HistoryError> {
        self.read(|state| state.context(&self.inner.header))
    }

    pub fn context_with_options(
        &self,
        options: &SessionContextBuildOptions,
    ) -> Result<SessionContext, HistoryError> {
        self.read(|state| state.context_with_options(&self.inner.header, options))
    }

    pub fn context_at_with_options(
        &self,
        leaf_id: Option<&str>,
        options: &SessionContextBuildOptions,
    ) -> Result<SessionContext, HistoryError> {
        self.read(|state| state.context_at_with_options(&self.inner.header, leaf_id, options))
    }

    pub fn selected_active_tools(&self) -> Result<Option<Vec<String>>, HistoryError> {
        self.read(|state| state.selected_active_tools(&self.inner.header))
    }

    pub fn consecutive_recovery_attempts(
        &self,
        lane: &str,
        run_id: &str,
        anchor_seq: u64,
    ) -> Result<u32, HistoryError> {
        self.read(|state| state.consecutive_recovery_attempts(lane, run_id, anchor_seq))
    }

    pub fn find_records(&self, query: &RecordQuery) -> Result<Vec<SharedLaneRecord>, HistoryError> {
        self.read(|state| state.find_records(query))
    }

    pub fn find_open_operations(
        &self,
        lane: &str,
        limit: Option<usize>,
    ) -> Result<Vec<SharedLaneRecord>, HistoryError> {
        self.read(|state| state.find_open_operations(lane, limit))
    }

    pub fn get_log(
        &self,
        after_seq: Option<u64>,
        limit: Option<usize>,
    ) -> Result<Vec<LogItem>, HistoryError> {
        self.read(|state| state.get_log(after_seq, limit))
    }

    pub fn name(&self) -> Option<String> {
        self.read(SessionState::name)
    }

    pub fn label(&self, id: &str) -> Option<String> {
        self.read(|state| state.label(id))
    }

    pub fn stats(&self) -> SessionStats {
        self.read(SessionState::stats)
    }

    pub fn document(&self) -> SessionDocument {
        self.read(|state| state.document(&self.inner.header))
    }

    pub fn load(&self) -> Result<SessionDocument, HistoryError> {
        Ok(self.document())
    }

    pub fn shared_document(&self) -> Result<Arc<SessionDocument>, HistoryError> {
        if let Some(cached) = self
            .inner
            .state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .cached_shared_document(&self.inner.header)
        {
            return Ok(cached);
        }
        let mut state = self
            .inner
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(state.shared_document(&self.inner.header))
    }

    pub fn encode_jsonl(&self) -> Result<String, HistoryError> {
        self.read(|state| state.encode_jsonl(&self.inner.header))
    }

    pub fn main_branch_snapshot(&self) -> Result<Vec<SessionMutation>, HistoryError> {
        self.read(SessionState::create_main_branch_snapshot_mutations)
    }

    pub fn create_fork_mutations(
        &self,
        options: &ForkOptions,
    ) -> Result<Vec<SessionMutation>, HistoryError> {
        self.read(|state| state.create_fork_mutations(options))
    }

    pub fn prepare_fork(
        &self,
        target_header: SessionHeader,
        options: &ForkOptions,
    ) -> Result<PreparedFork, HistoryError> {
        self.read(|state| state.prepare_fork(&self.inner.header, target_header, options))
    }

    /// Builds a [`SessionSummary`] incorporating the attached journal's latest
    /// `modified_at_ms()` when persisted.
    pub async fn summary(&self) -> Result<SessionSummary, HistoryError> {
        let modified_at = {
            let writer = self.inner.writer.lock().await;
            match writer.as_ref() {
                Some(journal) => journal
                    .modified_at_ms()
                    .await?
                    .unwrap_or(self.inner.initial_modified_at_ms),
                None => self.inner.initial_modified_at_ms,
            }
        };
        Ok(self.read(|state| state.summary(&self.inner.header, &self.inner.location, modified_at)))
    }

    // ---- High-level async mutations ----

    pub async fn append(&self, entry: SessionEntry) -> Result<String, HistoryError> {
        let (id, _) = self
            .commit_with(move |state| state.prepare_append(entry))
            .await?;
        Ok(id)
    }

    pub async fn append_entry(
        &self,
        provisioned: ProvisionedEntry,
        lane: impl Into<String>,
    ) -> Result<SharedSessionRecord, HistoryError> {
        self.append_entry_with_durability(provisioned, lane, CommitDurability::Durable)
            .await
    }

    pub(crate) async fn append_entry_with_durability(
        &self,
        provisioned: ProvisionedEntry,
        lane: impl Into<String>,
        durability: CommitDurability,
    ) -> Result<SharedSessionRecord, HistoryError> {
        let lane = lane.into();
        let (record, _) = self
            .commit_with_durability(durability, move |state| {
                state.prepare_append_provisioned_entry(provisioned, &lane)
            })
            .await?;
        Ok(record)
    }

    pub async fn append_to_lane(
        &self,
        entry: SessionEntry,
        lane: impl Into<String>,
    ) -> Result<String, HistoryError> {
        let lane = lane.into();
        let (id, _) = self
            .commit_with(move |state| state.prepare_append_entry(entry, &lane))
            .await?;
        Ok(id)
    }

    pub async fn append_message(
        &self,
        message: impl IntoJournalMessage,
    ) -> Result<String, HistoryError> {
        let message = message.into_journal_message()?;
        let (id, _) = self
            .commit_with(move |state| state.prepare_append_message(message))
            .await?;
        Ok(id)
    }

    pub async fn append_custom_entry(
        &self,
        custom_type: impl Into<String>,
        data: Option<Arc<RawValue>>,
    ) -> Result<String, HistoryError> {
        let custom_type = custom_type.into();
        let (id, _) = self
            .commit_with(move |state| state.prepare_append_custom_entry(custom_type, data))
            .await?;
        Ok(id)
    }

    pub async fn append_session_record(
        &self,
        entry: SessionEntry,
    ) -> Result<SharedSessionRecord, HistoryError> {
        self.append_session_record_to_lane(entry, MAIN_LANE).await
    }

    pub async fn append_session_record_to_lane(
        &self,
        entry: SessionEntry,
        lane: impl Into<String>,
    ) -> Result<SharedSessionRecord, HistoryError> {
        let lane = lane.into();
        let (record, _) = self
            .commit_with(move |state| state.prepare_append_session_record(entry, &lane))
            .await?;
        Ok(record)
    }

    pub async fn append_shared_session_record(
        &self,
        entry: SharedSessionEntry,
        lane: impl Into<String>,
    ) -> Result<SharedSessionRecord, HistoryError> {
        let lane = lane.into();
        let (record, _) = self
            .commit_with(move |state| state.prepare_append_shared_session_record(entry, &lane))
            .await?;
        Ok(record)
    }

    pub async fn append_batch(
        &self,
        entries: impl IntoIterator<Item = SessionEntry>,
    ) -> Result<Vec<String>, HistoryError> {
        let entries: Vec<SessionEntry> = entries.into_iter().collect();
        let (ids, _) = self
            .commit_with(move |state| state.prepare_append_batch(entries))
            .await?;
        Ok(ids)
    }

    pub async fn append_batch_records(
        &self,
        entries: impl IntoIterator<Item = SessionEntry>,
    ) -> Result<Vec<SharedSessionRecord>, HistoryError> {
        let entries: Vec<SessionEntry> = entries.into_iter().collect();
        let (records, _) = self
            .commit_with(move |state| state.prepare_append_batch_records(entries))
            .await?;
        Ok(records)
    }

    pub async fn append_shared_batch_records(
        &self,
        entries: impl IntoIterator<Item = SharedSessionEntry>,
    ) -> Result<Vec<SharedSessionRecord>, HistoryError> {
        let entries: Vec<SharedSessionEntry> = entries.into_iter().collect();
        let (records, _) = self
            .commit_with(move |state| state.prepare_append_shared_batch_records(entries))
            .await?;
        Ok(records)
    }

    pub async fn append_provisioned_batch_records(
        &self,
        entries: impl IntoIterator<Item = ProvisionedEntry>,
    ) -> Result<Vec<SharedSessionRecord>, HistoryError> {
        self.append_provisioned_batch_records_with_durability(entries, CommitDurability::Durable)
            .await
    }

    pub(crate) async fn append_provisioned_batch_records_with_durability(
        &self,
        entries: impl IntoIterator<Item = ProvisionedEntry>,
        durability: CommitDurability,
    ) -> Result<Vec<SharedSessionRecord>, HistoryError> {
        let entries: Vec<ProvisionedEntry> = entries.into_iter().collect();
        let (records, _) = self
            .commit_with_durability(durability, move |state| {
                state.prepare_append_provisioned_batch_records(entries)
            })
            .await?;
        Ok(records)
    }

    pub async fn append_normalized_batch_records(
        &self,
        entries: impl IntoIterator<Item = (SharedSessionEntry, i64)>,
    ) -> Result<Vec<SharedSessionRecord>, HistoryError> {
        let entries: Vec<(SharedSessionEntry, i64)> = entries.into_iter().collect();
        let (records, _) = self
            .commit_with(move |state| state.prepare_append_normalized_batch_records(entries))
            .await?;
        Ok(records)
    }

    pub async fn append_record(
        &self,
        new_record: NewLaneRecord,
    ) -> Result<SharedLaneRecord, HistoryError> {
        self.append_record_with_durability(new_record, CommitDurability::Durable)
            .await
    }

    pub(crate) async fn append_record_with_durability(
        &self,
        new_record: NewLaneRecord,
        durability: CommitDurability,
    ) -> Result<SharedLaneRecord, HistoryError> {
        let (record, _) = self
            .commit_with_durability(durability, move |state| {
                state.prepare_append_lane_record(new_record)
            })
            .await?;
        Ok(record)
    }

    pub async fn append_records_batch(
        &self,
        new_records: impl IntoIterator<Item = NewLaneRecord>,
    ) -> Result<Vec<SharedLaneRecord>, HistoryError> {
        self.append_records_batch_with_durability(new_records, CommitDurability::Durable)
            .await
    }

    pub(crate) async fn append_records_batch_with_durability(
        &self,
        new_records: impl IntoIterator<Item = NewLaneRecord>,
        durability: CommitDurability,
    ) -> Result<Vec<SharedLaneRecord>, HistoryError> {
        let new_records: Vec<NewLaneRecord> = new_records.into_iter().collect();
        let (records, _) = self
            .commit_with_durability(durability, move |state| {
                state.prepare_append_lane_records_batch(new_records)
            })
            .await?;
        Ok(records)
    }

    pub async fn record_recovery_attempt(
        &self,
        lane: impl Into<String>,
        run_id: impl Into<String>,
        anchor_seq: u64,
        attempt: u32,
    ) -> Result<SharedLaneRecord, HistoryError> {
        let lane = lane.into();
        let run_id = run_id.into();
        let (record, _) = self
            .commit_with(move |state| {
                state.prepare_record_recovery_attempt(&lane, &run_id, anchor_seq, attempt)
            })
            .await?;
        Ok(record)
    }

    pub async fn create_lane(
        &self,
        lane: impl Into<String>,
        parent_id: Option<&str>,
    ) -> Result<(), HistoryError> {
        let lane = lane.into();
        let parent_id = parent_id.map(str::to_owned);
        self.commit_with(move |state| {
            Ok(((), state.prepare_create_lane(lane, parent_id.as_deref())?))
        })
        .await?;
        Ok(())
    }

    pub async fn move_lane(
        &self,
        lane: impl Into<String>,
        to: Option<&str>,
    ) -> Result<(), HistoryError> {
        let lane = lane.into();
        let to = to.map(str::to_owned);
        self.commit_with(move |state| Ok(((), state.prepare_move_lane(&lane, to.as_deref())?)))
            .await?;
        Ok(())
    }

    pub async fn branch(&self, leaf_id: Option<&str>) -> Result<(), HistoryError> {
        let leaf_id = leaf_id.map(str::to_owned);
        self.commit_with(move |state| Ok(((), state.prepare_branch(leaf_id.as_deref())?)))
            .await?;
        Ok(())
    }

    pub async fn set_name(&self, name: Option<String>) -> Result<(), HistoryError> {
        self.commit_with(move |state| Ok(((), state.prepare_set_name(name)?)))
            .await?;
        Ok(())
    }

    pub async fn set_name_with_entry(
        &self,
        name: Option<String>,
    ) -> Result<SharedSessionRecord, HistoryError> {
        let (record, _) = self
            .commit_with(move |state| state.prepare_set_name_with_entry(name))
            .await?;
        Ok(record)
    }

    pub async fn set_label(
        &self,
        target_id: &str,
        label: Option<String>,
    ) -> Result<(), HistoryError> {
        let target_id = target_id.to_owned();
        self.commit_with(move |state| Ok(((), state.prepare_set_label(&target_id, label)?)))
            .await?;
        Ok(())
    }

    pub async fn set_label_with_entry(
        &self,
        target_id: &str,
        label: Option<String>,
    ) -> Result<SharedSessionRecord, HistoryError> {
        let target_id = target_id.to_owned();
        let (record, _) = self
            .commit_with(move |state| state.prepare_set_label_with_entry(&target_id, label))
            .await?;
        Ok(record)
    }
}
