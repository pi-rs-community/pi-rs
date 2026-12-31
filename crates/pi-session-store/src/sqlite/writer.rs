//! Dedicated group-commit SQLite writer thread coalescing concurrent `Buffered` and
//! `Durable` session mutations into single `BEGIN IMMEDIATE ... COMMIT` WAL batches.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, mpsc};
use std::thread::JoinHandle;

use parking_lot::{Condvar, Mutex};
use pi_core::time::unix_timestamp_ms;
use pi_session_core::{
    CommitDurability, HistoryError, SESSION_SCHEMA_VERSION, SessionEntry, SessionFact,
    SessionHeader, SessionMutation, SessionRecord, extract_user_message_preview_text,
    normalize_session_title, validate_header, validate_session_id,
};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

use crate::jsonl::comparable_path;
use crate::sqlite::leases::{ExpectedLease, LeaseHolderKind, SessionLeaseInfo};
use crate::sqlite::schema::{init_writer_connection_with_prefix, sqlite_err};

const MAX_GROUP_COMMIT_BATCH: usize = 64;
const WRITER_QUEUE_CAPACITY: usize = 256;

type InFlightReleaseKey = (PathBuf, String, String, String, u32);

static IN_FLIGHT_RELEASES: LazyLock<Mutex<HashMap<InFlightReleaseKey, usize>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

struct InFlightReleaseGuard {
    key: InFlightReleaseKey,
}

impl InFlightReleaseGuard {
    fn register(
        db_path: &Path,
        session_id: &str,
        holder_kind: &LeaseHolderKind,
        holder_id: &str,
        pid: u32,
    ) -> Self {
        let key = (
            db_path.to_path_buf(),
            session_id.to_owned(),
            holder_kind.as_str().to_owned(),
            holder_id.to_owned(),
            pid,
        );
        *IN_FLIGHT_RELEASES.lock().entry(key.clone()).or_insert(0) += 1;
        Self { key }
    }
}

impl Drop for InFlightReleaseGuard {
    fn drop(&mut self) {
        let mut map = IN_FLIGHT_RELEASES.lock();
        if let Some(count) = map.get_mut(&self.key) {
            if *count > 1 {
                *count -= 1;
            } else {
                map.remove(&self.key);
            }
        }
    }
}

pub(crate) fn has_in_flight_detached_release(
    db_path: &Path,
    session_id: &str,
    holder_kind_str: &str,
    holder_id: &str,
    pid: u32,
) -> bool {
    let key = (
        db_path.to_path_buf(),
        session_id.to_owned(),
        holder_kind_str.to_owned(),
        holder_id.to_owned(),
        pid,
    );
    IN_FLIGHT_RELEASES.lock().get(&key).copied().unwrap_or(0) > 0
}

#[derive(Debug, Clone, Default)]
pub(crate) enum TitleUpdate {
    #[default]
    Unchanged,
    Set(Option<String>),
}

#[derive(Debug, Clone, Default)]
pub(crate) struct MutationSummaryDelta {
    pub title_update: TitleUpdate,
    pub first_user_message: Option<String>,
    pub message_count_delta: i64,
    pub payload_bytes_delta: i64,
}

#[derive(Debug)]
pub(crate) struct PreparedSessionInsert {
    pub session_id: String,
    pub storage_key: String,
    pub workspace_bucket: String,
    pub cwd: Option<String>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub source_format: u32,
    pub parent_session_id: Option<String>,
    pub isolated_parent_key: Option<String>,
    pub session_file: Option<String>,
    pub header_json: String,
    pub metadata_json: Option<String>,
    pub wire_fields_json: Option<String>,
    pub title: Option<String>,
    pub first_user_message: Option<String>,
    pub message_count: i64,
    pub size_bytes: i64,
    pub mutations: Vec<EncodedMutation>,
}

#[derive(Debug)]
pub(crate) enum EncodedMutation {
    Entry {
        seq: i64,
        entry_id: String,
        parent_entry_id: Option<String>,
        lane: Option<String>,
        kind: &'static str,
        timestamp_ms: i64,
        payload_json: String,
    },
    LaneRecord {
        seq: i64,
        record_id: Option<String>,
        lane: Option<String>,
        kind: &'static str,
        timestamp_ms: Option<i64>,
        payload_json: String,
    },
}

#[derive(Debug)]
pub(crate) struct LegacyImportItem {
    pub path: String,
    pub mtime_ns: i64,
    pub size: i64,
    pub session: Option<PreparedSessionInsert>,
}

enum Reply<T> {
    Async(oneshot::Sender<Result<T, HistoryError>>),
    Sync(mpsc::SyncSender<Result<T, HistoryError>>),
    None,
}

impl<T> Reply<T> {
    fn send(self, value: Result<T, HistoryError>) {
        match self {
            Self::Async(tx) => {
                let _ = tx.send(value);
            }
            Self::Sync(tx) => {
                let _ = tx.send(value);
            }
            Self::None => {}
        }
    }
}

enum WriteCommand {
    InsertSession {
        insert: Box<PreparedSessionInsert>,
        replace_if_newer: bool,
        reply: Reply<bool>,
    },
    AppendMutations {
        storage_key: String,
        expected_lease: Option<ExpectedLease>,
        mutations: Vec<EncodedMutation>,
        summary_delta: MutationSummaryDelta,
        updated_at_ms: i64,
        durability: CommitDurability,
        reply: Reply<()>,
    },
    DeleteSession {
        locator_key_or_id: String,
        reply: Reply<bool>,
    },
    ImportLegacyBatch {
        items: Vec<LegacyImportItem>,
        reply: Reply<usize>,
    },
    AcquireLease {
        session_id: String,
        holder_kind: LeaseHolderKind,
        holder_id: String,
        pid: u32,
        ttl_ms: i64,
        reply: Reply<SessionLeaseInfo>,
    },
    RenewLease {
        session_id: String,
        holder_kind: LeaseHolderKind,
        holder_id: String,
        pid: u32,
        ttl_ms: i64,
        reply: Reply<i64>,
    },
    ReleaseLease {
        session_id: String,
        holder_kind: LeaseHolderKind,
        holder_id: String,
        pid: u32,
        in_flight: Option<InFlightReleaseGuard>,
        reply: Reply<bool>,
    },
    PromoteIsolated {
        session_id: String,
        new_storage_key: String,
        updated_at_ms: i64,
        reply: Reply<bool>,
    },
    BarrierSync {
        lease_check: Option<(String, ExpectedLease)>,
        reply: Reply<()>,
    },
}

impl WriteCommand {
    fn needs_durable_sync(&self) -> bool {
        matches!(
            self,
            Self::AppendMutations {
                durability: CommitDurability::Durable,
                ..
            } | Self::BarrierSync { .. }
        )
    }

    fn touches_lease_for_session(&self, target_session_id: &str) -> bool {
        match self {
            Self::AcquireLease { session_id, .. }
            | Self::RenewLease { session_id, .. }
            | Self::ReleaseLease { session_id, .. } => session_id == target_session_id,
            _ => false,
        }
    }
}

struct QueuedCommand {
    cmd: WriteCommand,
    permit: Option<OwnedSemaphorePermit>,
}

struct QueueInner {
    commands: VecDeque<QueuedCommand>,
    closed: bool,
}

struct WriterQueue {
    slots: Arc<Semaphore>,
    inner: Mutex<QueueInner>,
    not_empty: Condvar,
}

impl WriterQueue {
    fn new(capacity: usize) -> Self {
        Self {
            slots: Arc::new(Semaphore::new(capacity)),
            inner: Mutex::new(QueueInner {
                commands: VecDeque::with_capacity(capacity),
                closed: false,
            }),
            not_empty: Condvar::new(),
        }
    }

    async fn enqueue_async(&self, cmd: WriteCommand) -> Result<(), HistoryError> {
        let permit = Arc::clone(&self.slots)
            .acquire_owned()
            .await
            .map_err(|_| writer_closed_err())?;
        let mut guard = self.inner.lock();
        if guard.closed {
            return Err(writer_closed_err());
        }
        guard.commands.push_back(QueuedCommand {
            cmd,
            permit: Some(permit),
        });
        self.not_empty.notify_one();
        Ok(())
    }

    fn enqueue_nonblocking(&self, cmd: WriteCommand) -> Result<(), HistoryError> {
        let permit = Arc::clone(&self.slots).try_acquire_owned().ok();
        let mut guard = self.inner.lock();
        if guard.closed {
            return Err(writer_closed_err());
        }
        if let WriteCommand::ReleaseLease {
            ref session_id,
            ref holder_kind,
            ref holder_id,
            pid,
            reply: Reply::None,
            ..
        } = cmd
        {
            let skipped = guard
                .commands
                .iter()
                .rev()
                .take_while(|queued| !queued.cmd.touches_lease_for_session(session_id))
                .count();
            if skipped < guard.commands.len() {
                let target_idx = guard.commands.len() - 1 - skipped;
                if matches!(
                    &guard.commands[target_idx].cmd,
                    WriteCommand::ReleaseLease {
                        session_id: s,
                        holder_kind: k,
                        holder_id: h,
                        pid: p,
                        reply: Reply::None,
                        ..
                    } if s == session_id && k == holder_kind && h == holder_id && *p == pid
                ) {
                    return Ok(());
                }
            }
        }
        guard.commands.push_back(QueuedCommand { cmd, permit });
        self.not_empty.notify_one();
        Ok(())
    }

    fn recv_batch(
        &self,
        batch: &mut Vec<WriteCommand>,
        permits: &mut Vec<OwnedSemaphorePermit>,
    ) -> bool {
        let mut guard = self.inner.lock();
        while guard.commands.is_empty() && !guard.closed {
            self.not_empty.wait(&mut guard);
        }
        if guard.commands.is_empty() && guard.closed {
            return false;
        }
        while batch.len() < MAX_GROUP_COMMIT_BATCH {
            let Some(queued) = guard.commands.pop_front() else {
                break;
            };
            if let Some(permit) = queued.permit {
                permits.push(permit);
            }
            batch.push(queued.cmd);
        }
        true
    }

    fn close(&self) {
        self.slots.close();
        let mut guard = self.inner.lock();
        guard.closed = true;
        self.not_empty.notify_all();
    }
}

type LeaseRefKey = (String, String, String, u32);

#[derive(Default)]
struct LocalLeaseRefEntry {
    committed: usize,
    pending: usize,
    needs_release_if_zero: bool,
}

pub struct SqliteWriterHandle {
    db_path: PathBuf,
    queue: Arc<WriterQueue>,
    local_lease_refs: Mutex<HashMap<LeaseRefKey, LocalLeaseRefEntry>>,
    join_handle: Mutex<Option<JoinHandle<()>>>,
}

impl std::fmt::Debug for SqliteWriterHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteWriterHandle")
            .field("db_path", &self.db_path)
            .finish()
    }
}

impl Drop for SqliteWriterHandle {
    fn drop(&mut self) {
        self.queue.close();
        if let Some(handle) = self.join_handle.lock().take()
            && handle.thread().id() != std::thread::current().id()
        {
            let _ = handle.join();
        }
    }
}

struct PendingAcquireRefGuard<'a> {
    writer: &'a SqliteWriterHandle,
    key: LeaseRefKey,
    holder_kind: LeaseHolderKind,
    enqueued: bool,
    committed: bool,
}

impl Drop for PendingAcquireRefGuard<'_> {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        self.writer
            .abort_pending_lease_ref(&self.key, &self.holder_kind, self.enqueued);
    }
}

impl SqliteWriterHandle {
    pub(crate) fn spawn(db_path: &Path, db_key_prefix: &str) -> Result<Self, HistoryError> {
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let canonical_db_path = comparable_path(db_path);
        let queue = Arc::new(WriterQueue::new(WRITER_QUEUE_CAPACITY));
        let thread_queue = Arc::clone(&queue);
        let (init_tx, init_rx) = mpsc::sync_channel::<Result<(), HistoryError>>(1);
        let db_path_owned = canonical_db_path.clone();
        let db_key_prefix_owned = db_key_prefix.to_owned();

        let join_handle = std::thread::Builder::new()
            .name("pi-sqlite-writer".into())
            .spawn(move || {
                let conn = match Connection::open_with_flags(&db_path_owned, flags)
                    .map_err(|err| {
                        sqlite_err("failed to open writer thread SQLite connection", err)
                    })
                    .and_then(|conn| {
                        init_writer_connection_with_prefix(&conn, &db_key_prefix_owned)?;
                        Ok(conn)
                    }) {
                    Ok(conn) => {
                        let _ = init_tx.send(Ok(()));
                        conn
                    }
                    Err(err) => {
                        let _ = init_tx.send(Err(err));
                        return;
                    }
                };
                run_writer_loop(conn, db_path_owned, thread_queue);
            })
            .map_err(|err| {
                HistoryError::Storage(format!("failed to spawn pi-sqlite-writer thread: {err}"))
            })?;

        match init_rx.recv() {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                let _ = join_handle.join();
                return Err(err);
            }
            Err(err) => {
                let _ = join_handle.join();
                return Err(HistoryError::Storage(format!(
                    "pi-sqlite-writer startup channel closed: {err}"
                )));
            }
        }

        Ok(Self {
            db_path: canonical_db_path,
            queue,
            local_lease_refs: Mutex::new(HashMap::new()),
            join_handle: Mutex::new(Some(join_handle)),
        })
    }

    pub(crate) async fn insert_session(
        &self,
        insert: PreparedSessionInsert,
        replace_if_newer: bool,
    ) -> Result<bool, HistoryError> {
        let (tx, rx) = oneshot::channel();
        self.queue
            .enqueue_async(WriteCommand::InsertSession {
                insert: Box::new(insert),
                replace_if_newer,
                reply: Reply::Async(tx),
            })
            .await?;
        rx.await.map_err(|_| writer_closed_err())?
    }

    pub(crate) async fn append_mutations(
        &self,
        storage_key: String,
        expected_lease: Option<ExpectedLease>,
        mutations: Vec<EncodedMutation>,
        summary_delta: MutationSummaryDelta,
        updated_at_ms: i64,
        durability: CommitDurability,
    ) -> Result<(), HistoryError> {
        let (tx, rx) = oneshot::channel();
        self.queue
            .enqueue_async(WriteCommand::AppendMutations {
                storage_key,
                expected_lease,
                mutations,
                summary_delta,
                updated_at_ms,
                durability,
                reply: Reply::Async(tx),
            })
            .await?;
        rx.await.map_err(|_| writer_closed_err())?
    }

    pub(crate) async fn delete_session(
        &self,
        locator_key_or_id: String,
    ) -> Result<bool, HistoryError> {
        let (tx, rx) = oneshot::channel();
        self.queue
            .enqueue_async(WriteCommand::DeleteSession {
                locator_key_or_id: locator_key_or_id.clone(),
                reply: Reply::Async(tx),
            })
            .await?;
        let deleted = rx.await.map_err(|_| writer_closed_err())??;
        if deleted {
            self.purge_local_lease_refs_matching(&locator_key_or_id);
        }
        Ok(deleted)
    }

    pub(crate) fn delete_session_sync(
        &self,
        locator_key_or_id: String,
    ) -> Result<bool, HistoryError> {
        let (tx, rx) = mpsc::sync_channel(1);
        self.queue
            .enqueue_nonblocking(WriteCommand::DeleteSession {
                locator_key_or_id: locator_key_or_id.clone(),
                reply: Reply::Sync(tx),
            })?;
        let deleted = rx.recv().map_err(|_| writer_closed_err())??;
        if deleted {
            self.purge_local_lease_refs_matching(&locator_key_or_id);
        }
        Ok(deleted)
    }

    pub(crate) fn import_legacy_batch_sync(
        &self,
        items: Vec<LegacyImportItem>,
    ) -> Result<usize, HistoryError> {
        if items.is_empty() {
            return Ok(0);
        }
        let (tx, rx) = mpsc::sync_channel(1);
        self.queue
            .enqueue_nonblocking(WriteCommand::ImportLegacyBatch {
                items,
                reply: Reply::Sync(tx),
            })?;
        rx.recv().map_err(|_| writer_closed_err())?
    }

    pub(crate) async fn acquire_lease(
        &self,
        session_id: String,
        holder_kind: LeaseHolderKind,
        holder_id: String,
        pid: u32,
        ttl_ms: i64,
    ) -> Result<SessionLeaseInfo, HistoryError> {
        let key: LeaseRefKey = (
            session_id.clone(),
            holder_kind.as_str().to_owned(),
            holder_id.clone(),
            pid,
        );
        self.begin_pending_lease_ref(&key);
        let mut ref_guard = PendingAcquireRefGuard {
            writer: self,
            key: key.clone(),
            holder_kind: holder_kind.clone(),
            enqueued: false,
            committed: false,
        };
        let (tx, rx) = oneshot::channel();
        self.queue
            .enqueue_async(WriteCommand::AcquireLease {
                session_id,
                holder_kind,
                holder_id,
                pid,
                ttl_ms,
                reply: Reply::Async(tx),
            })
            .await?;
        ref_guard.enqueued = true;
        match rx.await.map_err(|_| writer_closed_err())? {
            Ok(info) => {
                self.commit_pending_lease_ref(&key);
                ref_guard.committed = true;
                Ok(info)
            }
            Err(err) => {
                // `AcquireLease` failed inside SQLite without mutating `session_leases`;
                // mark `enqueued = false` so `PendingAcquireRefGuard` only dispatches
                // `ReleaseLease` if an earlier committed lease transferred its release duty.
                ref_guard.enqueued = false;
                Err(err)
            }
        }
    }

    pub(crate) async fn renew_lease(
        &self,
        session_id: String,
        holder_kind: LeaseHolderKind,
        holder_id: String,
        pid: u32,
        ttl_ms: i64,
    ) -> Result<i64, HistoryError> {
        let (tx, rx) = oneshot::channel();
        self.queue
            .enqueue_async(WriteCommand::RenewLease {
                session_id,
                holder_kind,
                holder_id,
                pid,
                ttl_ms,
                reply: Reply::Async(tx),
            })
            .await?;
        rx.await.map_err(|_| writer_closed_err())?
    }

    pub(crate) async fn release_lease_ref(
        &self,
        session_id: String,
        holder_kind: LeaseHolderKind,
        holder_id: String,
        pid: u32,
    ) -> Result<bool, HistoryError> {
        if self.decrement_local_lease_ref(&session_id, &holder_kind, &holder_id, pid) {
            return Ok(true);
        }
        let (tx, rx) = oneshot::channel();
        self.queue
            .enqueue_async(WriteCommand::ReleaseLease {
                session_id,
                holder_kind,
                holder_id,
                pid,
                in_flight: None,
                reply: Reply::Async(tx),
            })
            .await?;
        rx.await.map_err(|_| writer_closed_err())?
    }

    pub(crate) fn release_lease_ref_detached(
        &self,
        session_id: String,
        holder_kind: LeaseHolderKind,
        holder_id: String,
        pid: u32,
    ) {
        if self.decrement_local_lease_ref(&session_id, &holder_kind, &holder_id, pid) {
            return;
        }
        self.enqueue_detached_release_lease(session_id, holder_kind, holder_id, pid);
    }

    fn enqueue_detached_release_lease(
        &self,
        session_id: String,
        holder_kind: LeaseHolderKind,
        holder_id: String,
        pid: u32,
    ) {
        let in_flight = InFlightReleaseGuard::register(
            &self.db_path,
            &session_id,
            &holder_kind,
            &holder_id,
            pid,
        );
        let _ = self.queue.enqueue_nonblocking(WriteCommand::ReleaseLease {
            session_id,
            holder_kind,
            holder_id,
            pid,
            in_flight: Some(in_flight),
            reply: Reply::None,
        });
    }

    fn begin_pending_lease_ref(&self, key: &LeaseRefKey) {
        self.local_lease_refs
            .lock()
            .entry(key.clone())
            .or_default()
            .pending += 1;
    }

    fn commit_pending_lease_ref(&self, key: &LeaseRefKey) {
        let mut refs = self.local_lease_refs.lock();
        let entry = refs.entry(key.clone()).or_default();
        entry.pending = entry.pending.saturating_sub(1);
        entry.committed += 1;
        entry.needs_release_if_zero = false;
    }

    fn abort_pending_lease_ref(
        &self,
        key: &LeaseRefKey,
        holder_kind: &LeaseHolderKind,
        enqueued: bool,
    ) {
        let must_release = {
            let mut refs = self.local_lease_refs.lock();
            let Some(entry) = refs.get_mut(key) else {
                return;
            };
            entry.pending = entry.pending.saturating_sub(1);
            if enqueued {
                entry.needs_release_if_zero = true;
            }
            if entry.committed == 0 && entry.pending == 0 {
                let release = entry.needs_release_if_zero;
                refs.remove(key);
                release
            } else {
                false
            }
        };
        if must_release {
            self.enqueue_detached_release_lease(
                key.0.clone(),
                holder_kind.clone(),
                key.2.clone(),
                key.3,
            );
        }
    }

    fn decrement_local_lease_ref(
        &self,
        session_id: &str,
        holder_kind: &LeaseHolderKind,
        holder_id: &str,
        pid: u32,
    ) -> bool {
        let key: LeaseRefKey = (
            session_id.to_owned(),
            holder_kind.as_str().to_owned(),
            holder_id.to_owned(),
            pid,
        );
        let mut refs = self.local_lease_refs.lock();
        if let Some(entry) = refs.get_mut(&key) {
            entry.committed = entry.committed.saturating_sub(1);
            if entry.committed > 0 {
                return true;
            }
            if entry.pending > 0 {
                entry.needs_release_if_zero = true;
                return true;
            }
            refs.remove(&key);
        }
        false
    }

    fn purge_local_lease_refs_matching(&self, locator_key_or_id: &str) {
        let suffix = format!("/{locator_key_or_id}");
        self.local_lease_refs.lock().retain(|(sid, _, _, _), _| {
            sid != locator_key_or_id
                && !locator_key_or_id.ends_with(&format!("/{sid}"))
                && !sid.ends_with(&suffix)
        });
    }

    pub(crate) async fn promote_isolated(
        &self,
        session_id: String,
        new_storage_key: String,
        updated_at_ms: i64,
    ) -> Result<bool, HistoryError> {
        let (tx, rx) = oneshot::channel();
        self.queue
            .enqueue_async(WriteCommand::PromoteIsolated {
                session_id,
                new_storage_key,
                updated_at_ms,
                reply: Reply::Async(tx),
            })
            .await?;
        rx.await.map_err(|_| writer_closed_err())?
    }

    pub(crate) async fn barrier_sync(&self) -> Result<(), HistoryError> {
        let (tx, rx) = oneshot::channel();
        self.queue
            .enqueue_async(WriteCommand::BarrierSync {
                lease_check: None,
                reply: Reply::Async(tx),
            })
            .await?;
        rx.await.map_err(|_| writer_closed_err())?
    }

    pub(crate) async fn sync_journal(
        &self,
        storage_key: String,
        expected_lease: Option<ExpectedLease>,
    ) -> Result<(), HistoryError> {
        let (tx, rx) = oneshot::channel();
        self.queue
            .enqueue_async(WriteCommand::BarrierSync {
                lease_check: expected_lease.map(|lease| (storage_key, lease)),
                reply: Reply::Async(tx),
            })
            .await?;
        rx.await.map_err(|_| writer_closed_err())?
    }
}

fn writer_closed_err() -> HistoryError {
    HistoryError::Storage("pi-sqlite-writer thread has shut down".into())
}

fn run_writer_loop(mut conn: Connection, db_path: PathBuf, queue: Arc<WriterQueue>) {
    let mut batch = Vec::with_capacity(MAX_GROUP_COMMIT_BATCH);
    let mut permits = Vec::with_capacity(MAX_GROUP_COMMIT_BATCH);
    while queue.recv_batch(&mut batch, &mut permits) {
        execute_group_commit_batch(&mut conn, &db_path, &mut batch);
        permits.clear();
    }
}

type DeferredReply = Box<dyn FnOnce(Result<(), HistoryError>)>;

struct SynchronousNormalGuard<'a, F>
where
    F: FnMut(&Connection, &str) -> rusqlite::Result<()>,
{
    conn: &'a Connection,
    exec_sql: F,
    reset_to_normal: bool,
}

impl<F> SynchronousNormalGuard<'_, F>
where
    F: FnMut(&Connection, &str) -> rusqlite::Result<()>,
{
    fn exec_batch(&mut self, sql: &str) -> rusqlite::Result<()> {
        (self.exec_sql)(self.conn, sql)
    }
}

impl<F> Drop for SynchronousNormalGuard<'_, F>
where
    F: FnMut(&Connection, &str) -> rusqlite::Result<()>,
{
    fn drop(&mut self) {
        if self.reset_to_normal {
            if !self.conn.is_autocommit() {
                let _ = (self.exec_sql)(self.conn, "ROLLBACK;");
            }
            let _ = (self.exec_sql)(self.conn, "PRAGMA synchronous = NORMAL;");
        }
    }
}

fn execute_group_commit_batch(
    conn: &mut Connection,
    db_path: &Path,
    batch: &mut Vec<WriteCommand>,
) {
    execute_group_commit_batch_with_sql(conn, db_path, batch, |c, sql| c.execute_batch(sql));
}

fn execute_group_commit_batch_with_sql<F>(
    conn: &Connection,
    db_path: &Path,
    batch: &mut Vec<WriteCommand>,
    mut exec_sql: F,
) where
    F: FnMut(&Connection, &str) -> rusqlite::Result<()>,
{
    let batch_needs_durable = batch.iter().any(WriteCommand::needs_durable_sync);
    let batch_has_unleased_barrier = batch.iter().any(|cmd| {
        matches!(
            cmd,
            WriteCommand::BarrierSync {
                lease_check: None,
                ..
            }
        )
    });

    if batch_needs_durable && let Err(err) = exec_sql(conn, "PRAGMA synchronous = FULL;") {
        let message =
            format!("failed to elevate SQLite synchronous pragma for durable batch: {err}");
        for cmd in batch.drain(..) {
            fail_command(cmd, HistoryError::Storage(message.clone()));
        }
        return;
    }

    let mut guard = SynchronousNormalGuard {
        conn,
        exec_sql,
        reset_to_normal: batch_needs_durable,
    };

    if let Err(err) = guard.exec_batch("BEGIN IMMEDIATE;") {
        let message = format!("failed to begin SQLite group-commit transaction: {err}");
        for cmd in batch.drain(..) {
            fail_command(cmd, HistoryError::Storage(message.clone()));
        }
        return;
    }

    let mut deferred_replies: Vec<DeferredReply> = Vec::with_capacity(batch.len());
    let mut drain = batch.drain(..).enumerate();

    while let Some((idx, cmd)) = drain.next() {
        let sp = format!("sp_{idx}");
        if let Err(err) = guard.exec_batch(&format!("SAVEPOINT {sp};")) {
            fail_command(cmd, sqlite_err("failed to open savepoint", err));
            continue;
        }
        match execute_single_command(conn, db_path, cmd) {
            CommandOutcome::Ok(send_ok) => {
                if let Err(err) = guard.exec_batch(&format!("RELEASE SAVEPOINT {sp};")) {
                    let _ = guard.exec_batch("ROLLBACK;");
                    let rel_err = sqlite_err("failed to release savepoint", err);
                    let abort_msg = format!(
                        "SQLite group-commit batch rolled back after savepoint {sp} release failure: {rel_err}"
                    );
                    send_ok(Err(rel_err));
                    for reply in deferred_replies {
                        reply(Err(HistoryError::Storage(abort_msg.clone())));
                    }
                    for (_, remaining) in drain {
                        fail_command(remaining, HistoryError::Storage(abort_msg.clone()));
                    }
                    return;
                }
                deferred_replies.push(send_ok);
            }
            CommandOutcome::Err(send_err) => {
                if let Err(err) = guard.exec_batch(&format!(
                    "ROLLBACK TO SAVEPOINT {sp}; RELEASE SAVEPOINT {sp};"
                )) {
                    let _ = guard.exec_batch("ROLLBACK;");
                    let abort_msg = format!(
                        "SQLite group-commit batch rolled back after savepoint {sp} rollback failure: {err}"
                    );
                    send_err();
                    for reply in deferred_replies {
                        reply(Err(HistoryError::Storage(abort_msg.clone())));
                    }
                    for (_, remaining) in drain {
                        fail_command(remaining, HistoryError::Storage(abort_msg.clone()));
                    }
                    return;
                }
                send_err();
            }
        }
    }

    match guard.exec_batch("COMMIT;") {
        Ok(()) => {
            if batch_has_unleased_barrier {
                let _ = guard.exec_batch("PRAGMA wal_checkpoint(PASSIVE);");
            }
            drop(guard);
            for reply in deferred_replies {
                reply(Ok(()));
            }
        }
        Err(err) => {
            let _ = guard.exec_batch("ROLLBACK;");
            drop(guard);
            let message = format!("failed to commit SQLite group-commit transaction: {err}");
            for reply in deferred_replies {
                reply(Err(HistoryError::Storage(message.clone())));
            }
        }
    }
}

enum CommandOutcome {
    Ok(DeferredReply),
    Err(Box<dyn FnOnce()>),
}

fn ok_reply<T: 'static>(reply: Reply<T>, val: T) -> CommandOutcome {
    CommandOutcome::Ok(Box::new(move |commit_res| match commit_res {
        Ok(()) => reply.send(Ok(val)),
        Err(err) => reply.send(Err(err)),
    }))
}

fn ok_reply_with_guard<T: 'static, G: 'static>(
    reply: Reply<T>,
    val: T,
    guard: G,
) -> CommandOutcome {
    CommandOutcome::Ok(Box::new(move |commit_res| {
        drop(guard);
        match commit_res {
            Ok(()) => reply.send(Ok(val)),
            Err(err) => reply.send(Err(err)),
        }
    }))
}

fn err_reply<T: 'static>(reply: Reply<T>, err: HistoryError) -> CommandOutcome {
    CommandOutcome::Err(Box::new(move || reply.send(Err(err))))
}

fn fail_command(cmd: WriteCommand, err: HistoryError) {
    match cmd {
        WriteCommand::InsertSession { reply, .. } => reply.send(Err(err)),
        WriteCommand::AppendMutations { reply, .. } => reply.send(Err(err)),
        WriteCommand::DeleteSession { reply, .. } => reply.send(Err(err)),
        WriteCommand::ImportLegacyBatch { reply, .. } => reply.send(Err(err)),
        WriteCommand::AcquireLease { reply, .. } => reply.send(Err(err)),
        WriteCommand::RenewLease { reply, .. } => reply.send(Err(err)),
        WriteCommand::ReleaseLease {
            in_flight, reply, ..
        } => {
            drop(in_flight);
            reply.send(Err(err));
        }
        WriteCommand::PromoteIsolated { reply, .. } => reply.send(Err(err)),
        WriteCommand::BarrierSync { reply, .. } => reply.send(Err(err)),
    }
}

fn execute_single_command(conn: &Connection, db_path: &Path, cmd: WriteCommand) -> CommandOutcome {
    match cmd {
        WriteCommand::InsertSession {
            insert,
            replace_if_newer,
            reply,
        } => match exec_insert_session(conn, &insert, replace_if_newer) {
            Ok(inserted) => ok_reply(reply, inserted),
            Err(err) => err_reply(reply, err),
        },
        WriteCommand::AppendMutations {
            storage_key,
            expected_lease,
            mutations,
            summary_delta,
            updated_at_ms,
            durability: _,
            reply,
        } => match exec_append_mutations(
            conn,
            &storage_key,
            expected_lease.as_ref(),
            &mutations,
            &summary_delta,
            updated_at_ms,
        ) {
            Ok(()) => ok_reply(reply, ()),
            Err(err) => err_reply(reply, err),
        },
        WriteCommand::DeleteSession {
            locator_key_or_id,
            reply,
        } => match exec_delete_session(conn, &locator_key_or_id) {
            Ok(deleted) => ok_reply(reply, deleted),
            Err(err) => err_reply(reply, err),
        },
        WriteCommand::ImportLegacyBatch { items, reply } => {
            match exec_import_legacy_batch(conn, &items) {
                Ok(count) => ok_reply(reply, count),
                Err(err) => err_reply(reply, err),
            }
        }
        WriteCommand::AcquireLease {
            session_id,
            holder_kind,
            holder_id,
            pid,
            ttl_ms,
            reply,
        } => match exec_acquire_lease(
            conn,
            db_path,
            session_id,
            holder_kind,
            holder_id,
            pid,
            ttl_ms,
        ) {
            Ok(info) => ok_reply(reply, info),
            Err(err) => err_reply(reply, err),
        },
        WriteCommand::RenewLease {
            session_id,
            holder_kind,
            holder_id,
            pid,
            ttl_ms,
            reply,
        } => match exec_renew_lease(conn, &session_id, &holder_kind, &holder_id, pid, ttl_ms) {
            Ok(expires) => ok_reply(reply, expires),
            Err(err) => err_reply(reply, err),
        },
        WriteCommand::ReleaseLease {
            session_id,
            holder_kind,
            holder_id,
            pid,
            in_flight,
            reply,
        } => match exec_release_lease(conn, &session_id, &holder_kind, &holder_id, pid) {
            Ok(released) => ok_reply_with_guard(reply, released, in_flight),
            Err(err) => {
                drop(in_flight);
                err_reply(reply, err)
            }
        },
        WriteCommand::PromoteIsolated {
            session_id,
            new_storage_key,
            updated_at_ms,
            reply,
        } => match exec_promote_isolated(conn, &session_id, &new_storage_key, updated_at_ms) {
            Ok(promoted) => ok_reply(reply, promoted),
            Err(err) => err_reply(reply, err),
        },
        WriteCommand::BarrierSync { lease_check, reply } => {
            match exec_barrier_sync(conn, lease_check.as_ref()) {
                Ok(()) => ok_reply(reply, ()),
                Err(err) => err_reply(reply, err),
            }
        }
    }
}

fn exec_insert_session(
    conn: &Connection,
    insert: &PreparedSessionInsert,
    replace_if_newer: bool,
) -> Result<bool, HistoryError> {
    let existing_rows: Vec<(String, String, i64)> = {
        let mut stmt = conn
            .prepare_cached(
                "SELECT session_id, storage_key, updated_at_ms
                 FROM sessions
                 WHERE session_id = ?1 OR storage_key = ?2",
            )
            .map_err(|err| sqlite_err("failed to prepare existing session lookup", err))?;
        let rows = stmt
            .query_map(params![insert.session_id, insert.storage_key], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .map_err(|err| sqlite_err("failed to check existing session", err))?;
        let mut collected = Vec::new();
        for row in rows {
            collected
                .push(row.map_err(|err| sqlite_err("failed to decode existing session", err))?);
        }
        collected
    };

    if !existing_rows.is_empty() {
        if !replace_if_newer {
            return Err(HistoryError::AlreadyExists(existing_rows[0].1.clone()));
        }
        let max_existing_updated = existing_rows
            .iter()
            .map(|(_, _, ts)| *ts)
            .max()
            .unwrap_or(i64::MIN);
        if max_existing_updated >= insert.updated_at_ms {
            return Ok(false);
        }
        conn.execute(
            "DELETE FROM sessions WHERE session_id = ?1 OR storage_key = ?2",
            params![insert.session_id, insert.storage_key],
        )
        .map_err(|err| sqlite_err("failed to replace older imported session", err))?;
    }

    {
        let mut stmt = conn
            .prepare_cached(
                "INSERT INTO sessions (
                    session_id, storage_key, workspace_bucket, cwd,
                    created_at_ms, updated_at_ms, source_format,
                    parent_session_id, isolated_parent_key, session_file,
                    header_json, metadata_json, wire_fields_json,
                    title, first_user_message, message_count, size_bytes
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17)",
            )
            .map_err(|err| sqlite_err("failed to prepare session insert", err))?;
        stmt.execute(params![
            insert.session_id,
            insert.storage_key,
            insert.workspace_bucket,
            insert.cwd,
            insert.created_at_ms,
            insert.updated_at_ms,
            insert.source_format,
            insert.parent_session_id,
            insert.isolated_parent_key,
            insert.session_file,
            insert.header_json,
            insert.metadata_json,
            insert.wire_fields_json,
            insert.title,
            insert.first_user_message,
            insert.message_count,
            insert.size_bytes,
        ])
        .map_err(|err| sqlite_err("failed to insert session row", err))?;
    }

    exec_insert_encoded_mutations(conn, &insert.session_id, &insert.mutations)?;
    Ok(true)
}

fn verify_and_renew_expected_lease(
    conn: &Connection,
    session_id: &str,
    expected: &ExpectedLease,
) -> Result<i64, HistoryError> {
    let now = unix_timestamp_ms();
    let existing: Option<(String, String, u32, i64)> = {
        let mut stmt = conn
            .prepare_cached(
                "SELECT holder_kind, holder_id, pid, expires_at_ms
                 FROM session_leases
                 WHERE session_id = ?1",
            )
            .map_err(|err| sqlite_err("failed to prepare lease check for append", err))?;
        stmt.query_row(params![session_id], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })
        .optional()
        .map_err(|err| sqlite_err("failed to query session_leases for append", err))?
    };

    match existing {
        Some((ref kind, ref holder_id, pid, _expires_at_ms))
            if kind == expected.holder_kind.as_str()
                && holder_id == &expected.holder_id
                && pid == expected.pid =>
        {
            let new_expires_at_ms = now.saturating_add(expected.ttl_ms.max(1));
            let mut update_stmt = conn
                .prepare_cached(
                    "UPDATE session_leases
                     SET expires_at_ms = ?2
                     WHERE session_id = ?1 AND holder_kind = ?3 AND holder_id = ?4 AND pid = ?5",
                )
                .map_err(|err| sqlite_err("failed to prepare lease renewal for append", err))?;
            let changed = update_stmt
                .execute(params![
                    session_id,
                    new_expires_at_ms,
                    expected.holder_kind.as_str(),
                    expected.holder_id,
                    expected.pid
                ])
                .map_err(|err| sqlite_err("failed to renew lease during append", err))?;
            if changed == 0 {
                return Err(HistoryError::Storage(format!(
                    "session lease for {session_id} is no longer held by {}:{} (pid {})",
                    expected.holder_kind.as_str(),
                    expected.holder_id,
                    expected.pid
                )));
            }
            Ok(new_expires_at_ms)
        }
        Some((kind, holder_id, pid, expires_at_ms)) => Err(HistoryError::Storage(format!(
            "session {session_id} lease expected holder {}:{} (pid {}), but is held by {kind}:{holder_id} (pid {pid}, expires_at_ms {expires_at_ms})",
            expected.holder_kind.as_str(),
            expected.holder_id,
            expected.pid
        ))),
        None => Err(HistoryError::Storage(format!(
            "session {session_id} lease for holder {}:{} (pid {}) is missing or was released after takeover",
            expected.holder_kind.as_str(),
            expected.holder_id,
            expected.pid
        ))),
    }
}

fn lookup_session_id_by_storage_key(
    conn: &Connection,
    storage_key: &str,
) -> Result<String, HistoryError> {
    let mut stmt = conn
        .prepare_cached("SELECT session_id FROM sessions WHERE storage_key = ?1")
        .map_err(|err| sqlite_err("failed to prepare session lookup", err))?;
    let session_id: Option<String> = stmt
        .query_row(params![storage_key], |row| row.get(0))
        .optional()
        .map_err(|err| sqlite_err("failed to query session by storage_key", err))?;
    session_id.ok_or_else(|| HistoryError::NotFound(storage_key.to_owned()))
}

fn exec_barrier_sync(
    conn: &Connection,
    lease_check: Option<&(String, ExpectedLease)>,
) -> Result<(), HistoryError> {
    if let Some((storage_key, expected)) = lease_check {
        let session_id = lookup_session_id_by_storage_key(conn, storage_key)?;
        verify_and_renew_expected_lease(conn, &session_id, expected)?;
    }
    Ok(())
}

fn exec_append_mutations(
    conn: &Connection,
    storage_key: &str,
    expected_lease: Option<&ExpectedLease>,
    mutations: &[EncodedMutation],
    summary_delta: &MutationSummaryDelta,
    updated_at_ms: i64,
) -> Result<(), HistoryError> {
    let session_id = lookup_session_id_by_storage_key(conn, storage_key)?;
    if let Some(expected) = expected_lease {
        verify_and_renew_expected_lease(conn, &session_id, expected)?;
    }

    exec_insert_encoded_mutations(conn, &session_id, mutations)?;

    let (title_changed, new_title): (bool, Option<&str>) = match &summary_delta.title_update {
        TitleUpdate::Unchanged => (false, None),
        TitleUpdate::Set(opt) => (true, opt.as_deref()),
    };

    let mut update_stmt = conn
        .prepare_cached(
            "UPDATE sessions
             SET updated_at_ms = MAX(updated_at_ms, ?2),
                 title = CASE WHEN ?3 THEN ?4 ELSE title END,
                 first_user_message = COALESCE(first_user_message, ?5),
                 message_count = message_count + ?6,
                 size_bytes = size_bytes + ?7
             WHERE session_id = ?1",
        )
        .map_err(|err| sqlite_err("failed to prepare session summary update", err))?;
    update_stmt
        .execute(params![
            session_id,
            updated_at_ms,
            title_changed,
            new_title,
            summary_delta.first_user_message.as_deref(),
            summary_delta.message_count_delta,
            summary_delta.payload_bytes_delta,
        ])
        .map_err(|err| sqlite_err("failed to update session summary columns", err))?;
    Ok(())
}

fn exec_insert_encoded_mutations(
    conn: &Connection,
    session_id: &str,
    mutations: &[EncodedMutation],
) -> Result<(), HistoryError> {
    if mutations.is_empty() {
        return Ok(());
    }
    let mut entry_stmt = conn
        .prepare_cached(
            "INSERT INTO session_entries (
                session_id, seq, entry_id, parent_entry_id, lane, kind, timestamp_ms, payload_json
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        )
        .map_err(|err| sqlite_err("failed to prepare session_entries insert", err))?;
    let mut record_stmt = conn
        .prepare_cached(
            "INSERT INTO session_lane_records (
                session_id, seq, record_id, lane, kind, timestamp_ms, payload_json
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        )
        .map_err(|err| sqlite_err("failed to prepare session_lane_records insert", err))?;

    for mutation in mutations {
        match mutation {
            EncodedMutation::Entry {
                seq,
                entry_id,
                parent_entry_id,
                lane,
                kind,
                timestamp_ms,
                payload_json,
            } => {
                entry_stmt
                    .execute(params![
                        session_id,
                        seq,
                        entry_id,
                        parent_entry_id,
                        lane,
                        kind,
                        timestamp_ms,
                        payload_json,
                    ])
                    .map_err(|err| sqlite_err("failed to insert session_entries row", err))?;
            }
            EncodedMutation::LaneRecord {
                seq,
                record_id,
                lane,
                kind,
                timestamp_ms,
                payload_json,
            } => {
                record_stmt
                    .execute(params![
                        session_id,
                        seq,
                        record_id,
                        lane,
                        kind,
                        timestamp_ms,
                        payload_json,
                    ])
                    .map_err(|err| sqlite_err("failed to insert session_lane_records row", err))?;
            }
        }
    }
    Ok(())
}

fn exec_delete_session(conn: &Connection, locator_key_or_id: &str) -> Result<bool, HistoryError> {
    let matched_ids: Vec<String> = {
        let mut stmt = conn
            .prepare_cached(
                "SELECT session_id FROM sessions WHERE storage_key = ?1 OR session_id = ?1",
            )
            .map_err(|err| sqlite_err("failed to prepare session delete lookup", err))?;
        let rows = stmt
            .query_map(params![locator_key_or_id], |row| row.get(0))
            .map_err(|err| sqlite_err("failed to lookup session before delete", err))?;
        let mut ids = Vec::new();
        for row in rows {
            ids.push(row.map_err(|err| sqlite_err("failed to decode session_id for delete", err))?);
        }
        ids
    };
    let changed = conn
        .execute(
            "DELETE FROM sessions WHERE storage_key = ?1 OR session_id = ?1",
            params![locator_key_or_id],
        )
        .map_err(|err| sqlite_err("failed to delete session", err))?;
    for sid in &matched_ids {
        let _ = conn.execute(
            "DELETE FROM session_leases WHERE session_id = ?1",
            params![sid],
        );
    }
    let _ = conn.execute(
        "DELETE FROM session_leases WHERE session_id = ?1",
        params![locator_key_or_id],
    );
    Ok(changed > 0)
}

fn exec_import_legacy_batch(
    conn: &Connection,
    items: &[LegacyImportItem],
) -> Result<usize, HistoryError> {
    let mut imported = 0usize;
    let mut mark_stmt = conn
        .prepare_cached(
            "INSERT OR REPLACE INTO imported_jsonl_files (path, mtime_ns, size, session_id)
             VALUES (?1, ?2, ?3, ?4)",
        )
        .map_err(|err| sqlite_err("failed to prepare imported_jsonl_files upsert", err))?;
    for item in items {
        if let Some(ref session) = item.session {
            let _ = exec_insert_session(conn, session, true)?;
            mark_stmt
                .execute(params![
                    item.path,
                    item.mtime_ns,
                    item.size,
                    session.session_id
                ])
                .map_err(|err| sqlite_err("failed to record imported_jsonl_files row", err))?;
            imported += 1;
        } else {
            mark_stmt
                .execute(params![item.path, item.mtime_ns, item.size, ""])
                .map_err(|err| {
                    sqlite_err(
                        "failed to record skipped corrupt imported_jsonl_files row",
                        err,
                    )
                })?;
        }
    }
    Ok(imported)
}

fn exec_acquire_lease(
    conn: &Connection,
    db_path: &Path,
    session_id: String,
    holder_kind: LeaseHolderKind,
    holder_id: String,
    pid: u32,
    ttl_ms: i64,
) -> Result<SessionLeaseInfo, HistoryError> {
    let now = unix_timestamp_ms();
    let expires_at_ms = now.saturating_add(ttl_ms.max(1));
    let existing: Option<(String, String, u32, i64)> = conn
        .query_row(
            "SELECT holder_kind, holder_id, pid, expires_at_ms FROM session_leases WHERE session_id = ?1",
            params![session_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()
        .map_err(|err| sqlite_err("failed to query session_leases", err))?;

    if let Some((ex_kind, ex_holder, ex_pid, ex_expires)) = existing
        && ex_expires > now
        && !(ex_kind == holder_kind.as_str() && ex_holder == holder_id && ex_pid == pid)
        && !has_in_flight_detached_release(db_path, &session_id, &ex_kind, &ex_holder, ex_pid)
    {
        return Err(HistoryError::Storage(format!(
            "session {session_id} is currently leased by {ex_kind}:{ex_holder} (pid {ex_pid}) until {ex_expires}"
        )));
    }

    conn.execute(
        "INSERT OR REPLACE INTO session_leases (session_id, holder_kind, holder_id, pid, expires_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5)",
        params![
            session_id,
            holder_kind.as_str(),
            holder_id,
            pid,
            expires_at_ms
        ],
    )
    .map_err(|err| sqlite_err("failed to upsert session_leases", err))?;

    Ok(SessionLeaseInfo {
        session_id,
        holder_kind,
        holder_id,
        pid,
        expires_at_ms,
    })
}

fn exec_renew_lease(
    conn: &Connection,
    session_id: &str,
    holder_kind: &LeaseHolderKind,
    holder_id: &str,
    pid: u32,
    ttl_ms: i64,
) -> Result<i64, HistoryError> {
    let now = unix_timestamp_ms();
    let expires_at_ms = now.saturating_add(ttl_ms.max(1));
    let changed = conn
        .execute(
            "UPDATE session_leases
             SET expires_at_ms = ?5
             WHERE session_id = ?1 AND holder_kind = ?2 AND holder_id = ?3 AND pid = ?4",
            params![
                session_id,
                holder_kind.as_str(),
                holder_id,
                pid,
                expires_at_ms
            ],
        )
        .map_err(|err| sqlite_err("failed to renew session_leases", err))?;
    if changed == 0 {
        return Err(HistoryError::Storage(format!(
            "session lease for {session_id} is no longer held by {}:{holder_id} (pid {pid})",
            holder_kind.as_str()
        )));
    }
    Ok(expires_at_ms)
}

fn exec_release_lease(
    conn: &Connection,
    session_id: &str,
    holder_kind: &LeaseHolderKind,
    holder_id: &str,
    pid: u32,
) -> Result<bool, HistoryError> {
    let changed = conn
        .execute(
            "DELETE FROM session_leases
             WHERE session_id = ?1 AND holder_kind = ?2 AND holder_id = ?3 AND pid = ?4",
            params![session_id, holder_kind.as_str(), holder_id, pid],
        )
        .map_err(|err| sqlite_err("failed to release session_leases", err))?;
    Ok(changed > 0)
}

fn exec_promote_isolated(
    conn: &Connection,
    session_id: &str,
    new_storage_key: &str,
    updated_at_ms: i64,
) -> Result<bool, HistoryError> {
    let row: Option<(String, Option<String>)> = conn
        .query_row(
            "SELECT header_json, metadata_json FROM sessions WHERE session_id = ?1 LIMIT 1",
            params![session_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(|err| sqlite_err("failed to lookup session for promote_isolated", err))?;
    let Some((header_json, metadata_json)) = row else {
        return Ok(false);
    };

    let mut header_val: serde_json::Value = serde_json::from_str(&header_json).map_err(|err| {
        HistoryError::InvalidPayload(format!("failed to parse header_json for promotion: {err}"))
    })?;
    if let Some(obj) = header_val.as_object_mut() {
        let meta_entry = obj
            .entry("metadata".to_owned())
            .or_insert_with(|| serde_json::Value::Object(Default::default()));
        if !meta_entry.is_object() {
            *meta_entry = serde_json::Value::Object(Default::default());
        }
        if let Some(meta_obj) = meta_entry.as_object_mut() {
            meta_obj.insert(
                "pi-rs.session-kind".to_owned(),
                serde_json::Value::String("main".to_owned()),
            );
        }
    }
    let updated_header_json = serde_json::to_string(&header_val).map_err(|err| {
        HistoryError::InvalidPayload(format!(
            "failed to serialize header_json for promotion: {err}"
        ))
    })?;
    let header_size_delta = updated_header_json.len() as i64 - header_json.len() as i64;

    let mut meta_val: serde_json::Value = metadata_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or_else(|| serde_json::Value::Object(Default::default()));
    if !meta_val.is_object() {
        meta_val = serde_json::Value::Object(Default::default());
    }
    if let Some(meta_obj) = meta_val.as_object_mut() {
        meta_obj.insert(
            "pi-rs.session-kind".to_owned(),
            serde_json::Value::String("main".to_owned()),
        );
    }
    let updated_metadata_json = serde_json::to_string(&meta_val).map_err(|err| {
        HistoryError::InvalidPayload(format!(
            "failed to serialize metadata_json for promotion: {err}"
        ))
    })?;

    let changed = conn
        .execute(
            "UPDATE sessions
             SET storage_key = ?2,
                 isolated_parent_key = NULL,
                 header_json = ?3,
                 metadata_json = ?4,
                 updated_at_ms = MAX(updated_at_ms, ?5),
                 size_bytes = MAX(0, size_bytes + ?6)
             WHERE session_id = ?1",
            params![
                session_id,
                new_storage_key,
                updated_header_json,
                updated_metadata_json,
                updated_at_ms,
                header_size_delta,
            ],
        )
        .map_err(|err| sqlite_err("failed to promote isolated session", err))?;
    Ok(changed > 0)
}

fn ensure_session_kind_in_json(
    header_json: &str,
    metadata_json: Option<&str>,
    default_kind: &str,
) -> (String, Option<String>) {
    let mut meta_val: serde_json::Value = metadata_json
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or_else(|| serde_json::Value::Object(Default::default()));
    let has_kind = meta_val
        .get("pi-rs.session-kind")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|s| !s.trim().is_empty());
    if has_kind {
        return (header_json.to_owned(), metadata_json.map(ToOwned::to_owned));
    }
    if !meta_val.is_object() {
        meta_val = serde_json::Value::Object(Default::default());
    }
    if let Some(meta_obj) = meta_val.as_object_mut() {
        meta_obj.insert(
            "pi-rs.session-kind".to_owned(),
            serde_json::Value::String(default_kind.to_owned()),
        );
    }
    let updated_metadata_json = serde_json::to_string(&meta_val).ok();

    let updated_header_json = serde_json::from_str::<serde_json::Value>(header_json)
        .ok()
        .and_then(|mut header_val| {
            if let Some(obj) = header_val.as_object_mut() {
                let meta_entry = obj
                    .entry("metadata".to_owned())
                    .or_insert_with(|| serde_json::Value::Object(Default::default()));
                if !meta_entry.is_object() {
                    *meta_entry = serde_json::Value::Object(Default::default());
                }
                if let Some(meta_obj) = meta_entry.as_object_mut() {
                    meta_obj
                        .entry("pi-rs.session-kind".to_owned())
                        .or_insert_with(|| serde_json::Value::String(default_kind.to_owned()));
                }
            }
            serde_json::to_string(&header_val).ok()
        })
        .unwrap_or_else(|| header_json.to_owned());

    (updated_header_json, updated_metadata_json)
}

pub(crate) fn exec_repair_misclassified_isolated(
    conn: &Connection,
    db_key_prefix: &str,
) -> Result<usize, HistoryError> {
    let mut candidates: Vec<(String, String, Option<String>, Option<String>)> = Vec::new();
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();

    // 1. Top-level rows imported from `<parent>/isolated/*.jsonl` or `<parent>.isolated/*.jsonl`.
    {
        let mut stmt = conn
            .prepare_cached(
                "SELECT s.session_id, s.header_json, s.metadata_json, i.path
                 FROM sessions s
                 JOIN imported_jsonl_files i ON i.session_id = s.session_id
                 WHERE s.isolated_parent_key IS NULL
                   AND (i.path LIKE '%/isolated/%' OR i.path LIKE '%.isolated/%')",
            )
            .map_err(|err| {
                sqlite_err("failed to query misclassified imported isolated rows", err)
            })?;
        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, Option<String>>(3)?,
                ))
            })
            .map_err(|err| {
                sqlite_err("failed to scan misclassified imported isolated rows", err)
            })?;
        for row in rows {
            let (sid, header_json, metadata_json, path) =
                row.map_err(|err| sqlite_err("failed to decode imported isolated row", err))?;
            if seen.insert(sid.clone()) {
                candidates.push((sid, header_json, metadata_json, path));
            }
        }
    }

    // 2. Remaining top-level rows whose first user message starts with `<!-- pi-rs-agent:`.
    {
        let mut stmt = conn
            .prepare_cached(
                "SELECT s.session_id, s.header_json, s.metadata_json
                 FROM sessions s
                 WHERE s.isolated_parent_key IS NULL
                   AND EXISTS (
                       SELECT 1 FROM session_entries e
                       WHERE e.session_id = s.session_id
                         AND e.kind = 'message'
                         AND e.seq = (
                             SELECT MIN(e2.seq) FROM session_entries e2
                             WHERE e2.session_id = s.session_id
                               AND e2.kind = 'message'
                               AND e2.payload_json LIKE '%\"role\":\"user\"%'
                         )
                         AND e.payload_json LIKE '%<!-- pi-rs-agent:%'
                   )",
            )
            .map_err(|err| sqlite_err("failed to query misclassified subagent marker rows", err))?;
        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            })
            .map_err(|err| sqlite_err("failed to scan misclassified subagent marker rows", err))?;
        for row in rows {
            let (sid, header_json, metadata_json) =
                row.map_err(|err| sqlite_err("failed to decode subagent marker row", err))?;
            if seen.insert(sid.clone()) {
                candidates.push((sid, header_json, metadata_json, None));
            }
        }
    }

    if candidates.is_empty() {
        return Ok(0);
    }

    let mut update_stmt = conn
        .prepare_cached(
            "UPDATE sessions
             SET storage_key = ?2,
                 isolated_parent_key = ?3,
                 header_json = ?4,
                 metadata_json = ?5
             WHERE session_id = ?1 AND isolated_parent_key IS NULL",
        )
        .map_err(|err| sqlite_err("failed to prepare isolated repair update", err))?;

    let mut repaired = 0usize;
    for (sid, header_json, metadata_json, import_path) in candidates {
        let parent_id = import_path
            .as_deref()
            .and_then(crate::sqlite::migrate_jsonl::infer_parent_session_id_from_isolated_path)
            .unwrap_or_else(|| "__isolated_subagent__".to_owned());
        let parent_key = format!("{db_key_prefix}/{parent_id}");
        let new_storage_key = format!("{parent_key}/isolated/{sid}");
        let (updated_header_json, updated_metadata_json) =
            ensure_session_kind_in_json(&header_json, metadata_json.as_deref(), "subagent");
        let changed = update_stmt
            .execute(params![
                sid,
                new_storage_key,
                parent_key,
                updated_header_json,
                updated_metadata_json
            ])
            .map_err(|err| sqlite_err("failed to repair misclassified isolated session", err))?;
        repaired += changed;
    }
    Ok(repaired)
}

pub(crate) fn prepare_session_insert(
    header: &SessionHeader,
    storage_key: String,
    isolated_parent_key: Option<String>,
    session_file: Option<String>,
    updated_at_ms: i64,
    mutations: &[SessionMutation],
) -> Result<PreparedSessionInsert, HistoryError> {
    validate_header(header)?;
    validate_session_id(&header.id)?;
    let header_json = serde_json::to_string(header).map_err(|err| {
        HistoryError::InvalidPayload(format!("failed to serialize session header: {err}"))
    })?;
    let metadata_json = header.metadata.as_ref().map(|raw| raw.get().to_owned());
    let wire_fields_json = if header.extra.is_empty() {
        None
    } else {
        Some(serde_json::to_string(&header.extra).map_err(|err| {
            HistoryError::InvalidPayload(format!("failed to serialize header wire fields: {err}"))
        })?)
    };
    let cwd = header
        .extra
        .get("cwd")
        .and_then(|raw| serde_json::from_str::<String>(raw.get()).ok());
    let workspace_bucket = extract_workspace_bucket(header, cwd.as_deref());
    let (encoded_mutations, summary_delta) = encode_mutations_for_sqlite(mutations)?;
    let title = match summary_delta.title_update {
        TitleUpdate::Unchanged => None,
        TitleUpdate::Set(title) => title,
    };
    let size_bytes = (header_json.len() as i64).saturating_add(summary_delta.payload_bytes_delta);

    Ok(PreparedSessionInsert {
        session_id: header.id.clone(),
        storage_key,
        workspace_bucket,
        cwd,
        created_at_ms: header.created_at,
        updated_at_ms,
        source_format: SESSION_SCHEMA_VERSION,
        parent_session_id: header.parent_session_id.clone(),
        isolated_parent_key,
        session_file,
        header_json,
        metadata_json,
        wire_fields_json,
        title,
        first_user_message: summary_delta.first_user_message,
        message_count: summary_delta.message_count_delta,
        size_bytes,
        mutations: encoded_mutations,
    })
}

pub(crate) fn encode_mutations_for_sqlite(
    mutations: &[SessionMutation],
) -> Result<(Vec<EncodedMutation>, MutationSummaryDelta), HistoryError> {
    let mut out = Vec::with_capacity(mutations.len());
    let mut delta = MutationSummaryDelta::default();
    for mutation in mutations {
        match mutation {
            SessionMutation::Entry { lane, record } => {
                if let SessionEntry::Message(msg_entry) = record.entry.as_ref() {
                    delta.message_count_delta = delta.message_count_delta.saturating_add(1);
                    if delta.first_user_message.is_none() {
                        delta.first_user_message =
                            extract_user_message_preview_text(&msg_entry.message);
                    }
                }
                let payload_json = if let SessionEntry::Compaction(compaction) =
                    record.entry.as_ref()
                    && !compaction.retained_tail.is_empty()
                    && compaction.retained_entry_ids.len() == compaction.retained_tail.len()
                    && compaction.retained_entry_ids.iter().all(Option::is_some)
                {
                    let mut slim = (**compaction).clone();
                    slim.retained_tail = Vec::new();
                    let slim_record = Arc::new(SessionRecord {
                        seq: record.seq,
                        id: record.id.clone(),
                        parent_id: record.parent_id.clone(),
                        timestamp_ms: record.timestamp_ms,
                        entry: Arc::new(SessionEntry::compaction(slim)),
                        raw: None,
                    });
                    let slim_mutation = SessionMutation::Entry {
                        lane: lane.clone(),
                        record: slim_record,
                    };
                    serde_json::to_string(&slim_mutation).map_err(|err| {
                        HistoryError::InvalidPayload(format!(
                            "failed to serialize slimmed compaction mutation: {err}"
                        ))
                    })?
                } else {
                    serde_json::to_string(mutation).map_err(|err| {
                        HistoryError::InvalidPayload(format!(
                            "failed to serialize session mutation: {err}"
                        ))
                    })?
                };
                delta.payload_bytes_delta = delta
                    .payload_bytes_delta
                    .saturating_add(payload_json.len() as i64);
                out.push(EncodedMutation::Entry {
                    seq: record.seq as i64,
                    entry_id: record.id.clone(),
                    parent_entry_id: record.parent_id.clone(),
                    lane: lane.clone(),
                    kind: entry_kind_label(&record.entry),
                    timestamp_ms: record.timestamp_ms,
                    payload_json,
                });
            }
            SessionMutation::Record { record } => {
                let payload_json = serde_json::to_string(mutation).map_err(|err| {
                    HistoryError::InvalidPayload(format!(
                        "failed to serialize session mutation: {err}"
                    ))
                })?;
                delta.payload_bytes_delta = delta
                    .payload_bytes_delta
                    .saturating_add(payload_json.len() as i64);
                out.push(EncodedMutation::LaneRecord {
                    seq: record.seq as i64,
                    record_id: Some(record.id.clone()),
                    lane: Some(record.lane.clone()),
                    kind: "record",
                    timestamp_ms: Some(record.timestamp_ms),
                    payload_json,
                });
            }
            SessionMutation::Lane { seq, lane, .. } => {
                let payload_json = serde_json::to_string(mutation).map_err(|err| {
                    HistoryError::InvalidPayload(format!(
                        "failed to serialize session mutation: {err}"
                    ))
                })?;
                delta.payload_bytes_delta = delta
                    .payload_bytes_delta
                    .saturating_add(payload_json.len() as i64);
                out.push(EncodedMutation::LaneRecord {
                    seq: *seq as i64,
                    record_id: None,
                    lane: Some(lane.clone()),
                    kind: "lane",
                    timestamp_ms: None,
                    payload_json,
                });
            }
            SessionMutation::Fact { seq, fact } => {
                if let SessionFact::Name { name } = fact {
                    delta.title_update = TitleUpdate::Set(normalize_session_title(name.as_deref()));
                }
                let payload_json = serde_json::to_string(mutation).map_err(|err| {
                    HistoryError::InvalidPayload(format!(
                        "failed to serialize session mutation: {err}"
                    ))
                })?;
                delta.payload_bytes_delta = delta
                    .payload_bytes_delta
                    .saturating_add(payload_json.len() as i64);
                out.push(EncodedMutation::LaneRecord {
                    seq: *seq as i64,
                    record_id: None,
                    lane: None,
                    kind: fact_kind_label(fact),
                    timestamp_ms: None,
                    payload_json,
                });
            }
        }
    }
    Ok((out, delta))
}

fn entry_kind_label(entry: &SessionEntry) -> &'static str {
    match entry {
        SessionEntry::Message(_) => "message",
        SessionEntry::ThinkingLevelChange(_) => "thinking_level_change",
        SessionEntry::ModelChange(_) => "model_change",
        SessionEntry::ActiveToolsChange(_) => "active_tools_change",
        SessionEntry::Compaction(_) => "compaction",
        SessionEntry::BranchSummary(_) => "branch_summary",
        SessionEntry::ContextEdit(_) => "context_edit",
        SessionEntry::Custom(_) => "custom",
        SessionEntry::CustomMessage(_) => "custom_message",
    }
}

fn fact_kind_label(fact: &SessionFact) -> &'static str {
    match fact {
        SessionFact::Name { .. } => "fact_name",
        SessionFact::Label { .. } => "fact_label",
    }
}

fn extract_workspace_bucket(header: &SessionHeader, cwd: Option<&str>) -> String {
    if let Ok(Some(preset)) = header.metadata_field("pi-rs.workspace-preset")
        && let Ok(name) = serde_json::from_str::<String>(preset.get())
        && !name.is_empty()
    {
        return format!("workspace:{name}");
    }
    cwd.unwrap_or("").to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sqlite::schema::init_writer_connection;

    fn test_session_insert(id: &str) -> PreparedSessionInsert {
        let header = SessionHeader::new(id);
        prepare_session_insert(
            &header,
            format!("sqlite://test.db/{id}"),
            None,
            None,
            1_000,
            &[],
        )
        .unwrap()
    }

    fn simulated_io_err() -> rusqlite::Error {
        rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR),
            Some("simulated savepoint I/O error".into()),
        )
    }

    #[test]
    fn group_commit_batch_rolls_back_all_commands_when_release_savepoint_fails() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("sp_release_fail.db");
        let conn = Connection::open(&db_path).unwrap();
        init_writer_connection(&conn).unwrap();

        let (tx0, rx0) = mpsc::sync_channel(1);
        let (tx1, rx1) = mpsc::sync_channel(1);
        let (tx2, rx2) = mpsc::sync_channel(1);

        let mut batch = vec![
            WriteCommand::InsertSession {
                insert: Box::new(test_session_insert("sess-0")),
                replace_if_newer: false,
                reply: Reply::Sync(tx0),
            },
            WriteCommand::InsertSession {
                insert: Box::new(test_session_insert("sess-1")),
                replace_if_newer: false,
                reply: Reply::Sync(tx1),
            },
            WriteCommand::InsertSession {
                insert: Box::new(test_session_insert("sess-2")),
                replace_if_newer: false,
                reply: Reply::Sync(tx2),
            },
        ];

        execute_group_commit_batch_with_sql(&conn, &db_path, &mut batch, |c, sql| {
            if sql == "RELEASE SAVEPOINT sp_1;" {
                return Err(simulated_io_err());
            }
            c.execute_batch(sql)
        });

        assert!(
            conn.is_autocommit(),
            "connection must not be left in an open transaction"
        );
        let committed_sessions: i64 = conn
            .query_row("SELECT COUNT(*) FROM sessions", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            committed_sessions, 0,
            "zero partial mutations may commit when RELEASE SAVEPOINT fails"
        );
        assert!(
            rx0.recv().unwrap().is_err(),
            "cmd 0 must receive batch rollback error"
        );
        assert!(
            rx1.recv().unwrap().is_err(),
            "cmd 1 must receive savepoint release error"
        );
        assert!(
            rx2.recv().unwrap().is_err(),
            "cmd 2 must receive batch rollback error"
        );
    }

    #[test]
    fn group_commit_batch_rolls_back_all_commands_when_rollback_to_savepoint_fails() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("sp_rollback_fail.db");
        let conn = Connection::open(&db_path).unwrap();
        init_writer_connection(&conn).unwrap();

        // Pre-seed `existing-sess` so cmd 1 can insert 1 valid entry row (`seq = 1`) and then
        // fail mid-savepoint on a duplicate `seq = 1` row.
        let seed = test_session_insert("existing-sess");
        exec_insert_session(&conn, &seed, false).unwrap();

        let (tx0, rx0) = mpsc::sync_channel(1);
        let (tx1, rx1) = mpsc::sync_channel(1);
        let (tx2, rx2) = mpsc::sync_channel(1);

        let partial_then_failing_mutations = vec![
            EncodedMutation::Entry {
                seq: 1,
                entry_id: "e1".into(),
                parent_entry_id: None,
                lane: None,
                kind: "message",
                timestamp_ms: 10,
                payload_json: "{}".into(),
            },
            EncodedMutation::Entry {
                seq: 1, // duplicate seq triggers PRIMARY KEY failure after e1 was already inserted!
                entry_id: "e2".into(),
                parent_entry_id: None,
                lane: None,
                kind: "message",
                timestamp_ms: 20,
                payload_json: "{}".into(),
            },
        ];

        let mut batch = vec![
            WriteCommand::InsertSession {
                insert: Box::new(test_session_insert("sess-before")),
                replace_if_newer: false,
                reply: Reply::Sync(tx0),
            },
            WriteCommand::AppendMutations {
                storage_key: "sqlite://test.db/existing-sess".into(),
                expected_lease: None,
                mutations: partial_then_failing_mutations,
                summary_delta: MutationSummaryDelta::default(),
                updated_at_ms: 2_000,
                durability: CommitDurability::Buffered,
                reply: Reply::Sync(tx1),
            },
            WriteCommand::InsertSession {
                insert: Box::new(test_session_insert("sess-after")),
                replace_if_newer: false,
                reply: Reply::Sync(tx2),
            },
        ];

        execute_group_commit_batch_with_sql(&conn, &db_path, &mut batch, |c, sql| {
            if sql.starts_with("ROLLBACK TO SAVEPOINT sp_1;") {
                return Err(simulated_io_err());
            }
            c.execute_batch(sql)
        });

        assert!(conn.is_autocommit());
        let partial_entries: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM session_entries WHERE session_id = 'existing-sess'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            partial_entries, 0,
            "failed savepoint rollback must roll back outer batch so partial entry e1 never commits"
        );
        let total_sessions: i64 = conn
            .query_row("SELECT COUNT(*) FROM sessions", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            total_sessions, 1,
            "neither sess-before nor sess-after may commit when outer batch rolls back"
        );
        assert!(rx0.recv().unwrap().is_err());
        assert!(rx1.recv().unwrap().is_err());
        assert!(rx2.recv().unwrap().is_err());
    }

    #[test]
    fn group_commit_batch_elevates_synchronous_full_for_durable_and_restores_normal() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("durable_sync.db");
        let conn = Connection::open(&db_path).unwrap();
        init_writer_connection(&conn).unwrap();

        let seed = test_session_insert("durable-sess");
        exec_insert_session(&conn, &seed, false).unwrap();

        let read_sync_level = |c: &Connection| -> i64 {
            c.query_row("PRAGMA synchronous;", [], |r| r.get(0))
                .unwrap()
        };
        assert_eq!(
            read_sync_level(&conn),
            1,
            "baseline pragma synchronous must be NORMAL (1)"
        );

        // 1. Buffered-only batch keeps synchronous = NORMAL (1) during COMMIT.
        let mut commit_sync_levels = Vec::new();
        let (tx_buf, rx_buf) = mpsc::sync_channel(1);
        let mut buf_batch = vec![WriteCommand::AppendMutations {
            storage_key: "sqlite://test.db/durable-sess".into(),
            expected_lease: None,
            mutations: vec![EncodedMutation::Entry {
                seq: 1,
                entry_id: "e1".into(),
                parent_entry_id: None,
                lane: None,
                kind: "message",
                timestamp_ms: 10,
                payload_json: "{}".into(),
            }],
            summary_delta: MutationSummaryDelta::default(),
            updated_at_ms: 1_010,
            durability: CommitDurability::Buffered,
            reply: Reply::Sync(tx_buf),
        }];
        execute_group_commit_batch_with_sql(&conn, &db_path, &mut buf_batch, |c, sql| {
            if sql == "COMMIT;" {
                commit_sync_levels.push(read_sync_level(c));
            }
            c.execute_batch(sql)
        });
        rx_buf.recv().unwrap().unwrap();
        assert_eq!(commit_sync_levels, vec![1]);
        assert_eq!(read_sync_level(&conn), 1);

        // 2. Mixed [Buffered, Durable] batch elevates synchronous = FULL (2) before BEGIN IMMEDIATE
        //    so COMMIT flushes WAL durably, then restores NORMAL (1) right after COMMIT.
        commit_sync_levels.clear();
        let (tx_m1, rx_m1) = mpsc::sync_channel(1);
        let (tx_m2, rx_m2) = mpsc::sync_channel(1);
        let mut mixed_batch = vec![
            WriteCommand::AppendMutations {
                storage_key: "sqlite://test.db/durable-sess".into(),
                expected_lease: None,
                mutations: vec![EncodedMutation::Entry {
                    seq: 2,
                    entry_id: "e2".into(),
                    parent_entry_id: Some("e1".into()),
                    lane: None,
                    kind: "message",
                    timestamp_ms: 20,
                    payload_json: "{}".into(),
                }],
                summary_delta: MutationSummaryDelta::default(),
                updated_at_ms: 1_020,
                durability: CommitDurability::Buffered,
                reply: Reply::Sync(tx_m1),
            },
            WriteCommand::AppendMutations {
                storage_key: "sqlite://test.db/durable-sess".into(),
                expected_lease: None,
                mutations: vec![EncodedMutation::Entry {
                    seq: 3,
                    entry_id: "e3".into(),
                    parent_entry_id: Some("e2".into()),
                    lane: None,
                    kind: "message",
                    timestamp_ms: 30,
                    payload_json: "{}".into(),
                }],
                summary_delta: MutationSummaryDelta::default(),
                updated_at_ms: 1_030,
                durability: CommitDurability::Durable,
                reply: Reply::Sync(tx_m2),
            },
        ];
        execute_group_commit_batch_with_sql(&conn, &db_path, &mut mixed_batch, |c, sql| {
            if sql == "COMMIT;" {
                commit_sync_levels.push(read_sync_level(c));
            }
            c.execute_batch(sql)
        });
        rx_m1.recv().unwrap().unwrap();
        rx_m2.recv().unwrap().unwrap();
        assert_eq!(
            commit_sync_levels,
            vec![2],
            "PRAGMA synchronous must be FULL (2) when committing a batch containing CommitDurability::Durable"
        );
        assert_eq!(
            read_sync_level(&conn),
            1,
            "PRAGMA synchronous must be restored to NORMAL (1) after durable batch commit"
        );

        // 3. Even when COMMIT fails on a Durable batch, RAII guard restores NORMAL (1) after ROLLBACK.
        let (tx_fail, rx_fail) = mpsc::sync_channel(1);
        let mut failing_durable_batch = vec![WriteCommand::AppendMutations {
            storage_key: "sqlite://test.db/durable-sess".into(),
            expected_lease: None,
            mutations: vec![EncodedMutation::Entry {
                seq: 4,
                entry_id: "e4".into(),
                parent_entry_id: Some("e3".into()),
                lane: None,
                kind: "message",
                timestamp_ms: 40,
                payload_json: "{}".into(),
            }],
            summary_delta: MutationSummaryDelta::default(),
            updated_at_ms: 1_040,
            durability: CommitDurability::Durable,
            reply: Reply::Sync(tx_fail),
        }];
        execute_group_commit_batch_with_sql(
            &conn,
            &db_path,
            &mut failing_durable_batch,
            |c, sql| {
                if sql == "COMMIT;" {
                    assert_eq!(read_sync_level(c), 2);
                    return Err(simulated_io_err());
                }
                c.execute_batch(sql)
            },
        );
        assert!(rx_fail.recv().unwrap().is_err());
        assert!(conn.is_autocommit());
        assert_eq!(
            read_sync_level(&conn),
            1,
            "PRAGMA synchronous must be restored to NORMAL (1) even after COMMIT error"
        );
    }

    #[tokio::test]
    async fn cancelled_concurrent_acquire_lease_still_releases_dropped_committed_lease() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("lease_ref_race.db");
        let writer = SqliteWriterHandle::spawn(&db_path, "sqlite://lease_ref_race.db").unwrap();

        // 1. Holder-1 acquires a real committed SQLite lease (`active = 1`).
        writer
            .acquire_lease(
                "sess-race".to_owned(),
                LeaseHolderKind::Cli,
                "holder-1".to_owned(),
                4242,
                60_000,
            )
            .await
            .expect("initial lease acquisition must succeed");

        // 2. Simulate a second concurrent `acquire_lease` for the exact same holder
        // that pre-reserved its local ref guard before enqueueing (or failed inside SQLite
        // before committing), while Holder-1's active lease drops/releases in between.
        let key: LeaseRefKey = (
            "sess-race".to_owned(),
            LeaseHolderKind::Cli.as_str().to_owned(),
            "holder-1".to_owned(),
            4242,
        );
        {
            writer.begin_pending_lease_ref(&key);
            let pending_guard = PendingAcquireRefGuard {
                writer: &writer,
                key: key.clone(),
                holder_kind: LeaseHolderKind::Cli,
                enqueued: false,
                committed: false,
            };

            // Holder-1 drops its active committed lease while `pending_guard` is still in flight.
            writer
                .release_lease_ref(
                    "sess-race".to_owned(),
                    LeaseHolderKind::Cli,
                    "holder-1".to_owned(),
                    4242,
                )
                .await
                .expect("releasing active lease ref must succeed");

            // Now the concurrent in-flight `acquire_lease` is cancelled before enqueueing!
            drop(pending_guard);
        }

        // Flush writer queue so any detached ReleaseLease completes.
        writer.barrier_sync().await.unwrap();

        // 3. Another holder (`holder-2`) must now be able to acquire `"sess-race"` immediately
        // without hitting `LeaseConflict` from a leaked `session_leases` row!
        writer
            .acquire_lease(
                "sess-race".to_owned(),
                LeaseHolderKind::Cli,
                "holder-2".to_owned(),
                9999,
                60_000,
            )
            .await
            .expect("cancelled concurrent acquire must not leak committed lease in SQLite");
    }
}
