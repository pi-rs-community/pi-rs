pub mod fs_guard;
pub mod log_writer;
pub mod schema;
#[cfg(test)]
mod tests;

use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rusqlite::{Connection, OpenFlags, Transaction, TransactionBehavior, params};
use tokio::sync::Notify;

use crate::DaemonError;

pub use fs_guard::{PrivateDaemonDir, read_private_file_bounded};
pub use log_writer::{DaemonLogOptions, DaemonLogWriter, redact_sensitive_text};
pub use schema::SCHEMA_VERSION;
pub(crate) use schema::classify_sqlite_error;

/// Fixed number of read-only SQLite WAL connections in [`DaemonStore`]'s reader pool.
pub const DAEMON_STORE_READER_POOL_SIZE: usize = 4;

/// Default retention window (14 days) for terminal daemon SQLite rows during daily GC.
pub const DEFAULT_RETENTION_MS: i64 = 14 * 24 * 60 * 60 * 1_000;

/// Summary of terminal rows deleted by [`DaemonStore::prune_terminal_rows`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StorePruneReport {
    pub inbox_events: usize,
    pub outbox_items: usize,
    pub inbox_dedupe: usize,
    pub pending_approvals: usize,
    pub approval_grants: usize,
    pub signal_card_handoffs: usize,
    pub remote_devices: usize,
}

impl StorePruneReport {
    pub const fn total_deleted(self) -> usize {
        self.inbox_events
            + self.outbox_items
            + self.inbox_dedupe
            + self.pending_approvals
            + self.approval_grants
            + self.signal_card_handoffs
            + self.remote_devices
    }
}

#[derive(Debug)]
struct DaemonStoreInner {
    db_path: PathBuf,
    writer: Mutex<Connection>,
    readers: Vec<Mutex<Connection>>,
    reader_cursor: AtomicUsize,
    immediate_tx_count: AtomicU64,
    query_count: AtomicU64,
    wake_notify: Arc<Notify>,
}

/// Read-only inspection summary of `<agent_dir>/daemon/state.db` without acquiring `daemon.lock`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DaemonStateDbInspection {
    pub db_path: PathBuf,
    pub exists: bool,
    pub quick_check: String,
    pub schema_version: i32,
    pub paired_owners: usize,
    pub paired_channels: Vec<String>,
}

/// Thread-safe bundled SQLite WAL state store (`<agent_dir>/daemon/state.db`) backed by a
/// 1-writer + 4-reader connection pool and a shared reactive [`Notify`] wakeup signal.
#[derive(Debug, Clone)]
pub struct DaemonStore {
    inner: Arc<DaemonStoreInner>,
}

impl DaemonStore {
    pub fn open(dir: &PrivateDaemonDir) -> Result<Self, DaemonError> {
        let db_path = dir.state_db_path();
        let wal_path = companion_path(&db_path, "-wal");
        let shm_path = companion_path(&db_path, "-shm");

        // Pre-create or validate `state.db` with `0600` permissions before SQLite opens it,
        // so SQLite inherits `0600` when creating `-wal` and `-shm` files.
        let precreated = dir.ensure_private_file(&db_path)?;
        drop(precreated);
        dir.enforce_companion_file_permissions(&wal_path, true)?;
        dir.enforce_companion_file_permissions(&shm_path, true)?;

        let mut writer = Connection::open(&db_path).map_err(classify_sqlite_error)?;
        writer
            .busy_timeout(Duration::from_millis(5_000))
            .map_err(classify_sqlite_error)?;

        let journal_mode: String = writer
            .query_row("PRAGMA journal_mode = WAL;", [], |row| row.get(0))
            .map_err(classify_sqlite_error)?;
        if !journal_mode.eq_ignore_ascii_case("wal") {
            return Err(DaemonError::FatalStorage(format!(
                "SQLite WAL mode could not be enabled for {} (got {journal_mode})",
                db_path.display()
            )));
        }

        writer
            .execute_batch(
                "PRAGMA synchronous = NORMAL;
                 PRAGMA wal_autocheckpoint = 1000;
                 PRAGMA journal_size_limit = 5242880;
                 PRAGMA foreign_keys = ON;",
            )
            .map_err(classify_sqlite_error)?;

        let quick_check: String = writer
            .query_row("PRAGMA quick_check;", [], |row| row.get(0))
            .map_err(classify_sqlite_error)?;
        if !quick_check.eq_ignore_ascii_case("ok") {
            return Err(DaemonError::FatalStorage(format!(
                "SQLite quick_check failed for {}: {quick_check}",
                db_path.display()
            )));
        }

        schema::initialize_or_migrate(&mut writer)?;

        // Open 4 dedicated read-only WAL connections so concurrent reads never block writes.
        let mut readers = Vec::with_capacity(DAEMON_STORE_READER_POOL_SIZE);
        for _ in 0..DAEMON_STORE_READER_POOL_SIZE {
            let reader = Connection::open_with_flags(
                &db_path,
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )
            .map_err(classify_sqlite_error)?;
            reader
                .busy_timeout(Duration::from_millis(5_000))
                .map_err(classify_sqlite_error)?;
            reader
                .execute_batch("PRAGMA query_only = ON;")
                .map_err(classify_sqlite_error)?;
            readers.push(Mutex::new(reader));
        }

        dir.enforce_companion_file_permissions(&db_path, false)?;
        dir.enforce_companion_file_permissions(&wal_path, false)?;
        dir.enforce_companion_file_permissions(&shm_path, false)?;

        Ok(Self {
            inner: Arc::new(DaemonStoreInner {
                db_path,
                writer: Mutex::new(writer),
                readers,
                reader_cursor: AtomicUsize::new(0),
                immediate_tx_count: AtomicU64::new(0),
                query_count: AtomicU64::new(0),
                wake_notify: Arc::new(Notify::new()),
            }),
        })
    }

    /// Inspects `<daemon_dir>/state.db` read-only (`SQLITE_OPEN_READ_ONLY`) without acquiring
    /// `daemon.lock` or creating/mutating any files on disk.
    pub fn inspect_readonly(daemon_dir: &Path) -> Result<DaemonStateDbInspection, DaemonError> {
        let db_path = daemon_dir.join("state.db");
        match std::fs::symlink_metadata(daemon_dir) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(DaemonError::InsecurePath(format!(
                        "daemon directory {} must not be a symlink",
                        daemon_dir.display()
                    )));
                }
                if !meta.is_dir() {
                    return Err(DaemonError::InsecurePath(format!(
                        "daemon path {} is not a directory",
                        daemon_dir.display()
                    )));
                }
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {
                return Ok(DaemonStateDbInspection {
                    db_path,
                    exists: false,
                    quick_check: String::new(),
                    schema_version: 0,
                    paired_owners: 0,
                    paired_channels: Vec::new(),
                });
            }
            Err(err) => return Err(DaemonError::Io(err)),
        }

        match std::fs::symlink_metadata(&db_path) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(DaemonError::InsecurePath(format!(
                        "daemon state file {} must not be a symlink",
                        db_path.display()
                    )));
                }
                if !meta.is_file() {
                    return Err(DaemonError::FatalStorage(format!(
                        "daemon state path {} is not a regular file",
                        db_path.display()
                    )));
                }
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {
                return Ok(DaemonStateDbInspection {
                    db_path,
                    exists: false,
                    quick_check: String::new(),
                    schema_version: 0,
                    paired_owners: 0,
                    paired_channels: Vec::new(),
                });
            }
            Err(err) => return Err(DaemonError::Io(err)),
        }

        for suffix in ["-wal", "-shm"] {
            let companion = companion_path(&db_path, suffix);
            match std::fs::symlink_metadata(&companion) {
                Ok(meta) => {
                    if meta.file_type().is_symlink() {
                        return Err(DaemonError::InsecurePath(format!(
                            "daemon state file {} must not be a symlink",
                            companion.display()
                        )));
                    }
                    if !meta.is_file() {
                        return Err(DaemonError::FatalStorage(format!(
                            "daemon state path {} is not a regular file",
                            companion.display()
                        )));
                    }
                }
                Err(err) if err.kind() == ErrorKind::NotFound => {}
                Err(err) => return Err(DaemonError::Io(err)),
            }
        }

        let conn = Connection::open_with_flags(
            &db_path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(classify_sqlite_error)?;
        conn.busy_timeout(Duration::from_millis(1_000))
            .map_err(classify_sqlite_error)?;

        let quick_check: String = conn
            .query_row("PRAGMA quick_check;", [], |row| row.get(0))
            .map_err(classify_sqlite_error)?;
        let schema_version: i32 = conn
            .query_row("PRAGMA user_version;", [], |row| row.get(0))
            .map_err(classify_sqlite_error)?;

        let has_pairings_table: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'owner_pairings');",
                [],
                |row| row.get::<_, i64>(0).map(|v| v != 0),
            )
            .map_err(classify_sqlite_error)?;

        let mut paired_channels = Vec::new();
        if has_pairings_table {
            let mut stmt = conn
                .prepare_cached("SELECT channel_id FROM owner_pairings ORDER BY channel_id ASC;")
                .map_err(classify_sqlite_error)?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(classify_sqlite_error)?;
            for row in rows {
                paired_channels.push(row.map_err(classify_sqlite_error)?);
            }
        }

        Ok(DaemonStateDbInspection {
            db_path,
            exists: true,
            quick_check,
            schema_version,
            paired_owners: paired_channels.len(),
            paired_channels,
        })
    }

    pub fn path(&self) -> &Path {
        &self.inner.db_path
    }

    /// Number of dedicated read-only WAL connections maintained in the reader pool.
    pub fn reader_pool_size(&self) -> usize {
        self.inner.readers.len()
    }

    /// Shared reactive wakeup handle triggered whenever inbox or outbox rows become actionable.
    pub fn wake_notify(&self) -> Arc<Notify> {
        Arc::clone(&self.inner.wake_notify)
    }

    /// Signals the scheduler loop to wake immediately.
    pub fn notify_wake(&self) {
        self.inner.wake_notify.notify_one();
    }

    /// Total number of `BEGIN IMMEDIATE` write transactions opened on this store handle.
    pub fn immediate_tx_count(&self) -> u64 {
        self.inner.immediate_tx_count.load(Ordering::Relaxed)
    }

    /// Total number of SQLite read and write operations executed on this store handle.
    pub fn query_count(&self) -> u64 {
        self.inner.query_count.load(Ordering::Relaxed)
    }

    /// Resets [`Self::query_count`] to `0` (useful for deterministic zero-idle-poll assertions).
    pub fn reset_query_count(&self) {
        self.inner.query_count.store(0, Ordering::Relaxed);
    }

    pub fn schema_version(&self) -> Result<i32, DaemonError> {
        self.with_read_conn(|conn| {
            conn.query_row("PRAGMA user_version;", [], |row| row.get(0))
                .map_err(classify_sqlite_error)
        })
    }

    /// Prunes expired/terminal rows older than `retention_ms` across inbox, outbox,
    /// dedupe, approval, handoff, and remote-device tables without touching active rows.
    pub fn prune_terminal_rows(
        &self,
        now_ms: i64,
        retention_ms: i64,
    ) -> Result<StorePruneReport, DaemonError> {
        let cutoff = now_ms.saturating_sub(retention_ms.max(0));
        self.with_immediate_tx(|tx| {
            let inbox_events = tx
                .execute(
                    "DELETE FROM inbox_events
                     WHERE status = 'completed'
                       AND completed_at_ms IS NOT NULL
                       AND completed_at_ms < ?1",
                    params![cutoff],
                )
                .map_err(classify_sqlite_error)?;
            let outbox_items = tx
                .execute(
                    "DELETE FROM outbox_items
                     WHERE status IN ('delivered', 'merged', 'local_retained', 'dead_letter')
                       AND updated_at_ms < ?1",
                    params![cutoff],
                )
                .map_err(classify_sqlite_error)?;
            let inbox_dedupe = tx
                .execute(
                    "DELETE FROM inbox_dedupe WHERE expires_at_ms <= ?1",
                    params![now_ms],
                )
                .map_err(classify_sqlite_error)?;
            let pending_approvals = tx
                .execute(
                    "DELETE FROM pending_approvals
                     WHERE status != 'pending'
                       AND COALESCE(resolved_at_ms, expires_at_ms) < ?1",
                    params![cutoff],
                )
                .map_err(classify_sqlite_error)?;
            let approval_grants = tx
                .execute(
                    "DELETE FROM approval_grants
                     WHERE (consumed_at_ms IS NOT NULL AND consumed_at_ms < ?1)
                        OR expires_at_ms < ?1",
                    params![cutoff],
                )
                .map_err(classify_sqlite_error)?;
            let signal_card_handoffs = tx
                .execute(
                    "DELETE FROM signal_card_handoffs
                     WHERE consumed_at_ms IS NOT NULL AND consumed_at_ms < ?1",
                    params![cutoff],
                )
                .map_err(classify_sqlite_error)?;
            let remote_devices = tx
                .execute(
                    "DELETE FROM remote_devices
                     WHERE (revoked_at_ms IS NOT NULL AND revoked_at_ms < ?1)
                        OR expires_at_ms < ?1",
                    params![cutoff],
                )
                .map_err(classify_sqlite_error)?;
            Ok(StorePruneReport {
                inbox_events,
                outbox_items,
                inbox_dedupe,
                pending_approvals,
                approval_grants,
                signal_card_handoffs,
                remote_devices,
            })
        })
    }

    /// Executes a read-only query against the round-robin 4-reader WAL pool.
    pub(crate) fn with_read_conn<T>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T, DaemonError>,
    ) -> Result<T, DaemonError> {
        self.inner.query_count.fetch_add(1, Ordering::Relaxed);
        let idx = self.inner.reader_cursor.fetch_add(1, Ordering::Relaxed)
            % self.inner.readers.len().max(1);
        let guard = self.inner.readers[idx]
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f(&guard)
    }

    pub(crate) fn with_conn<T>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T, DaemonError>,
    ) -> Result<T, DaemonError> {
        self.inner.query_count.fetch_add(1, Ordering::Relaxed);
        let mut guard = self
            .inner
            .writer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f(&mut guard)
    }

    pub(crate) fn with_immediate_tx<T>(
        &self,
        f: impl FnOnce(&Transaction<'_>) -> Result<T, DaemonError>,
    ) -> Result<T, DaemonError> {
        self.inner
            .immediate_tx_count
            .fetch_add(1, Ordering::Relaxed);
        self.with_conn(|conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(classify_sqlite_error)?;
            let outcome = f(&tx)?;
            tx.commit().map_err(classify_sqlite_error)?;
            Ok(outcome)
        })
    }
}

fn companion_path(db_path: &Path, suffix: &str) -> PathBuf {
    let mut os = db_path.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}
