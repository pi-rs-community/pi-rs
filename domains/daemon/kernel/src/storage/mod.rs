pub mod fs_guard;
pub mod log_writer;
pub mod schema;
#[cfg(test)]
mod tests;

use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rusqlite::{Connection, OpenFlags, Transaction, TransactionBehavior};

use crate::DaemonError;

pub use fs_guard::{PrivateDaemonDir, read_private_file_bounded};
pub use log_writer::{DaemonLogOptions, DaemonLogWriter, redact_sensitive_text};
pub use schema::SCHEMA_VERSION;
pub(crate) use schema::classify_sqlite_error;

#[derive(Debug)]
struct DaemonStoreInner {
    db_path: PathBuf,
    conn: Mutex<Connection>,
    immediate_tx_count: AtomicU64,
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

/// Thread-safe bundled SQLite WAL state store (`<agent_dir>/daemon/state.db`).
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

        let mut conn = Connection::open(&db_path).map_err(classify_sqlite_error)?;
        conn.busy_timeout(Duration::from_millis(5_000))
            .map_err(classify_sqlite_error)?;

        let journal_mode: String = conn
            .query_row("PRAGMA journal_mode = WAL;", [], |row| row.get(0))
            .map_err(classify_sqlite_error)?;
        if !journal_mode.eq_ignore_ascii_case("wal") {
            return Err(DaemonError::FatalStorage(format!(
                "SQLite WAL mode could not be enabled for {} (got {journal_mode})",
                db_path.display()
            )));
        }

        conn.execute_batch(
            "PRAGMA synchronous = NORMAL;
             PRAGMA wal_autocheckpoint = 1000;
             PRAGMA journal_size_limit = 5242880;
             PRAGMA foreign_keys = ON;",
        )
        .map_err(classify_sqlite_error)?;

        let quick_check: String = conn
            .query_row("PRAGMA quick_check;", [], |row| row.get(0))
            .map_err(classify_sqlite_error)?;
        if !quick_check.eq_ignore_ascii_case("ok") {
            return Err(DaemonError::FatalStorage(format!(
                "SQLite quick_check failed for {}: {quick_check}",
                db_path.display()
            )));
        }

        schema::initialize_or_migrate(&mut conn)?;

        dir.enforce_companion_file_permissions(&db_path, false)?;
        dir.enforce_companion_file_permissions(&wal_path, false)?;
        dir.enforce_companion_file_permissions(&shm_path, false)?;

        Ok(Self {
            inner: Arc::new(DaemonStoreInner {
                db_path,
                conn: Mutex::new(conn),
                immediate_tx_count: AtomicU64::new(0),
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

    /// Total number of `BEGIN IMMEDIATE` write transactions opened on this store handle.
    pub fn immediate_tx_count(&self) -> u64 {
        self.inner.immediate_tx_count.load(Ordering::Relaxed)
    }

    pub fn schema_version(&self) -> Result<i32, DaemonError> {
        self.with_conn(|conn| {
            conn.query_row("PRAGMA user_version;", [], |row| row.get(0))
                .map_err(classify_sqlite_error)
        })
    }

    pub(crate) fn with_conn<T>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T, DaemonError>,
    ) -> Result<T, DaemonError> {
        let mut guard = self
            .inner
            .conn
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
