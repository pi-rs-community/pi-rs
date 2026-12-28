//! SQLite WAL pragmas and DDL for `pi-session-sqlite`.

use pi_session_core::HistoryError;
use rusqlite::Connection;

pub(crate) fn sqlite_err(context: &str, error: rusqlite::Error) -> HistoryError {
    HistoryError::Storage(format!("{context}: {error}"))
}

/// Applies WAL, `synchronous = NORMAL`, `foreign_keys = ON`, `busy_timeout`,
/// and ensures all `pi-session-sqlite` tables and indexes exist.
pub fn init_writer_connection(conn: &Connection) -> Result<(), HistoryError> {
    conn.execute_batch(
        "
        PRAGMA journal_mode = WAL;
        PRAGMA synchronous = NORMAL;
        PRAGMA foreign_keys = ON;
        PRAGMA busy_timeout = 5000;
        PRAGMA temp_store = MEMORY;
        PRAGMA mmap_size = 67108864;

        CREATE TABLE IF NOT EXISTS sessions (
            session_id TEXT PRIMARY KEY,
            storage_key TEXT NOT NULL UNIQUE,
            workspace_bucket TEXT NOT NULL DEFAULT '',
            cwd TEXT,
            created_at_ms INTEGER NOT NULL,
            updated_at_ms INTEGER NOT NULL,
            source_format INTEGER NOT NULL,
            parent_session_id TEXT,
            isolated_parent_key TEXT,
            session_file TEXT,
            header_json TEXT NOT NULL,
            metadata_json TEXT,
            wire_fields_json TEXT
        );

        CREATE INDEX IF NOT EXISTS idx_sessions_bucket_updated
            ON sessions(workspace_bucket, updated_at_ms DESC);

        CREATE INDEX IF NOT EXISTS idx_sessions_top_updated
            ON sessions(
                updated_at_ms DESC,
                session_id ASC,
                storage_key,
                created_at_ms,
                source_format,
                parent_session_id,
                session_file,
                metadata_json,
                wire_fields_json
            )
            WHERE isolated_parent_key IS NULL;

        CREATE INDEX IF NOT EXISTS idx_sessions_parent
            ON sessions(parent_session_id);

        CREATE TABLE IF NOT EXISTS session_entries (
            session_id TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
            seq INTEGER NOT NULL,
            entry_id TEXT NOT NULL,
            parent_entry_id TEXT,
            lane TEXT,
            kind TEXT NOT NULL,
            timestamp_ms INTEGER NOT NULL,
            payload_json TEXT NOT NULL,
            PRIMARY KEY (session_id, seq)
        );

        CREATE INDEX IF NOT EXISTS idx_session_entries_entry_id
            ON session_entries(session_id, entry_id);

        CREATE TABLE IF NOT EXISTS session_lane_records (
            session_id TEXT NOT NULL REFERENCES sessions(session_id) ON DELETE CASCADE,
            seq INTEGER NOT NULL,
            record_id TEXT,
            lane TEXT,
            kind TEXT NOT NULL,
            timestamp_ms INTEGER,
            payload_json TEXT NOT NULL,
            PRIMARY KEY (session_id, seq)
        );

        CREATE TABLE IF NOT EXISTS session_leases (
            session_id TEXT PRIMARY KEY,
            holder_kind TEXT NOT NULL,
            holder_id TEXT NOT NULL,
            pid INTEGER NOT NULL,
            expires_at_ms INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS imported_jsonl_files (
            path TEXT PRIMARY KEY,
            mtime_ns INTEGER NOT NULL,
            size INTEGER NOT NULL,
            session_id TEXT NOT NULL DEFAULT ''
        );
        ",
    )
    .map_err(|err| sqlite_err("failed to initialize pi-session-sqlite schema", err))
}

/// Configures a read-only WAL connection (`SQLITE_OPEN_READ_ONLY`).
pub fn init_reader_connection(conn: &Connection) -> Result<(), HistoryError> {
    conn.execute_batch(
        "
        PRAGMA busy_timeout = 5000;
        PRAGMA query_only = ON;
        PRAGMA temp_store = MEMORY;
        PRAGMA mmap_size = 67108864;
        ",
    )
    .map_err(|err| sqlite_err("failed to initialize pi-session-sqlite reader", err))
}
