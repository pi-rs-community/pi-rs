//! SQLite WAL pragmas, `PRAGMA user_version = 2` schema migration, and DDL for
//! `pi-session-sqlite`.

use std::collections::HashSet;
use std::sync::Arc;

use pi_session_core::{
    HistoryError, SessionEntry, SessionFact, SessionMutation, decode_mutation_raw,
    extract_user_message_preview_text, normalize_session_title,
};
use rusqlite::{Connection, params};
use serde_json::value::RawValue;

use crate::sqlite::writer::exec_repair_misclassified_isolated;

pub const SQLITE_SCHEMA_USER_VERSION: i64 = 2;

const CREATE_COVERING_TOP_UPDATED_INDEX_SQL: &str = "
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
            wire_fields_json,
            title,
            first_user_message,
            message_count,
            size_bytes
        )
        WHERE isolated_parent_key IS NULL;
";

pub(crate) fn sqlite_err(context: &str, error: rusqlite::Error) -> HistoryError {
    HistoryError::Storage(format!("{context}: {error}"))
}

/// Applies WAL, `synchronous = NORMAL`, `foreign_keys = ON`, `busy_timeout`,
/// ensures all `pi-session-sqlite` tables and indexes exist, and runs the one-time
/// `PRAGMA user_version = 2` migration when opening a v0/v1 database.
pub fn init_writer_connection(conn: &Connection) -> Result<(), HistoryError> {
    init_writer_connection_with_prefix(conn, "sqlite://sessions.db")
}

/// Applies writer connection pragmas and runs the one-time `PRAGMA user_version = 2`
/// migration using `db_key_prefix` for any misclassified isolated session repair.
pub fn init_writer_connection_with_prefix(
    conn: &Connection,
    db_key_prefix: &str,
) -> Result<(), HistoryError> {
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
            wire_fields_json TEXT,
            title TEXT,
            first_user_message TEXT,
            message_count INTEGER NOT NULL DEFAULT 0,
            size_bytes INTEGER NOT NULL DEFAULT 0
        );

        CREATE INDEX IF NOT EXISTS idx_sessions_bucket_updated
            ON sessions(workspace_bucket, updated_at_ms DESC);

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
    .map_err(|err| sqlite_err("failed to initialize pi-session-sqlite schema", err))?;

    let user_version: i64 = conn
        .query_row("PRAGMA user_version;", [], |row| row.get(0))
        .map_err(|err| sqlite_err("failed to query PRAGMA user_version", err))?;

    if user_version < SQLITE_SCHEMA_USER_VERSION {
        migrate_to_v2(conn, db_key_prefix)?;
    } else {
        conn.execute_batch(CREATE_COVERING_TOP_UPDATED_INDEX_SQL)
            .map_err(|err| sqlite_err("failed to ensure idx_sessions_top_updated", err))?;
    }

    Ok(())
}

fn migrate_to_v2(conn: &Connection, db_key_prefix: &str) -> Result<(), HistoryError> {
    conn.execute_batch("BEGIN IMMEDIATE;")
        .map_err(|err| sqlite_err("failed to begin user_version = 2 migration", err))?;

    let result = (|| -> Result<(), HistoryError> {
        let existing_cols: HashSet<String> = {
            let mut stmt = conn
                .prepare("PRAGMA table_info(sessions);")
                .map_err(|err| sqlite_err("failed to inspect sessions table_info", err))?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(1))
                .map_err(|err| sqlite_err("failed to query sessions table_info", err))?;
            let mut set = HashSet::new();
            for row in rows {
                set.insert(
                    row.map_err(|err| sqlite_err("failed to decode sessions column name", err))?,
                );
            }
            set
        };

        for (col_name, col_ddl) in [
            ("title", "ALTER TABLE sessions ADD COLUMN title TEXT;"),
            (
                "first_user_message",
                "ALTER TABLE sessions ADD COLUMN first_user_message TEXT;",
            ),
            (
                "message_count",
                "ALTER TABLE sessions ADD COLUMN message_count INTEGER NOT NULL DEFAULT 0;",
            ),
            (
                "size_bytes",
                "ALTER TABLE sessions ADD COLUMN size_bytes INTEGER NOT NULL DEFAULT 0;",
            ),
        ] {
            if !existing_cols.contains(col_name) {
                conn.execute_batch(col_ddl).map_err(|err| {
                    sqlite_err(&format!("failed to add sessions.{col_name} column"), err)
                })?;
            }
        }

        conn.execute_batch("DROP INDEX IF EXISTS idx_sessions_top_updated;")
            .map_err(|err| sqlite_err("failed to drop legacy idx_sessions_top_updated", err))?;
        conn.execute_batch(CREATE_COVERING_TOP_UPDATED_INDEX_SQL)
            .map_err(|err| sqlite_err("failed to recreate v2 idx_sessions_top_updated", err))?;

        let _ = exec_repair_misclassified_isolated(conn, db_key_prefix)?;
        backfill_session_summaries_v2(conn)?;

        conn.execute_batch(&format!(
            "PRAGMA user_version = {SQLITE_SCHEMA_USER_VERSION};"
        ))
        .map_err(|err| sqlite_err("failed to set PRAGMA user_version = 2", err))?;
        Ok(())
    })();

    match result {
        Ok(()) => conn
            .execute_batch("COMMIT;")
            .map_err(|err| sqlite_err("failed to commit user_version = 2 migration", err)),
        Err(err) => {
            let _ = conn.execute_batch("ROLLBACK;");
            Err(err)
        }
    }
}

fn backfill_session_summaries_v2(conn: &Connection) -> Result<(), HistoryError> {
    let sessions: Vec<(String, usize)> = {
        let mut stmt = conn
            .prepare("SELECT session_id, header_json FROM sessions")
            .map_err(|err| sqlite_err("failed to prepare v2 summary backfill scan", err))?;
        let rows = stmt
            .query_map([], |row| {
                let sid: String = row.get(0)?;
                let header_json: String = row.get(1)?;
                Ok((sid, header_json.len()))
            })
            .map_err(|err| sqlite_err("failed to query sessions for v2 backfill", err))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(
                row.map_err(|err| sqlite_err("failed to decode session for v2 backfill", err))?,
            );
        }
        out
    };

    if sessions.is_empty() {
        return Ok(());
    }

    let mut mut_stmt = conn
        .prepare(
            "SELECT seq, payload_json FROM session_entries WHERE session_id = ?1
             UNION ALL
             SELECT seq, payload_json FROM session_lane_records WHERE session_id = ?1
             ORDER BY seq ASC",
        )
        .map_err(|err| sqlite_err("failed to prepare v2 backfill mutations query", err))?;
    let mut update_stmt = conn
        .prepare(
            "UPDATE sessions
             SET title = ?2,
                 first_user_message = ?3,
                 message_count = ?4,
                 size_bytes = ?5
             WHERE session_id = ?1",
        )
        .map_err(|err| sqlite_err("failed to prepare v2 backfill update", err))?;

    for (session_id, header_len) in sessions {
        let rows = mut_stmt
            .query_map(params![session_id], |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
            })
            .map_err(|err| sqlite_err("failed to read mutations during v2 backfill", err))?;

        let mut title: Option<String> = None;
        let mut first_user_message: Option<String> = None;
        let mut message_count = 0i64;
        let mut size_bytes = header_len as i64;

        for item in rows {
            let (_seq, payload_json) = item.map_err(|err| {
                sqlite_err("failed to decode mutation row during v2 backfill", err)
            })?;
            size_bytes = size_bytes.saturating_add(payload_json.len() as i64);
            let Ok(raw) = RawValue::from_string(payload_json) else {
                continue;
            };
            let Ok(decoded) = decode_mutation_raw(Arc::from(raw)) else {
                continue;
            };
            match decoded {
                SessionMutation::Entry { record, .. } => {
                    if let SessionEntry::Message(msg_entry) = record.entry.as_ref() {
                        message_count = message_count.saturating_add(1);
                        if first_user_message.is_none() {
                            first_user_message =
                                extract_user_message_preview_text(&msg_entry.message);
                        }
                    }
                }
                SessionMutation::Fact {
                    fact: SessionFact::Name { name },
                    ..
                } => {
                    title = normalize_session_title(name.as_deref());
                }
                _ => {}
            }
        }

        update_stmt
            .execute(params![
                session_id,
                title,
                first_user_message,
                message_count,
                size_bytes
            ])
            .map_err(|err| sqlite_err("failed to backfill v2 session summary row", err))?;
    }

    Ok(())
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
