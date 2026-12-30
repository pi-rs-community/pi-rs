//! Dedicated group-commit SQLite writer thread coalescing concurrent `Buffered` and
//! `Durable` session mutations into single `BEGIN IMMEDIATE ... COMMIT` WAL batches.

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, mpsc};

use parking_lot::Mutex;
use pi_core::time::unix_timestamp_ms;
use pi_session_core::{
    HistoryError, SESSION_SCHEMA_VERSION, SessionEntry, SessionFact, SessionHeader,
    SessionMutation, SessionRecord, validate_header, validate_session_id,
};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use tokio::sync::oneshot;

use crate::sqlite::leases::{LeaseHolderKind, SessionLeaseInfo};
use crate::sqlite::schema::{init_writer_connection, sqlite_err};

const MAX_GROUP_COMMIT_BATCH: usize = 64;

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
        mutations: Vec<EncodedMutation>,
        updated_at_ms: i64,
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
        reply: Reply<bool>,
    },
    PromoteIsolated {
        session_id: String,
        new_storage_key: String,
        updated_at_ms: i64,
        reply: Reply<bool>,
    },
    RepairMisclassifiedIsolated {
        db_key_prefix: String,
        reply: Reply<usize>,
    },
    BarrierSync {
        reply: Reply<()>,
    },
}

type LeaseRefKey = (String, String, String, u32);

#[derive(Debug)]
pub struct SqliteWriterHandle {
    tx: mpsc::Sender<WriteCommand>,
    local_lease_refs: Mutex<HashMap<LeaseRefKey, usize>>,
}

impl SqliteWriterHandle {
    pub(crate) fn spawn(db_path: &Path) -> Result<Self, HistoryError> {
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn = Connection::open_with_flags(db_path, flags)
            .map_err(|err| sqlite_err("failed to open SQLite writer connection", err))?;
        init_writer_connection(&conn)?;

        let (tx, rx) = mpsc::channel::<WriteCommand>();
        let (init_tx, init_rx) = mpsc::sync_channel::<Result<(), HistoryError>>(1);
        let db_path_owned = db_path.to_path_buf();
        drop(conn);

        std::thread::Builder::new()
            .name("pi-sqlite-writer".into())
            .spawn(move || {
                let conn = match Connection::open_with_flags(&db_path_owned, flags)
                    .map_err(|err| {
                        sqlite_err("failed to open writer thread SQLite connection", err)
                    })
                    .and_then(|conn| {
                        init_writer_connection(&conn)?;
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
                run_writer_loop(conn, rx);
            })
            .map_err(|err| {
                HistoryError::Storage(format!("failed to spawn pi-sqlite-writer thread: {err}"))
            })?;

        init_rx.recv().map_err(|err| {
            HistoryError::Storage(format!("pi-sqlite-writer startup channel closed: {err}"))
        })??;

        Ok(Self {
            tx,
            local_lease_refs: Mutex::new(HashMap::new()),
        })
    }

    pub(crate) async fn insert_session(
        &self,
        insert: PreparedSessionInsert,
        replace_if_newer: bool,
    ) -> Result<bool, HistoryError> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(WriteCommand::InsertSession {
                insert: Box::new(insert),
                replace_if_newer,
                reply: Reply::Async(tx),
            })
            .map_err(|_| writer_closed_err())?;
        rx.await.map_err(|_| writer_closed_err())?
    }

    pub(crate) async fn append_mutations(
        &self,
        storage_key: String,
        mutations: Vec<EncodedMutation>,
        updated_at_ms: i64,
    ) -> Result<(), HistoryError> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(WriteCommand::AppendMutations {
                storage_key,
                mutations,
                updated_at_ms,
                reply: Reply::Async(tx),
            })
            .map_err(|_| writer_closed_err())?;
        rx.await.map_err(|_| writer_closed_err())?
    }

    pub(crate) async fn delete_session(
        &self,
        locator_key_or_id: String,
    ) -> Result<bool, HistoryError> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(WriteCommand::DeleteSession {
                locator_key_or_id: locator_key_or_id.clone(),
                reply: Reply::Async(tx),
            })
            .map_err(|_| writer_closed_err())?;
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
        self.tx
            .send(WriteCommand::DeleteSession {
                locator_key_or_id: locator_key_or_id.clone(),
                reply: Reply::Sync(tx),
            })
            .map_err(|_| writer_closed_err())?;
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
        self.tx
            .send(WriteCommand::ImportLegacyBatch {
                items,
                reply: Reply::Sync(tx),
            })
            .map_err(|_| writer_closed_err())?;
        rx.recv().map_err(|_| writer_closed_err())?
    }

    pub(crate) fn acquire_lease_sync(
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
        let (tx, rx) = mpsc::sync_channel(1);
        self.tx
            .send(WriteCommand::AcquireLease {
                session_id,
                holder_kind,
                holder_id,
                pid,
                ttl_ms,
                reply: Reply::Sync(tx),
            })
            .map_err(|_| writer_closed_err())?;
        let info = rx.recv().map_err(|_| writer_closed_err())??;
        *self.local_lease_refs.lock().entry(key).or_insert(0) += 1;
        Ok(info)
    }

    pub(crate) fn renew_lease_sync(
        &self,
        session_id: String,
        holder_kind: LeaseHolderKind,
        holder_id: String,
        pid: u32,
        ttl_ms: i64,
    ) -> Result<i64, HistoryError> {
        let (tx, rx) = mpsc::sync_channel(1);
        self.tx
            .send(WriteCommand::RenewLease {
                session_id,
                holder_kind,
                holder_id,
                pid,
                ttl_ms,
                reply: Reply::Sync(tx),
            })
            .map_err(|_| writer_closed_err())?;
        rx.recv().map_err(|_| writer_closed_err())?
    }

    pub(crate) fn release_lease_ref_sync(
        &self,
        session_id: String,
        holder_kind: LeaseHolderKind,
        holder_id: String,
        pid: u32,
    ) -> Result<bool, HistoryError> {
        let key: LeaseRefKey = (
            session_id.clone(),
            holder_kind.as_str().to_owned(),
            holder_id.clone(),
            pid,
        );
        {
            let mut refs = self.local_lease_refs.lock();
            if let Some(count) = refs.get_mut(&key) {
                if *count > 1 {
                    *count -= 1;
                    return Ok(true);
                }
                refs.remove(&key);
            }
        }
        let (tx, rx) = mpsc::sync_channel(1);
        self.tx
            .send(WriteCommand::ReleaseLease {
                session_id,
                holder_kind,
                holder_id,
                pid,
                reply: Reply::Sync(tx),
            })
            .map_err(|_| writer_closed_err())?;
        rx.recv().map_err(|_| writer_closed_err())?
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
        self.tx
            .send(WriteCommand::PromoteIsolated {
                session_id,
                new_storage_key,
                updated_at_ms,
                reply: Reply::Async(tx),
            })
            .map_err(|_| writer_closed_err())?;
        rx.await.map_err(|_| writer_closed_err())?
    }

    pub(crate) fn repair_misclassified_isolated_sync(
        &self,
        db_key_prefix: String,
    ) -> Result<usize, HistoryError> {
        let (tx, rx) = mpsc::sync_channel(1);
        self.tx
            .send(WriteCommand::RepairMisclassifiedIsolated {
                db_key_prefix,
                reply: Reply::Sync(tx),
            })
            .map_err(|_| writer_closed_err())?;
        rx.recv().map_err(|_| writer_closed_err())?
    }

    pub(crate) async fn barrier_sync(&self) -> Result<(), HistoryError> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(WriteCommand::BarrierSync {
                reply: Reply::Async(tx),
            })
            .map_err(|_| writer_closed_err())?;
        rx.await.map_err(|_| writer_closed_err())?
    }
}

fn writer_closed_err() -> HistoryError {
    HistoryError::Storage("pi-sqlite-writer thread has shut down".into())
}

fn run_writer_loop(mut conn: Connection, rx: mpsc::Receiver<WriteCommand>) {
    let mut batch = Vec::with_capacity(MAX_GROUP_COMMIT_BATCH);
    while let Ok(first) = rx.recv() {
        batch.push(first);
        while batch.len() < MAX_GROUP_COMMIT_BATCH {
            match rx.try_recv() {
                Ok(next) => batch.push(next),
                Err(_) => break,
            }
        }
        execute_group_commit_batch(&mut conn, &mut batch);
    }
}

type DeferredReply = Box<dyn FnOnce(Result<(), HistoryError>)>;

fn execute_group_commit_batch(conn: &mut Connection, batch: &mut Vec<WriteCommand>) {
    let tx_res = conn.execute_batch("BEGIN IMMEDIATE;");
    if let Err(err) = tx_res {
        let message = format!("failed to begin SQLite group-commit transaction: {err}");
        for cmd in batch.drain(..) {
            fail_command(cmd, HistoryError::Storage(message.clone()));
        }
        return;
    }

    let mut deferred_replies: Vec<DeferredReply> = Vec::with_capacity(batch.len());

    for (idx, cmd) in batch.drain(..).enumerate() {
        let sp = format!("sp_{idx}");
        if let Err(err) = conn.execute_batch(&format!("SAVEPOINT {sp};")) {
            fail_command(cmd, sqlite_err("failed to open savepoint", err));
            continue;
        }
        match execute_single_command(conn, cmd) {
            CommandOutcome::Ok(send_ok) => {
                if let Err(err) = conn.execute_batch(&format!("RELEASE SAVEPOINT {sp};")) {
                    send_ok(Err(sqlite_err("failed to release savepoint", err)));
                } else {
                    deferred_replies.push(send_ok);
                }
            }
            CommandOutcome::Err(send_err) => {
                let _ = conn.execute_batch(&format!(
                    "ROLLBACK TO SAVEPOINT {sp}; RELEASE SAVEPOINT {sp};"
                ));
                send_err();
            }
        }
    }

    match conn.execute_batch("COMMIT;") {
        Ok(()) => {
            for reply in deferred_replies {
                reply(Ok(()));
            }
        }
        Err(err) => {
            let _ = conn.execute_batch("ROLLBACK;");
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
        WriteCommand::ReleaseLease { reply, .. } => reply.send(Err(err)),
        WriteCommand::PromoteIsolated { reply, .. } => reply.send(Err(err)),
        WriteCommand::RepairMisclassifiedIsolated { reply, .. } => reply.send(Err(err)),
        WriteCommand::BarrierSync { reply } => reply.send(Err(err)),
    }
}

fn execute_single_command(conn: &Connection, cmd: WriteCommand) -> CommandOutcome {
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
            mutations,
            updated_at_ms,
            reply,
        } => match exec_append_mutations(conn, &storage_key, &mutations, updated_at_ms) {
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
        } => match exec_acquire_lease(conn, session_id, holder_kind, holder_id, pid, ttl_ms) {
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
            reply,
        } => match exec_release_lease(conn, &session_id, &holder_kind, &holder_id, pid) {
            Ok(released) => ok_reply(reply, released),
            Err(err) => err_reply(reply, err),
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
        WriteCommand::RepairMisclassifiedIsolated {
            db_key_prefix,
            reply,
        } => match exec_repair_misclassified_isolated(conn, &db_key_prefix) {
            Ok(count) => ok_reply(reply, count),
            Err(err) => err_reply(reply, err),
        },
        WriteCommand::BarrierSync { reply } => ok_reply(reply, ()),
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
                    header_json, metadata_json, wire_fields_json
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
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
        ])
        .map_err(|err| sqlite_err("failed to insert session row", err))?;
    }

    exec_insert_encoded_mutations(conn, &insert.session_id, &insert.mutations)?;
    Ok(true)
}

fn exec_append_mutations(
    conn: &Connection,
    storage_key: &str,
    mutations: &[EncodedMutation],
    updated_at_ms: i64,
) -> Result<(), HistoryError> {
    let session_id: Option<String> = {
        let mut stmt = conn
            .prepare_cached("SELECT session_id FROM sessions WHERE storage_key = ?1")
            .map_err(|err| sqlite_err("failed to prepare session lookup for append", err))?;
        stmt.query_row(params![storage_key], |row| row.get(0))
            .optional()
            .map_err(|err| sqlite_err("failed to query session for append", err))?
    };
    let Some(session_id) = session_id else {
        return Err(HistoryError::NotFound(storage_key.to_owned()));
    };

    exec_insert_encoded_mutations(conn, &session_id, mutations)?;

    let mut update_stmt = conn
        .prepare_cached(
            "UPDATE sessions SET updated_at_ms = MAX(updated_at_ms, ?2) WHERE session_id = ?1",
        )
        .map_err(|err| sqlite_err("failed to prepare session timestamp update", err))?;
    update_stmt
        .execute(params![session_id, updated_at_ms])
        .map_err(|err| sqlite_err("failed to update session timestamp", err))?;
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
                 updated_at_ms = MAX(updated_at_ms, ?5)
             WHERE session_id = ?1",
            params![
                session_id,
                new_storage_key,
                updated_header_json,
                updated_metadata_json,
                updated_at_ms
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

fn exec_repair_misclassified_isolated(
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
            .map_err(|err| sqlite_err("failed to query misclassified imported isolated rows", err))?;
        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, Option<String>>(3)?,
                ))
            })
            .map_err(|err| sqlite_err("failed to scan misclassified imported isolated rows", err))?;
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
    let encoded_mutations = encode_mutations_for_sqlite(mutations)?;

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
        mutations: encoded_mutations,
    })
}

pub(crate) fn encode_mutations_for_sqlite(
    mutations: &[SessionMutation],
) -> Result<Vec<EncodedMutation>, HistoryError> {
    let mut out = Vec::with_capacity(mutations.len());
    for mutation in mutations {
        match mutation {
            SessionMutation::Entry { lane, record } => {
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
                let payload_json = serde_json::to_string(mutation).map_err(|err| {
                    HistoryError::InvalidPayload(format!(
                        "failed to serialize session mutation: {err}"
                    ))
                })?;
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
    Ok(out)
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
