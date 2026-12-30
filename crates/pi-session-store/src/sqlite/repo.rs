//! `SqliteSessionRepo` and `SqliteJournal` implementing `pi_session_core` storage ports
//! backed by a dedicated group-commit SQLite WAL writer thread and 4 read-only WAL readers.

use std::collections::{BTreeMap, HashMap};
use std::ffi::OsStr;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use crate::jsonl::{JsonlSessionRepo, comparable_path, open_jsonl_journal};
use async_trait::async_trait;
use parking_lot::Mutex;
use pi_core::time::unix_timestamp_ms;
use pi_session_core::{
    AgentMessage, CommitDurability, HistoryError, LoadedSessionJournal, OpenedJournal,
    PreparedFork, SessionDocument, SessionEntry, SessionHeader, SessionJournal, SessionLocation,
    SessionMutation, SessionRecord, SessionRepository, SessionState, SessionSummary, StagedJournal,
    decode_header_line, decode_jsonl_bytes, decode_mutation_raw, encode_session_jsonl,
    validate_header, validate_session_id,
};
use rusqlite::types::ValueRef;
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde_json::value::RawValue;

use crate::sqlite::leases::{ExpectedLease, LeaseHolderKind, SessionLease, SessionLeaseInfo};
use crate::sqlite::migrate_jsonl::{sync_legacy_jsonl_tree, sync_single_jsonl_file};
use crate::sqlite::schema::{init_reader_connection, sqlite_err};
use crate::sqlite::writer::{
    SqliteWriterHandle, encode_mutations_for_sqlite, has_in_flight_detached_release,
    prepare_session_insert,
};

const READER_POOL_SIZE: usize = 4;
const DEFAULT_LEASE_TTL_MS: i64 = 60_000;

#[derive(Debug, Clone)]
struct DefaultLeaseOwner {
    holder_kind: LeaseHolderKind,
    holder_id: String,
    pid: u32,
    ttl_ms: i64,
}

pub struct SqliteSessionRepo {
    weak_self: Weak<Self>,
    db_path: PathBuf,
    db_key_prefix: String,
    legacy_jsonl_root: Option<PathBuf>,
    last_legacy_tree_hash: AtomicU64,
    lease_owner: DefaultLeaseOwner,
    writer: Arc<SqliteWriterHandle>,
    readers: [Mutex<Connection>; READER_POOL_SIZE],
    next_reader: AtomicUsize,
}

impl std::fmt::Debug for SqliteSessionRepo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteSessionRepo")
            .field("db_path", &self.db_path)
            .field("legacy_jsonl_root", &self.legacy_jsonl_root)
            .finish()
    }
}

impl SqliteSessionRepo {
    /// Opens (or initializes) a WAL-backed `sessions.db` store with 1 dedicated group-commit
    /// writer thread + 4 `SQLITE_OPEN_READ_ONLY` WAL reader connections, performing lazy
    /// one-time migration of any unimported `.jsonl` sessions under `legacy_jsonl_root`.
    pub fn open(
        db_path: impl AsRef<Path>,
        legacy_jsonl_root: Option<&Path>,
    ) -> Result<Arc<Self>, HistoryError> {
        Self::open_with_lease_owner(
            db_path,
            legacy_jsonl_root,
            LeaseHolderKind::Cli,
            "cli",
            DEFAULT_LEASE_TTL_MS,
        )
    }

    /// Opens `sessions.db` with an explicit default lease holder identity enforced on every
    /// writable [`SqliteJournal`] handle (`open`, `materialize`, `fork`, `import`).
    pub fn open_with_lease_owner(
        db_path: impl AsRef<Path>,
        legacy_jsonl_root: Option<&Path>,
        holder_kind: LeaseHolderKind,
        holder_id: impl Into<String>,
        ttl_ms: i64,
    ) -> Result<Arc<Self>, HistoryError> {
        let raw_db_path = db_path.as_ref();
        if let Some(parent) = raw_db_path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let canonical_db_path = comparable_path(raw_db_path);
        let db_key_prefix = format!("sqlite://{}", canonical_db_path.display());
        let writer = Arc::new(SqliteWriterHandle::spawn(
            &canonical_db_path,
            &db_key_prefix,
        )?);

        let reader_flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let open_reader = || -> Result<Mutex<Connection>, HistoryError> {
            let conn = Connection::open_with_flags(&canonical_db_path, reader_flags)
                .map_err(|err| sqlite_err("failed to open SQLite WAL reader connection", err))?;
            init_reader_connection(&conn)?;
            Ok(Mutex::new(conn))
        };
        let readers = [
            open_reader()?,
            open_reader()?,
            open_reader()?,
            open_reader()?,
        ];

        let last_legacy_tree_hash = AtomicU64::new(0);
        let legacy_jsonl_root = legacy_jsonl_root.map(comparable_path);
        if let Some(ref root) = legacy_jsonl_root {
            sync_legacy_jsonl_tree(
                root,
                &db_key_prefix,
                |f| {
                    let reader_guard = readers[0].lock();
                    f(&reader_guard)
                },
                &writer,
                &last_legacy_tree_hash,
            )?;
        }

        let lease_owner = DefaultLeaseOwner {
            holder_kind,
            holder_id: holder_id.into(),
            pid: std::process::id(),
            ttl_ms: ttl_ms.max(1),
        };

        Ok(Arc::new_cyclic(|weak| Self {
            weak_self: weak.clone(),
            db_path: canonical_db_path,
            db_key_prefix,
            legacy_jsonl_root,
            last_legacy_tree_hash,
            lease_owner,
            writer,
            readers,
            next_reader: AtomicUsize::new(0),
        }))
    }

    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    pub fn storage_key_for(&self, session_id: &str) -> String {
        format!("{}/{session_id}", self.db_key_prefix)
    }

    pub fn lease_owner_identity(&self) -> (&LeaseHolderKind, &str, u32) {
        (
            &self.lease_owner.holder_kind,
            &self.lease_owner.holder_id,
            self.lease_owner.pid,
        )
    }

    pub fn active_lease(&self, session_id: &str) -> Result<Option<SessionLeaseInfo>, HistoryError> {
        self.inspect_lease(session_id)
    }

    pub async fn flush(&self) -> Result<(), HistoryError> {
        self.writer.barrier_sync().await
    }

    pub fn deferred_isolated_journal(
        &self,
        parent_session_id: &str,
        session_id: &str,
    ) -> Box<dyn SessionJournal> {
        let parent_key = self.resolve_sqlite_key(parent_session_id);
        let child_key = Self::isolated_storage_key(&parent_key, session_id);
        Box::new(SqliteJournal::deferred(
            self.clone_arc(),
            child_key,
            Some(parent_key),
        ))
    }

    pub async fn list_isolated_children(
        &self,
        parent_session_id: &str,
    ) -> Result<Vec<SessionSummary>, HistoryError> {
        let parent_key = self.resolve_sqlite_key(parent_session_id);
        let parent_id = parent_session_id.to_owned();
        self.run_blocking(move |repo| {
            repo.with_reader(|conn| {
                let mut stmt = conn
                    .prepare_cached(
                        "SELECT session_id, storage_key, created_at_ms, updated_at_ms,
                                source_format, parent_session_id, session_file,
                                metadata_json, wire_fields_json,
                                title, first_user_message, message_count, size_bytes
                         FROM sessions
                         WHERE isolated_parent_key = ?1
                            OR (parent_session_id = ?2 AND isolated_parent_key IS NOT NULL)
                         ORDER BY updated_at_ms DESC, session_id ASC",
                    )
                    .map_err(|err| sqlite_err("failed to prepare isolated children query", err))?;
                let mut rows = stmt
                    .query(params![parent_key, parent_id])
                    .map_err(|err| sqlite_err("failed to execute isolated children query", err))?;
                let mut summaries = Vec::new();
                while let Some(row) = rows
                    .next()
                    .map_err(|err| sqlite_err("failed to step isolated children row", err))?
                {
                    summaries.push(decode_summary_row_fast(row)?);
                }
                Ok(summaries)
            })
        })
        .await
    }

    pub async fn find_by_id_including_isolated(
        &self,
        session_id: &str,
    ) -> Result<Option<(SessionSummary, Option<String>)>, HistoryError> {
        let sid = session_id.to_owned();
        self.run_blocking(move |repo| {
            let query_once = || {
                repo.with_reader(|conn| {
                    let mut stmt = conn
                        .prepare_cached(
                            "SELECT session_id, storage_key, created_at_ms, updated_at_ms,
                                    source_format, parent_session_id, session_file,
                                    metadata_json, wire_fields_json,
                                    title, first_user_message, message_count, size_bytes,
                                    isolated_parent_key
                             FROM sessions
                             WHERE session_id = ?1
                             ORDER BY updated_at_ms DESC
                             LIMIT 1",
                        )
                        .map_err(|err| sqlite_err("failed to prepare find_by_id_any", err))?;
                    let mut rows = stmt
                        .query(params![sid])
                        .map_err(|err| sqlite_err("failed to query find_by_id_any", err))?;
                    match rows
                        .next()
                        .map_err(|err| sqlite_err("failed to step find_by_id_any", err))?
                    {
                        Some(row) => {
                            let summary = decode_summary_row_fast(row)?;
                            let isolated_parent: Option<String> = row
                                .get(13)
                                .map_err(|err| sqlite_err("isolated_parent_key", err))?;
                            Ok(Some((summary, isolated_parent)))
                        }
                        None => Ok(None),
                    }
                })
            };
            if let Some(found) = query_once()? {
                return Ok(Some(found));
            }
            repo.sync_legacy_if_configured()?;
            query_once()
        })
        .await
    }

    pub async fn promote_isolated(&self, session_id: &str) -> Result<bool, HistoryError> {
        let new_storage_key = self.storage_key_for(session_id);
        let now = unix_timestamp_ms();
        self.writer
            .promote_isolated(session_id.to_owned(), new_storage_key, now)
            .await
    }

    /// Materializes an unpersisted header directly as a top-level main session (used when
    /// promoting an empty deferred SQLite sidecar before its first turn).
    pub async fn insert_header_as_main(&self, header: &SessionHeader) -> Result<(), HistoryError> {
        let mut promoted_header = header.clone();
        let mut meta_val: serde_json::Value = promoted_header
            .metadata
            .as_deref()
            .and_then(|raw| serde_json::from_str(raw.get()).ok())
            .unwrap_or_else(|| serde_json::Value::Object(Default::default()));
        if let Some(obj) = meta_val.as_object_mut() {
            obj.insert(
                "pi-rs.session-kind".to_owned(),
                serde_json::Value::String("main".to_owned()),
            );
            if let Ok(raw) = RawValue::from_string(meta_val.to_string()) {
                promoted_header.metadata = Some(Arc::from(raw));
            }
        }
        let storage_key = self.storage_key_for(&promoted_header.id);
        let now = unix_timestamp_ms();
        let insert = prepare_session_insert(&promoted_header, storage_key, None, None, now, &[])?;
        self.writer.insert_session(insert, true).await?;
        Ok(())
    }

    pub fn isolated_storage_key(parent_key: &str, child_session_id: &str) -> String {
        format!("{parent_key}/isolated/{child_session_id}")
    }

    fn with_reader<T>(
        &self,
        f: impl FnOnce(&Connection) -> Result<T, HistoryError>,
    ) -> Result<T, HistoryError> {
        let idx = self.next_reader.fetch_add(1, Ordering::Relaxed) % READER_POOL_SIZE;
        let guard = self.readers[idx].lock();
        f(&guard)
    }

    async fn run_blocking<T, F>(&self, f: F) -> Result<T, HistoryError>
    where
        T: Send + 'static,
        F: FnOnce(&Self) -> Result<T, HistoryError> + Send + 'static,
    {
        let repo = self.clone_arc();
        tokio::task::spawn_blocking(move || f(&repo))
            .await
            .map_err(|err| HistoryError::Storage(format!("SQLite blocking task failed: {err}")))?
    }

    fn sync_legacy_if_configured(&self) -> Result<(), HistoryError> {
        if let Some(ref root) = self.legacy_jsonl_root {
            sync_legacy_jsonl_tree(
                root,
                &self.db_key_prefix,
                |f| self.with_reader(f),
                &self.writer,
                &self.last_legacy_tree_hash,
            )?;
        }
        Ok(())
    }

    /// Synchronously imports or refreshes a single `.jsonl` session file into `sessions.db`.
    pub fn sync_jsonl_file(&self, path: &Path) -> Result<bool, HistoryError> {
        sync_single_jsonl_file(path, &self.db_key_prefix, &self.writer)
    }

    async fn acquire_default_lease(&self, session_id: &str) -> Result<SessionLease, HistoryError> {
        self.acquire_lease_with_pid_async(
            session_id,
            self.lease_owner.holder_kind.clone(),
            &self.lease_owner.holder_id,
            self.lease_owner.pid,
            self.lease_owner.ttl_ms,
        )
        .await
    }

    fn ensure_not_leased_by_other(&self, session_id: &str) -> Result<(), HistoryError> {
        if let Some(active) = self.inspect_lease(session_id)?
            && !(active.holder_kind == self.lease_owner.holder_kind
                && active.holder_id == self.lease_owner.holder_id
                && active.pid == self.lease_owner.pid)
        {
            return Err(HistoryError::Storage(format!(
                "session {session_id} is currently leased by {}:{} (pid {}) until {}",
                active.holder_kind.as_str(),
                active.holder_id,
                active.pid,
                active.expires_at_ms
            )));
        }
        Ok(())
    }

    fn resolve_sqlite_key(&self, locator: &str) -> String {
        if locator.starts_with("sqlite://") {
            locator.to_owned()
        } else {
            self.storage_key_for(locator)
        }
    }

    /// Asynchronously acquires a durable cross-process lease in `session_leases` using
    /// `std::process::id()` without blocking Tokio worker threads.
    pub async fn acquire_lease_async(
        &self,
        session_id: &str,
        holder_kind: LeaseHolderKind,
        holder_id: &str,
        ttl_ms: i64,
    ) -> Result<SessionLease, HistoryError> {
        self.acquire_lease_with_pid_async(
            session_id,
            holder_kind,
            holder_id,
            std::process::id(),
            ttl_ms,
        )
        .await
    }

    /// Asynchronously acquires a durable cross-process lease in `session_leases` with an
    /// explicit PID without blocking Tokio worker threads.
    pub async fn acquire_lease_with_pid_async(
        &self,
        session_id: &str,
        holder_kind: LeaseHolderKind,
        holder_id: &str,
        pid: u32,
        ttl_ms: i64,
    ) -> Result<SessionLease, HistoryError> {
        let info = self
            .writer
            .acquire_lease_async(
                session_id.to_owned(),
                holder_kind,
                holder_id.to_owned(),
                pid,
                ttl_ms,
            )
            .await?;
        Ok(SessionLease::new(info, Arc::clone(&self.writer)))
    }

    /// Acquires a durable cross-process lease in `session_leases` using `std::process::id()`.
    pub fn acquire_lease(
        &self,
        session_id: &str,
        holder_kind: LeaseHolderKind,
        holder_id: &str,
        ttl_ms: i64,
    ) -> Result<SessionLease, HistoryError> {
        self.acquire_lease_with_pid(
            session_id,
            holder_kind,
            holder_id,
            std::process::id(),
            ttl_ms,
        )
    }

    /// Acquires a durable cross-process lease in `session_leases` with an explicit PID.
    pub fn acquire_lease_with_pid(
        &self,
        session_id: &str,
        holder_kind: LeaseHolderKind,
        holder_id: &str,
        pid: u32,
        ttl_ms: i64,
    ) -> Result<SessionLease, HistoryError> {
        let info = self.writer.acquire_lease_sync(
            session_id.to_owned(),
            holder_kind,
            holder_id.to_owned(),
            pid,
            ttl_ms,
        )?;
        Ok(SessionLease::new(info, Arc::clone(&self.writer)))
    }

    /// Returns active non-expired lease metadata for `session_id`, if any.
    pub fn inspect_lease(
        &self,
        session_id: &str,
    ) -> Result<Option<SessionLeaseInfo>, HistoryError> {
        let now = unix_timestamp_ms();
        let found = self.with_reader(|conn| {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT holder_kind, holder_id, pid, expires_at_ms
                     FROM session_leases
                     WHERE session_id = ?1 AND expires_at_ms > ?2",
                )
                .map_err(|err| sqlite_err("failed to prepare lease inspection", err))?;
            stmt.query_row(params![session_id, now], |row| {
                Ok(SessionLeaseInfo {
                    session_id: session_id.to_owned(),
                    holder_kind: LeaseHolderKind::from_db(&row.get::<_, String>(0)?),
                    holder_id: row.get(1)?,
                    pid: row.get(2)?,
                    expires_at_ms: row.get(3)?,
                })
            })
            .optional()
            .map_err(|err| sqlite_err("failed to query session_leases", err))
        })?;
        if let Some(ref info) = found
            && has_in_flight_detached_release(
                &self.db_path,
                session_id,
                info.holder_kind.as_str(),
                &info.holder_id,
                info.pid,
            )
        {
            return Ok(None);
        }
        Ok(found)
    }

    /// Exports any SQLite-stored session losslessly to a Pi v4 `.jsonl` file.
    pub async fn export_jsonl(
        &self,
        locator: &str,
        destination: &Path,
    ) -> Result<(), HistoryError> {
        let loc = locator.to_owned();
        let dest = destination.to_path_buf();
        self.run_blocking(move |repo| {
            let (header, state) = repo.load_readonly_state(&loc)?;
            let bytes = encode_session_jsonl(&header, &state.mutations())?;
            if let Some(parent) = dest.parent()
                && !parent.as_os_str().is_empty()
            {
                std::fs::create_dir_all(parent)?;
            }
            let tmp = dest.with_extension(format!("jsonl.tmp-{}", uuid::Uuid::now_v7()));
            {
                let mut file = std::fs::OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(&tmp)?;
                file.write_all(bytes.as_bytes())?;
                file.sync_all()?;
            }
            std::fs::rename(&tmp, &dest)?;
            Ok(())
        })
        .await
    }

    pub async fn imported_jsonl_count(&self) -> Result<usize, HistoryError> {
        self.run_blocking(|repo| {
            repo.with_reader(|conn| {
                let count: i64 = conn
                    .query_row("SELECT COUNT(*) FROM imported_jsonl_files", [], |row| {
                        row.get(0)
                    })
                    .map_err(|err| sqlite_err("failed to count imported_jsonl_files", err))?;
                Ok(usize::try_from(count).unwrap_or(0))
            })
        })
        .await
    }

    fn load_session_by_key_or_id(
        &self,
        key: &str,
        raw_locator: &str,
    ) -> Result<Option<(String, LoadedSessionJournal)>, HistoryError> {
        self.with_reader(|conn| {
            let row: Option<(String, String, i64, String)> = {
                let mut stmt = conn
                    .prepare_cached(
                        "SELECT session_id, storage_key, updated_at_ms, header_json
                         FROM sessions
                         WHERE storage_key = ?1 OR session_id = ?2
                         ORDER BY updated_at_ms DESC
                         LIMIT 1",
                    )
                    .map_err(|err| sqlite_err("failed to prepare session load", err))?;
                stmt.query_row(params![key, raw_locator], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
                })
                .optional()
                .map_err(|err| sqlite_err("failed to query session row", err))?
            };
            let Some((session_id, storage_key, updated_at_ms, header_json)) = row else {
                return Ok(None);
            };
            let header = decode_header_line(header_json.as_bytes(), 1)?;

            let mut mut_stmt = conn
                .prepare_cached(
                    "SELECT seq, payload_json FROM session_entries WHERE session_id = ?1
                     UNION ALL
                     SELECT seq, payload_json FROM session_lane_records WHERE session_id = ?1
                     ORDER BY seq ASC",
                )
                .map_err(|err| sqlite_err("failed to prepare session mutations query", err))?;
            let rows = mut_stmt
                .query_map(params![session_id], |r| {
                    Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
                })
                .map_err(|err| sqlite_err("failed to read session mutations", err))?;

            let mut mutations = Vec::new();
            let mut messages_by_entry_id: HashMap<String, AgentMessage> = HashMap::new();
            for (idx, item) in rows.enumerate() {
                let (_seq, payload_json) =
                    item.map_err(|err| sqlite_err("failed to decode mutation row", err))?;
                let raw = RawValue::from_string(payload_json).map_err(|err| {
                    HistoryError::InvalidJson {
                        line: idx + 2,
                        message: err.to_string(),
                    }
                })?;
                let mut decoded = decode_mutation_raw(Arc::from(raw)).map_err(|err| {
                    HistoryError::InvalidJson {
                        line: idx + 2,
                        message: err.to_string(),
                    }
                })?;
                if let SessionMutation::Entry {
                    ref lane,
                    ref record,
                } = decoded
                {
                    match record.entry.as_ref() {
                        SessionEntry::Message(m) => {
                            messages_by_entry_id.insert(record.id.clone(), m.message.clone());
                        }
                        SessionEntry::CustomMessage(cm) => {
                            if let Ok(am) =
                                AgentMessage::from_message(cm.to_message(record.timestamp_ms))
                            {
                                messages_by_entry_id.insert(record.id.clone(), am);
                            }
                        }
                        SessionEntry::Compaction(compaction)
                            if compaction.retained_tail.is_empty()
                                && !compaction.retained_entry_ids.is_empty() =>
                        {
                            let mut rehydrated =
                                Vec::with_capacity(compaction.retained_entry_ids.len());
                            let mut complete = true;
                            for maybe_id in &compaction.retained_entry_ids {
                                if let Some(eid) = maybe_id
                                    && let Some(msg) = messages_by_entry_id.get(eid)
                                {
                                    rehydrated.push(msg.clone());
                                } else {
                                    complete = false;
                                    break;
                                }
                            }
                            if complete {
                                let mut hydrated_comp = (**compaction).clone();
                                hydrated_comp.retained_tail = rehydrated;
                                let hydrated_rec = Arc::new(SessionRecord {
                                    seq: record.seq,
                                    id: record.id.clone(),
                                    parent_id: record.parent_id.clone(),
                                    timestamp_ms: record.timestamp_ms,
                                    entry: Arc::new(SessionEntry::compaction(hydrated_comp)),
                                    raw: None,
                                });
                                decoded = SessionMutation::Entry {
                                    lane: lane.clone(),
                                    record: hydrated_rec,
                                };
                            }
                        }
                        _ => {}
                    }
                }
                mutations.push(decoded);
            }

            Ok(Some((
                storage_key,
                LoadedSessionJournal {
                    header,
                    mutations,
                    modified_at_ms: Some(updated_at_ms as f64),
                },
            )))
        })
    }

    fn parent_sqlite_key<'a>(&self, parent: &'a SessionLocation) -> Result<&'a str, HistoryError> {
        match parent {
            SessionLocation::Opaque { key } if key.starts_with("sqlite://") => Ok(key.as_str()),
            SessionLocation::Ephemeral => Err(HistoryError::Storage(
                "ephemeral session has no persistent isolated child namespace".into(),
            )),
            _ => Err(HistoryError::Storage(
                "SQLite repository requires a sqlite:// parent session location".into(),
            )),
        }
    }

    /// Loads a session header and replayed [`SessionState`] via a read-only WAL connection
    /// without acquiring any cross-process write lease or mutating storage.
    pub fn load_readonly_state(
        &self,
        locator: &str,
    ) -> Result<(SessionHeader, SessionState), HistoryError> {
        let key = self.resolve_sqlite_key(locator);
        let loaded = if let Some((_, loaded)) = self.load_session_by_key_or_id(&key, locator)? {
            loaded
        } else {
            self.sync_legacy_if_configured()?;
            let Some((_, loaded)) = self.load_session_by_key_or_id(&key, locator)? else {
                return Err(HistoryError::NotFound(locator.to_owned()));
            };
            loaded
        };
        let state = SessionState::from_loaded(&loaded)?;
        Ok((loaded.header, state))
    }

    fn jsonl_fallback_repo(&self) -> JsonlSessionRepo {
        let root = self.legacy_jsonl_root.clone().unwrap_or_else(|| {
            self.db_path
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .join("sessions")
        });
        JsonlSessionRepo::new(root)
    }
}

pub struct SqliteJournal {
    writer: Arc<SqliteWriterHandle>,
    repo: Arc<SqliteSessionRepo>,
    location: SessionLocation,
    storage_key: String,
    isolated_parent_key: Option<String>,
    lease: Option<SessionLease>,
    materialized: AtomicBool,
}

impl std::fmt::Debug for SqliteJournal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteJournal")
            .field("location", &self.location)
            .field("materialized", &self.is_materialized())
            .finish()
    }
}

impl SqliteJournal {
    fn deferred(
        repo: Arc<SqliteSessionRepo>,
        storage_key: String,
        isolated_parent_key: Option<String>,
    ) -> Self {
        let writer = Arc::clone(&repo.writer);
        let location = SessionLocation::Opaque {
            key: storage_key.clone(),
        };
        Self {
            writer,
            repo,
            location,
            storage_key,
            isolated_parent_key,
            lease: None,
            materialized: AtomicBool::new(false),
        }
    }

    fn materialized(
        repo: Arc<SqliteSessionRepo>,
        storage_key: String,
        isolated_parent_key: Option<String>,
        lease: SessionLease,
    ) -> Self {
        let writer = Arc::clone(&repo.writer);
        let location = SessionLocation::Opaque {
            key: storage_key.clone(),
        };
        Self {
            writer,
            repo,
            location,
            storage_key,
            isolated_parent_key,
            lease: Some(lease),
            materialized: AtomicBool::new(true),
        }
    }

    fn expected_lease(&self) -> Option<ExpectedLease> {
        self.lease.as_ref().map(|lease| ExpectedLease {
            holder_kind: lease.info.holder_kind.clone(),
            holder_id: lease.info.holder_id.clone(),
            pid: lease.info.pid,
            ttl_ms: self.repo.lease_owner.ttl_ms,
        })
    }
}

#[async_trait]
impl SessionJournal for SqliteJournal {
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
        let key = self.storage_key.clone();
        self.repo
            .run_blocking(move |repo| {
                repo.with_reader(|conn| {
                    let mut stmt = conn
                        .prepare_cached("SELECT updated_at_ms FROM sessions WHERE storage_key = ?1")
                        .map_err(|err| sqlite_err("failed to prepare modified_at_ms query", err))?;
                    let ts: Option<i64> = stmt
                        .query_row(params![key], |row| row.get(0))
                        .optional()
                        .map_err(|err| sqlite_err("failed to query modified_at_ms", err))?;
                    Ok(ts.map(|v| v as f64))
                })
            })
            .await
    }

    async fn materialize(
        &mut self,
        header: &SessionHeader,
        backlog: &[SessionMutation],
    ) -> Result<bool, HistoryError> {
        if self.is_materialized() {
            return Ok(false);
        }
        let lease = self.repo.acquire_default_lease(&header.id).await?;
        let now = unix_timestamp_ms();
        let insert = prepare_session_insert(
            header,
            self.storage_key.clone(),
            self.isolated_parent_key.clone(),
            None,
            now,
            backlog,
        )?;
        self.writer.insert_session(insert, false).await?;
        self.lease = Some(lease);
        self.materialized.store(true, Ordering::Release);
        Ok(true)
    }

    async fn append(
        &mut self,
        batch: &[SessionMutation],
        durability: CommitDurability,
    ) -> Result<(), HistoryError> {
        if !self.is_materialized() {
            return Err(HistoryError::Storage(format!(
                "SQLite session journal {} is not materialized",
                self.storage_key
            )));
        }
        if batch.is_empty() {
            return Ok(());
        }
        let expected_lease = self.expected_lease();
        let (encoded, summary_delta) = encode_mutations_for_sqlite(batch)?;
        let now = unix_timestamp_ms();
        self.writer
            .append_mutations(
                self.storage_key.clone(),
                expected_lease,
                encoded,
                summary_delta,
                now,
                durability,
            )
            .await
    }

    async fn sync(&mut self) -> Result<(), HistoryError> {
        if !self.is_materialized() {
            return Ok(());
        }
        let expected_lease = self.expected_lease();
        self.writer
            .sync_journal(self.storage_key.clone(), expected_lease)
            .await
    }
}

#[inline(always)]
fn decode_summary_row_fast(row: &rusqlite::Row<'_>) -> Result<SessionSummary, HistoryError> {
    macro_rules! req_str {
        ($idx:expr, $name:literal) => {
            match row.get_ref($idx) {
                Ok(ValueRef::Text(bytes)) => match std::str::from_utf8(bytes) {
                    Ok(s) => s,
                    Err(e) => {
                        return Err(HistoryError::InvalidPayload(format!(
                            "invalid UTF-8 in {}: {e}",
                            $name
                        )));
                    }
                },
                Ok(other) => {
                    return Err(HistoryError::InvalidPayload(format!(
                        "expected text in {}, got {other:?}",
                        $name
                    )));
                }
                Err(e) => return Err(sqlite_err($name, e)),
            }
        };
    }
    macro_rules! opt_str {
        ($idx:expr, $name:literal) => {
            match row.get_ref($idx) {
                Ok(ValueRef::Null) => None,
                Ok(ValueRef::Text(bytes)) => match std::str::from_utf8(bytes) {
                    Ok(s) => Some(s),
                    Err(e) => {
                        return Err(HistoryError::InvalidPayload(format!(
                            "invalid UTF-8 in {}: {e}",
                            $name
                        )));
                    }
                },
                Ok(other) => {
                    return Err(HistoryError::InvalidPayload(format!(
                        "expected optional text in {}, got {other:?}",
                        $name
                    )));
                }
                Err(e) => return Err(sqlite_err($name, e)),
            }
        };
    }
    macro_rules! req_i64 {
        ($idx:expr, $name:literal) => {
            match row.get_ref($idx) {
                Ok(ValueRef::Integer(v)) => v,
                Ok(other) => {
                    return Err(HistoryError::InvalidPayload(format!(
                        "expected integer in {}, got {other:?}",
                        $name
                    )));
                }
                Err(e) => return Err(sqlite_err($name, e)),
            }
        };
    }

    let id = req_str!(0, "session_id").to_owned();
    let storage_key = req_str!(1, "storage_key").to_owned();
    let created_at_ms = req_i64!(2, "created_at_ms");
    let updated_at_ms = req_i64!(3, "updated_at_ms");
    let raw_fmt = req_i64!(4, "source_format");
    let source_format = if raw_fmt >= 0 && raw_fmt <= u32::MAX as i64 {
        raw_fmt as u32
    } else {
        4
    };
    let parent_session_id = opt_str!(5, "parent_session_id").map(str::to_owned);
    let session_file = opt_str!(6, "session_file").map(PathBuf::from);
    let metadata = match opt_str!(7, "metadata_json") {
        Some(raw) => match RawValue::from_string(raw.to_owned()) {
            Ok(rv) => Some(Arc::from(rv)),
            Err(err) => {
                return Err(HistoryError::InvalidPayload(format!(
                    "corrupt SQLite metadata_json: {err}"
                )));
            }
        },
        None => None,
    };
    let wire_fields = match opt_str!(8, "wire_fields_json") {
        Some(raw) if !raw.is_empty() && raw != "{}" => {
            let map: BTreeMap<String, Box<RawValue>> = match serde_json::from_str(raw) {
                Ok(m) => m,
                Err(err) => {
                    return Err(HistoryError::InvalidPayload(format!(
                        "corrupt SQLite wire_fields_json: {err}"
                    )));
                }
            };
            map.into_iter().map(|(k, v)| (k, Arc::from(v))).collect()
        }
        _ => BTreeMap::new(),
    };
    let title = opt_str!(9, "title").map(str::to_owned);
    let first_user_message = opt_str!(10, "first_user_message").map(str::to_owned);
    let raw_msg_count = req_i64!(11, "message_count");
    let message_count = if raw_msg_count > 0 {
        raw_msg_count as u64
    } else {
        0
    };
    let raw_size_bytes = req_i64!(12, "size_bytes");
    let size_bytes = if raw_size_bytes > 0 {
        raw_size_bytes as u64
    } else {
        0
    };

    Ok(SessionSummary {
        id,
        created_at: created_at_ms,
        modified_at: updated_at_ms as f64,
        source_format,
        storage_key: Some(storage_key),
        session_file,
        parent_session_id,
        metadata,
        wire_fields,
        title,
        first_user_message,
        message_count,
        size_bytes,
        summary_projected: true,
    })
}

#[async_trait]
impl SessionRepository for SqliteSessionRepo {
    async fn list(&self) -> Result<Vec<SessionSummary>, HistoryError> {
        self.run_blocking(|repo| {
            repo.sync_legacy_if_configured()?;
            repo.with_reader(|conn| {
                let mut stmt = conn
                    .prepare_cached(
                        "SELECT session_id, storage_key, created_at_ms, updated_at_ms,
                                source_format, parent_session_id, session_file,
                                metadata_json, wire_fields_json,
                                title, first_user_message, message_count, size_bytes
                         FROM sessions
                         WHERE isolated_parent_key IS NULL
                         ORDER BY updated_at_ms DESC, session_id ASC",
                    )
                    .map_err(|err| sqlite_err("failed to prepare sessions list query", err))?;
                let mut rows = stmt
                    .query([])
                    .map_err(|err| sqlite_err("failed to execute sessions list query", err))?;
                let mut summaries = Vec::with_capacity(2048);
                while let Some(row) = rows
                    .next()
                    .map_err(|err| sqlite_err("failed to step sessions list row", err))?
                {
                    summaries.push(decode_summary_row_fast(row)?);
                }
                Ok(summaries)
            })
        })
        .await
    }

    async fn find_by_id(&self, session_id: &str) -> Result<Option<SessionSummary>, HistoryError> {
        let sid = session_id.to_owned();
        self.run_blocking(move |repo| {
            let query_once = || {
                repo.with_reader(|conn| {
                    let mut stmt = conn
                        .prepare_cached(
                            "SELECT session_id, storage_key, created_at_ms, updated_at_ms,
                                    source_format, parent_session_id, session_file,
                                    metadata_json, wire_fields_json,
                                    title, first_user_message, message_count, size_bytes
                             FROM sessions
                             WHERE session_id = ?1 AND isolated_parent_key IS NULL
                             LIMIT 1",
                        )
                        .map_err(|err| sqlite_err("failed to prepare find_by_id", err))?;
                    let mut rows = stmt
                        .query(params![sid])
                        .map_err(|err| sqlite_err("failed to query find_by_id", err))?;
                    match rows
                        .next()
                        .map_err(|err| sqlite_err("failed to step find_by_id", err))?
                    {
                        Some(row) => Ok(Some(decode_summary_row_fast(row)?)),
                        None => Ok(None),
                    }
                })
            };

            if let Some(found) = query_once()? {
                return Ok(Some(found));
            }
            repo.sync_legacy_if_configured()?;
            query_once()
        })
        .await
    }

    async fn create(
        &self,
        header: &SessionHeader,
    ) -> Result<Box<dyn SessionJournal>, HistoryError> {
        validate_header(header)?;
        validate_session_id(&header.id)?;
        let key = self.storage_key_for(&header.id);
        let check_key = key.clone();
        let check_id = header.id.clone();
        let exists = self
            .run_blocking(move |repo| {
                repo.with_reader(|conn| {
                    let mut stmt = conn
                        .prepare_cached(
                            "SELECT 1 FROM sessions WHERE storage_key = ?1 OR session_id = ?2 LIMIT 1",
                        )
                        .map_err(|err| sqlite_err("failed to prepare create existence check", err))?;
                    Ok(stmt
                        .query_row(params![check_key, check_id], |_| Ok(()))
                        .optional()
                        .map_err(|err| sqlite_err("failed to check session existence", err))?
                        .is_some())
                })
            })
            .await?;
        if exists {
            return Err(HistoryError::AlreadyExists(key));
        }
        Ok(Box::new(SqliteJournal::deferred(
            self.clone_arc(),
            key,
            None,
        )))
    }

    async fn open(&self, locator: &str) -> Result<OpenedJournal, HistoryError> {
        let path = Path::new(locator);
        if path.extension() == Some(OsStr::new("jsonl")) {
            let check_path = path.to_path_buf();
            let exists = tokio::task::spawn_blocking(move || check_path.exists())
                .await
                .map_err(|err| {
                    HistoryError::Storage(format!("JSONL path check task failed: {err}"))
                })?;
            if exists {
                return open_jsonl_journal(path).await;
            }
        }
        let loc = locator.to_owned();
        let loaded_opt = self
            .run_blocking(move |repo| {
                repo.ensure_not_leased_by_other(&loc)?;
                let key = repo.resolve_sqlite_key(&loc);
                if let Some(found) = repo.load_session_by_key_or_id(&key, &loc)? {
                    return Ok(Some(found));
                }
                repo.sync_legacy_if_configured()?;
                repo.load_session_by_key_or_id(&key, &loc)
            })
            .await?;
        let Some((resolved_key, loaded)) = loaded_opt else {
            return Err(HistoryError::NotFound(locator.to_owned()));
        };
        let lease = self.acquire_default_lease(&loaded.header.id).await?;
        let isolated_parent = extract_isolated_parent(&resolved_key);
        let journal =
            SqliteJournal::materialized(self.clone_arc(), resolved_key, isolated_parent, lease);
        Ok(OpenedJournal::from_loaded(loaded, Box::new(journal)))
    }

    async fn read_document(&self, locator: &str) -> Result<SessionDocument, HistoryError> {
        let loc = locator.to_owned();
        self.run_blocking(move |repo| {
            let path = Path::new(&loc);
            if path.extension() == Some(OsStr::new("jsonl")) && path.exists() {
                return crate::jsonl::read_jsonl(path);
            }
            let (header, state) = repo.load_readonly_state(&loc)?;
            Ok(state.document(&header))
        })
        .await
    }

    async fn fork(&self, fork: PreparedFork) -> Result<StagedJournal, HistoryError> {
        validate_header(fork.header())?;
        validate_session_id(&fork.header().id)?;
        // Preserve sibling .jsonl fork behavior when the parent explicitly carries a .jsonl parentSession path.
        if let Ok(Some(raw_parent)) = fork
            .header()
            .metadata_field("pi.coding-agent.parentSession")
            && let Ok(parent_locator) = serde_json::from_str::<String>(raw_parent.get())
            && Path::new(&parent_locator).extension() == Some(OsStr::new("jsonl"))
        {
            return self.jsonl_fallback_repo().fork(fork).await;
        }

        let lease = self.acquire_default_lease(&fork.header().id).await?;
        let target_key = self.storage_key_for(&fork.header().id);
        let now = unix_timestamp_ms();
        let insert = prepare_session_insert(
            fork.header(),
            target_key.clone(),
            None,
            None,
            now,
            fork.mutations(),
        )?;
        self.writer.insert_session(insert, false).await?;

        let journal = Box::new(SqliteJournal::materialized(
            self.clone_arc(),
            target_key.clone(),
            None,
            lease,
        ));
        let rollback_writer = Arc::clone(&self.writer);
        let rollback_key = target_key;
        Ok(StagedJournal::from_prepared_fork(
            fork,
            Some(now as f64),
            journal,
            move || {
                let _ = rollback_writer.delete_session_sync(rollback_key);
            },
        ))
    }

    async fn create_child(
        &self,
        parent: &SessionLocation,
        header: &SessionHeader,
    ) -> Result<Box<dyn SessionJournal>, HistoryError> {
        if matches!(parent, SessionLocation::File { .. }) {
            return self
                .jsonl_fallback_repo()
                .create_child(parent, header)
                .await;
        }
        validate_header(header)?;
        validate_session_id(&header.id)?;
        let parent_key = self.parent_sqlite_key(parent)?.to_owned();
        let child_key = Self::isolated_storage_key(&parent_key, &header.id);
        let check_child_key = child_key.clone();
        let exists = self
            .run_blocking(move |repo| {
                repo.with_reader(|conn| {
                    let mut stmt = conn
                        .prepare_cached("SELECT 1 FROM sessions WHERE storage_key = ?1 LIMIT 1")
                        .map_err(|err| {
                            sqlite_err("failed to prepare child existence check", err)
                        })?;
                    Ok(stmt
                        .query_row(params![check_child_key], |_| Ok(()))
                        .optional()
                        .map_err(|err| sqlite_err("failed to check child existence", err))?
                        .is_some())
                })
            })
            .await?;
        if exists {
            return Err(HistoryError::AlreadyExists(child_key));
        }
        Ok(Box::new(SqliteJournal::deferred(
            self.clone_arc(),
            child_key,
            Some(parent_key),
        )))
    }

    async fn open_child(
        &self,
        parent: &SessionLocation,
        locator: &str,
    ) -> Result<OpenedJournal, HistoryError> {
        if matches!(parent, SessionLocation::File { .. }) {
            return self.jsonl_fallback_repo().open_child(parent, locator).await;
        }
        let child_key = self.validate_child_locator(parent, locator).await?;
        self.open(&child_key).await
    }

    async fn validate_child_locator(
        &self,
        parent: &SessionLocation,
        locator: &str,
    ) -> Result<String, HistoryError> {
        if matches!(parent, SessionLocation::File { .. }) {
            return self
                .jsonl_fallback_repo()
                .validate_child_locator(parent, locator)
                .await;
        }
        let parent_key = self.parent_sqlite_key(parent)?;
        let expected_prefix = format!("{parent_key}/isolated/");
        let normalized = if locator.starts_with(&expected_prefix) {
            locator.to_owned()
        } else if !locator.contains('/') && !locator.starts_with("sqlite://") {
            format!("{expected_prefix}{locator}")
        } else {
            return Err(HistoryError::Storage(format!(
                "restored child locator must be directly inside {expected_prefix}"
            )));
        };
        let suffix = normalized
            .strip_prefix(&expected_prefix)
            .expect("prefix checked above");
        if suffix.is_empty() || suffix.contains('/') {
            return Err(HistoryError::Storage(format!(
                "restored child locator must be directly inside {expected_prefix}"
            )));
        }
        Ok(normalized)
    }

    async fn import(&self, source: &str) -> Result<StagedJournal, HistoryError> {
        let source_path = PathBuf::from(source);
        let decoded = tokio::task::spawn_blocking(move || -> Result<_, HistoryError> {
            let bytes = std::fs::read(&source_path)?;
            decode_jsonl_bytes(Arc::from(bytes))
        })
        .await
        .map_err(|err| {
            HistoryError::Storage(format!("SQLite JSONL import task failed: {err}"))
        })??;

        let now = unix_timestamp_ms();
        let loaded = decoded.into_loaded(Some(now as f64));
        let mut imported_header = loaded.header;
        if self.find_by_id(&imported_header.id).await?.is_some() {
            imported_header.id = uuid::Uuid::now_v7().to_string();
        }
        let lease = self.acquire_default_lease(&imported_header.id).await?;
        let target_key = self.storage_key_for(&imported_header.id);
        let insert = prepare_session_insert(
            &imported_header,
            target_key.clone(),
            None,
            None,
            now,
            &loaded.mutations,
        )?;
        self.writer.insert_session(insert, false).await?;

        let journal = Box::new(SqliteJournal::materialized(
            self.clone_arc(),
            target_key.clone(),
            None,
            lease,
        ));
        let rollback_writer = Arc::clone(&self.writer);
        let rollback_key = target_key;
        Ok(StagedJournal::new(
            LoadedSessionJournal {
                header: imported_header,
                mutations: loaded.mutations,
                modified_at_ms: Some(now as f64),
            },
            journal,
            move || {
                let _ = rollback_writer.delete_session_sync(rollback_key);
            },
        ))
    }

    fn normalize_locator(&self, locator: &str) -> String {
        let path = Path::new(locator);
        if path.extension() == Some(OsStr::new("jsonl")) {
            return comparable_path(path).to_string_lossy().into_owned();
        }
        self.resolve_sqlite_key(locator)
    }

    async fn delete(&self, locator: &str) -> Result<bool, HistoryError> {
        let path = Path::new(locator);
        if path.extension() == Some(OsStr::new("jsonl")) {
            let check_path = path.to_path_buf();
            let exists = tokio::task::spawn_blocking(move || check_path.exists())
                .await
                .map_err(|err| {
                    HistoryError::Storage(format!("JSONL delete check task failed: {err}"))
                })?;
            if exists {
                return self.jsonl_fallback_repo().delete(locator).await;
            }
        }
        let key = self.resolve_sqlite_key(locator);
        let deleted = self.writer.delete_session(key).await?;
        if deleted {
            return Ok(true);
        }
        self.writer.delete_session(locator.to_owned()).await
    }
}

impl SqliteSessionRepo {
    fn clone_arc(&self) -> Arc<Self> {
        self.weak_self
            .upgrade()
            .expect("SqliteSessionRepo always constructed inside Arc::new_cyclic")
    }
}

fn extract_isolated_parent(storage_key: &str) -> Option<String> {
    storage_key
        .rsplit_once("/isolated/")
        .map(|(parent, _)| parent.to_owned())
}
