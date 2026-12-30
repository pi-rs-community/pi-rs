//! Incremental SQLite FTS5 index reading user sessions directly from `pi-session-sqlite`.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use jiff::Timestamp;
use jiff::civil::Date;
use jiff::tz::TimeZone;
use rusqlite::{Connection, OpenFlags, OptionalExtension, params};
use serde_json::Value;

#[derive(Debug, thiserror::Error)]
pub enum SearchError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("invalid query: {0}")]
    InvalidQuery(String),
}

#[derive(Debug, Clone, Default)]
pub struct SessionSearchStats {
    pub total_sessions: usize,
    pub total_messages: usize,
}

#[derive(Debug, Clone)]
pub struct SessionBrowseRow {
    pub session_id: String,
    pub project: String,
    pub source: String,
    pub parent_session_id: Option<String>,
    pub title: Option<String>,
    pub started_at: String,
    pub message_count: usize,
}

#[derive(Debug, Clone)]
pub struct SessionMessageView {
    pub seq: i64,
    pub message_id: String,
    pub role: String,
    pub timestamp: String,
    pub tool_name: Option<String>,
    pub tool_calls: Vec<String>,
    pub tool_args: Option<String>,
    pub content: String,
}

#[derive(Debug, Clone)]
pub struct SessionDiscoveryHit {
    pub session_id: String,
    pub project: String,
    pub source: String,
    pub parent_session_id: Option<String>,
    pub message_id: String,
    pub seq: i64,
    pub role: String,
    pub timestamp: String,
    pub tool_name: Option<String>,
    pub tool_calls: Vec<String>,
    pub tool_args: Option<String>,
    pub snippet: String,
    pub match_count_in_lineage: usize,
}

#[derive(Debug, Clone)]
pub struct SessionQuery {
    pub query: Option<String>,
    pub session_id: Option<String>,
    pub around_message_id: Option<String>,
    pub window: usize,
    pub role_filter: Vec<String>,
    pub project: Option<String>,
    pub source: Option<String>,
    pub since: Option<String>,
    pub offset: usize,
    pub limit: usize,
    pub snippet_chars: usize,
}

#[derive(Debug, Clone)]
pub enum SessionQueryResult {
    NotFound {
        message: String,
    },
    Browse {
        total_sessions: usize,
        offset: usize,
        limit: usize,
        sessions: Vec<SessionBrowseRow>,
    },
    Discovery {
        query: String,
        hits: Vec<SessionDiscoveryHit>,
        deduplicated_sessions: usize,
    },
    Read {
        session_id: String,
        project: String,
        source: String,
        total_messages: usize,
        offset: usize,
        limit: usize,
        messages: Vec<SessionMessageView>,
    },
    Scroll {
        session_id: String,
        project: String,
        source: String,
        anchor_seq: i64,
        total_messages: usize,
        prev_anchor: Option<i64>,
        next_anchor: Option<i64>,
        messages: Vec<SessionMessageView>,
    },
}

pub fn parse_role_filter(raw: &str) -> Result<Vec<String>, String> {
    let mut roles = Vec::new();
    for part in raw.split(',') {
        let role = part.trim().to_ascii_lowercase();
        if role.is_empty() {
            continue;
        }
        let normalized = match role.as_str() {
            "user" | "assistant" | "tool" | "system" => role,
            "toolresult" | "tool_result" => "tool".to_string(),
            other => {
                return Err(format!(
                    "Invalid role '{other}'; expected comma-separated subset of user, assistant, tool, system."
                ));
            }
        };
        if !roles.contains(&normalized) {
            roles.push(normalized);
        }
    }
    Ok(roles)
}

/// Incremental FTS5 index over `pi-session-sqlite`'s `sessions.db`.
pub struct SessionSearchIndex {
    sessions_db_path: PathBuf,
    fts_db_path: PathBuf,
    lock: Mutex<()>,
}

impl SessionSearchIndex {
    pub fn new(sessions_db_path: PathBuf, fts_db_path: PathBuf) -> Self {
        Self {
            sessions_db_path,
            fts_db_path,
            lock: Mutex::new(()),
        }
    }

    pub fn sessions_db_path(&self) -> &Path {
        &self.sessions_db_path
    }

    pub fn fts_db_path(&self) -> &Path {
        &self.fts_db_path
    }

    fn open_fts(&self) -> Result<Connection, SearchError> {
        if let Some(parent) = self.fts_db_path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(&self.fts_db_path)?;
        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            PRAGMA busy_timeout = 5000;
            PRAGMA temp_store = MEMORY;

            CREATE TABLE IF NOT EXISTS indexed_sessions (
                session_id TEXT PRIMARY KEY,
                cwd TEXT NOT NULL DEFAULT '',
                project TEXT NOT NULL DEFAULT '',
                source TEXT NOT NULL DEFAULT 'cli',
                parent_session_id TEXT,
                title TEXT,
                started_at_ms INTEGER NOT NULL DEFAULT 0,
                updated_at_ms INTEGER NOT NULL DEFAULT 0,
                last_seq INTEGER NOT NULL DEFAULT -1,
                message_count INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS messages (
                rowid INTEGER PRIMARY KEY AUTOINCREMENT,
                session_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                entry_id TEXT NOT NULL,
                role TEXT NOT NULL,
                timestamp_ms INTEGER NOT NULL,
                tool_name TEXT,
                tool_calls TEXT NOT NULL DEFAULT '',
                tool_args TEXT NOT NULL DEFAULT '',
                content TEXT NOT NULL DEFAULT '',
                UNIQUE(session_id, seq)
            );

            CREATE INDEX IF NOT EXISTS idx_messages_session_seq
                ON messages(session_id, seq);

            CREATE INDEX IF NOT EXISTS idx_messages_session_entry_id
                ON messages(session_id, entry_id);

            CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(
                content,
                tool_name,
                tool_calls,
                tool_args,
                content='messages',
                content_rowid='rowid',
                tokenize='unicode61'
            );

            CREATE TRIGGER IF NOT EXISTS messages_ai AFTER INSERT ON messages BEGIN
                INSERT INTO messages_fts(rowid, content, tool_name, tool_calls, tool_args)
                VALUES (new.rowid, new.content, COALESCE(new.tool_name, ''), new.tool_calls, new.tool_args);
            END;

            CREATE TRIGGER IF NOT EXISTS messages_ad AFTER DELETE ON messages BEGIN
                INSERT INTO messages_fts(messages_fts, rowid, content, tool_name, tool_calls, tool_args)
                VALUES ('delete', old.rowid, old.content, COALESCE(old.tool_name, ''), old.tool_calls, old.tool_args);
            END;
            ",
        )?;
        Ok(conn)
    }

    /// Incrementally pulls new `SessionExecutionOrigin::User` entries from `sessions.db`
    /// starting strictly after each session's stored `last_seq` watermark.
    pub fn sync_incremental(&self) -> Result<usize, SearchError> {
        let _guard = self
            .lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut fts = self.open_fts()?;
        self.sync_incremental_locked(&mut fts)
    }

    fn sync_incremental_locked(&self, fts: &mut Connection) -> Result<usize, SearchError> {
        if !self.sessions_db_path.is_file() {
            return Ok(0);
        }
        let src = Connection::open_with_flags(
            &self.sessions_db_path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        let _ = src.execute_batch("PRAGMA busy_timeout = 3000; PRAGMA query_only = ON;");

        // Read current watermarks from FTS DB.
        let mut watermarks: HashMap<String, (i64, i64)> = HashMap::new();
        {
            let mut stmt =
                fts.prepare("SELECT session_id, last_seq, updated_at_ms FROM indexed_sessions")?;
            let rows = stmt.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            })?;
            for row in rows.flatten() {
                watermarks.insert(row.0, (row.1, row.2));
            }
        }

        // Scan only top-level user sessions (`isolated_parent_key IS NULL`).
        let mut src_sessions_stmt = src.prepare(
            "SELECT session_id, cwd, created_at_ms, updated_at_ms, parent_session_id, metadata_json
             FROM sessions
             WHERE isolated_parent_key IS NULL",
        )?;
        struct SourceSessionRow {
            session_id: String,
            cwd: Option<String>,
            created_at_ms: i64,
            updated_at_ms: i64,
            parent_session_id: Option<String>,
            metadata_json: Option<String>,
        }
        let src_sessions: Vec<SourceSessionRow> = src_sessions_stmt
            .query_map([], |r| {
                Ok(SourceSessionRow {
                    session_id: r.get(0)?,
                    cwd: r.get(1)?,
                    created_at_ms: r.get(2)?,
                    updated_at_ms: r.get(3)?,
                    parent_session_id: r.get(4)?,
                    metadata_json: r.get(5)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;

        let mut newly_indexed = 0usize;
        let tx = fts.transaction()?;

        for SourceSessionRow {
            session_id,
            cwd,
            created_at_ms,
            updated_at_ms,
            parent_session_id,
            metadata_json,
        } in src_sessions
        {
            // Skip any session explicitly marked as subagent in durable metadata.
            if metadata_is_subagent(metadata_json.as_deref()) {
                continue;
            }
            let (prev_seq, prev_updated) = watermarks
                .get(&session_id)
                .copied()
                .unwrap_or((-1, i64::MIN));
            if prev_seq >= 0 && prev_updated == updated_at_ms {
                // Fast check if any entries exist past `prev_seq`.
                let max_seq: Option<i64> = src
                    .query_row(
                        "SELECT MAX(seq) FROM session_entries WHERE session_id = ?1",
                        params![&session_id],
                        |r| r.get(0),
                    )
                    .optional()?
                    .flatten();
                if max_seq.unwrap_or(-1) <= prev_seq {
                    continue;
                }
            }

            let mut entries_stmt = src.prepare_cached(
                "SELECT seq, entry_id, kind, timestamp_ms, payload_json
                 FROM session_entries
                 WHERE session_id = ?1 AND seq > ?2
                 ORDER BY seq ASC",
            )?;
            let entry_rows = entries_stmt.query_map(params![&session_id, prev_seq], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, String>(4)?,
                ))
            })?;

            let mut max_seq = prev_seq;
            let mut added_messages = 0i64;
            let mut first_user_title: Option<String> = None;
            let mut explicit_title: Option<String> = None;

            for row in entry_rows {
                let (seq, entry_id, kind, timestamp_ms, payload_json) = row?;
                if seq > max_seq {
                    max_seq = seq;
                }
                if kind == "session_info"
                    && let Ok(val) = serde_json::from_str::<Value>(&payload_json)
                    && let Some(name) = val
                        .get("name")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                {
                    explicit_title = Some(name.to_string());
                    continue;
                }
                if !matches!(kind.as_str(), "message" | "custom_message") {
                    continue;
                }
                let Some(extracted) = extract_message_fields(&payload_json, &kind) else {
                    continue;
                };
                if first_user_title.is_none()
                    && extracted.role == "user"
                    && !extracted.content.trim().is_empty()
                {
                    first_user_title = Some(truncate_title(&extracted.content));
                }
                let inserted = tx.execute(
                    "INSERT OR IGNORE INTO messages
                     (session_id, seq, entry_id, role, timestamp_ms, tool_name, tool_calls, tool_args, content)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                    params![
                        &session_id,
                        seq,
                        &entry_id,
                        &extracted.role,
                        timestamp_ms,
                        &extracted.tool_name,
                        &extracted.tool_calls,
                        &extracted.tool_args,
                        &extracted.content,
                    ],
                )?;
                if inserted > 0 {
                    added_messages += 1;
                    newly_indexed += 1;
                }
            }

            let cwd_str = cwd.unwrap_or_default();
            let project = derive_project_name(&cwd_str);
            let source = derive_source_name(metadata_json.as_deref());
            let title_candidate = explicit_title.or(first_user_title);

            if prev_seq < 0 {
                tx.execute(
                    "INSERT INTO indexed_sessions
                     (session_id, cwd, project, source, parent_session_id, title, started_at_ms, updated_at_ms, last_seq, message_count)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                    params![
                        &session_id,
                        &cwd_str,
                        &project,
                        &source,
                        &parent_session_id,
                        &title_candidate,
                        created_at_ms,
                        updated_at_ms,
                        max_seq,
                        added_messages,
                    ],
                )?;
            } else {
                tx.execute(
                    "UPDATE indexed_sessions
                     SET cwd = ?2,
                         project = ?3,
                         source = ?4,
                         parent_session_id = COALESCE(?5, parent_session_id),
                         title = COALESCE(?6, title),
                         updated_at_ms = ?7,
                         last_seq = ?8,
                         message_count = message_count + ?9
                     WHERE session_id = ?1",
                    params![
                        &session_id,
                        &cwd_str,
                        &project,
                        &source,
                        &parent_session_id,
                        &title_candidate,
                        updated_at_ms,
                        max_seq,
                        added_messages,
                    ],
                )?;
            }
        }

        tx.commit()?;
        Ok(newly_indexed)
    }

    pub fn stats(&self) -> Result<SessionSearchStats, SearchError> {
        let _guard = self
            .lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut fts = self.open_fts()?;
        let _ = self.sync_incremental_locked(&mut fts)?;
        let total_sessions: i64 =
            fts.query_row("SELECT COUNT(*) FROM indexed_sessions", [], |r| r.get(0))?;
        let total_messages: i64 =
            fts.query_row("SELECT COUNT(*) FROM messages", [], |r| r.get(0))?;
        Ok(SessionSearchStats {
            total_sessions: usize::try_from(total_sessions).unwrap_or(0),
            total_messages: usize::try_from(total_messages).unwrap_or(0),
        })
    }

    /// Syncs once under a single lock and executes `req`, returning `Ok(None)` when
    /// no user sessions or messages have been indexed yet.
    pub fn query_or_empty(
        &self,
        req: &SessionQuery,
    ) -> Result<Option<SessionQueryResult>, SearchError> {
        let _guard = self
            .lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut fts = self.open_fts()?;
        let _ = self.sync_incremental_locked(&mut fts)?;

        let total_sessions: i64 =
            fts.query_row("SELECT COUNT(*) FROM indexed_sessions", [], |r| r.get(0))?;
        let total_messages: i64 =
            fts.query_row("SELECT COUNT(*) FROM messages", [], |r| r.get(0))?;
        if total_sessions == 0 && total_messages == 0 {
            return Ok(None);
        }
        self.execute_query_locked(&fts, req).map(Some)
    }

    pub fn query(&self, req: &SessionQuery) -> Result<SessionQueryResult, SearchError> {
        let _guard = self
            .lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut fts = self.open_fts()?;
        let _ = self.sync_incremental_locked(&mut fts)?;
        self.execute_query_locked(&fts, req)
    }

    fn execute_query_locked(
        &self,
        fts: &Connection,
        req: &SessionQuery,
    ) -> Result<SessionQueryResult, SearchError> {
        if let Some(session_ref) = req.session_id.as_deref() {
            let resolved = resolve_session_id(fts, session_ref)?;
            let Some((session_id, project, source)) = resolved else {
                return Ok(SessionQueryResult::NotFound {
                    message: format!("No session matched '{session_ref}'."),
                });
            };
            if let Some(anchor) = req.around_message_id.as_deref() {
                return query_scroll(fts, &session_id, &project, &source, anchor, req);
            }
            return query_read(fts, &session_id, &project, &source, req);
        }

        if let Some(query_str) = req
            .query
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return query_discovery(fts, query_str, req);
        }

        query_browse(fts, req)
    }
}

fn escape_like_prefix(prefix: &str) -> String {
    let mut escaped = String::with_capacity(prefix.len() + 4);
    for ch in prefix.chars() {
        if matches!(ch, '\\' | '%' | '_') {
            escaped.push('\\');
        }
        escaped.push(ch);
    }
    escaped.push('%');
    escaped
}

fn resolve_session_id(
    conn: &Connection,
    session_ref: &str,
) -> Result<Option<(String, String, String)>, SearchError> {
    if let Some(exact) = conn
        .query_row(
            "SELECT session_id, project, source FROM indexed_sessions WHERE session_id = ?1",
            params![session_ref],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?
    {
        return Ok(Some(exact));
    }
    let pattern = escape_like_prefix(session_ref);
    let mut stmt = conn.prepare(
        "SELECT session_id, project, source FROM indexed_sessions
         WHERE session_id LIKE ?1 ESCAPE '\\'
         ORDER BY updated_at_ms DESC
         LIMIT 2",
    )?;
    let matches: Vec<(String, String, String)> = stmt
        .query_map(params![pattern], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<Result<Vec<_>, _>>()?;
    match matches.len() {
        1 => Ok(matches.into_iter().next()),
        _ => Ok(None),
    }
}

fn parse_since_ms(since: Option<&str>) -> Option<i64> {
    let raw = since?.trim();
    if raw.is_empty() {
        return None;
    }
    if let Ok(ts) = raw.parse::<Timestamp>() {
        return Some(ts.as_millisecond());
    }
    if raw.len() == 10
        && raw.as_bytes().get(4) == Some(&b'-')
        && raw.as_bytes().get(7) == Some(&b'-')
        && let Ok(date) = raw.parse::<Date>()
        && let Ok(zoned) = date.at(0, 0, 0, 0).to_zoned_datetime(TimeZone::UTC)
    {
        return Some(zoned.timestamp().as_millisecond());
    }
    raw.parse::<i64>().ok()
}

fn query_browse(conn: &Connection, req: &SessionQuery) -> Result<SessionQueryResult, SearchError> {
    let since_ms = parse_since_ms(req.since.as_deref());
    let mut stmt = conn.prepare(
        "SELECT session_id, project, source, parent_session_id, title, started_at_ms, message_count
         FROM indexed_sessions
         WHERE (?1 IS NULL OR LOWER(project) = LOWER(?1))
           AND (?2 IS NULL OR LOWER(source) = LOWER(?2))
           AND (?3 IS NULL OR updated_at_ms >= ?3)
         ORDER BY updated_at_ms DESC, session_id DESC",
    )?;
    let all: Vec<SessionBrowseRow> = stmt
        .query_map(
            params![req.project.as_deref(), req.source.as_deref(), since_ms],
            |r| {
                let started_at_ms: i64 = r.get(5)?;
                Ok(SessionBrowseRow {
                    session_id: r.get(0)?,
                    project: r.get(1)?,
                    source: r.get(2)?,
                    parent_session_id: r.get(3)?,
                    title: r.get(4)?,
                    started_at: format_iso_ms(started_at_ms),
                    message_count: usize::try_from(r.get::<_, i64>(6)?).unwrap_or(0),
                })
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let total_sessions = all.len();
    let sessions = all.into_iter().skip(req.offset).take(req.limit).collect();
    Ok(SessionQueryResult::Browse {
        total_sessions,
        offset: req.offset,
        limit: req.limit,
        sessions,
    })
}

fn sanitize_fts_query(raw: &str) -> String {
    let tokens: Vec<String> = raw
        .split_whitespace()
        .map(|tok| {
            let clean: String = tok
                .chars()
                .filter(|c| !matches!(c, '"' | '\'' | '(' | ')' | '*' | '^' | ':' | ';'))
                .collect();
            clean
        })
        .filter(|tok| !tok.is_empty())
        .map(|tok| format!("\"{tok}\""))
        .collect();
    if tokens.is_empty() {
        String::new()
    } else {
        tokens.join(" AND ")
    }
}

fn query_discovery(
    conn: &Connection,
    raw_query: &str,
    req: &SessionQuery,
) -> Result<SessionQueryResult, SearchError> {
    let fts_query = sanitize_fts_query(raw_query);
    if fts_query.is_empty() {
        return Ok(SessionQueryResult::Discovery {
            query: raw_query.to_string(),
            hits: Vec::new(),
            deduplicated_sessions: 0,
        });
    }
    let since_ms = parse_since_ms(req.since.as_deref());

    let mut parent_map: HashMap<String, Option<String>> = HashMap::new();
    {
        let mut p_stmt =
            conn.prepare("SELECT session_id, parent_session_id FROM indexed_sessions")?;
        for row in p_stmt
            .query_map([], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
            })?
            .flatten()
        {
            parent_map.insert(row.0, row.1);
        }
    }

    let mut sql = String::from(
        "SELECT m.session_id, s.project, s.source, s.parent_session_id,
                m.entry_id, m.seq, m.role, m.timestamp_ms,
                m.tool_name, m.tool_calls, m.tool_args, m.content
         FROM messages_fts f
         JOIN messages m ON m.rowid = f.rowid
         JOIN indexed_sessions s ON s.session_id = m.session_id
         WHERE messages_fts MATCH ?1
           AND (?2 IS NULL OR LOWER(s.project) = LOWER(?2))
           AND (?3 IS NULL OR LOWER(s.source) = LOWER(?3))
           AND (?4 IS NULL OR m.timestamp_ms >= ?4)",
    );
    let mut bound: Vec<rusqlite::types::Value> = vec![
        rusqlite::types::Value::Text(fts_query),
        req.project
            .as_deref()
            .map(|v| rusqlite::types::Value::Text(v.to_string()))
            .unwrap_or(rusqlite::types::Value::Null),
        req.source
            .as_deref()
            .map(|v| rusqlite::types::Value::Text(v.to_string()))
            .unwrap_or(rusqlite::types::Value::Null),
        since_ms
            .map(rusqlite::types::Value::Integer)
            .unwrap_or(rusqlite::types::Value::Null),
    ];
    if !req.role_filter.is_empty() {
        let placeholders: Vec<String> = req
            .role_filter
            .iter()
            .enumerate()
            .map(|(idx, role)| {
                bound.push(rusqlite::types::Value::Text(role.clone()));
                format!("?{}", 5 + idx)
            })
            .collect();
        sql.push_str(&format!(" AND m.role IN ({})", placeholders.join(", ")));
    }
    sql.push_str(" ORDER BY bm25(messages_fts), m.timestamp_ms DESC LIMIT 200");

    let mut stmt = conn.prepare(&sql)?;
    let candidates = stmt
        .query_map(rusqlite::params_from_iter(bound.iter()), |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<String>>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, String>(6)?,
                r.get::<_, i64>(7)?,
                r.get::<_, Option<String>>(8)?,
                r.get::<_, String>(9)?,
                r.get::<_, String>(10)?,
                r.get::<_, String>(11)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;

    let mut hits: Vec<SessionDiscoveryHit> = Vec::new();
    let mut lineage_index: HashMap<String, usize> = HashMap::new();
    let mut deduplicated_sessions = 0usize;

    for row in candidates {
        if !req.role_filter.is_empty() && !req.role_filter.iter().any(|r| r == &row.6) {
            continue;
        }
        let lineage_root = lineage_root_of(&row.0, &parent_map);
        if let Some(&existing_idx) = lineage_index.get(&lineage_root) {
            hits[existing_idx].match_count_in_lineage += 1;
            deduplicated_sessions += 1;
            continue;
        }
        if hits.len() >= req.limit {
            continue;
        }
        let tool_calls = split_tool_calls(&row.9);
        let tool_args = (!row.10.is_empty()).then_some(row.10);
        let snippet = if !row.11.trim().is_empty() {
            row.11
        } else if let Some(ref args) = tool_args {
            args.clone()
        } else {
            row.9
        };
        let idx = hits.len();
        lineage_index.insert(lineage_root, idx);
        hits.push(SessionDiscoveryHit {
            session_id: row.0,
            project: row.1,
            source: row.2,
            parent_session_id: row.3,
            message_id: row.4,
            seq: row.5,
            role: row.6,
            timestamp: format_iso_ms(row.7),
            tool_name: row.8,
            tool_calls,
            tool_args,
            snippet,
            match_count_in_lineage: 1,
        });
    }

    Ok(SessionQueryResult::Discovery {
        query: raw_query.to_string(),
        hits,
        deduplicated_sessions,
    })
}

fn lineage_root_of(session_id: &str, parents: &HashMap<String, Option<String>>) -> String {
    let mut cur = session_id;
    let mut seen = HashSet::new();
    while seen.insert(cur) {
        match parents.get(cur).and_then(|p| p.as_deref()) {
            Some(parent) if parents.contains_key(parent) => cur = parent,
            _ => break,
        }
    }
    cur.to_string()
}

fn load_session_messages(
    conn: &Connection,
    session_id: &str,
    role_filter: &[String],
) -> Result<Vec<SessionMessageView>, SearchError> {
    let mut stmt = conn.prepare(
        "SELECT seq, entry_id, role, timestamp_ms, tool_name, tool_calls, tool_args, content
         FROM messages
         WHERE session_id = ?1
         ORDER BY seq ASC",
    )?;
    let rows = stmt
        .query_map(params![session_id], |r| {
            let tool_calls_str: String = r.get(5)?;
            let tool_args_str: String = r.get(6)?;
            Ok(SessionMessageView {
                seq: r.get(0)?,
                message_id: r.get(1)?,
                role: r.get(2)?,
                timestamp: format_iso_ms(r.get(3)?),
                tool_name: r.get(4)?,
                tool_calls: split_tool_calls(&tool_calls_str),
                tool_args: (!tool_args_str.is_empty()).then_some(tool_args_str),
                content: r.get(7)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    if role_filter.is_empty() {
        Ok(rows)
    } else {
        Ok(rows
            .into_iter()
            .filter(|m| role_filter.iter().any(|r| r == &m.role))
            .collect())
    }
}

fn query_read(
    conn: &Connection,
    session_id: &str,
    project: &str,
    source: &str,
    req: &SessionQuery,
) -> Result<SessionQueryResult, SearchError> {
    let all = load_session_messages(conn, session_id, &req.role_filter)?;
    let total_messages = all.len();
    let messages = all.into_iter().skip(req.offset).take(req.limit).collect();
    Ok(SessionQueryResult::Read {
        session_id: session_id.to_string(),
        project: project.to_string(),
        source: source.to_string(),
        total_messages,
        offset: req.offset,
        limit: req.limit,
        messages,
    })
}

fn query_scroll(
    conn: &Connection,
    session_id: &str,
    project: &str,
    source: &str,
    anchor: &str,
    req: &SessionQuery,
) -> Result<SessionQueryResult, SearchError> {
    let all = load_session_messages(conn, session_id, &req.role_filter)?;
    let total_messages = all.len();
    let anchor_pos = all.iter().position(|m| m.message_id == anchor).or_else(|| {
        let stripped = anchor.strip_prefix('#').unwrap_or(anchor);
        let target_seq = stripped.parse::<i64>().ok()?;
        all.iter().position(|m| m.seq == target_seq)
    });
    let Some(pos) = anchor_pos else {
        return Ok(SessionQueryResult::NotFound {
            message: format!("No message matching anchor '{anchor}' in session '{session_id}'."),
        });
    };
    let anchor_seq = all[pos].seq;
    let start = pos.saturating_sub(req.window);
    let end = (pos + req.window + 1).min(total_messages);
    let prev_anchor = (start > 0).then(|| all[start - 1].seq);
    let next_anchor = (end < total_messages).then(|| all[end].seq);
    let messages = all[start..end].to_vec();
    Ok(SessionQueryResult::Scroll {
        session_id: session_id.to_string(),
        project: project.to_string(),
        source: source.to_string(),
        anchor_seq,
        total_messages,
        prev_anchor,
        next_anchor,
        messages,
    })
}

// ---- Message extraction helpers ----

struct ExtractedMessage {
    role: String,
    tool_name: Option<String>,
    tool_calls: String,
    tool_args: String,
    content: String,
}

fn extract_message_fields(payload_json: &str, kind: &str) -> Option<ExtractedMessage> {
    let val: Value = serde_json::from_str(payload_json).ok()?;
    if kind == "custom_message" {
        let content = val
            .get("content")
            .and_then(|c| match c {
                Value::String(s) => Some(s.clone()),
                Value::Array(arr) => Some(extract_text_blocks(arr)),
                _ => None,
            })
            .unwrap_or_default();
        return Some(ExtractedMessage {
            role: "system".to_string(),
            tool_name: None,
            tool_calls: String::new(),
            tool_args: String::new(),
            content,
        });
    }

    let msg = val.get("message")?;
    let raw_role = msg.get("role").and_then(Value::as_str)?;
    let role = match raw_role {
        "user" => "user",
        "assistant" => "assistant",
        "toolResult" | "tool_result" | "tool" => "tool",
        "system" => "system",
        _ => return None,
    };
    let tool_name = msg
        .get("toolName")
        .or_else(|| msg.get("tool_name"))
        .and_then(Value::as_str)
        .map(ToString::to_string);

    let mut text_parts = Vec::new();
    let mut call_names = Vec::new();
    let mut call_args = Vec::new();

    match msg.get("content") {
        Some(Value::String(s)) => text_parts.push(s.clone()),
        Some(Value::Array(blocks)) => {
            for block in blocks {
                let btype = block.get("type").and_then(Value::as_str).unwrap_or("");
                match btype {
                    "text" => {
                        if let Some(t) = block.get("text").and_then(Value::as_str) {
                            text_parts.push(t.to_string());
                        }
                    }
                    "toolCall" | "tool_call" => {
                        if let Some(name) = block.get("name").and_then(Value::as_str) {
                            call_names.push(name.to_string());
                        }
                        if let Some(args) = block.get("arguments") {
                            let s = args.to_string();
                            if !s.is_empty() && s != "{}" {
                                call_args.push(s);
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
        _ => {}
    }

    Some(ExtractedMessage {
        role: role.to_string(),
        tool_name,
        tool_calls: call_names.join(","),
        tool_args: call_args.join("\n"),
        content: text_parts.join("\n"),
    })
}

fn extract_text_blocks(blocks: &[Value]) -> String {
    blocks
        .iter()
        .filter_map(|b| {
            (b.get("type").and_then(Value::as_str) == Some("text"))
                .then(|| b.get("text").and_then(Value::as_str))
                .flatten()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn metadata_is_subagent(metadata_json: Option<&str>) -> bool {
    let Some(raw) = metadata_json else {
        return false;
    };
    let Ok(val) = serde_json::from_str::<Value>(raw) else {
        return false;
    };
    val.get("executionOrigin")
        .or_else(|| val.get("execution_origin"))
        .and_then(Value::as_str)
        .is_some_and(|s| s.eq_ignore_ascii_case("subagent"))
        || val
            .get("subagent")
            .and_then(Value::as_bool)
            .unwrap_or(false)
}

fn derive_project_name(cwd: &str) -> String {
    Path::new(cwd)
        .file_name()
        .and_then(|s| s.to_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("workspace")
        .to_string()
}

fn derive_source_name(metadata_json: Option<&str>) -> String {
    metadata_json
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|val| {
            val.get("source")
                .and_then(Value::as_str)
                .map(ToString::to_string)
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "cli".to_string())
}

fn truncate_title(content: &str) -> String {
    let line = content
        .lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .unwrap_or("");
    let chars: String = line.chars().take(100).collect();
    chars
}

fn split_tool_calls(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect()
}

fn format_iso_ms(ms: i64) -> String {
    Timestamp::from_millisecond(ms)
        .ok()
        .map(|ts| {
            ts.to_zoned_datetime(TimeZone::UTC)
                .strftime("%Y-%m-%dT%H:%M:%SZ")
                .to_string()
        })
        .unwrap_or_else(|| "1970-01-01T00:00:00Z".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi_core::{
        AssistantMessage, ContentBlock, Message, ModelId, ProviderId, StopReason, TextContent,
        ToolCall, Usage, UserMessage,
    };
    use pi_session_core::{SessionHeader, SessionRepository, SessionState};
    use pi_session_store::SqliteSessionRepo;

    #[tokio::test]
    async fn incremental_fts5_indexes_only_user_sessions_and_supports_all_four_shapes() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("sessions.db");
        let fts_path = dir.path().join("cache/session-search-fts.db");
        let repo = SqliteSessionRepo::open(&db_path, None).unwrap();

        // 1. Create a top-level user session
        let mut user_header = SessionHeader::new("user-sess-1");
        user_header.created_at = 1_700_000_000_000;
        user_header
            .set_metadata_value(
                "cwd",
                Some(&dir.path().join("my-repo").display().to_string()),
            )
            .unwrap();
        let mut user_journal = repo.create(&user_header).await.unwrap();
        let mut user_state = SessionState::new();
        let (m1_id, b1) = user_state
            .prepare_append_message(Message::user(UserMessage::text(
                "Investigate postgresql deadlock in checkout worker",
                1_700_000_001_000,
            )))
            .unwrap();
        user_state.apply(b1);
        let assistant = AssistantMessage {
            duration_ms: None,
            ttft_ms: None,
            thinking_level: None,
            provider_thinking_level: None,
            content: vec![
                ContentBlock::Text(TextContent::new(
                    "Found lock inversion between orders and inventory tables.",
                )),
                ContentBlock::ToolCall(Box::new(ToolCall::new(
                    "tc-1",
                    "grep",
                    pi_core::json::parse_raw_value(br#"{"pattern":"SELECT FOR UPDATE"}"#).unwrap(),
                ))),
            ],
            api: "openai-completions".into(),
            provider: ProviderId::new("openai"),
            model: ModelId::new("gpt-5"),
            response_model: None,
            response_id: None,
            diagnostics: None,
            usage: Usage::default(),
            stop_reason: StopReason::Stop,
            error_message: None,
            deferred: None,
            raw_stop_reason: None,
            end_turn: None,
            timestamp_ms: 1_700_000_002_000,
        };
        let (_m2_id, b2) = user_state
            .prepare_append_message(Message::assistant(assistant))
            .unwrap();
        user_state.apply(b2);
        let user_mutations = user_state.mutations();
        user_journal
            .materialize(&user_header, &user_mutations)
            .await
            .unwrap();

        // 2. Create an isolated subagent session (must be excluded!)
        let mut sub_header = SessionHeader::new("sub-sess-1");
        sub_header.created_at = 1_700_000_005_000;
        let mut sub_journal = repo
            .create_child(user_journal.location(), &sub_header)
            .await
            .unwrap();
        let mut sub_state = SessionState::new();
        let (_, sb1) = sub_state
            .prepare_append_message(Message::user(UserMessage::text(
                "secret_subagent_only_needle_xyz",
                1_700_000_006_000,
            )))
            .unwrap();
        sub_state.apply(sb1);
        let sub_mutations = sub_state.mutations();
        sub_journal
            .materialize(&sub_header, &sub_mutations)
            .await
            .unwrap();

        let index = SessionSearchIndex::new(db_path, fts_path);
        assert_eq!(index.sync_incremental().unwrap(), 2);
        // Second sync is an O(1) no-op watermark check.
        assert_eq!(index.sync_incremental().unwrap(), 0);

        // Shape 1: Browse
        let browse = index
            .query(&SessionQuery {
                query: None,
                session_id: None,
                around_message_id: None,
                window: 5,
                role_filter: Vec::new(),
                project: None,
                source: None,
                since: None,
                offset: 0,
                limit: 10,
                snippet_chars: 1200,
            })
            .unwrap();
        match browse {
            SessionQueryResult::Browse { sessions, .. } => {
                assert_eq!(sessions.len(), 1);
                assert_eq!(sessions[0].session_id, "user-sess-1");
            }
            other => panic!("expected Browse, got {other:?}"),
        }

        // Shape 2: Discovery (matches user session, excludes subagent needle)
        let discovery = index
            .query(&SessionQuery {
                query: Some("deadlock".into()),
                session_id: None,
                around_message_id: None,
                window: 5,
                role_filter: Vec::new(),
                project: None,
                source: None,
                since: None,
                offset: 0,
                limit: 10,
                snippet_chars: 1200,
            })
            .unwrap();
        match discovery {
            SessionQueryResult::Discovery { hits, .. } => {
                assert_eq!(hits.len(), 1);
                assert_eq!(hits[0].session_id, "user-sess-1");
                assert_eq!(hits[0].message_id, m1_id);
            }
            other => panic!("expected Discovery, got {other:?}"),
        }

        let sub_hit = index
            .query(&SessionQuery {
                query: Some("secret_subagent_only_needle_xyz".into()),
                session_id: None,
                around_message_id: None,
                window: 5,
                role_filter: Vec::new(),
                project: None,
                source: None,
                since: None,
                offset: 0,
                limit: 10,
                snippet_chars: 1200,
            })
            .unwrap();
        match sub_hit {
            SessionQueryResult::Discovery { hits, .. } => {
                assert!(
                    hits.is_empty(),
                    "subagent transcripts must never be indexed"
                );
            }
            other => panic!("expected empty Discovery, got {other:?}"),
        }

        // Shape 3: Read
        let read = index
            .query(&SessionQuery {
                query: None,
                session_id: Some("user-sess-1".into()),
                around_message_id: None,
                window: 5,
                role_filter: Vec::new(),
                project: None,
                source: None,
                since: None,
                offset: 0,
                limit: 20,
                snippet_chars: 1200,
            })
            .unwrap();
        match read {
            SessionQueryResult::Read { messages, .. } => assert_eq!(messages.len(), 2),
            other => panic!("expected Read, got {other:?}"),
        }

        // Shape 4: Scroll
        let scroll = index
            .query(&SessionQuery {
                query: None,
                session_id: Some("user-sess-1".into()),
                around_message_id: Some(m1_id),
                window: 1,
                role_filter: Vec::new(),
                project: None,
                source: None,
                since: None,
                offset: 0,
                limit: 10,
                snippet_chars: 1200,
            })
            .unwrap();
        match scroll {
            SessionQueryResult::Scroll {
                anchor_seq,
                messages,
                ..
            } => {
                assert_eq!(anchor_seq, 1);
                assert_eq!(messages.len(), 2);
            }
            other => panic!("expected Scroll, got {other:?}"),
        }
    }

    #[test]
    fn resolve_escapes_like_wildcards_role_filter_runs_before_limit_and_corrupt_db_errors() {
        let dir = tempfile::tempdir().unwrap();
        let sessions_db = dir.path().join("sessions.db");
        let fts_db = dir.path().join("cache/session-search-fts.db");

        // Create a valid sessions.db with 1 session containing 205 assistant matches and 1 user match
        let conn = Connection::open(&sessions_db).unwrap();
        conn.execute_batch(
            "CREATE TABLE sessions (
                session_id TEXT PRIMARY KEY,
                cwd TEXT,
                created_at_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL,
                parent_session_id TEXT,
                isolated_parent_key TEXT,
                metadata_json TEXT
            );
            CREATE TABLE session_entries (
                session_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                entry_id TEXT NOT NULL,
                kind TEXT NOT NULL,
                timestamp_ms INTEGER NOT NULL,
                payload_json TEXT NOT NULL,
                PRIMARY KEY (session_id, seq)
            );",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO sessions VALUES ('alpha-session-1', '/tmp/proj', 1000, 2000, NULL, NULL, NULL)",
            [],
        )
        .unwrap();
        for seq in 1..=205_i64 {
            conn.execute(
                "INSERT INTO session_entries VALUES (?1, ?2, ?3, 'message', ?4, ?5)",
                params![
                    "alpha-session-1",
                    seq,
                    format!("e-{seq}"),
                    1000 + seq,
                    r#"{"message":{"role":"assistant","content":[{"type":"text","text":"needle token match"}]}}"#
                ],
            )
            .unwrap();
        }
        conn.execute(
            "INSERT INTO session_entries VALUES ('alpha-session-1', 206, 'e-user', 'message', 1000, ?1)",
            params![r#"{"message":{"role":"user","content":[{"type":"text","text":"needle token match"}]}}"#],
        )
        .unwrap();
        drop(conn);

        let index = SessionSearchIndex::new(sessions_db, fts_db);

        // 1. Wildcard `%` must NOT match `alpha-session-1`
        let wildcard = index
            .query(&SessionQuery {
                query: None,
                session_id: Some("%".into()),
                around_message_id: None,
                window: 5,
                role_filter: Vec::new(),
                project: None,
                source: None,
                since: None,
                offset: 0,
                limit: 10,
                snippet_chars: 1200,
            })
            .unwrap();
        assert!(
            matches!(wildcard, SessionQueryResult::NotFound { .. }),
            "LIKE wildcard `%` must not match arbitrary sessions: {wildcard:?}"
        );

        // 2. role_filter = ["user"] must find the user hit even behind 205 assistant hits
        let filtered = index
            .query(&SessionQuery {
                query: Some("needle".into()),
                session_id: None,
                around_message_id: None,
                window: 5,
                role_filter: vec!["user".into()],
                project: None,
                source: None,
                since: None,
                offset: 0,
                limit: 10,
                snippet_chars: 1200,
            })
            .unwrap();
        match filtered {
            SessionQueryResult::Discovery { hits, .. } => {
                assert_eq!(
                    hits.len(),
                    1,
                    "role_filter must be applied in SQL before LIMIT 200"
                );
                assert_eq!(hits[0].role, "user");
            }
            other => panic!("expected Discovery, got {other:?}"),
        }

        // 3. Corrupt sessions.db must surface an Err instead of silently returning Ok(0)
        let bad_dir = tempfile::tempdir().unwrap();
        let bad_sessions = bad_dir.path().join("sessions.db");
        std::fs::write(&bad_sessions, b"this is definitely not a sqlite database").unwrap();
        let bad_index = SessionSearchIndex::new(bad_sessions, bad_dir.path().join("cache/fts.db"));
        assert!(
            bad_index.stats().is_err(),
            "corrupt sessions.db must return an error instead of silently returning empty"
        );
    }
}
