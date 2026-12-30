//! Lazy one-time migration of legacy `.jsonl` session trees into `sessions.db`
//! without deleting original `.jsonl` files.

use std::collections::HashMap;
use std::ffi::OsStr;
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::UNIX_EPOCH;

use pi_core::{ContentBlock, Message};
use pi_session_core::{HistoryError, SessionEntry, SessionMutation, decode_jsonl_bytes};
use rusqlite::Connection;

use crate::jsonl::comparable_path;

use crate::sqlite::schema::sqlite_err;
use crate::sqlite::writer::{LegacyImportItem, SqliteWriterHandle, prepare_session_insert};

const MAX_LEGACY_SCAN_DEPTH: usize = 8;

struct LegacyCandidate {
    path: PathBuf,
    canonical_path: String,
    mtime_ns: i64,
    size: i64,
    mtime_ms: i64,
    isolated_parent_stem: Option<String>,
}

/// Scans `legacy_root` for `.jsonl` session files not yet recorded in `imported_jsonl_files`
/// with matching `(mtime_ns, size)`, decodes them, and imports them into `sessions.db`.
pub(crate) fn sync_legacy_jsonl_tree<'a>(
    legacy_root: &Path,
    db_key_prefix: &str,
    with_reader: impl FnOnce(
        &dyn Fn(&Connection) -> Result<HashMap<String, (i64, i64)>, HistoryError>,
    ) -> Result<HashMap<String, (i64, i64)>, HistoryError>
    + 'a,
    writer: &SqliteWriterHandle,
    last_tree_hash: &AtomicU64,
) -> Result<usize, HistoryError> {
    if !legacy_root.exists() {
        return Ok(0);
    }
    let candidates = collect_legacy_jsonl_files(legacy_root);
    if candidates.is_empty() {
        return Ok(0);
    }

    let tree_hash = hash_legacy_candidates(&candidates);
    if tree_hash != 0 && last_tree_hash.load(Ordering::Acquire) == tree_hash {
        return Ok(0);
    }

    let known = with_reader(&load_imported_stamps)?;
    let pending: Vec<LegacyCandidate> = candidates
        .into_iter()
        .filter(|c| known.get(&c.canonical_path) != Some(&(c.mtime_ns, c.size)))
        .collect();
    if pending.is_empty() {
        last_tree_hash.store(tree_hash, Ordering::Release);
        return Ok(0);
    }

    // Separate top-level sessions before isolated child sessions (`<parent>.isolated/*.jsonl`)
    // so parent storage keys can be resolved cleanly.
    let mut top_level = Vec::new();
    let mut children = Vec::new();
    for item in pending {
        if item.isolated_parent_stem.is_some() {
            children.push(item);
        } else {
            top_level.push(item);
        }
    }

    let mut stem_to_session_id: HashMap<String, String> = HashMap::new();
    let mut batch_items = Vec::with_capacity(top_level.len() + children.len());

    for cand in top_level {
        let item = decode_candidate(&cand, db_key_prefix, None);
        if let (Some(stem), Some(s)) = (
            cand.path.file_stem().and_then(OsStr::to_str),
            item.session.as_ref(),
        ) {
            stem_to_session_id.insert(stem.to_owned(), s.session_id.clone());
        }
        batch_items.push(item);
    }

    for cand in children {
        let parent_key = cand
            .isolated_parent_stem
            .as_deref()
            .and_then(|parent_stem| {
                stem_to_session_id
                    .get(parent_stem)
                    .cloned()
                    .or_else(|| infer_session_id_from_stem(parent_stem))
            })
            .map(|parent_id| format!("{db_key_prefix}/{parent_id}"));
        batch_items.push(decode_candidate(&cand, db_key_prefix, parent_key));
    }

    let imported = writer.import_legacy_batch_sync(batch_items)?;
    last_tree_hash.store(tree_hash, Ordering::Release);
    Ok(imported)
}

pub(crate) fn sync_single_jsonl_file(
    path: &Path,
    db_key_prefix: &str,
    writer: &SqliteWriterHandle,
) -> Result<bool, HistoryError> {
    let meta = std::fs::metadata(path)?;
    if !meta.is_file() {
        return Ok(false);
    }
    let mtime_dur = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .unwrap_or_default();
    let cand = LegacyCandidate {
        path: path.to_path_buf(),
        canonical_path: comparable_path(path).to_string_lossy().into_owned(),
        mtime_ns: i64::try_from(mtime_dur.as_nanos()).unwrap_or(i64::MAX),
        size: i64::try_from(meta.len()).unwrap_or(i64::MAX),
        mtime_ms: i64::try_from(mtime_dur.as_millis()).unwrap_or(0),
        isolated_parent_stem: None,
    };
    let item = decode_candidate(&cand, db_key_prefix, None);
    let count = writer.import_legacy_batch_sync(vec![item])?;
    Ok(count > 0)
}

fn hash_legacy_candidates(candidates: &[LegacyCandidate]) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    candidates.len().hash(&mut hasher);
    for c in candidates {
        c.canonical_path.hash(&mut hasher);
        c.mtime_ns.hash(&mut hasher);
        c.size.hash(&mut hasher);
    }
    let h = hasher.finish();
    if h == 0 { 1 } else { h }
}

fn decode_candidate(
    cand: &LegacyCandidate,
    db_key_prefix: &str,
    isolated_parent_key: Option<String>,
) -> LegacyImportItem {
    let skipped = || LegacyImportItem {
        path: cand.canonical_path.clone(),
        mtime_ns: cand.mtime_ns,
        size: cand.size,
        session: None,
    };
    let bytes = match std::fs::read(&cand.path) {
        Ok(bytes) => bytes,
        Err(err) => {
            eprintln!(
                "pi-session-sqlite: skipping unreadable legacy JSONL session {}: {err}",
                cand.path.display()
            );
            return skipped();
        }
    };
    let decoded = match decode_jsonl_bytes(Arc::from(bytes)) {
        Ok(decoded) => decoded,
        Err(err) => {
            eprintln!(
                "pi-session-sqlite: skipping corrupt legacy JSONL session {}: {err}",
                cand.path.display()
            );
            return skipped();
        }
    };
    let mut loaded = decoded.into_loaded(Some(cand.mtime_ms as f64));
    let is_subagent_marker = has_subagent_user_marker(&loaded.mutations);
    let effective_isolated_parent_key = isolated_parent_key.or_else(|| {
        is_subagent_marker.then(|| format!("{db_key_prefix}/__isolated_subagent__"))
    });
    if effective_isolated_parent_key.is_some() {
        let existing_kind = loaded
            .header
            .metadata
            .as_deref()
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw.get()).ok())
            .and_then(|v| {
                v.get("pi-rs.session-kind")
                    .and_then(serde_json::Value::as_str)
                    .map(ToOwned::to_owned)
            });
        if existing_kind.is_none() {
            let _ = loaded
                .header
                .set_metadata_value("pi-rs.session-kind", Some(&"subagent"));
        }
    }
    let storage_key = match &effective_isolated_parent_key {
        Some(parent_key) => format!("{parent_key}/isolated/{}", loaded.header.id),
        None => format!("{db_key_prefix}/{}", loaded.header.id),
    };
    let updated_at_ms = cand.mtime_ms.max(loaded.header.created_at);
    let session = match prepare_session_insert(
        &loaded.header,
        storage_key,
        effective_isolated_parent_key,
        None,
        updated_at_ms,
        &loaded.mutations,
    ) {
        Ok(session) => session,
        Err(err) => {
            eprintln!(
                "pi-session-sqlite: skipping invalid legacy JSONL session {}: {err}",
                cand.path.display()
            );
            return skipped();
        }
    };
    LegacyImportItem {
        path: cand.canonical_path.clone(),
        mtime_ns: cand.mtime_ns,
        size: cand.size,
        session: Some(session),
    }
}

fn has_subagent_user_marker(mutations: &[SessionMutation]) -> bool {
    for mutation in mutations {
        if let SessionMutation::Entry { record, .. } = mutation
            && let SessionEntry::Message(msg_entry) = record.entry.as_ref()
            && let Some(Message::User(user)) = msg_entry.message.as_standard()
        {
            return user.content.iter().any(|block| match block {
                ContentBlock::Text(text) => text.text.trim_start().starts_with("<!-- pi-rs-agent:"),
                _ => false,
            });
        }
    }
    false
}

pub(crate) fn infer_parent_session_id_from_isolated_path(path: &str) -> Option<String> {
    let mut prev_component: Option<&str> = None;
    for component in Path::new(path).components() {
        let Some(name) = component.as_os_str().to_str() else {
            prev_component = None;
            continue;
        };
        if name == "isolated" {
            if let Some(parent_stem) = prev_component {
                return infer_session_id_from_stem(parent_stem);
            }
            return None;
        }
        if let Some(parent_stem) = name.strip_suffix(".isolated") {
            return infer_session_id_from_stem(parent_stem);
        }
        prev_component = Some(name);
    }
    None
}

fn infer_session_id_from_stem(stem: &str) -> Option<String> {
    if let Some((_, suffix)) = stem.split_once('_')
        && !suffix.is_empty()
    {
        return Some(suffix.to_owned());
    }
    (!stem.is_empty()).then(|| stem.to_owned())
}

fn load_imported_stamps(conn: &Connection) -> Result<HashMap<String, (i64, i64)>, HistoryError> {
    let mut stmt = conn
        .prepare_cached("SELECT path, mtime_ns, size FROM imported_jsonl_files")
        .map_err(|err| sqlite_err("failed to query imported_jsonl_files", err))?;
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                (row.get::<_, i64>(1)?, row.get::<_, i64>(2)?),
            ))
        })
        .map_err(|err| sqlite_err("failed to read imported_jsonl_files", err))?;
    let mut map = HashMap::new();
    for row in rows {
        let (path, stamp) =
            row.map_err(|err| sqlite_err("failed to decode imported stamp", err))?;
        map.insert(path, stamp);
    }
    Ok(map)
}

fn collect_legacy_jsonl_files(root: &Path) -> Vec<LegacyCandidate> {
    let mut out = Vec::new();
    let mut stack: Vec<(PathBuf, usize, Option<String>)> = vec![(root.to_path_buf(), 0, None)];
    while let Some((dir, depth, isolated_parent_stem)) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.filter_map(Result::ok) {
            let Ok(ft) = entry.file_type() else {
                continue;
            };
            if ft.is_symlink() {
                continue;
            }
            let path = entry.path();
            if ft.is_dir() {
                if depth >= MAX_LEGACY_SCAN_DEPTH {
                    continue;
                }
                let dir_name = entry.file_name();
                let dir_str = dir_name.to_string_lossy();
                if dir_str == "isolated" {
                    let parent_stem = dir
                        .file_name()
                        .and_then(OsStr::to_str)
                        .filter(|s| !s.is_empty())
                        .map(ToOwned::to_owned);
                    stack.push((path, depth + 1, parent_stem));
                } else if let Some(stem) = dir_str.strip_suffix(".isolated") {
                    stack.push((path, depth + 1, Some(stem.to_owned())));
                } else if isolated_parent_stem.is_none() {
                    stack.push((path, depth + 1, None));
                }
            } else if ft.is_file() && path.extension() == Some(OsStr::new("jsonl")) {
                let Ok(meta) = entry.metadata() else {
                    continue;
                };
                let mtime_dur = meta
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                    .unwrap_or_default();
                let mtime_ns = i64::try_from(mtime_dur.as_nanos()).unwrap_or(i64::MAX);
                let mtime_ms = i64::try_from(mtime_dur.as_millis()).unwrap_or(0);
                let size = i64::try_from(meta.len()).unwrap_or(i64::MAX);
                // `root` is pre-canonicalized in `SqliteSessionRepo::open` and symlinks are skipped above,
                // so `path` is already canonical without a per-file `realpath` syscall.
                let canonical_path = path.to_string_lossy().into_owned();
                out.push(LegacyCandidate {
                    path,
                    canonical_path,
                    mtime_ns,
                    size,
                    mtime_ms,
                    isolated_parent_stem: isolated_parent_stem.clone(),
                });
            }
        }
    }
    out
}
