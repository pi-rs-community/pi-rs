//! Lazy one-time migration of legacy `.jsonl` session trees into `sessions.db`
//! without deleting original `.jsonl` files.

use std::collections::HashMap;
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use pi_session_core::{HistoryError, decode_jsonl_bytes};
use pi_session_jsonl::comparable_path;
use rusqlite::Connection;

use crate::schema::sqlite_err;
use crate::writer::{LegacyImportItem, SqliteWriterHandle, prepare_session_insert};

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
pub(crate) fn sync_legacy_jsonl_tree(
    legacy_root: &Path,
    db_key_prefix: &str,
    reader: &Connection,
    writer: &SqliteWriterHandle,
) -> Result<usize, HistoryError> {
    if !legacy_root.exists() {
        return Ok(0);
    }
    let candidates = collect_legacy_jsonl_files(legacy_root);
    if candidates.is_empty() {
        return Ok(0);
    }

    let known = load_imported_stamps(reader)?;
    let pending: Vec<LegacyCandidate> = candidates
        .into_iter()
        .filter(|c| known.get(&c.canonical_path) != Some(&(c.mtime_ns, c.size)))
        .collect();
    if pending.is_empty() {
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
        if let Some(stem) = cand.path.file_stem().and_then(OsStr::to_str)
            && let Some(item) = decode_candidate(&cand, db_key_prefix, None)
        {
            if let Some(ref s) = item.session {
                stem_to_session_id.insert(stem.to_owned(), s.session_id.clone());
            }
            batch_items.push(item);
        }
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
        if let Some(item) = decode_candidate(&cand, db_key_prefix, parent_key) {
            batch_items.push(item);
        }
    }

    writer.import_legacy_batch_sync(batch_items)
}

fn decode_candidate(
    cand: &LegacyCandidate,
    db_key_prefix: &str,
    isolated_parent_key: Option<String>,
) -> Option<LegacyImportItem> {
    let bytes = std::fs::read(&cand.path).ok()?;
    let decoded = decode_jsonl_bytes(Arc::from(bytes)).ok()?;
    let loaded = decoded.into_loaded(Some(cand.mtime_ms as f64));
    let storage_key = match &isolated_parent_key {
        Some(parent_key) => format!("{parent_key}/isolated/{}", loaded.header.id),
        None => format!("{db_key_prefix}/{}", loaded.header.id),
    };
    let updated_at_ms = cand.mtime_ms.max(loaded.header.created_at);
    let session = prepare_session_insert(
        &loaded.header,
        storage_key,
        isolated_parent_key,
        None,
        updated_at_ms,
        &loaded.mutations,
    )
    .ok()?;
    Some(LegacyImportItem {
        path: cand.canonical_path.clone(),
        mtime_ns: cand.mtime_ns,
        size: cand.size,
        session: Some(session),
    })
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
            let path = entry.path();
            let Ok(meta) = entry.metadata() else {
                continue;
            };
            if meta.is_dir() {
                let dir_name = entry.file_name();
                let dir_str = dir_name.to_string_lossy();
                if let Some(stem) = dir_str.strip_suffix(".isolated") {
                    if depth <= 2 {
                        stack.push((path, depth + 1, Some(stem.to_owned())));
                    }
                } else if depth == 0 {
                    stack.push((path, 1, None));
                }
            } else if meta.is_file() && path.extension() == Some(OsStr::new("jsonl")) {
                let mtime_dur = meta
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                    .unwrap_or_default();
                let mtime_ns = i64::try_from(mtime_dur.as_nanos()).unwrap_or(i64::MAX);
                let mtime_ms = i64::try_from(mtime_dur.as_millis()).unwrap_or(0);
                let size = i64::try_from(meta.len()).unwrap_or(i64::MAX);
                let canonical_path = comparable_path(&path).to_string_lossy().into_owned();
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
