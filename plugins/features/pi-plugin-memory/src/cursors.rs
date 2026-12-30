use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use jiff::Timestamp;
use jiff::tz::TimeZone;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::WikiMemoryError;
use crate::fs_guard::{
    PublishLockGuard, acquire_publish_lock, atomic_write_private_file_0600,
    read_private_file_nofollow,
};
use crate::inbox_notes::InboxSnapshot;

pub(crate) const CURSORS_FILENAME: &str = "cursors.json";
pub(crate) const STAGING_DIRNAME: &str = "staging";
pub(crate) const REPORT_FILENAME: &str = "report.json";
const MAX_STATE_JSON_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionCursorStatus {
    #[default]
    Idle,
    AnalyzedPendingReduce,
    NoSignal,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionCursorEntry {
    pub session_id: String,
    pub source_kind: String,
    pub jsonl_path: PathBuf,
    pub committed_byte_offset: u64,
    pub analyzed_byte_offset: u64,
    pub last_mtime_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_candidate_path: Option<PathBuf>,
    pub status: SessionCursorStatus,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CursorTable {
    #[serde(default = "default_version")]
    pub version: u32,
    #[serde(default)]
    pub sessions: BTreeMap<String, SessionCursorEntry>,
}

impl Default for CursorTable {
    fn default() -> Self {
        Self {
            version: 1,
            sessions: BTreeMap::new(),
        }
    }
}

fn default_version() -> u32 {
    1
}

impl CursorTable {
    pub fn load(store_dir: &Path) -> Result<Self, WikiMemoryError> {
        let path = store_dir.join(CURSORS_FILENAME);
        let Some(bytes) = read_private_file_nofollow(&path, MAX_STATE_JSON_BYTES, "cursors.json")?
        else {
            return Ok(Self::default());
        };
        let table: Self = serde_json::from_slice(&bytes)?;
        Ok(table)
    }

    pub fn save_locked(
        &self,
        store_dir: &Path,
        _lock: &PublishLockGuard,
    ) -> Result<(), WikiMemoryError> {
        let path = store_dir.join(CURSORS_FILENAME);
        let bytes = serde_json::to_vec_pretty(self)?;
        atomic_write_private_file_0600(&path, &bytes)
    }

    /// Returns the byte offset from which incremental scanning should resume for `session_id`.
    /// Resets safely to `0` if the file was truncated or rewritten shorter than `analyzed_byte_offset`.
    pub fn effective_scan_offset_for_file_len(&self, session_id: &str, file_len: u64) -> u64 {
        let Some(entry) = self.sessions.get(session_id) else {
            return 0;
        };
        if file_len < entry.analyzed_byte_offset {
            0
        } else {
            entry.analyzed_byte_offset
        }
    }

    /// Counts sessions currently holding unconsolidated Phase 1 candidates whose candidate file exists.
    pub fn pending_reduce_count(&self) -> usize {
        self.sessions
            .values()
            .filter(|entry| {
                entry.status == SessionCursorStatus::AnalyzedPendingReduce
                    && entry
                        .pending_candidate_path
                        .as_ref()
                        .is_some_and(|p| p.is_file())
            })
            .count()
    }

    /// Collects all live unconsolidated Phase 1 candidates `(session_id, candidate_path)`.
    pub fn pending_reduce_candidates(&self) -> Vec<(String, PathBuf)> {
        self.sessions
            .values()
            .filter_map(|entry| {
                if entry.status == SessionCursorStatus::AnalyzedPendingReduce
                    && let Some(ref path) = entry.pending_candidate_path
                    && path.is_file()
                {
                    return Some((entry.session_id.clone(), path.clone()));
                }
                None
            })
            .collect()
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_phase1_analyzed(
        &mut self,
        session_id: &str,
        source_kind: &str,
        jsonl_path: PathBuf,
        analyzed_offset: u64,
        last_mtime_ms: i64,
        candidate_path: PathBuf,
        now_ms: i64,
    ) {
        let prev_committed = self
            .sessions
            .get(session_id)
            .map(|e| e.committed_byte_offset)
            .unwrap_or(0)
            .min(analyzed_offset);
        self.sessions.insert(
            session_id.to_owned(),
            SessionCursorEntry {
                session_id: session_id.to_owned(),
                source_kind: source_kind.to_owned(),
                jsonl_path,
                committed_byte_offset: prev_committed,
                analyzed_byte_offset: analyzed_offset,
                last_mtime_ms,
                pending_candidate_path: Some(candidate_path),
                status: SessionCursorStatus::AnalyzedPendingReduce,
                updated_at_ms: now_ms,
            },
        );
    }

    pub fn record_phase1_no_signal(
        &mut self,
        session_id: &str,
        source_kind: &str,
        jsonl_path: PathBuf,
        offset: u64,
        last_mtime_ms: i64,
        now_ms: i64,
    ) {
        self.sessions.insert(
            session_id.to_owned(),
            SessionCursorEntry {
                session_id: session_id.to_owned(),
                source_kind: source_kind.to_owned(),
                jsonl_path,
                committed_byte_offset: offset,
                analyzed_byte_offset: offset,
                last_mtime_ms,
                pending_candidate_path: None,
                status: SessionCursorStatus::NoSignal,
                updated_at_ms: now_ms,
            },
        );
    }

    pub fn commit_run_sessions(&mut self, session_ids: &[String], now_ms: i64) {
        for sid in session_ids {
            if let Some(entry) = self.sessions.get_mut(sid) {
                entry.committed_byte_offset = entry.analyzed_byte_offset;
                entry.pending_candidate_path = None;
                entry.status = SessionCursorStatus::Idle;
                entry.updated_at_ms = now_ms;
            }
        }
    }

    pub fn discard_run_sessions(&mut self, session_ids: &[String], now_ms: i64) {
        for sid in session_ids {
            if let Some(entry) = self.sessions.get_mut(sid) {
                entry.committed_byte_offset = entry.analyzed_byte_offset;
                entry.pending_candidate_path = None;
                entry.status = SessionCursorStatus::Idle;
                entry.updated_at_ms = now_ms;
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StagingRunStatus {
    Running,
    PendingReview,
    Applied,
    Discarded,
    Superseded,
    Failed,
    DryRun,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StagingReport {
    pub run_id: String,
    pub base_revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_revision: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub focus: Option<String>,
    pub status: StagingRunStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary_markdown: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff_markdown: Option<String>,
    #[serde(default)]
    pub added_pages: Vec<String>,
    #[serde(default)]
    pub modified_pages: Vec<String>,
    #[serde(default)]
    pub removed_pages: Vec<String>,
    #[serde(default)]
    pub analyzed_sessions: Vec<String>,
    #[serde(default)]
    pub pre_run_committed_offsets: BTreeMap<String, u64>,
    #[serde(default)]
    pub inbox_snapshot: InboxSnapshot,
    pub created_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

pub(crate) fn validate_run_id(run_id: &str) -> Result<(), WikiMemoryError> {
    let trimmed = run_id.trim();
    if trimmed.is_empty()
        || trimmed != run_id
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains("..")
        || trimmed.len() > 128
    {
        return Err(WikiMemoryError::InsecurePath(format!(
            "invalid staging run_id {run_id:?}"
        )));
    }
    Ok(())
}

/// Generates a fresh, filesystem-safe UUIDv7 Dreaming run identifier (`dream-<hex>`).
pub fn generate_dream_run_id() -> String {
    format!("dream-{}", Uuid::now_v7().simple())
}

/// Formats a Unix millisecond timestamp as an absolute UTC ISO date (`YYYY-MM-DD`).
pub fn format_utc_date_iso(now_ms: i64) -> String {
    Timestamp::from_millisecond(now_ms)
        .unwrap_or_else(|_| Timestamp::now())
        .to_zoned_datetime(TimeZone::UTC)
        .strftime("%Y-%m-%d")
        .to_string()
}

pub fn load_staging_report(
    store_dir: &Path,
    run_id: &str,
) -> Result<Option<StagingReport>, WikiMemoryError> {
    validate_run_id(run_id)?;
    let path = store_dir
        .join(STAGING_DIRNAME)
        .join(run_id)
        .join(REPORT_FILENAME);
    let Some(bytes) = read_private_file_nofollow(&path, MAX_STATE_JSON_BYTES, "staging report")?
    else {
        return Ok(None);
    };
    let report: StagingReport = serde_json::from_slice(&bytes)?;
    Ok(Some(report))
}

pub fn save_staging_report(
    store_dir: &Path,
    report: &StagingReport,
) -> Result<(), WikiMemoryError> {
    validate_run_id(&report.run_id)?;
    let path = store_dir
        .join(STAGING_DIRNAME)
        .join(&report.run_id)
        .join(REPORT_FILENAME);
    let bytes = serde_json::to_vec_pretty(report)?;
    atomic_write_private_file_0600(&path, &bytes)
}

/// Finds the most recent staging report whose status is [`StagingRunStatus::PendingReview`].
pub fn find_pending_review_report(
    store_dir: &Path,
) -> Result<Option<StagingReport>, WikiMemoryError> {
    let staging_root = store_dir.join(STAGING_DIRNAME);
    match fs::symlink_metadata(&staging_root) {
        Ok(meta) => {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(WikiMemoryError::InsecurePath(format!(
                    "staging root {} must be a non-symlink directory",
                    staging_root.display()
                )));
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(WikiMemoryError::Io(err)),
    }

    let mut pending = Vec::new();
    for entry in fs::read_dir(&staging_root)? {
        let entry = entry?;
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        if meta.file_type().is_symlink() || !meta.is_dir() {
            continue;
        }
        let Some(run_id) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if validate_run_id(run_id).is_err() {
            continue;
        }
        if let Ok(Some(report)) = load_staging_report(store_dir, run_id)
            && report.status == StagingRunStatus::PendingReview
        {
            pending.push(report);
        }
    }

    pending.sort_by(|a, b| {
        b.created_at_ms
            .cmp(&a.created_at_ms)
            .then_with(|| b.run_id.cmp(&a.run_id))
    });
    Ok(pending.into_iter().next())
}

/// Marks any existing [`StagingRunStatus::PendingReview`] report as [`StagingRunStatus::Superseded`]
/// under `.publish.lock` and returns the superseded report (if one existed).
pub fn mark_pending_review_superseded(
    store_dir: &Path,
    now_ms: i64,
) -> Result<Option<StagingReport>, WikiMemoryError> {
    let _lock = acquire_publish_lock(store_dir)?;
    let Some(mut report) = find_pending_review_report(store_dir)? else {
        return Ok(None);
    };
    report.status = StagingRunStatus::Superseded;
    report.resolved_at_ms = Some(now_ms);
    save_staging_report(store_dir, &report)?;
    Ok(Some(report))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cursor_two_phase_commit_discard_and_truncation_reset() {
        let mut table = CursorTable::default();
        table.record_phase1_analyzed(
            "s1",
            "daemon",
            PathBuf::from("/tmp/s1.jsonl"),
            500,
            1_000,
            PathBuf::from("/tmp/staging/r1/candidates/s1.md"),
            1_000,
        );
        let entry = table.sessions.get("s1").unwrap();
        assert_eq!(entry.committed_byte_offset, 0);
        assert_eq!(entry.analyzed_byte_offset, 500);
        assert_eq!(entry.status, SessionCursorStatus::AnalyzedPendingReduce);
        assert!(entry.pending_candidate_path.is_some());

        // Truncated file (< analyzed_byte_offset) safely resets scan offset to 0
        assert_eq!(table.effective_scan_offset_for_file_len("s1", 300), 0);
        assert_eq!(table.effective_scan_offset_for_file_len("s1", 800), 500);

        // Discard advances committed_byte_offset so rejected diff does not re-nag every night
        table.discard_run_sessions(&["s1".to_owned()], 2_000);
        let entry = table.sessions.get("s1").unwrap();
        assert_eq!(entry.committed_byte_offset, 500);
        assert_eq!(entry.analyzed_byte_offset, 500);
        assert_eq!(entry.status, SessionCursorStatus::Idle);
        assert!(entry.pending_candidate_path.is_none());
    }
}
