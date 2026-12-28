use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions};
use std::io::ErrorKind;
use std::path::Path;

use fs2::FileExt as _;
use serde::{Deserialize, Serialize};

use crate::WikiMemoryError;
use crate::config::PublishMode;
use crate::cursors::{
    CursorTable, StagingRunStatus, find_pending_review_report, load_staging_report,
    save_staging_report,
};
use crate::fs_guard::{acquire_publish_lock, ensure_private_dir_0700, reject_symlink_components};
use crate::inbox_notes::count_inbox_notes;
use crate::store::WikiMemoryStore;
use crate::transcripts::discover_incremental_sessions;
use crate::verify::{VerificationIssue, verify_staging_workspace};

const DREAM_RUN_LOCK_FILENAME: &str = ".dream.lock";

/// Exclusive advisory OS lock guard on `<store_dir>/.dream.lock`, shared across `pi-daemon`,
/// interactive Coding Auto-Dream, TUI `/dream`, and offline `pi memory dream`.
#[derive(Debug)]
pub struct DreamRunLockGuard {
    _file: File,
}

impl Drop for DreamRunLockGuard {
    fn drop(&mut self) {
        // Explicitly release the `flock` on the shared kernel open file description (`fileglob`)
        // before closing the fd so an in-flight `posix_spawn`/`fork` on another thread that
        // temporarily duplicated parent fds prior to `FD_CLOEXEC` at `execve` cannot keep the
        // advisory lock alive past `Drop`.
        let _ = self._file.unlock();
    }
}

/// Request parameters for triggering a Wiki Dreaming consolidation pass.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DreamRunRequest {
    pub force: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub focus: Option<String>,
    pub dry_run: bool,
}

/// Domain-neutral terminal status of a Wiki Dreaming execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WikiDreamOutcomeStatus {
    Completed,
    PendingReview,
    DryRun,
    SkippedNoActivity,
    SkippedBudget,
    Failed,
}

impl WikiDreamOutcomeStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::PendingReview => "pending_review",
            Self::DryRun => "dry_run",
            Self::SkippedNoActivity => "skipped_no_activity",
            Self::SkippedBudget => "skipped_budget",
            Self::Failed => "failed",
        }
    }
}

/// Pure domain-neutral report produced by the three-phase Wiki Dreaming orchestrator.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WikiDreamRunOutput {
    pub status: WikiDreamOutcomeStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    pub reviewed_sessions: usize,
    pub max_reviewed_mtime_ms: i64,
    pub base_revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_revision: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub organizer_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff_preview: Option<String>,
    pub index_changed: bool,
    #[serde(default)]
    pub added_pages: Vec<String>,
    #[serde(default)]
    pub modified_pages: Vec<String>,
    #[serde(default)]
    pub removed_pages: Vec<String>,
}

/// Confirmation returned by Dreaming review/rollback actions (`apply`, `discard`, `rollback`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WikiDreamActionResult {
    pub action: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<u64>,
    pub message: String,
}

/// Domain-neutral read-only snapshot of Wiki store revisions, inbox notes, pending review, and cursors.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WikiDreamStoreStatus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_revision: Option<u64>,
    pub page_count: usize,
    pub pending_inbox_notes: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_review_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_review_summary: Option<String>,
    pub unanalyzed_sessions: usize,
    pub analyzed_pending_reduce_sessions: usize,
    pub publish_mode: PublishMode,
}

/// Non-blockingly acquires the unified cross-process Dreaming lock `<store_dir>/.dream.lock` (`0600`).
/// Returns `Ok(None)` when another process (`pi-daemon`, sibling `pi` TUI, or `pi memory dream`)
/// is already running a Dreaming pass against this Wiki store.
pub fn try_acquire_dream_run_lock(
    store_dir: &Path,
) -> Result<Option<DreamRunLockGuard>, WikiMemoryError> {
    let file = open_dream_run_lock_file(store_dir)?;
    match file.try_lock_exclusive() {
        Ok(()) => Ok(Some(DreamRunLockGuard { _file: file })),
        Err(err) if is_lock_contention(&err) => Ok(None),
        Err(err) => Err(WikiMemoryError::Io(err)),
    }
}

fn is_lock_contention(error: &std::io::Error) -> bool {
    error.kind() == ErrorKind::WouldBlock
        || error.raw_os_error() == fs2::lock_contended_error().raw_os_error()
}

/// Blockingly acquires `<store_dir>/.dream.lock` (`0600`).
pub fn acquire_dream_run_lock(store_dir: &Path) -> Result<DreamRunLockGuard, WikiMemoryError> {
    let file = open_dream_run_lock_file(store_dir)?;
    file.lock_exclusive().map_err(WikiMemoryError::Io)?;
    Ok(DreamRunLockGuard { _file: file })
}

fn open_dream_run_lock_file(store_dir: &Path) -> Result<File, WikiMemoryError> {
    ensure_private_dir_0700(store_dir, "wiki store")?;
    let lock_path = store_dir.join(DREAM_RUN_LOCK_FILENAME);
    reject_symlink_components(&lock_path, "dream run lock")?;
    if let Ok(meta) = fs::symlink_metadata(&lock_path)
        && (meta.file_type().is_symlink() || !meta.is_file())
    {
        return Err(WikiMemoryError::InsecurePath(format!(
            "dream run lock {} must be a regular non-symlink file",
            lock_path.display()
        )));
    }

    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(0o600);
    }
    let file = opts.open(&lock_path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let _ = file.set_permissions(fs::Permissions::from_mode(0o600));
    }
    Ok(file)
}

/// Applies a `pending_review` staging run atomically under one `.publish.lock` critical section.
pub fn apply_staging_run(
    wiki_store: &WikiMemoryStore,
    run_id: &str,
    now_ms: i64,
) -> Result<WikiDreamActionResult, WikiMemoryError> {
    let store_dir = wiki_store.store_dir();
    let ptr = {
        let lock = acquire_publish_lock(store_dir)?;
        let mut report = load_staging_report(store_dir, run_id)?.ok_or_else(|| {
            WikiMemoryError::NotFound(format!("staging run `{run_id}` not found"))
        })?;
        if report.status != StagingRunStatus::PendingReview {
            return Err(WikiMemoryError::InvalidConfig(format!(
                "staging run `{run_id}` is `{:?}`, expected `pending_review`",
                report.status
            )));
        }

        let workspace_dir = wiki_store.staging_root().join(run_id).join("workspace");
        let verify_report =
            verify_staging_workspace(&workspace_dir, wiki_store.config().max_index_bytes, &[])?;
        if !verify_report.is_ok() {
            let details = format_verification_issues(&verify_report.issues);
            return Err(WikiMemoryError::Integrity(format!(
                "cannot apply staging run `{run_id}`: Phase 3 verification failed: {details}"
            )));
        }

        let ptr = wiki_store.publish_staging_workspace_locked(
            &lock,
            run_id,
            report.base_revision,
            &report.inbox_snapshot,
            now_ms,
        )?;

        let mut cursors = CursorTable::load(store_dir)?;
        cursors.commit_run_sessions(&report.analyzed_sessions, now_ms);
        cursors.save_locked(store_dir, &lock)?;
        report.status = StagingRunStatus::Applied;
        report.published_revision = Some(ptr.revision);
        report.resolved_at_ms = Some(now_ms);
        save_staging_report(store_dir, &report)?;
        ptr
    };

    let _ = wiki_store.gc_old_revisions_and_staging(wiki_store.config().dreaming.max_snapshots);
    Ok(WikiDreamActionResult {
        action: "apply".to_owned(),
        run_id: Some(run_id.to_owned()),
        revision: Some(ptr.revision),
        message: format!(
            "Applied Dreaming run `{run_id}` and published Wiki rev-{}",
            ptr.revision
        ),
    })
}

/// Discards a `pending_review` staging run atomically under one `.publish.lock` critical section.
pub fn discard_staging_run(
    wiki_store: &WikiMemoryStore,
    run_id: &str,
    now_ms: i64,
) -> Result<WikiDreamActionResult, WikiMemoryError> {
    let store_dir = wiki_store.store_dir();
    let current_rev = {
        let lock = acquire_publish_lock(store_dir)?;
        let mut report = load_staging_report(store_dir, run_id)?.ok_or_else(|| {
            WikiMemoryError::NotFound(format!("staging run `{run_id}` not found"))
        })?;
        if report.status != StagingRunStatus::PendingReview {
            return Err(WikiMemoryError::InvalidConfig(format!(
                "staging run `{run_id}` is `{:?}`, expected `pending_review`",
                report.status
            )));
        }

        let mut cursors = CursorTable::load(store_dir)?;
        cursors.discard_run_sessions(&report.analyzed_sessions, now_ms);
        cursors.save_locked(store_dir, &lock)?;
        report.status = StagingRunStatus::Discarded;
        report.resolved_at_ms = Some(now_ms);
        save_staging_report(store_dir, &report)?;
        wiki_store.current_revision()?.map(|p| p.revision)
    };

    let _ = wiki_store.gc_old_revisions_and_staging(wiki_store.config().dreaming.max_snapshots);
    Ok(WikiDreamActionResult {
        action: "discard".to_owned(),
        run_id: Some(run_id.to_owned()),
        revision: current_rev,
        message: format!("Discarded Dreaming run `{run_id}`"),
    })
}

/// Rolls back `current-revision.json` to `target_revision` (or the previous revision when `None`).
pub fn rollback_wiki_revision(
    wiki_store: &WikiMemoryStore,
    target_revision: Option<u64>,
    now_ms: i64,
) -> Result<WikiDreamActionResult, WikiMemoryError> {
    let ptr = wiki_store.rollback_to_revision(target_revision, now_ms)?;
    Ok(WikiDreamActionResult {
        action: "rollback".to_owned(),
        run_id: None,
        revision: Some(ptr.revision),
        message: format!("Rolled back Wiki pointer to rev-{}", ptr.revision),
    })
}

/// Computes a domain-neutral [`WikiDreamStoreStatus`] snapshot for `wiki_store`.
pub fn inspect_wiki_store_status(
    agent_dir: &Path,
    wiki_store: &WikiMemoryStore,
    active_session_ids: &BTreeSet<String>,
) -> Result<WikiDreamStoreStatus, WikiMemoryError> {
    let store_dir = wiki_store.store_dir();
    let cfg = wiki_store.config();
    let current_revision = wiki_store.current_revision()?.map(|p| p.revision);
    let page_count = wiki_store.current_page_count()?;
    let pending_inbox_notes = count_inbox_notes(store_dir)?;
    let pending_review = find_pending_review_report(store_dir)?;
    let cursors = CursorTable::load(store_dir)?;
    let discovered = discover_incremental_sessions(
        agent_dir,
        &cfg.dreaming,
        &cursors,
        active_session_ids,
        None,
    )?;

    Ok(WikiDreamStoreStatus {
        current_revision,
        page_count,
        pending_inbox_notes,
        pending_review_run_id: pending_review.as_ref().map(|r| r.run_id.clone()),
        pending_review_summary: pending_review.as_ref().and_then(|r| {
            r.summary_markdown
                .clone()
                .or_else(|| r.diff_markdown.clone())
        }),
        unanalyzed_sessions: discovered.len(),
        analyzed_pending_reduce_sessions: cursors.pending_reduce_count(),
        publish_mode: cfg.dreaming.publish_mode,
    })
}

pub fn format_verification_issues(issues: &[VerificationIssue]) -> String {
    issues
        .iter()
        .map(|issue| match issue.line {
            Some(line) => format!("{}:{} ({})", issue.rel_path, line, issue.detail),
            None => format!("{} ({})", issue.rel_path, issue.detail),
        })
        .collect::<Vec<_>>()
        .join("; ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dream_run_lock_drop_unlocks_immediately_even_when_spawn_holds_duplicated_ofd() {
        let dir = tempfile::tempdir().unwrap();
        let store_dir = dir.path().join("wiki-store");

        let guard = try_acquire_dream_run_lock(&store_dir)
            .unwrap()
            .expect("initial try_acquire_dream_run_lock must succeed");
        // Simulate an in-flight `posix_spawn` / `fork` on another thread duplicating the parent's
        // open file description (`fileglob`) before `FD_CLOEXEC` closes it during `execve`.
        let transient_child_dup = guard._file.try_clone().unwrap();
        drop(guard);

        let reacquired = try_acquire_dream_run_lock(&store_dir).unwrap();
        assert!(
            reacquired.is_some(),
            "dropping DreamRunLockGuard must explicitly unlock the OS file description immediately"
        );
        drop(reacquired);
        drop(transient_child_dup);
    }
}
