use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use pi_core::{AssistantMessage, ContentBlock, Message, StopReason};
use pi_session::{PiSession, PromptOutcome, SessionGenerationOverlay, SessionInput};
use sha2::{Digest as _, Sha256};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use crate::WikiMemoryError;
use crate::config::{PublishMode, WikiMemoryConfig};
use crate::cursors::{
    CursorTable, SessionCursorStatus, StagingReport, StagingRunStatus, find_pending_review_report,
    format_utc_date_iso, generate_dream_run_id, mark_pending_review_superseded,
    save_staging_report,
};
use crate::dream_ops::{
    DreamRunRequest, WikiDreamOutcomeStatus, WikiDreamRunOutput, format_verification_issues,
};
use crate::fs_guard::{
    acquire_publish_lock, atomic_write_private_file_0600, read_private_file_nofollow,
};
use crate::inbox_notes::snapshot_inbox_notes;
use crate::prompts::{build_analyzer_prompt, build_organizer_prompt, build_repair_prompt};
use crate::store::WikiMemoryStore;
use crate::transcripts::discover_incremental_sessions;
use crate::verify::{compute_staging_diff, verify_staging_workspace};

use super::sandbox::{
    ANALYZER_ALLOWED_TOOLS, build_analyzer_overlay, build_organizer_overlay,
    organizer_allowed_tools,
};

const MAX_CANDIDATE_FILE_BYTES: usize = 512 * 1024;

/// Narrow host adapter supplying ephemeral zero-shell sessions, optional model selection, and
/// optional zero-HTTP budget preflight checks to [`run_wiki_dream`].
#[async_trait]
pub trait DreamSessionHost: Send + Sync {
    /// Whether `hashline_edit` is enabled in the host's tool inventory.
    fn has_hashline(&self) -> bool {
        false
    }

    /// Optional zero-HTTP preflight budget check before allocating a staging run.
    fn preflight_budget_rejection(&self) -> Option<String> {
        None
    }

    /// Creates an isolated ephemeral session rooted at `workspace_dir` with `overlay`.
    async fn create_ephemeral_session(
        &self,
        overlay: SessionGenerationOverlay,
        workspace_dir: &Path,
    ) -> Result<PiSession, WikiMemoryError>;

    /// Closes an ephemeral session previously returned by [`Self::create_ephemeral_session`].
    async fn close_session(&self, session: &PiSession);

    /// Applies an optional `analyzerModel` / `organizerModel` override (`provider/id` or `id`).
    async fn apply_optional_model(
        &self,
        session: &PiSession,
        configured_model: &str,
        role_label: &str,
    );
}

enum Phase1Outcome {
    Signal {
        session_id: String,
        candidate_path: PathBuf,
        mtime_ms: i64,
    },
    NoSignal {
        session_id: String,
        mtime_ms: i64,
    },
    BudgetAborted(String),
    Failed {
        session_id: String,
        reason: String,
    },
    Cancelled,
}

/// Runs the domain-neutral three-phase dynamic Wiki Dreaming Map-Reduce workflow:
/// - **Phase 0**: `pending_review` guard/supersede, incremental `.jsonl` discovery, budget preflight, staging workspace init.
/// - **Phase 1**: Bounded-parallel zero-shell `transcript-analyzer` Map workers with immediate per-session cursor commits.
/// - **Phase 2**: Zero-token `NO_SIGNAL` short-circuit or zero-shell `memory-organizer` global Reduce.
/// - **Phase 3**: `0700`/`0600` tree mode normalization, deterministic verification + secret scan, and at most 1 repair turn.
/// - **Phase 4**: Staging diff generation plus `DryRun`, `Review`, or single-lock `Auto` publish & GC.
pub async fn run_wiki_dream(
    agent_dir: &Path,
    wiki_store: &Arc<WikiMemoryStore>,
    host: Arc<dyn DreamSessionHost>,
    req: DreamRunRequest,
    active_session_ids: &BTreeSet<String>,
    now_ms: i64,
) -> Result<WikiDreamRunOutput, WikiMemoryError> {
    let wiki_cfg: WikiMemoryConfig = wiki_store.config().clone();
    let dream_cfg = &wiki_cfg.dreaming;
    let store_dir = wiki_store.store_dir().to_path_buf();
    let clean_focus = req
        .focus
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    let current_base_rev = wiki_store
        .current_revision()?
        .map(|p| p.revision)
        .unwrap_or(0);

    // Phase 0A: Handle existing `pending_review` staging run.
    let mut superseded_report: Option<StagingReport> = None;
    let mut force_reanalyze_offsets: Option<BTreeMap<String, u64>> = None;

    if let Some(existing_pending) = find_pending_review_report(&store_dir)? {
        if !req.force && !req.dry_run {
            let summary = existing_pending
                .summary_markdown
                .clone()
                .or_else(|| existing_pending.diff_markdown.clone())
                .unwrap_or_else(|| {
                    format!(
                        "Dreaming run `{}` is awaiting review.",
                        existing_pending.run_id
                    )
                });
            return Ok(WikiDreamRunOutput {
                status: WikiDreamOutcomeStatus::PendingReview,
                run_id: Some(existing_pending.run_id),
                reviewed_sessions: existing_pending.analyzed_sessions.len(),
                max_reviewed_mtime_ms: 0,
                base_revision: existing_pending.base_revision,
                published_revision: None,
                summary: Some(summary),
                organizer_summary: existing_pending.summary_markdown,
                diff_preview: existing_pending.diff_markdown,
                index_changed: false,
                added_pages: existing_pending.added_pages,
                modified_pages: existing_pending.modified_pages,
                removed_pages: existing_pending.removed_pages,
            });
        }
        if !req.dry_run
            && let Some(old) = mark_pending_review_superseded(&store_dir, now_ms)?
        {
            if clean_focus.is_some() {
                force_reanalyze_offsets = Some(old.pre_run_committed_offsets.clone());
            }
            superseded_report = Some(old);
        }
    }

    // Phase 0B: Load cursors, discover incremental sessions, and inspect pending inbox-notes.
    let cursors_before = CursorTable::load(&store_dir)?;
    if force_reanalyze_offsets.is_none() && req.force && clean_focus.is_some() {
        let mut pending_offsets = BTreeMap::new();
        for entry in cursors_before.sessions.values() {
            if entry.status == SessionCursorStatus::AnalyzedPendingReduce {
                pending_offsets.insert(entry.session_id.clone(), entry.committed_byte_offset);
            }
        }
        if !pending_offsets.is_empty() {
            force_reanalyze_offsets = Some(pending_offsets);
        }
    }

    let discovered = discover_incremental_sessions(
        agent_dir,
        dream_cfg,
        &cursors_before,
        active_session_ids,
        force_reanalyze_offsets.as_ref(),
    )?;

    let reanalyzed_ids: BTreeSet<String> =
        discovered.iter().map(|w| w.session_id.clone()).collect();

    let carried_over: Vec<(String, PathBuf)> = cursors_before
        .pending_reduce_candidates()
        .into_iter()
        .filter(|(sid, _)| !reanalyzed_ids.contains(sid))
        .collect();

    let inbox_peek = snapshot_inbox_notes(&store_dir)?;

    if !req.force
        && discovered.is_empty()
        && carried_over.is_empty()
        && inbox_peek.entries.is_empty()
    {
        return Ok(WikiDreamRunOutput {
            status: WikiDreamOutcomeStatus::SkippedNoActivity,
            run_id: None,
            reviewed_sessions: 0,
            max_reviewed_mtime_ms: 0,
            base_revision: current_base_rev,
            published_revision: None,
            summary: None,
            organizer_summary: None,
            diff_preview: None,
            index_changed: false,
            added_pages: Vec::new(),
            modified_pages: Vec::new(),
            removed_pages: Vec::new(),
        });
    }

    // Phase 0C: Zero-HTTP pre-flight Budget check before allocating staging work.
    if let Some(rejection_reason) = host.preflight_budget_rejection() {
        return Ok(WikiDreamRunOutput {
            status: WikiDreamOutcomeStatus::SkippedBudget,
            run_id: None,
            reviewed_sessions: 0,
            max_reviewed_mtime_ms: 0,
            base_revision: current_base_rev,
            published_revision: None,
            summary: Some(rejection_reason),
            organizer_summary: None,
            diff_preview: None,
            index_changed: false,
            added_pages: Vec::new(),
            modified_pages: Vec::new(),
            removed_pages: Vec::new(),
        });
    }

    // Phase 0D: Prepare isolated Staging workspace (`staging/<run_id>/{candidates/, workspace/}`).
    let run_id = generate_dream_run_id();
    let (base_rev, workspace_dir, inbox_snapshot) =
        wiki_store.prepare_staging_workspace(&run_id)?;
    let candidates_dir = wiki_store.staging_root().join(&run_id).join("candidates");
    let today_iso = format_utc_date_iso(now_ms);

    // Snapshot pre-run committed offsets so `--force --focus` can accurately re-analyze later.
    let mut pre_run_committed_offsets = BTreeMap::new();
    if let Some(ref old) = superseded_report {
        for (sid, off) in &old.pre_run_committed_offsets {
            pre_run_committed_offsets.insert(sid.clone(), *off);
        }
    }
    for work in &discovered {
        let committed = cursors_before
            .sessions
            .get(&work.session_id)
            .map(|e| e.committed_byte_offset)
            .unwrap_or(0);
        pre_run_committed_offsets
            .entry(work.session_id.clone())
            .or_insert(committed);
    }
    for (sid, _) in &carried_over {
        let committed = cursors_before
            .sessions
            .get(sid)
            .map(|e| e.committed_byte_offset)
            .unwrap_or(0);
        pre_run_committed_offsets
            .entry(sid.clone())
            .or_insert(committed);
    }

    let mut report = StagingReport {
        run_id: run_id.clone(),
        base_revision: base_rev,
        published_revision: None,
        focus: clean_focus.clone(),
        status: StagingRunStatus::Running,
        summary_markdown: None,
        diff_markdown: None,
        added_pages: Vec::new(),
        modified_pages: Vec::new(),
        removed_pages: Vec::new(),
        analyzed_sessions: Vec::new(),
        pre_run_committed_offsets,
        inbox_snapshot: inbox_snapshot.clone(),
        created_at_ms: now_ms,
        resolved_at_ms: None,
        error: None,
    };
    save_staging_report(&store_dir, &report)?;

    // Copy any carried-over Phase 1 candidates into this run's `candidates/` directory.
    let mut signal_candidate_paths: Vec<PathBuf> = Vec::new();
    let mut all_run_session_ids: BTreeSet<String> = BTreeSet::new();
    for (sid, old_cand_path) in &carried_over {
        if let Ok(Some(bytes)) =
            read_private_file_nofollow(old_cand_path, MAX_CANDIDATE_FILE_BYTES, "carried candidate")
        {
            let dest = candidates_dir.join(candidate_filename_for_session(sid));
            atomic_write_private_file_0600(&dest, &bytes)?;
            signal_candidate_paths.push(dest);
            all_run_session_ids.insert(sid.clone());
        }
    }

    // Capture prior Phase 1 findings for any `AnalyzedPendingReduce` session that grew via delta
    // append (`work.start_offset == prev.analyzed_byte_offset`, i.e., neither truncated nor
    // `--force --focus` re-analyzing from `committed_byte_offset`), so prior unconsolidated
    // findings are merged with the new delta instead of being dropped or overwritten.
    let mut prior_candidates_for_delta: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    for work in &discovered {
        if let Some(prev) = cursors_before.sessions.get(&work.session_id)
            && prev.status == SessionCursorStatus::AnalyzedPendingReduce
            && prev.analyzed_byte_offset > 0
            && work.start_offset == prev.analyzed_byte_offset
            && let Some(old_cand_path) = prev.pending_candidate_path.as_ref()
            && let Ok(Some(bytes)) = read_private_file_nofollow(
                old_cand_path,
                MAX_CANDIDATE_FILE_BYTES,
                "prior candidate",
            )
            && !is_no_signal_candidate(&bytes)
        {
            prior_candidates_for_delta.insert(work.session_id.clone(), bytes);
        }
    }

    // Phase 1: Bounded Parallel Map (`transcript-analyzer` ephemeral workers).
    let sem = Arc::new(Semaphore::new(dream_cfg.max_parallel_analyzers.max(1)));
    let cancel_flag = Arc::new(AtomicBool::new(false));
    let mut join_set = JoinSet::new();

    for work in discovered {
        let sem = Arc::clone(&sem);
        let cancel_flag = Arc::clone(&cancel_flag);
        let host_task = Arc::clone(&host);
        let workspace_dir_task = workspace_dir.clone();
        let candidates_dir_task = candidates_dir.clone();
        let store_dir_task = store_dir.clone();
        let focus_task = clean_focus.clone();
        let today_task = today_iso.clone();
        let analyzer_model_task = dream_cfg.analyzer_model.clone();
        let dry_run = req.dry_run;
        let prior_candidate_bytes = prior_candidates_for_delta.remove(&work.session_id);

        join_set.spawn(async move {
            if cancel_flag.load(Ordering::Acquire) {
                return Phase1Outcome::Cancelled;
            }
            let Ok(_permit) = sem.acquire_owned().await else {
                return Phase1Outcome::Cancelled;
            };
            if cancel_flag.load(Ordering::Acquire) {
                return Phase1Outcome::Cancelled;
            }

            let cand_filename = candidate_filename_for_session(&work.session_id);
            let (overlay, candidate_path) = match build_analyzer_overlay(
                &workspace_dir_task,
                &candidates_dir_task,
                &cand_filename,
            ) {
                Ok(pair) => pair,
                Err(err) => {
                    return Phase1Outcome::Failed {
                        session_id: work.session_id,
                        reason: err.to_string(),
                    };
                }
            };

            let session = match host_task
                .create_ephemeral_session(overlay, &workspace_dir_task)
                .await
            {
                Ok(s) => s,
                Err(err) => {
                    return Phase1Outcome::Failed {
                        session_id: work.session_id,
                        reason: format!("failed creating analyzer session: {err}"),
                    };
                }
            };
            let _ = session
                .current()
                .set_active_tools(ANALYZER_ALLOWED_TOOLS.iter().copied());

            if let Some(ref model_ref) = analyzer_model_task {
                host_task
                    .apply_optional_model(&session, model_ref, "analyzer")
                    .await;
            }

            for chunk in &work.chunks {
                if cancel_flag.load(Ordering::Acquire) {
                    host_task.close_session(&session).await;
                    return Phase1Outcome::Cancelled;
                }
                let prompt = build_analyzer_prompt(
                    &workspace_dir_task,
                    &candidate_path,
                    &work,
                    chunk,
                    focus_task.as_deref(),
                    &today_task,
                );
                let prompt_res = session.current().prompt(SessionInput::new(prompt)).await;
                let outcome = match prompt_res {
                    Ok(out) => out,
                    Err(err) => {
                        host_task.close_session(&session).await;
                        return Phase1Outcome::Failed {
                            session_id: work.session_id,
                            reason: format!("analyzer turn failed: {err}"),
                        };
                    }
                };
                if let Some(budget_reason) = extract_budget_abort_reason(&outcome) {
                    cancel_flag.store(true, Ordering::Release);
                    host_task.close_session(&session).await;
                    return Phase1Outcome::BudgetAborted(budget_reason);
                }
                if let Some(failure_reason) = extract_dream_failure_reason(&outcome) {
                    host_task.close_session(&session).await;
                    return Phase1Outcome::Failed {
                        session_id: work.session_id,
                        reason: failure_reason,
                    };
                }
            }

            host_task.close_session(&session).await;

            // Inspect candidate output and immediately commit Phase 1 cursor under `.publish.lock`
            // before dropping `_permit` so mid-batch budget aborts never lose completed sessions.
            enforce_private_file_mode(&candidate_path);
            let candidate_bytes =
                read_private_file_nofollow(&candidate_path, MAX_CANDIDATE_FILE_BYTES, "candidate")
                    .ok()
                    .flatten();
            let is_no_signal = match candidate_bytes.as_deref() {
                None => true,
                Some(bytes) => is_no_signal_candidate(bytes),
            };

            if is_no_signal {
                if let Some(prior_bytes) = prior_candidate_bytes {
                    if let Err(err) = atomic_write_private_file_0600(&candidate_path, &prior_bytes)
                    {
                        return Phase1Outcome::Failed {
                            session_id: work.session_id,
                            reason: format!("failed preserving prior candidate findings: {err}"),
                        };
                    }
                    if !dry_run
                        && let Ok(lock) = acquire_publish_lock(&store_dir_task)
                        && let Ok(mut cursors) = CursorTable::load(&store_dir_task)
                    {
                        cursors.record_phase1_analyzed(
                            &work.session_id,
                            &work.source_kind,
                            work.jsonl_path.clone(),
                            work.end_offset,
                            work.mtime_ms,
                            candidate_path.clone(),
                            now_ms,
                        );
                        let _ = cursors.save_locked(&store_dir_task, &lock);
                    }
                    return Phase1Outcome::Signal {
                        session_id: work.session_id,
                        candidate_path,
                        mtime_ms: work.mtime_ms,
                    };
                }
                let _ = fs::remove_file(&candidate_path);
                if !dry_run
                    && let Ok(lock) = acquire_publish_lock(&store_dir_task)
                    && let Ok(mut cursors) = CursorTable::load(&store_dir_task)
                {
                    cursors.record_phase1_no_signal(
                        &work.session_id,
                        &work.source_kind,
                        work.jsonl_path.clone(),
                        work.end_offset,
                        work.mtime_ms,
                        now_ms,
                    );
                    let _ = cursors.save_locked(&store_dir_task, &lock);
                }
                return Phase1Outcome::NoSignal {
                    session_id: work.session_id,
                    mtime_ms: work.mtime_ms,
                };
            }

            if let (Some(prior_bytes), Some(delta_bytes)) =
                (prior_candidate_bytes, candidate_bytes.as_deref())
            {
                let merged = merge_candidate_bytes(&prior_bytes, delta_bytes);
                if let Err(err) = atomic_write_private_file_0600(&candidate_path, &merged) {
                    return Phase1Outcome::Failed {
                        session_id: work.session_id,
                        reason: format!("failed merging prior and delta candidate findings: {err}"),
                    };
                }
            }
            if !dry_run
                && let Ok(lock) = acquire_publish_lock(&store_dir_task)
                && let Ok(mut cursors) = CursorTable::load(&store_dir_task)
            {
                cursors.record_phase1_analyzed(
                    &work.session_id,
                    &work.source_kind,
                    work.jsonl_path.clone(),
                    work.end_offset,
                    work.mtime_ms,
                    candidate_path.clone(),
                    now_ms,
                );
                let _ = cursors.save_locked(&store_dir_task, &lock);
            }

            Phase1Outcome::Signal {
                session_id: work.session_id,
                candidate_path,
                mtime_ms: work.mtime_ms,
            }
        });
    }

    let mut budget_abort_reason: Option<String> = None;
    let mut phase1_errors: Vec<String> = Vec::new();
    let mut max_reviewed_mtime_ms: i64 = 0;

    while let Some(joined) = join_set.join_next().await {
        match joined {
            Ok(Phase1Outcome::Signal {
                session_id,
                candidate_path,
                mtime_ms,
            }) => {
                max_reviewed_mtime_ms = max_reviewed_mtime_ms.max(mtime_ms);
                all_run_session_ids.insert(session_id);
                signal_candidate_paths.push(candidate_path);
            }
            Ok(Phase1Outcome::NoSignal {
                session_id,
                mtime_ms,
            }) => {
                max_reviewed_mtime_ms = max_reviewed_mtime_ms.max(mtime_ms);
                all_run_session_ids.insert(session_id);
            }
            Ok(Phase1Outcome::BudgetAborted(reason)) => {
                cancel_flag.store(true, Ordering::Release);
                if budget_abort_reason.is_none() {
                    budget_abort_reason = Some(reason);
                }
            }
            Ok(Phase1Outcome::Failed { session_id, reason }) => {
                phase1_errors.push(format!("{session_id}: {reason}"));
            }
            Ok(Phase1Outcome::Cancelled) => {}
            Err(join_err) => {
                phase1_errors.push(format!("analyzer task panicked: {join_err}"));
            }
        }
    }

    let reviewed_sessions = all_run_session_ids.len();
    report.analyzed_sessions = all_run_session_ids.iter().cloned().collect();

    if let Some(budget_reason) = budget_abort_reason {
        report.status = StagingRunStatus::Failed;
        report.resolved_at_ms = Some(now_ms);
        report.error = Some(budget_reason.clone());
        let _ = save_staging_report(&store_dir, &report);

        return Ok(WikiDreamRunOutput {
            status: WikiDreamOutcomeStatus::SkippedBudget,
            run_id: Some(run_id),
            reviewed_sessions,
            max_reviewed_mtime_ms,
            base_revision: base_rev,
            published_revision: None,
            summary: Some(budget_reason),
            organizer_summary: None,
            diff_preview: None,
            index_changed: false,
            added_pages: Vec::new(),
            modified_pages: Vec::new(),
            removed_pages: Vec::new(),
        });
    }

    if !phase1_errors.is_empty()
        && signal_candidate_paths.is_empty()
        && inbox_snapshot.entries.is_empty()
        && !req.force
    {
        let err_msg = format!("Phase 1 analyzer failed: {}", phase1_errors.join("; "));
        return Ok(fail_staging_run(
            &store_dir,
            &mut report,
            now_ms,
            reviewed_sessions,
            max_reviewed_mtime_ms,
            err_msg,
        ));
    }

    // Phase 2A: Zero-token skip when all sessions were NO_SIGNAL and inbox-notes is empty.
    if signal_candidate_paths.is_empty() && inbox_snapshot.entries.is_empty() && !req.force {
        let summary = format!(
            "Reviewed {reviewed_sessions} session(s); all were NO_SIGNAL with no pending inbox notes — Wiki unchanged (0 Organizer tokens)."
        );
        report.status = if req.dry_run {
            StagingRunStatus::DryRun
        } else {
            StagingRunStatus::Applied
        };
        report.summary_markdown = Some(summary.clone());
        report.resolved_at_ms = Some(now_ms);
        let _ = save_staging_report(&store_dir, &report);

        if !req.dry_run {
            let _ = wiki_store.gc_old_revisions_and_staging(dream_cfg.max_snapshots);
        }

        return Ok(WikiDreamRunOutput {
            status: if req.dry_run {
                WikiDreamOutcomeStatus::DryRun
            } else {
                WikiDreamOutcomeStatus::Completed
            },
            run_id: Some(run_id),
            reviewed_sessions,
            max_reviewed_mtime_ms,
            base_revision: base_rev,
            published_revision: None,
            summary: Some(summary.clone()),
            organizer_summary: Some(summary),
            diff_preview: None,
            index_changed: false,
            added_pages: Vec::new(),
            modified_pages: Vec::new(),
            removed_pages: Vec::new(),
        });
    }

    // Phase 2B: Global Reduce (`memory-organizer` ephemeral session).
    let inbox_dir = wiki_store.inbox_notes_dir();
    let has_hashline = host.has_hashline();
    let organizer_overlay = build_organizer_overlay(
        &workspace_dir,
        &candidates_dir,
        &inbox_dir,
        &inbox_snapshot,
        has_hashline,
    )?;

    let org_session = match host
        .create_ephemeral_session(organizer_overlay, &workspace_dir)
        .await
    {
        Ok(s) => s,
        Err(err) => {
            let err_msg = format!("failed creating organizer session: {err}");
            return Ok(fail_staging_run(
                &store_dir,
                &mut report,
                now_ms,
                reviewed_sessions,
                max_reviewed_mtime_ms,
                err_msg,
            ));
        }
    };
    let org_tools = organizer_allowed_tools(has_hashline);
    let _ = org_session
        .current()
        .set_active_tools(org_tools.iter().map(String::as_str));

    if let Some(ref model_ref) = dream_cfg.organizer_model {
        host.apply_optional_model(&org_session, model_ref, "organizer")
            .await;
    }

    let org_prompt = build_organizer_prompt(
        &workspace_dir,
        &candidates_dir,
        &inbox_dir,
        &inbox_snapshot,
        wiki_cfg.max_index_bytes,
        clean_focus.as_deref(),
        &today_iso,
    );
    let org_outcome = match org_session
        .current()
        .prompt(SessionInput::new(org_prompt))
        .await
    {
        Ok(out) => out,
        Err(err) => {
            host.close_session(&org_session).await;
            return Ok(fail_staging_run(
                &store_dir,
                &mut report,
                now_ms,
                reviewed_sessions,
                max_reviewed_mtime_ms,
                format!("organizer turn failed: {err}"),
            ));
        }
    };

    if let Some(budget_reason) = extract_budget_abort_reason(&org_outcome) {
        host.close_session(&org_session).await;
        report.status = StagingRunStatus::Failed;
        report.resolved_at_ms = Some(now_ms);
        report.error = Some(budget_reason.clone());
        let _ = save_staging_report(&store_dir, &report);

        return Ok(WikiDreamRunOutput {
            status: WikiDreamOutcomeStatus::SkippedBudget,
            run_id: Some(run_id),
            reviewed_sessions,
            max_reviewed_mtime_ms,
            base_revision: base_rev,
            published_revision: None,
            summary: Some(budget_reason),
            organizer_summary: None,
            diff_preview: None,
            index_changed: false,
            added_pages: Vec::new(),
            modified_pages: Vec::new(),
            removed_pages: Vec::new(),
        });
    }

    if let Some(failure_reason) = extract_dream_failure_reason(&org_outcome) {
        host.close_session(&org_session).await;
        return Ok(fail_staging_run(
            &store_dir,
            &mut report,
            now_ms,
            reviewed_sessions,
            max_reviewed_mtime_ms,
            failure_reason,
        ));
    }

    let mut organizer_summary = extract_assistant_text(&org_outcome);

    // Phase 3: Normalize regular Staging workspace modes (`0700`/`0600`, skipping symlinks so
    // verification still hard-blocks them), then run deterministic verification + at most 1 repair turn.
    enforce_private_staging_tree_modes(&workspace_dir);
    let mut verify_report =
        verify_staging_workspace(&workspace_dir, wiki_cfg.max_index_bytes, &[])?;

    if verify_report.is_repairable_only() {
        let repair_prompt = build_repair_prompt(
            &workspace_dir,
            wiki_cfg.max_index_bytes,
            &verify_report.issues,
        );
        let repair_res = org_session
            .current()
            .prompt(SessionInput::new(repair_prompt))
            .await;
        match repair_res {
            Ok(repair_out) => {
                if let Some(budget_reason) = extract_budget_abort_reason(&repair_out) {
                    host.close_session(&org_session).await;
                    report.status = StagingRunStatus::Failed;
                    report.resolved_at_ms = Some(now_ms);
                    report.error = Some(budget_reason.clone());
                    let _ = save_staging_report(&store_dir, &report);
                    return Ok(WikiDreamRunOutput {
                        status: WikiDreamOutcomeStatus::SkippedBudget,
                        run_id: Some(run_id),
                        reviewed_sessions,
                        max_reviewed_mtime_ms,
                        base_revision: base_rev,
                        published_revision: None,
                        summary: Some(budget_reason),
                        organizer_summary: None,
                        diff_preview: None,
                        index_changed: false,
                        added_pages: Vec::new(),
                        modified_pages: Vec::new(),
                        removed_pages: Vec::new(),
                    });
                }
                if let Some(repair_text) = extract_assistant_text(&repair_out) {
                    organizer_summary = Some(repair_text);
                }
            }
            Err(err) => {
                host.close_session(&org_session).await;
                return Ok(fail_staging_run(
                    &store_dir,
                    &mut report,
                    now_ms,
                    reviewed_sessions,
                    max_reviewed_mtime_ms,
                    format!("Phase 3 auto-repair turn failed: {err}"),
                ));
            }
        }
        enforce_private_staging_tree_modes(&workspace_dir);
        verify_report = verify_staging_workspace(&workspace_dir, wiki_cfg.max_index_bytes, &[])?;
    }

    host.close_session(&org_session).await;

    if !verify_report.is_ok() {
        let details = format_verification_issues(&verify_report.issues);
        return Ok(fail_staging_run(
            &store_dir,
            &mut report,
            now_ms,
            reviewed_sessions,
            max_reviewed_mtime_ms,
            format!("Phase 3 verification rejected staging workspace: {details}"),
        ));
    }

    // Phase 4: Compute diff, persist diff.md + report.json, and execute DryRun / Auto / Review.
    let base_dir = wiki_store.current_revision_dir()?;
    let diff = compute_staging_diff(base_dir.as_deref(), &workspace_dir)?;
    let diff_path = wiki_store.staging_root().join(&run_id).join("diff.md");
    atomic_write_private_file_0600(&diff_path, diff.diff_markdown.as_bytes())?;

    report.added_pages = diff.added_pages.clone();
    report.modified_pages = diff.modified_pages.clone();
    report.removed_pages = diff.removed_pages.clone();
    report.diff_markdown = Some(diff.diff_markdown.clone());
    report.summary_markdown = organizer_summary.clone();

    let combined_summary = match organizer_summary
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(text) => format!("{text}\n\n{}", diff.diff_markdown),
        None => diff.diff_markdown.clone(),
    };

    // Case A: `--dry-run` (leave live revision, cursors, and inbox-notes untouched).
    if req.dry_run {
        report.status = StagingRunStatus::DryRun;
        report.resolved_at_ms = Some(now_ms);
        save_staging_report(&store_dir, &report)?;
        return Ok(WikiDreamRunOutput {
            status: WikiDreamOutcomeStatus::DryRun,
            run_id: Some(run_id),
            reviewed_sessions,
            max_reviewed_mtime_ms,
            base_revision: base_rev,
            published_revision: None,
            summary: Some(combined_summary),
            organizer_summary,
            diff_preview: Some(diff.diff_markdown),
            index_changed: diff.index_changed,
            added_pages: diff.added_pages,
            modified_pages: diff.modified_pages,
            removed_pages: diff.removed_pages,
        });
    }

    // Case B: `PublishMode::Review` (stage for Owner approval).
    if dream_cfg.publish_mode == PublishMode::Review {
        report.status = StagingRunStatus::PendingReview;
        save_staging_report(&store_dir, &report)?;
        return Ok(WikiDreamRunOutput {
            status: WikiDreamOutcomeStatus::PendingReview,
            run_id: Some(run_id),
            reviewed_sessions,
            max_reviewed_mtime_ms,
            base_revision: base_rev,
            published_revision: None,
            summary: Some(combined_summary),
            organizer_summary,
            diff_preview: Some(diff.diff_markdown),
            index_changed: diff.index_changed,
            added_pages: diff.added_pages,
            modified_pages: diff.modified_pages,
            removed_pages: diff.removed_pages,
        });
    }

    // Case C: `PublishMode::Auto` (atomic publish + cursor commit + report update under one lock).
    let session_id_list: Vec<String> = all_run_session_ids.into_iter().collect();
    let ptr = {
        let lock = acquire_publish_lock(&store_dir)?;
        let ptr = wiki_store.publish_staging_workspace_locked(
            &lock,
            &run_id,
            base_rev,
            &inbox_snapshot,
            now_ms,
        )?;
        let mut cursors = CursorTable::load(&store_dir)?;
        cursors.commit_run_sessions(&session_id_list, now_ms);
        cursors.save_locked(&store_dir, &lock)?;
        report.status = StagingRunStatus::Applied;
        report.published_revision = Some(ptr.revision);
        report.resolved_at_ms = Some(now_ms);
        save_staging_report(&store_dir, &report)?;
        ptr
    };

    let _ = wiki_store.gc_old_revisions_and_staging(dream_cfg.max_snapshots);

    Ok(WikiDreamRunOutput {
        status: WikiDreamOutcomeStatus::Completed,
        run_id: Some(run_id),
        reviewed_sessions,
        max_reviewed_mtime_ms,
        base_revision: base_rev,
        published_revision: Some(ptr.revision),
        summary: Some(combined_summary),
        organizer_summary,
        diff_preview: Some(diff.diff_markdown),
        index_changed: diff.index_changed,
        added_pages: diff.added_pages,
        modified_pages: diff.modified_pages,
        removed_pages: diff.removed_pages,
    })
}

fn fail_staging_run(
    store_dir: &Path,
    report: &mut StagingReport,
    now_ms: i64,
    reviewed_sessions: usize,
    max_reviewed_mtime_ms: i64,
    err_msg: String,
) -> WikiDreamRunOutput {
    report.status = StagingRunStatus::Failed;
    report.resolved_at_ms = Some(now_ms);
    report.error = Some(err_msg.clone());
    let _ = save_staging_report(store_dir, report);

    WikiDreamRunOutput {
        status: WikiDreamOutcomeStatus::Failed,
        run_id: Some(report.run_id.clone()),
        reviewed_sessions,
        max_reviewed_mtime_ms,
        base_revision: report.base_revision,
        published_revision: None,
        summary: Some(err_msg),
        organizer_summary: None,
        diff_preview: None,
        index_changed: false,
        added_pages: Vec::new(),
        modified_pages: Vec::new(),
        removed_pages: Vec::new(),
    }
}

fn short_hex_hash(input: &str) -> String {
    let digest = Sha256::digest(input.as_bytes());
    let mut hex = String::with_capacity(12);
    for byte in &digest[..6] {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

fn candidate_filename_for_session(session_id: &str) -> String {
    let is_clean = !session_id.is_empty()
        && session_id.len() <= 96
        && session_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'));
    if is_clean {
        return format!("{session_id}.md");
    }
    let sanitized: String = session_id
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_') {
                ch
            } else {
                '_'
            }
        })
        .take(64)
        .collect();
    let hash = short_hex_hash(session_id);
    if sanitized.is_empty() {
        format!("session-{hash}.md")
    } else {
        format!("{sanitized}-{hash}.md")
    }
}

fn is_no_signal_candidate(bytes: &[u8]) -> bool {
    let text = String::from_utf8_lossy(bytes);
    let non_empty: Vec<&str> = text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();
    if non_empty.is_empty() {
        return true;
    }
    non_empty
        .iter()
        .all(|line| line.eq_ignore_ascii_case("NO_SIGNAL"))
}

fn merge_candidate_bytes(prior: &[u8], delta: &[u8]) -> Vec<u8> {
    let mut merged =
        Vec::with_capacity((prior.len() + delta.len() + 2).min(MAX_CANDIDATE_FILE_BYTES));
    merged.extend_from_slice(prior);
    if !merged.ends_with(b"\n") {
        merged.push(b'\n');
    }
    merged.push(b'\n');
    merged.extend_from_slice(delta);
    if merged.len() > MAX_CANDIDATE_FILE_BYTES {
        let text = String::from_utf8_lossy(&merged);
        let mut end = MAX_CANDIDATE_FILE_BYTES.min(text.len());
        while end > 0 && !text.is_char_boundary(end) {
            end -= 1;
        }
        return text.as_bytes()[..end].to_vec();
    }
    merged
}

fn enforce_private_file_mode(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        if let Ok(meta) = fs::symlink_metadata(path)
            && !meta.file_type().is_symlink()
            && meta.is_file()
        {
            let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
        }
    }
    #[cfg(not(unix))]
    let _ = path;
}

/// Normalizes permissions on regular files (`0600`) and regular directories (`0700`) inside a
/// Phase 2 Staging workspace without ever following symlinks (leaving symlinks intact for
/// `verify_staging_workspace` to hard-reject).
fn enforce_private_staging_tree_modes(workspace_dir: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mut stack = vec![workspace_dir.to_path_buf()];
        while let Some(dir) = stack.pop() {
            let Ok(meta) = fs::symlink_metadata(&dir) else {
                continue;
            };
            if meta.file_type().is_symlink() || !meta.is_dir() {
                continue;
            }
            let _ = fs::set_permissions(&dir, fs::Permissions::from_mode(0o700));
            let Ok(entries) = fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                let Ok(entry_meta) = fs::symlink_metadata(&path) else {
                    continue;
                };
                if entry_meta.file_type().is_symlink() {
                    continue;
                }
                if entry_meta.is_dir() {
                    stack.push(path);
                } else if entry_meta.is_file() {
                    let _ = fs::set_permissions(&path, fs::Permissions::from_mode(0o600));
                }
            }
        }
    }
    #[cfg(not(unix))]
    let _ = workspace_dir;
}

fn last_assistant_message(outcome: &PromptOutcome) -> Option<&AssistantMessage> {
    let PromptOutcome::Agent(agent_outcome) = outcome else {
        return None;
    };
    agent_outcome
        .new_messages
        .iter()
        .rev()
        .find_map(|msg| match msg {
            Message::Assistant(assistant) => Some(assistant.as_ref()),
            _ => None,
        })
}

fn extract_assistant_text(outcome: &PromptOutcome) -> Option<String> {
    let assistant = last_assistant_message(outcome)?;
    let text = assistant
        .content
        .iter()
        .filter_map(|block| match block {
            ContentBlock::Text(text) => Some(text.text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    let trimmed = text.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn extract_budget_abort_reason(outcome: &PromptOutcome) -> Option<String> {
    let assistant = last_assistant_message(outcome)?;
    if assistant.stop_reason != StopReason::Aborted {
        return None;
    }
    let msg = assistant.error_message.as_deref()?;
    (msg.contains("Budget limit reached") || msg.contains("Budget gate blocked"))
        .then(|| msg.to_owned())
}

fn extract_dream_failure_reason(outcome: &PromptOutcome) -> Option<String> {
    let assistant = last_assistant_message(outcome)?;
    match assistant.stop_reason {
        StopReason::Aborted => Some(
            assistant
                .error_message
                .clone()
                .unwrap_or_else(|| "dreaming run aborted".to_owned()),
        ),
        StopReason::Error => Some(
            assistant
                .error_message
                .clone()
                .unwrap_or_else(|| "dreaming provider error".to_owned()),
        ),
        _ => None,
    }
}
