//! Thin `pi-daemon` host adapter over `pi-plugin-memory`'s three-phase Dreaming engine.
//!
//! Owns ONLY Daemon-specific lifecycle wiring:
//! - SQLite [`DreamingScheduler`] state persistence and Daemon Three-Gate idle polling,
//! - Feishu `/panel` [`ControlPanel`] Digest & Review approval card enqueuing,
//! - Stale Daemon checkpoint pruning (`prune_stale_checkpoints`).

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, RwLock};

use pi::MultiSessionManager;
use pi_coding::{CodingDreamSessionHost, Config, DreamWarningSink, run_coding_wiki_dream};
use pi_daemon_kernel::{
    DaemonDreamReport, DaemonError, DreamOutcomeStatus, DreamingScheduler, DreamingState,
    DurableOutbox, OutboxEnqueueRequest, redact_sensitive_text,
};
use pi_plugin::channel::{
    ChannelLogLevel, ChannelLogSink, ControlPanel, ControlPanelButton, ControlPanelRow,
    OutboundButtonStyle, OutboundLevel,
};
use pi_plugin_budget::BudgetService;
use pi_plugin_memory::{
    CursorTable, PublishMode, RevisionManifest, WikiDreamOutcomeStatus, WikiDreamRunOutput,
    WikiMemoryError, WikiMemoryStore, acquire_dream_run_lock, apply_staging_run, count_inbox_notes,
    discard_staging_run, discover_incremental_sessions, find_pending_review_report,
    inspect_wiki_store_status, rollback_wiki_revision, run_wiki_dream, try_acquire_dream_run_lock,
};
pub use pi_plugin_memory::{DreamRunRequest, WikiDreamActionResult};
use pi_settings::SettingsManager;
use serde::{Deserialize, Serialize};

use super::DaemonSessionRunner;

/// Consolidated read-only snapshot of Wiki memory and Daemon [`DreamingState`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WikiDreamStatusSnapshot {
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
    pub dreaming_state: DreamingState,
}

#[derive(Clone)]
pub(super) struct DreamWorker {
    pub(super) agent_dir: PathBuf,
    pub(super) owner_config: Config,
    pub(super) settings: SettingsManager,
    pub(super) wiki_store: Arc<RwLock<Arc<WikiMemoryStore>>>,
    pub(super) owner_manager: MultiSessionManager,
    pub(super) budget_service: Arc<BudgetService>,
    pub(super) dreaming_scheduler: DreamingScheduler,
    pub(super) outbox: DurableOutbox,
    pub(super) log_sink: Option<Arc<dyn ChannelLogSink>>,
}

impl DaemonSessionRunner {
    pub(super) fn dream_worker(&self) -> DreamWorker {
        DreamWorker {
            agent_dir: self.base_config.agent_dir.clone(),
            owner_config: self.owner_config.clone(),
            settings: self.settings.clone(),
            wiki_store: Arc::clone(&self.wiki_store),
            owner_manager: self.owner_manager.clone(),
            budget_service: Arc::clone(&self.budget_service),
            dreaming_scheduler: self.dreaming_scheduler.clone(),
            outbox: self.outbox.clone(),
            log_sink: self.log_sink.clone(),
        }
    }

    pub(super) fn active_busy_session_ids(&self) -> BTreeSet<String> {
        self.cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .filter(|entry| !entry.session.current().is_idle())
            .map(|entry| entry.session.id())
            .collect()
    }

    fn check_automatic_three_gates(
        &self,
        now_ms: i64,
        active_runs: usize,
        last_ordinary_activity_ms: i64,
    ) -> Result<bool, DaemonError> {
        if active_runs > 0 || self.active_ordinary_claims.load(Ordering::Acquire) > 0 {
            return Ok(false);
        }

        // Gate 1: enabled, idle window, empty DurableInbox, cooldown, interval, 60s scan throttle.
        if !self
            .dreaming_scheduler
            .poll_automatic_time_and_inbox_ready(now_ms, active_runs, last_ordinary_activity_ms)?
        {
            return Ok(false);
        }

        let wiki_store = self.wiki_store();
        let wiki_cfg = wiki_store.config();
        let store_dir = wiki_store.store_dir();

        // Gate 3: `pending_review` guard in `review` mode + cross-process `.dream.lock` availability.
        if wiki_cfg.dreaming.publish_mode == PublishMode::Review
            && find_pending_review_report(store_dir)
                .map_err(map_wiki_err)?
                .is_some()
        {
            return Ok(false);
        }

        // Gate 2: evidence threshold (`inbox-notes/` non-empty OR `unanalyzed + pending_reduce >= min_sessions`).
        let inbox_count = count_inbox_notes(store_dir).map_err(map_wiki_err)?;
        if inbox_count == 0 {
            let cursors = CursorTable::load(store_dir).map_err(map_wiki_err)?;
            let active_ids = self.active_busy_session_ids();
            let discovered = discover_incremental_sessions(
                &self.base_config.agent_dir,
                &wiki_cfg.dreaming,
                &cursors,
                &active_ids,
                None,
            )
            .map_err(map_wiki_err)?;
            let evidence_count = discovered
                .len()
                .saturating_add(cursors.pending_reduce_count());
            if evidence_count < wiki_cfg.dreaming.min_sessions {
                return Ok(false);
            }
        }

        self.dreaming_scheduler.reset_scan_throttle();
        Ok(true)
    }

    /// Loads the persisted [`DreamingState`] row from `state.db`.
    pub fn dreaming_state(&self) -> Result<Option<DreamingState>, DaemonError> {
        self.dreaming_scheduler.load_state().map(Some)
    }

    /// Evaluates the Three-Gate automatic Dreaming trigger (`0` LLM tokens).
    pub fn should_run_idle_dream(
        &self,
        now_ms: i64,
        active_runs: usize,
        last_ordinary_activity_ms: i64,
    ) -> Result<bool, DaemonError> {
        if active_runs > 0 || self.active_ordinary_claims.load(Ordering::Acquire) > 0 {
            return Ok(false);
        }
        let Ok(_dream_guard) = self.dream_lock.try_lock() else {
            return Ok(false);
        };
        let wiki_store = self.wiki_store();
        let Some(_cross_proc_lock) =
            try_acquire_dream_run_lock(wiki_store.store_dir()).map_err(map_wiki_err)?
        else {
            return Ok(false);
        };
        self.check_automatic_three_gates(now_ms, 0, last_ordinary_activity_ms)
    }

    /// Runs an automatic idle Dreaming check under `dream_lock` and `<store_dir>/.dream.lock`.
    pub async fn poll_idle_dream(
        &self,
        now_ms: i64,
        active_runs: usize,
        last_ordinary_activity_ms: i64,
    ) -> Result<Option<DaemonDreamReport>, DaemonError> {
        if active_runs > 0 || self.active_ordinary_claims.load(Ordering::Acquire) > 0 {
            return Ok(None);
        }
        let _dream_guard = self.dream_lock.lock().await;
        let wiki_store = self.wiki_store();
        let Some(_cross_proc_lock) =
            try_acquire_dream_run_lock(wiki_store.store_dir()).map_err(map_wiki_err)?
        else {
            return Ok(None);
        };
        if !self.check_automatic_three_gates(now_ms, active_runs, last_ordinary_activity_ms)? {
            return Ok(None);
        }
        let active_ids = self.active_busy_session_ids();
        self.dream_worker()
            .run_dream_locked(DreamRunRequest::default(), now_ms, active_ids)
            .await
            .map(Some)
    }

    /// Executes a serialized Wiki Dreaming consolidation pass (`force` convenience wrapper).
    pub async fn run_dream(
        &self,
        force: bool,
        now_ms: i64,
    ) -> Result<DaemonDreamReport, DaemonError> {
        self.run_dream_with_request(
            DreamRunRequest {
                force,
                focus: None,
                dry_run: false,
            },
            now_ms,
        )
        .await
    }

    /// Executes a serialized three-phase Wiki Dreaming pass (`force`, `focus`, `dry_run`).
    pub async fn run_dream_with_request(
        &self,
        req: DreamRunRequest,
        now_ms: i64,
    ) -> Result<DaemonDreamReport, DaemonError> {
        let _dream_guard = self.dream_lock.lock().await;
        let wiki_store = self.wiki_store();
        let _cross_proc_lock =
            acquire_dream_run_lock(wiki_store.store_dir()).map_err(map_wiki_err)?;
        let active_ids = self.active_busy_session_ids();
        self.dream_worker()
            .run_dream_locked(req, now_ms, active_ids)
            .await
    }

    /// Atomically publishes a staged `pending_review` run (`run_id`) to a new immutable Wiki revision.
    pub async fn apply_dream_run(
        &self,
        run_id: &str,
        now_ms: i64,
    ) -> Result<WikiDreamActionResult, DaemonError> {
        let _dream_guard = self.dream_lock.lock().await;
        let wiki_store = self.wiki_store();
        let result = apply_staging_run_in_store(&wiki_store, run_id, now_ms)?;
        let _ = self.dreaming_scheduler.prune_stale_checkpoints(now_ms);
        let _ =
            self.dreaming_scheduler
                .record_completed(now_ms, run_id, now_ms, Some(&result.message));
        Ok(result)
    }

    /// Discards a staged `pending_review` run (`run_id`).
    pub async fn discard_dream_run(
        &self,
        run_id: &str,
        now_ms: i64,
    ) -> Result<WikiDreamActionResult, DaemonError> {
        let _dream_guard = self.dream_lock.lock().await;
        let wiki_store = self.wiki_store();
        let result = discard_staging_run_in_store(&wiki_store, run_id, now_ms)?;
        let _ = self
            .dreaming_scheduler
            .record_completed(now_ms, run_id, 0, Some(&result.message));
        Ok(result)
    }

    /// Atomically switches `current-revision.json` back to `target_revision` (or previous revision).
    pub async fn rollback_wiki(
        &self,
        target_revision: Option<u64>,
        now_ms: i64,
    ) -> Result<WikiDreamActionResult, DaemonError> {
        let _dream_guard = self.dream_lock.lock().await;
        let wiki_store = self.wiki_store();
        rollback_wiki_in_store(&wiki_store, target_revision, now_ms)
    }

    /// Returns a live snapshot of Wiki revision, pending inbox notes, pending review, and cursors.
    pub fn wiki_dream_status(&self) -> Result<WikiDreamStatusSnapshot, DaemonError> {
        let wiki_store = self.wiki_store();
        let active_ids = self.active_busy_session_ids();
        let dreaming_state = self.dreaming_scheduler.load_state()?;
        build_wiki_status_snapshot(
            &self.base_config.agent_dir,
            &wiki_store,
            &active_ids,
            dreaming_state,
        )
    }

    /// Lists published immutable Wiki revision manifests (newest first).
    pub fn wiki_dream_history(&self) -> Result<Vec<RevisionManifest>, DaemonError> {
        self.wiki_store().list_revisions().map_err(map_wiki_err)
    }
}

/// Compatibility wrapper running Wiki Dreaming offline via `pi_coding::run_coding_wiki_dream`.
pub async fn run_offline_wiki_dream(
    config: Config,
    req: DreamRunRequest,
    now_ms: i64,
) -> Result<DaemonDreamReport, DaemonError> {
    run_offline_wiki_dream_with_active_sessions(config, req, BTreeSet::new(), now_ms).await
}

/// Compatibility wrapper running Wiki Dreaming offline with excluded `active_session_ids`.
pub async fn run_offline_wiki_dream_with_active_sessions(
    config: Config,
    req: DreamRunRequest,
    active_session_ids: BTreeSet<String>,
    now_ms: i64,
) -> Result<DaemonDreamReport, DaemonError> {
    let out = run_coding_wiki_dream(config, req, active_session_ids, now_ms)
        .await
        .map_err(map_wiki_err)?;
    Ok(to_daemon_report(out, 0, DreamingState::default()))
}

pub fn apply_staging_run_in_store(
    wiki_store: &WikiMemoryStore,
    run_id: &str,
    now_ms: i64,
) -> Result<WikiDreamActionResult, DaemonError> {
    apply_staging_run(wiki_store, run_id, now_ms).map_err(map_wiki_err)
}

pub fn discard_staging_run_in_store(
    wiki_store: &WikiMemoryStore,
    run_id: &str,
    now_ms: i64,
) -> Result<WikiDreamActionResult, DaemonError> {
    discard_staging_run(wiki_store, run_id, now_ms).map_err(map_wiki_err)
}

pub fn rollback_wiki_in_store(
    wiki_store: &WikiMemoryStore,
    target_revision: Option<u64>,
    now_ms: i64,
) -> Result<WikiDreamActionResult, DaemonError> {
    rollback_wiki_revision(wiki_store, target_revision, now_ms).map_err(map_wiki_err)
}

pub fn build_wiki_status_snapshot(
    agent_dir: &Path,
    wiki_store: &WikiMemoryStore,
    active_session_ids: &BTreeSet<String>,
    dreaming_state: DreamingState,
) -> Result<WikiDreamStatusSnapshot, DaemonError> {
    let status = inspect_wiki_store_status(agent_dir, wiki_store, active_session_ids)
        .map_err(map_wiki_err)?;
    Ok(WikiDreamStatusSnapshot {
        current_revision: status.current_revision,
        page_count: status.page_count,
        pending_inbox_notes: status.pending_inbox_notes,
        pending_review_run_id: status.pending_review_run_id,
        pending_review_summary: status.pending_review_summary,
        unanalyzed_sessions: status.unanalyzed_sessions,
        analyzed_pending_reduce_sessions: status.analyzed_pending_reduce_sessions,
        publish_mode: status.publish_mode,
        dreaming_state,
    })
}

impl DreamWorker {
    pub(super) async fn run_dream_locked(
        &self,
        req: DreamRunRequest,
        now_ms: i64,
        active_session_ids: BTreeSet<String>,
    ) -> Result<DaemonDreamReport, DaemonError> {
        let wiki_store = Arc::clone(
            &self
                .wiki_store
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        let prior_pending_run_id = find_pending_review_report(wiki_store.store_dir())
            .map_err(map_wiki_err)?
            .map(|r| r.run_id);

        let settings_snapshot = self
            .settings
            .load(&self.owner_config.settings_context(false));
        let has_hashline = self
            .owner_config
            .effective_features(settings_snapshot.effective())
            .hashline;

        let warn_sink: Option<DreamWarningSink> = self.log_sink.as_ref().map(|sink| {
            let sink = Arc::clone(sink);
            Arc::new(move |msg: &str| {
                sink.log(ChannelLogLevel::Warn, "daemon.dream", msg);
            }) as DreamWarningSink
        });

        let host = Arc::new(CodingDreamSessionHost::new(
            self.agent_dir.clone(),
            self.owner_config.clone(),
            self.owner_manager.clone(),
            Arc::clone(&self.budget_service),
            self.owner_config.provider.clone(),
            self.owner_config.model.clone(),
            has_hashline,
            warn_sink,
        ));

        let current_state = self.dreaming_scheduler.load_state()?;
        let out = run_wiki_dream(
            &self.agent_dir,
            &wiki_store,
            host,
            req.clone(),
            &active_session_ids,
            now_ms,
        )
        .await
        .map_err(map_wiki_err)?;

        let mut pruned_checkpoints = 0usize;
        let next_state = match out.status {
            WikiDreamOutcomeStatus::SkippedNoActivity | WikiDreamOutcomeStatus::DryRun => {
                current_state
            }
            WikiDreamOutcomeStatus::SkippedBudget => {
                self.dreaming_scheduler.record_skipped_budget(now_ms)?
            }
            WikiDreamOutcomeStatus::Failed => self.dreaming_scheduler.record_failed(
                now_ms,
                out.run_id.as_deref(),
                out.summary.as_deref(),
            )?,
            WikiDreamOutcomeStatus::PendingReview => {
                let is_existing_short_circuit = !req.force
                    && !req.dry_run
                    && prior_pending_run_id.is_some()
                    && prior_pending_run_id == out.run_id;
                if is_existing_short_circuit {
                    current_state
                } else {
                    let run_id = out.run_id.as_deref().unwrap_or("dream-pending");
                    enqueue_review_approval_card(
                        &self.outbox,
                        run_id,
                        out.reviewed_sessions,
                        out.diff_preview.as_deref().unwrap_or(""),
                        out.organizer_summary.as_deref(),
                        now_ms,
                    );
                    self.dreaming_scheduler.record_pending_review(
                        now_ms,
                        run_id,
                        out.summary.as_deref(),
                    )?
                }
            }
            WikiDreamOutcomeStatus::Completed => {
                pruned_checkpoints = self.dreaming_scheduler.prune_stale_checkpoints(now_ms)?;
                let has_wiki_changes = out.index_changed
                    || !out.added_pages.is_empty()
                    || !out.modified_pages.is_empty()
                    || !out.removed_pages.is_empty();
                if has_wiki_changes && let Some(published_rev) = out.published_revision {
                    enqueue_auto_publish_digest_card(
                        &self.outbox,
                        published_rev,
                        out.base_revision,
                        out.reviewed_sessions,
                        out.diff_preview.as_deref().unwrap_or(""),
                        out.organizer_summary.as_deref(),
                        now_ms,
                    );
                }
                self.dreaming_scheduler.record_completed(
                    now_ms,
                    out.run_id.as_deref().unwrap_or("dream-completed"),
                    out.max_reviewed_mtime_ms,
                    out.summary.as_deref(),
                )?
            }
        };

        Ok(to_daemon_report(out, pruned_checkpoints, next_state))
    }
}

fn to_daemon_report(
    out: WikiDreamRunOutput,
    pruned_checkpoints: usize,
    state: DreamingState,
) -> DaemonDreamReport {
    let status = match out.status {
        WikiDreamOutcomeStatus::Completed => DreamOutcomeStatus::Completed,
        WikiDreamOutcomeStatus::PendingReview => DreamOutcomeStatus::PendingReview,
        WikiDreamOutcomeStatus::DryRun => DreamOutcomeStatus::DryRun,
        WikiDreamOutcomeStatus::SkippedNoActivity => DreamOutcomeStatus::SkippedNoActivity,
        WikiDreamOutcomeStatus::SkippedBudget => DreamOutcomeStatus::SkippedBudget,
        WikiDreamOutcomeStatus::Failed => DreamOutcomeStatus::Failed,
    };
    DaemonDreamReport {
        status,
        session_id: out.run_id.clone(),
        reviewed_sessions: out.reviewed_sessions,
        pruned_checkpoints,
        summary: out.summary,
        state,
        run_id: out.run_id,
        published_revision: out.published_revision,
        diff_preview: out.diff_preview,
        added_pages: out.added_pages,
        modified_pages: out.modified_pages,
        removed_pages: out.removed_pages,
    }
}

fn map_wiki_err(err: WikiMemoryError) -> DaemonError {
    match err {
        WikiMemoryError::Io(io_err) => DaemonError::Io(io_err),
        WikiMemoryError::InsecurePath(msg) => DaemonError::InsecurePath(msg),
        other => DaemonError::InvalidInput(other.to_string()),
    }
}

fn enqueue_auto_publish_digest_card(
    outbox: &DurableOutbox,
    published_rev: u64,
    prev_rev: u64,
    reviewed_sessions: usize,
    diff_markdown: &str,
    summary: Option<&str>,
    now_ms: i64,
) {
    let mut lines = vec![format!(
        "已完成记忆整理并原子发布 **Wiki rev-{published_rev}**（审阅 `{reviewed_sessions}` 个增量会话）。"
    )];
    if let Some(text) = summary.map(str::trim).filter(|s| !s.is_empty()) {
        lines.push(redact_sensitive_text(text, &[]));
    }
    lines.push(diff_markdown.to_owned());
    let body = lines.join("\n\n");

    let mut req = OutboxEnqueueRequest::to_default_owner(OutboundLevel::Digest, body.clone())
        .with_title(format!("🧠 Wiki 记忆已更新至 rev-{published_rev}"));
    req.topic_key = Some(format!("wiki-dream:rev-{published_rev}"));

    if prev_rev > 0 {
        let panel = ControlPanel {
            title: format!("🧠 Wiki 记忆已更新至 rev-{published_rev}"),
            badge: Some(format!("rev-{published_rev}")),
            summary_markdown: body,
            rows: vec![ControlPanelRow::Buttons {
                label: Some("版本回滚".to_owned()),
                buttons: vec![ControlPanelButton {
                    action_id: "panel:dream_rollback".to_owned(),
                    value: Some(prev_rev.to_string()),
                    label: format!("↩ 回滚至 rev-{prev_rev}"),
                    style: OutboundButtonStyle::Secondary,
                    active: false,
                }],
            }],
        };
        req = req.with_control_panel(panel);
    }
    let _ = outbox.enqueue(req, now_ms);
}

fn enqueue_review_approval_card(
    outbox: &DurableOutbox,
    run_id: &str,
    reviewed_sessions: usize,
    diff_markdown: &str,
    summary: Option<&str>,
    now_ms: i64,
) {
    let mut lines = vec![format!(
        "Dreaming 已完成预演整理（Run `{run_id}`，审阅 `{reviewed_sessions}` 个增量会话），等待确认发布。"
    )];
    if let Some(text) = summary.map(str::trim).filter(|s| !s.is_empty()) {
        lines.push(redact_sensitive_text(text, &[]));
    }
    lines.push(diff_markdown.to_owned());
    let body = lines.join("\n\n");

    let panel = ControlPanel {
        title: "🧠 Dreaming 记忆更新待审阅".to_owned(),
        badge: Some("待审阅".to_owned()),
        summary_markdown: body.clone(),
        rows: vec![ControlPanelRow::Buttons {
            label: Some("审批操作".to_owned()),
            buttons: vec![
                ControlPanelButton {
                    action_id: "panel:dream_apply".to_owned(),
                    value: Some(run_id.to_owned()),
                    label: "✅ 应用更新".to_owned(),
                    style: OutboundButtonStyle::Primary,
                    active: false,
                },
                ControlPanelButton {
                    action_id: "panel:dream_discard".to_owned(),
                    value: Some(run_id.to_owned()),
                    label: "❌ 丢弃".to_owned(),
                    style: OutboundButtonStyle::Danger,
                    active: false,
                },
            ],
        }],
    };
    let mut req = OutboxEnqueueRequest::to_default_owner(OutboundLevel::Digest, body)
        .with_title("🧠 Dreaming 记忆更新待审阅")
        .with_control_panel(panel);
    req.topic_key = Some(format!("wiki-dream:review:{run_id}"));
    let _ = outbox.enqueue(req, now_ms);
}
