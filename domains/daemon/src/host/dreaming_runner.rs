//! Thin `pi-daemon` host adapter over `pi-plugin-memory`'s unified [`DreamService`].
//!
//! Owns ONLY Daemon-specific lifecycle wiring:
//! - Reusing `DaemonSessionRunner`'s `owner_manager` and `BudgetService` via [`DaemonDreamHostFactory`],
//! - Daemon idle pre-gate (`active_ordinary_claims == 0 && DurableInbox` empty) & busy session IDs,
//! - Post-Dreaming side effects via [`DaemonDreamObserver`]: Feishu `/panel` Digest & Review
//!   approval cards, stale `task_checkpoints` pruning (`prune_stale_checkpoints`), and redacted logging.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use crate::runtime::ipc::DaemonDreamReport;
use pi::SessionManager;
use pi_channel_sdk::{
    ChannelLogLevel, ChannelLogSink, ControlPanel, ControlPanelButton, ControlPanelRow,
    OutboundButtonStyle, OutboundLevel,
};
use pi_coding::{CodingDreamSessionHost, Config, DreamWarningSink};
use pi_daemon_store::{
    DaemonError, DreamOutcomeStatus, DreamingConfig, DreamingScheduler, DreamingState,
    DurableInbox, DurableOutbox, OutboxEnqueueRequest, redact_sensitive_text,
};
use pi_plugin_budget::BudgetService;
use pi_plugin_memory::{
    DreamExecutionHint, DreamHostFactory, DreamOutcomeEvent, DreamOutcomeObserver, DreamRunOutcome,
    DreamService, DreamSessionHost, DreamState, PublishMode, RevisionManifest,
    WikiDreamOutcomeStatus, WikiMemoryError, WikiMemoryStore, apply_staging_run,
    discard_staging_run, inspect_wiki_store_status, rollback_wiki_revision,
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

struct DaemonDreamHostFactory {
    agent_dir: PathBuf,
    owner_config: Config,
    settings: SettingsManager,
    owner_manager: SessionManager,
    budget_service: Arc<BudgetService>,
    log_sink: Option<Arc<dyn ChannelLogSink>>,
}

impl DreamHostFactory for DaemonDreamHostFactory {
    fn build_session_host(
        &self,
        _store_dir: &Path,
        _hint: &DreamExecutionHint,
    ) -> Result<Arc<dyn DreamSessionHost>, WikiMemoryError> {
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

        Ok(Arc::new(CodingDreamSessionHost::new(
            self.agent_dir.clone(),
            self.owner_config.clone(),
            self.owner_manager.clone(),
            Arc::clone(&self.budget_service),
            self.owner_config.provider.clone(),
            self.owner_config.model.clone(),
            has_hashline,
            warn_sink,
        )))
    }
}

struct DaemonDreamObserver {
    dreaming_scheduler: DreamingScheduler,
    outbox: DurableOutbox,
    last_pruned_checkpoints: Arc<AtomicUsize>,
}

impl DreamOutcomeObserver for DaemonDreamObserver {
    fn on_outcome(&self, event: &DreamOutcomeEvent<'_>) {
        match event.output.status {
            WikiDreamOutcomeStatus::PendingReview => {
                if !event.reused_existing_pending_review {
                    let run_id = event.output.run_id.as_deref().unwrap_or("dream-pending");
                    enqueue_review_approval_card(
                        &self.outbox,
                        run_id,
                        event.output.reviewed_sessions,
                        event.output.diff_preview.as_deref().unwrap_or(""),
                        event.output.organizer_summary.as_deref(),
                        event.now_ms,
                    );
                }
            }
            WikiDreamOutcomeStatus::Completed => {
                let pruned = self
                    .dreaming_scheduler
                    .prune_stale_checkpoints(event.now_ms)
                    .unwrap_or(0);
                self.last_pruned_checkpoints
                    .store(pruned, Ordering::Release);
                let has_wiki_changes = event.output.index_changed
                    || !event.output.added_pages.is_empty()
                    || !event.output.modified_pages.is_empty()
                    || !event.output.removed_pages.is_empty();
                if has_wiki_changes && let Some(published_rev) = event.output.published_revision {
                    enqueue_auto_publish_digest_card(
                        &self.outbox,
                        published_rev,
                        event.output.base_revision,
                        event.output.reviewed_sessions,
                        event.output.diff_preview.as_deref().unwrap_or(""),
                        event.output.organizer_summary.as_deref(),
                        event.now_ms,
                    );
                }
            }
            WikiDreamOutcomeStatus::DryRun
            | WikiDreamOutcomeStatus::SkippedNoActivity
            | WikiDreamOutcomeStatus::SkippedBudget
            | WikiDreamOutcomeStatus::Failed => {}
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn build_daemon_dream_service(
    agent_dir: PathBuf,
    owner_config: Config,
    settings: SettingsManager,
    wiki_store: Arc<RwLock<Arc<WikiMemoryStore>>>,
    dreaming_config: Arc<RwLock<DreamingConfig>>,
    owner_manager: SessionManager,
    budget_service: Arc<BudgetService>,
    dreaming_scheduler: DreamingScheduler,
    inbox: DurableInbox,
    outbox: DurableOutbox,
    active_ordinary_claims: Arc<AtomicUsize>,
    active_sessions_provider: pi_plugin_memory::ActiveSessionsProvider,
    dream_lock: Arc<tokio::sync::Mutex<()>>,
    last_pruned_checkpoints: Arc<AtomicUsize>,
    log_sink: Option<Arc<dyn ChannelLogSink>>,
) -> Arc<DreamService> {
    let initial_store = Arc::clone(
        &wiki_store
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
    );
    let store_provider = {
        let wiki_store = Arc::clone(&wiki_store);
        Arc::new(move || {
            Arc::clone(
                &wiki_store
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            )
        })
    };
    let config_provider = {
        let wiki_store = Arc::clone(&wiki_store);
        let dreaming_config = Arc::clone(&dreaming_config);
        Arc::new(move || {
            let mut cfg = wiki_store
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .config()
                .dreaming
                .clone();
            let d = dreaming_config
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            cfg.enabled = d.enabled;
            cfg.interval_ms = d.interval_ms;
            cfg.min_idle_ms = d.min_idle_ms;
            cfg
        })
    };
    let auto_gate = Arc::new(move || {
        if active_ordinary_claims.load(Ordering::Acquire) > 0 {
            return Ok(false);
        }
        let counts = inbox
            .queue_counts()
            .map_err(|err| WikiMemoryError::InvalidConfig(err.to_string()))?;
        Ok(counts.pending == 0 && counts.claimed == 0)
    });
    let host_factory = Arc::new(DaemonDreamHostFactory {
        agent_dir: agent_dir.clone(),
        owner_config,
        settings,
        owner_manager,
        budget_service,
        log_sink,
    });
    let observer = Arc::new(DaemonDreamObserver {
        dreaming_scheduler,
        outbox,
        last_pruned_checkpoints,
    });

    Arc::new(
        DreamService::new(agent_dir, initial_store, host_factory)
            .with_store_provider(store_provider)
            .with_dreaming_config_provider(config_provider)
            .with_active_sessions_provider(active_sessions_provider)
            .with_auto_gate(auto_gate)
            .with_observer(observer)
            .with_run_mutex(dream_lock),
    )
}

#[derive(Clone)]
pub(super) struct BackgroundDreamHandle {
    pub(super) dream_service: Arc<DreamService>,
    pub(super) last_pruned_checkpoints: Arc<AtomicUsize>,
    pub(super) outbox: DurableOutbox,
    pub(super) log_sink: Option<Arc<dyn ChannelLogSink>>,
}

impl BackgroundDreamHandle {
    pub(super) async fn run_with_guard(
        &self,
        guard: &tokio::sync::OwnedMutexGuard<()>,
        req: DreamRunRequest,
        now_ms: i64,
        active_session_ids: BTreeSet<String>,
    ) -> Result<DaemonDreamReport, DaemonError> {
        self.last_pruned_checkpoints.store(0, Ordering::Release);
        let outcome = self
            .dream_service
            .run_with_mutex_guard(
                guard,
                req,
                &DreamExecutionHint::default(),
                &active_session_ids,
                true,
                now_ms,
            )
            .await
            .map_err(map_wiki_err)?;
        let pruned = self.last_pruned_checkpoints.swap(0, Ordering::AcqRel);
        Ok(outcome_to_daemon_report(outcome, pruned))
    }
}

impl DaemonSessionRunner {
    pub(super) fn background_dream_handle(&self) -> BackgroundDreamHandle {
        BackgroundDreamHandle {
            dream_service: Arc::clone(&self.dream_service),
            last_pruned_checkpoints: Arc::clone(&self.last_pruned_checkpoints),
            outbox: self.outbox.clone(),
            log_sink: self.log_sink.clone(),
        }
    }

    pub(super) fn active_busy_session_ids(&self) -> BTreeSet<String> {
        self.cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .filter(|entry| !entry.session.is_idle())
            .map(|entry| entry.session.id())
            .collect()
    }

    /// Loads the unified [`DreamingState`] from `<store_dir>/dream-state.json` via [`DreamService`].
    pub fn dreaming_state(&self) -> Result<Option<DreamingState>, DaemonError> {
        let state = self.dream_service.state().map_err(map_wiki_err)?;
        Ok(Some(dream_state_to_daemon(state)))
    }

    /// Evaluates the Three-Gate automatic Dreaming trigger (`0` LLM tokens) via [`DreamService`].
    pub fn should_run_idle_dream(
        &self,
        now_ms: i64,
        active_runs: usize,
        last_ordinary_activity_ms: i64,
    ) -> Result<bool, DaemonError> {
        if active_runs > 0 || self.active_ordinary_claims.load(Ordering::Acquire) > 0 {
            return Ok(false);
        }
        let idle_elapsed = Duration::from_millis(
            u64::try_from(now_ms.saturating_sub(last_ordinary_activity_ms).max(0)).unwrap_or(0),
        );
        self.dream_service
            .is_auto_dream_due(idle_elapsed, &BTreeSet::new(), now_ms)
            .map_err(map_wiki_err)
    }

    pub fn next_idle_dream_at_ms(
        &self,
        now_ms: i64,
        last_ordinary_activity_ms: i64,
    ) -> Result<Option<i64>, DaemonError> {
        let cfg = self
            .dreaming_config
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if !cfg.enabled {
            return Ok(None);
        }
        let state = self.dreaming_scheduler.load_state()?;
        let idle_ready = last_ordinary_activity_ms.saturating_add(cfg.min_idle_ms.max(0));
        let interval_ready = if state.last_dream_at_ms > 0 {
            state
                .last_dream_at_ms
                .saturating_add(cfg.interval_ms.max(0))
        } else {
            now_ms
        };
        let target = idle_ready.max(interval_ready).max(state.cooldown_until_ms);
        Ok(Some(target.max(now_ms)))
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
        let idle_elapsed = Duration::from_millis(
            u64::try_from(now_ms.saturating_sub(last_ordinary_activity_ms).max(0)).unwrap_or(0),
        );
        self.last_pruned_checkpoints.store(0, Ordering::Release);
        let outcome = self
            .dream_service
            .poll_auto_dream(
                idle_elapsed,
                &BTreeSet::new(),
                &DreamExecutionHint::default(),
                now_ms,
            )
            .await
            .map_err(map_wiki_err)?;
        let pruned = self.last_pruned_checkpoints.swap(0, Ordering::AcqRel);
        Ok(outcome.map(|o| outcome_to_daemon_report(o, pruned)))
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
        self.last_pruned_checkpoints.store(0, Ordering::Release);
        let outcome = self
            .dream_service
            .run(
                req,
                &DreamExecutionHint::default(),
                &BTreeSet::new(),
                true,
                now_ms,
            )
            .await
            .map_err(map_wiki_err)?;
        let pruned = self.last_pruned_checkpoints.swap(0, Ordering::AcqRel);
        Ok(outcome_to_daemon_report(outcome, pruned))
    }

    /// Atomically publishes a staged `pending_review` run (`run_id`) to a new immutable Wiki revision.
    pub async fn apply_dream_run(
        &self,
        run_id: &str,
        now_ms: i64,
    ) -> Result<WikiDreamActionResult, DaemonError> {
        let result = self
            .dream_service
            .apply(Some(run_id), now_ms)
            .await
            .map_err(map_wiki_err)?;
        let _ = self.dreaming_scheduler.prune_stale_checkpoints(now_ms);
        Ok(result)
    }

    /// Discards a staged `pending_review` run (`run_id`).
    pub async fn discard_dream_run(
        &self,
        run_id: &str,
        now_ms: i64,
    ) -> Result<WikiDreamActionResult, DaemonError> {
        self.dream_service
            .discard(Some(run_id), now_ms)
            .await
            .map_err(map_wiki_err)
    }

    /// Atomically switches `current-revision.json` back to `target_revision` (or previous revision).
    pub async fn rollback_wiki(
        &self,
        target_revision: Option<u64>,
        now_ms: i64,
    ) -> Result<WikiDreamActionResult, DaemonError> {
        self.dream_service
            .rollback(target_revision, now_ms)
            .await
            .map_err(map_wiki_err)
    }

    /// Returns a live snapshot of Wiki revision, pending inbox notes, pending review, and cursors.
    pub fn wiki_dream_status(&self) -> Result<WikiDreamStatusSnapshot, DaemonError> {
        let snap = self
            .dream_service
            .status(&BTreeSet::new())
            .map_err(map_wiki_err)?;
        Ok(WikiDreamStatusSnapshot {
            current_revision: snap.store.current_revision,
            page_count: snap.store.page_count,
            pending_inbox_notes: snap.store.pending_inbox_notes,
            pending_review_run_id: snap.store.pending_review_run_id,
            pending_review_summary: snap.store.pending_review_summary,
            unanalyzed_sessions: snap.store.unanalyzed_sessions,
            analyzed_pending_reduce_sessions: snap.store.analyzed_pending_reduce_sessions,
            publish_mode: snap.store.publish_mode,
            dreaming_state: dream_state_to_daemon(snap.state),
        })
    }

    /// Lists published immutable Wiki revision manifests (newest first).
    pub fn wiki_dream_history(&self) -> Result<Vec<RevisionManifest>, DaemonError> {
        let (_current, revisions) = self.dream_service.history().map_err(map_wiki_err)?;
        Ok(revisions)
    }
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

fn dream_state_to_daemon(state: DreamState) -> DreamingState {
    DreamingState {
        last_dream_at_ms: state.last_dream_at_ms,
        cooldown_until_ms: state.cooldown_until_ms,
        last_dream_session_id: state.last_run_id,
        last_reviewed_mtime_ms: state.last_reviewed_mtime_ms,
        last_status: state.last_status,
        last_summary: state.last_summary,
    }
}

fn outcome_to_daemon_report(
    outcome: DreamRunOutcome,
    pruned_checkpoints: usize,
) -> DaemonDreamReport {
    let out = outcome.output;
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
        state: dream_state_to_daemon(outcome.state),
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
