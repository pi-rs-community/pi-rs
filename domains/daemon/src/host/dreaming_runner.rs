use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};

use pi::MultiSessionManager;
use pi::session::{CreateSessionOptions, PromptOutcome, SessionInput};
use pi_coding::{Config, ProjectTrustService};
use pi_core::{AssistantMessage, Message, StopReason};
use pi_daemon_kernel::{
    DaemonDreamReport, DaemonError, DreamOutcomeStatus, DreamingScheduler, DreamingState,
    DurableOutbox, OutboxEnqueueRequest, redact_sensitive_text,
};
use pi_plugin::channel::{
    ChannelLogSink, ControlPanel, ControlPanelButton, ControlPanelRow, OutboundButtonStyle,
    OutboundLevel,
};
use pi_plugin_budget::{BudgetCheckRequest, BudgetService};
use pi_plugin_memory_wiki::{
    CursorTable, PublishMode, RevisionManifest, SessionCursorStatus, StagingReport,
    StagingRunStatus, WikiMemoryConfig, WikiMemoryError, WikiMemoryStore, acquire_publish_lock,
    atomic_write_private_file_0600, build_analyzer_prompt, build_organizer_prompt,
    build_repair_prompt, compute_staging_diff, count_inbox_notes, discover_incremental_sessions,
    find_pending_review_report, format_utc_date_iso, generate_dream_run_id, load_staging_report,
    load_wiki_config_for_daemon, mark_pending_review_superseded, read_private_file_nofollow,
    save_staging_report, snapshot_inbox_notes, verify_staging_workspace,
};
use pi_settings::SettingsManager;
use pi_workspace::CreateSessionOptionsWorkspaceExt;
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;

use super::dreaming_sandbox::{
    ANALYZER_ALLOWED_TOOLS, apply_optional_dream_model, build_analyzer_overlay,
    build_organizer_overlay, lookup_preflight_model_cost, organizer_allowed_tools,
};
use super::host_impl::extract_assistant_text;
use super::worktrees::short_hex_hash;
use super::{DaemonSessionRunner, build_manager};

const MAX_CANDIDATE_FILE_BYTES: usize = 512 * 1024;

/// Request parameters for triggering a Wiki Dreaming consolidation pass.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DreamRunRequest {
    pub force: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub focus: Option<String>,
    pub dry_run: bool,
}

/// Consolidated read-only snapshot of Wiki memory and Dreaming queue state.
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

#[derive(Clone)]
struct DaemonDreamHooks {
    dreaming_scheduler: DreamingScheduler,
    outbox: DurableOutbox,
    log_sink: Option<Arc<dyn ChannelLogSink>>,
}

#[derive(Clone)]
struct DreamOrchestratorContext {
    agent_dir: PathBuf,
    model_catalog_config: Config,
    wiki_store: Arc<WikiMemoryStore>,
    owner_manager: MultiSessionManager,
    budget_service: Arc<BudgetService>,
    default_provider: String,
    default_model: Option<String>,
    has_hashline: bool,
    active_session_ids: BTreeSet<String>,
    daemon_hooks: Option<DaemonDreamHooks>,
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

        // Gate 3 (pending_review guard in `review` mode).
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

        // Clear scan throttle once all gates pass so an immediate locked re-check inside
        // `poll_idle_dream` succeeds without waiting 60s.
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
        self.check_automatic_three_gates(now_ms, 0, last_ordinary_activity_ms)
    }

    /// Runs an automatic idle Dreaming check under `dream_lock`, re-verifying all Three Gates
    /// before launching the three-phase [`DreamOrchestrator`].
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

    /// Executes a serialized three-phase Wiki Dreaming pass with full request controls
    /// (`force`, `focus`, `dry_run`).
    pub async fn run_dream_with_request(
        &self,
        req: DreamRunRequest,
        now_ms: i64,
    ) -> Result<DaemonDreamReport, DaemonError> {
        let _dream_guard = self.dream_lock.lock().await;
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

    /// Discards a staged `pending_review` run (`run_id`), advancing `committed_byte_offset` so the
    /// rejected diff is not re-proposed on the next idle cycle.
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

    /// Atomically switches `current-revision.json` back to `target_revision` (or the previous
    /// revision when `None`) after SHA-256 verification.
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

/// Runs the three-phase Wiki Dreaming orchestrator directly offline (without SQLite `state.db`,
/// `DaemonEngine`, or `daemon.sock`), sharing the exact same engine used by `pi-daemon`.
pub async fn run_offline_wiki_dream(
    mut config: Config,
    req: DreamRunRequest,
    now_ms: i64,
) -> Result<DaemonDreamReport, DaemonError> {
    config.features.memory = false;
    fs::create_dir_all(&config.agent_dir)?;

    let wiki_cfg = load_wiki_config_for_daemon(&config.agent_dir, None).map_err(map_wiki_err)?;
    let wiki_store = Arc::new(WikiMemoryStore::open(wiki_cfg).map_err(map_wiki_err)?);
    let legacy_home = config.agent_dir.join("daemon").join("home");
    let _ = wiki_store.migrate_legacy_daemon_home_if_needed(&legacy_home, now_ms);

    let settings = SettingsManager::new(&config.agent_dir);
    let initial_settings = settings.load(&config.settings_context(false));
    let effective_features = config.effective_features(initial_settings.effective());
    let has_hashline = effective_features.hashline;
    let default_trust = initial_settings.default_project_trust();
    let (project_trust, _trust_rx) = ProjectTrustService::new(
        &config.agent_dir,
        config.trust_override,
        false,
        default_trust,
    )
    .map_err(|err| DaemonError::InvalidInput(err.to_string()))?;

    let budget_service = BudgetService::from_agent_dir(&config.agent_dir);
    let mut owner_config = config.clone();
    owner_config.cwd = wiki_store.store_dir().to_path_buf();
    owner_config.workspace = None;
    owner_config.workspace_preset = None;
    owner_config.additional_dirs.clear();

    let owner_manager = build_manager(
        owner_config.clone(),
        project_trust,
        settings,
        Arc::clone(&budget_service),
        None,
        None,
    );

    let ctx = DreamOrchestratorContext {
        agent_dir: config.agent_dir.clone(),
        model_catalog_config: owner_config.clone(),
        wiki_store,
        owner_manager,
        budget_service,
        default_provider: owner_config.provider.clone(),
        default_model: owner_config.model.clone(),
        has_hashline,
        active_session_ids: BTreeSet::new(),
        daemon_hooks: None,
    };

    run_orchestrated_dream(ctx, req, now_ms).await
}

/// Store-level helper to apply a `pending_review` staging run (shared by Daemon and offline CLI).
pub fn apply_staging_run_in_store(
    wiki_store: &WikiMemoryStore,
    run_id: &str,
    now_ms: i64,
) -> Result<WikiDreamActionResult, DaemonError> {
    let store_dir = wiki_store.store_dir();
    let ptr = {
        let lock = acquire_publish_lock(store_dir).map_err(map_wiki_err)?;
        let mut report = load_staging_report(store_dir, run_id)
            .map_err(map_wiki_err)?
            .ok_or_else(|| {
                DaemonError::InvalidInput(format!("staging run `{run_id}` not found"))
            })?;
        if report.status != StagingRunStatus::PendingReview {
            return Err(DaemonError::InvalidInput(format!(
                "staging run `{run_id}` is `{:?}`, expected `pending_review`",
                report.status
            )));
        }

        let workspace_dir = wiki_store.staging_root().join(run_id).join("workspace");
        let verify_report =
            verify_staging_workspace(&workspace_dir, wiki_store.config().max_index_bytes, &[])
                .map_err(map_wiki_err)?;
        if !verify_report.is_ok() {
            let details = format_verification_issues(&verify_report.issues);
            return Err(DaemonError::InvalidInput(format!(
                "cannot apply staging run `{run_id}`: Phase 3 verification failed: {details}"
            )));
        }

        let ptr = wiki_store
            .publish_staging_workspace_locked(
                &lock,
                run_id,
                report.base_revision,
                &report.inbox_snapshot,
                now_ms,
            )
            .map_err(map_wiki_err)?;

        let mut cursors = CursorTable::load(store_dir).map_err(map_wiki_err)?;
        cursors.commit_run_sessions(&report.analyzed_sessions, now_ms);
        cursors
            .save_locked(store_dir, &lock)
            .map_err(map_wiki_err)?;
        report.status = StagingRunStatus::Applied;
        report.published_revision = Some(ptr.revision);
        report.resolved_at_ms = Some(now_ms);
        save_staging_report(store_dir, &report).map_err(map_wiki_err)?;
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

/// Store-level helper to discard a `pending_review` staging run (shared by Daemon and offline CLI).
pub fn discard_staging_run_in_store(
    wiki_store: &WikiMemoryStore,
    run_id: &str,
    now_ms: i64,
) -> Result<WikiDreamActionResult, DaemonError> {
    let store_dir = wiki_store.store_dir();
    let current_rev = {
        let lock = acquire_publish_lock(store_dir).map_err(map_wiki_err)?;
        let mut report = load_staging_report(store_dir, run_id)
            .map_err(map_wiki_err)?
            .ok_or_else(|| {
                DaemonError::InvalidInput(format!("staging run `{run_id}` not found"))
            })?;
        if report.status != StagingRunStatus::PendingReview {
            return Err(DaemonError::InvalidInput(format!(
                "staging run `{run_id}` is `{:?}`, expected `pending_review`",
                report.status
            )));
        }

        let mut cursors = CursorTable::load(store_dir).map_err(map_wiki_err)?;
        cursors.discard_run_sessions(&report.analyzed_sessions, now_ms);
        cursors
            .save_locked(store_dir, &lock)
            .map_err(map_wiki_err)?;
        report.status = StagingRunStatus::Discarded;
        report.resolved_at_ms = Some(now_ms);
        save_staging_report(store_dir, &report).map_err(map_wiki_err)?;
        wiki_store
            .current_revision()
            .map_err(map_wiki_err)?
            .map(|p| p.revision)
    };

    let _ = wiki_store.gc_old_revisions_and_staging(wiki_store.config().dreaming.max_snapshots);
    Ok(WikiDreamActionResult {
        action: "discard".to_owned(),
        run_id: Some(run_id.to_owned()),
        revision: current_rev,
        message: format!("Discarded Dreaming run `{run_id}`"),
    })
}

/// Store-level helper to roll back `current-revision.json` (shared by Daemon and offline CLI).
pub fn rollback_wiki_in_store(
    wiki_store: &WikiMemoryStore,
    target_revision: Option<u64>,
    now_ms: i64,
) -> Result<WikiDreamActionResult, DaemonError> {
    let ptr = wiki_store
        .rollback_to_revision(target_revision, now_ms)
        .map_err(map_wiki_err)?;
    Ok(WikiDreamActionResult {
        action: "rollback".to_owned(),
        run_id: None,
        revision: Some(ptr.revision),
        message: format!("Rolled back Wiki pointer to rev-{}", ptr.revision),
    })
}

/// Store-level helper to compute a [`WikiDreamStatusSnapshot`] (shared by Daemon and offline CLI).
pub fn build_wiki_status_snapshot(
    agent_dir: &Path,
    wiki_store: &WikiMemoryStore,
    active_session_ids: &BTreeSet<String>,
    dreaming_state: DreamingState,
) -> Result<WikiDreamStatusSnapshot, DaemonError> {
    let store_dir = wiki_store.store_dir();
    let cfg = wiki_store.config();
    let current_revision = wiki_store
        .current_revision()
        .map_err(map_wiki_err)?
        .map(|p| p.revision);
    let page_count = wiki_store.current_page_count().map_err(map_wiki_err)?;
    let pending_inbox_notes = count_inbox_notes(store_dir).map_err(map_wiki_err)?;
    let pending_review = find_pending_review_report(store_dir).map_err(map_wiki_err)?;
    let cursors = CursorTable::load(store_dir).map_err(map_wiki_err)?;
    let discovered =
        discover_incremental_sessions(agent_dir, &cfg.dreaming, &cursors, active_session_ids, None)
            .map_err(map_wiki_err)?;

    Ok(WikiDreamStatusSnapshot {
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
        let settings_snapshot = self
            .settings
            .load(&self.owner_config.settings_context(false));
        let has_hashline = self
            .owner_config
            .effective_features(settings_snapshot.effective())
            .hashline;

        let ctx = DreamOrchestratorContext {
            agent_dir: self.agent_dir.clone(),
            model_catalog_config: self.owner_config.clone(),
            wiki_store,
            owner_manager: self.owner_manager.clone(),
            budget_service: Arc::clone(&self.budget_service),
            default_provider: self.owner_config.provider.clone(),
            default_model: self.owner_config.model.clone(),
            has_hashline,
            active_session_ids,
            daemon_hooks: Some(DaemonDreamHooks {
                dreaming_scheduler: self.dreaming_scheduler.clone(),
                outbox: self.outbox.clone(),
                log_sink: self.log_sink.clone(),
            }),
        };

        run_orchestrated_dream(ctx, req, now_ms).await
    }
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

async fn run_orchestrated_dream(
    ctx: DreamOrchestratorContext,
    req: DreamRunRequest,
    now_ms: i64,
) -> Result<DaemonDreamReport, DaemonError> {
    let wiki_cfg: WikiMemoryConfig = ctx.wiki_store.config().clone();
    let dream_cfg = &wiki_cfg.dreaming;
    let store_dir = ctx.wiki_store.store_dir().to_path_buf();
    let clean_focus = req
        .focus
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    let current_state = match ctx.daemon_hooks {
        Some(ref hooks) => hooks.dreaming_scheduler.load_state()?,
        None => DreamingState::default(),
    };

    // Phase 0A: Handle existing `pending_review` staging run.
    let mut superseded_report: Option<StagingReport> = None;
    let mut force_reanalyze_offsets: Option<BTreeMap<String, u64>> = None;
    if !req.dry_run
        && let Some(existing_pending) =
            find_pending_review_report(&store_dir).map_err(map_wiki_err)?
    {
        if !req.force {
            return Err(DaemonError::InvalidInput(format!(
                "pending review Dreaming run `{}` already exists; apply or discard it first, or pass --force to supersede it",
                existing_pending.run_id
            )));
        }
        let superseded =
            mark_pending_review_superseded(&store_dir, now_ms).map_err(map_wiki_err)?;
        if let Some(old) = superseded {
            if clean_focus.is_some() && !old.pre_run_committed_offsets.is_empty() {
                force_reanalyze_offsets = Some(old.pre_run_committed_offsets.clone());
            }
            superseded_report = Some(old);
        }
    }

    // Phase 0B: Load cursors, discover incremental sessions, and inspect pending inbox-notes.
    let cursors_before = CursorTable::load(&store_dir).map_err(map_wiki_err)?;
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
        &ctx.agent_dir,
        dream_cfg,
        &cursors_before,
        &ctx.active_session_ids,
        force_reanalyze_offsets.as_ref(),
    )
    .map_err(map_wiki_err)?;

    let reanalyzed_ids: BTreeSet<String> =
        discovered.iter().map(|w| w.session_id.clone()).collect();

    let carried_over: Vec<(String, PathBuf)> = cursors_before
        .pending_reduce_candidates()
        .into_iter()
        .filter(|(sid, _)| !reanalyzed_ids.contains(sid))
        .collect();

    let inbox_peek = snapshot_inbox_notes(&store_dir).map_err(map_wiki_err)?;

    if !req.force
        && discovered.is_empty()
        && carried_over.is_empty()
        && inbox_peek.entries.is_empty()
    {
        return Ok(DaemonDreamReport {
            status: DreamOutcomeStatus::SkippedNoActivity,
            session_id: None,
            reviewed_sessions: 0,
            pruned_checkpoints: 0,
            summary: None,
            state: current_state,
            run_id: None,
            published_revision: None,
            diff_preview: None,
            added_pages: Vec::new(),
            modified_pages: Vec::new(),
            removed_pages: Vec::new(),
        });
    }

    // Phase 0C: Zero-HTTP pre-flight Budget check before allocating staging work.
    if let Some(rejection_reason) = preflight_check_budget(&ctx) {
        let next_state = match ctx.daemon_hooks {
            Some(ref hooks) => hooks.dreaming_scheduler.record_skipped_budget(now_ms)?,
            None => current_state,
        };
        return Ok(DaemonDreamReport {
            status: DreamOutcomeStatus::SkippedBudget,
            session_id: None,
            reviewed_sessions: 0,
            pruned_checkpoints: 0,
            summary: Some(rejection_reason),
            state: next_state,
            run_id: None,
            published_revision: None,
            diff_preview: None,
            added_pages: Vec::new(),
            modified_pages: Vec::new(),
            removed_pages: Vec::new(),
        });
    }

    // Phase 0D: Prepare isolated Staging workspace (`staging/<run_id>/{candidates/, workspace/}`).
    let run_id = generate_dream_run_id();
    let (base_rev, workspace_dir, inbox_snapshot) = ctx
        .wiki_store
        .prepare_staging_workspace(&run_id)
        .map_err(map_wiki_err)?;
    let candidates_dir = ctx
        .wiki_store
        .staging_root()
        .join(&run_id)
        .join("candidates");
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
    save_staging_report(&store_dir, &report).map_err(map_wiki_err)?;

    // Copy any carried-over Phase 1 candidates into this run's `candidates/` directory.
    let mut signal_candidate_paths: Vec<PathBuf> = Vec::new();
    let mut all_run_session_ids: BTreeSet<String> = BTreeSet::new();
    for (sid, old_cand_path) in &carried_over {
        if let Ok(Some(bytes)) =
            read_private_file_nofollow(old_cand_path, MAX_CANDIDATE_FILE_BYTES, "carried candidate")
        {
            let dest = candidates_dir.join(candidate_filename_for_session(sid));
            atomic_write_private_file_0600(&dest, &bytes).map_err(map_wiki_err)?;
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
        let ctx_task = ctx.clone();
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

            let create_opts = match CreateSessionOptions::ephemeral()
                .overlay(overlay)
                .with_cwd(&workspace_dir_task)
            {
                Ok(opts) => opts,
                Err(err) => {
                    return Phase1Outcome::Failed {
                        session_id: work.session_id,
                        reason: err.to_string(),
                    };
                }
            };

            let session = match ctx_task.owner_manager.create_session(create_opts).await {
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

            apply_optional_dream_model(
                &session,
                &ctx_task.model_catalog_config,
                analyzer_model_task.as_deref(),
                "analyzer",
                ctx_task
                    .daemon_hooks
                    .as_ref()
                    .and_then(|h| h.log_sink.as_ref()),
            )
            .await;

            for chunk in &work.chunks {
                if cancel_flag.load(Ordering::Acquire) {
                    let _ = ctx_task.owner_manager.close_session(&session).await;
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
                        let _ = ctx_task.owner_manager.close_session(&session).await;
                        return Phase1Outcome::Failed {
                            session_id: work.session_id,
                            reason: format!("analyzer turn failed: {err}"),
                        };
                    }
                };
                if let Some(budget_reason) = extract_budget_abort_reason(&outcome) {
                    cancel_flag.store(true, Ordering::Release);
                    let _ = ctx_task.owner_manager.close_session(&session).await;
                    return Phase1Outcome::BudgetAborted(budget_reason);
                }
                if let Some(failure_reason) = extract_dream_failure_reason(&outcome) {
                    let _ = ctx_task.owner_manager.close_session(&session).await;
                    return Phase1Outcome::Failed {
                        session_id: work.session_id,
                        reason: failure_reason,
                    };
                }
            }

            let _ = ctx_task.owner_manager.close_session(&session).await;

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

        let next_state = match ctx.daemon_hooks {
            Some(ref hooks) => hooks.dreaming_scheduler.record_skipped_budget(now_ms)?,
            None => current_state,
        };
        return Ok(DaemonDreamReport {
            status: DreamOutcomeStatus::SkippedBudget,
            session_id: Some(run_id.clone()),
            reviewed_sessions,
            pruned_checkpoints: 0,
            summary: Some(budget_reason),
            state: next_state,
            run_id: Some(run_id),
            published_revision: None,
            diff_preview: None,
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
        report.status = StagingRunStatus::Failed;
        report.resolved_at_ms = Some(now_ms);
        report.error = Some(err_msg.clone());
        let _ = save_staging_report(&store_dir, &report);

        let next_state = match ctx.daemon_hooks {
            Some(ref hooks) => {
                hooks
                    .dreaming_scheduler
                    .record_failed(now_ms, Some(&run_id), Some(&err_msg))?
            }
            None => current_state,
        };
        return Ok(DaemonDreamReport {
            status: DreamOutcomeStatus::Failed,
            session_id: Some(run_id.clone()),
            reviewed_sessions,
            pruned_checkpoints: 0,
            summary: Some(err_msg),
            state: next_state,
            run_id: Some(run_id),
            published_revision: None,
            diff_preview: None,
            added_pages: Vec::new(),
            modified_pages: Vec::new(),
            removed_pages: Vec::new(),
        });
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

        let mut pruned_checkpoints = 0usize;
        let next_state = if req.dry_run {
            current_state
        } else {
            let _ = ctx
                .wiki_store
                .gc_old_revisions_and_staging(dream_cfg.max_snapshots);
            match ctx.daemon_hooks {
                Some(ref hooks) => {
                    pruned_checkpoints =
                        hooks.dreaming_scheduler.prune_stale_checkpoints(now_ms)?;
                    hooks.dreaming_scheduler.record_completed(
                        now_ms,
                        &run_id,
                        max_reviewed_mtime_ms,
                        Some(&summary),
                    )?
                }
                None => current_state,
            }
        };

        return Ok(DaemonDreamReport {
            status: if req.dry_run {
                DreamOutcomeStatus::DryRun
            } else {
                DreamOutcomeStatus::Completed
            },
            session_id: Some(run_id.clone()),
            reviewed_sessions,
            pruned_checkpoints,
            summary: Some(summary),
            state: next_state,
            run_id: Some(run_id),
            published_revision: None,
            diff_preview: None,
            added_pages: Vec::new(),
            modified_pages: Vec::new(),
            removed_pages: Vec::new(),
        });
    }

    // Phase 2B: Global Reduce (`memory-organizer` ephemeral session).
    let inbox_dir = ctx.wiki_store.inbox_notes_dir();
    let organizer_overlay = build_organizer_overlay(
        &workspace_dir,
        &candidates_dir,
        &inbox_dir,
        &inbox_snapshot,
        ctx.has_hashline,
    )?;
    let org_opts = CreateSessionOptions::ephemeral()
        .overlay(organizer_overlay)
        .with_cwd(&workspace_dir)
        .map_err(|err| DaemonError::InvalidInput(err.to_string()))?;

    let org_session = match ctx.owner_manager.create_session(org_opts).await {
        Ok(s) => s,
        Err(err) => {
            let err_msg = format!("failed creating organizer session: {err}");
            return fail_staging_run(
                &ctx,
                &store_dir,
                &mut report,
                now_ms,
                reviewed_sessions,
                err_msg,
                current_state,
            );
        }
    };
    let org_tools = organizer_allowed_tools(ctx.has_hashline);
    let _ = org_session
        .current()
        .set_active_tools(org_tools.iter().map(String::as_str));

    apply_optional_dream_model(
        &org_session,
        &ctx.model_catalog_config,
        dream_cfg.organizer_model.as_deref(),
        "organizer",
        ctx.daemon_hooks.as_ref().and_then(|h| h.log_sink.as_ref()),
    )
    .await;

    let organizer_prompt = build_organizer_prompt(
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
        .prompt(SessionInput::new(organizer_prompt))
        .await
    {
        Ok(out) => out,
        Err(err) => {
            let _ = ctx.owner_manager.close_session(&org_session).await;
            return fail_staging_run(
                &ctx,
                &store_dir,
                &mut report,
                now_ms,
                reviewed_sessions,
                format!("organizer turn failed: {err}"),
                current_state,
            );
        }
    };

    if let Some(budget_reason) = extract_budget_abort_reason(&org_outcome) {
        let _ = ctx.owner_manager.close_session(&org_session).await;
        report.status = StagingRunStatus::Failed;
        report.resolved_at_ms = Some(now_ms);
        report.error = Some(budget_reason.clone());
        let _ = save_staging_report(&store_dir, &report);

        let next_state = match ctx.daemon_hooks {
            Some(ref hooks) => hooks.dreaming_scheduler.record_skipped_budget(now_ms)?,
            None => current_state,
        };
        return Ok(DaemonDreamReport {
            status: DreamOutcomeStatus::SkippedBudget,
            session_id: Some(run_id.clone()),
            reviewed_sessions,
            pruned_checkpoints: 0,
            summary: Some(budget_reason),
            state: next_state,
            run_id: Some(run_id),
            published_revision: None,
            diff_preview: None,
            added_pages: Vec::new(),
            modified_pages: Vec::new(),
            removed_pages: Vec::new(),
        });
    }

    if let Some(failure_reason) = extract_dream_failure_reason(&org_outcome) {
        let _ = ctx.owner_manager.close_session(&org_session).await;
        return fail_staging_run(
            &ctx,
            &store_dir,
            &mut report,
            now_ms,
            reviewed_sessions,
            failure_reason,
            current_state,
        );
    }

    let mut organizer_summary = extract_assistant_text(&org_outcome, false);

    // Phase 3: Normalize regular Staging workspace modes (`0700`/`0600`, skipping symlinks so
    // verification still hard-blocks them), then run deterministic verification + at most 1 repair turn.
    enforce_private_staging_tree_modes(&workspace_dir);
    let mut verify_report = verify_staging_workspace(&workspace_dir, wiki_cfg.max_index_bytes, &[])
        .map_err(map_wiki_err)?;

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
                    let _ = ctx.owner_manager.close_session(&org_session).await;
                    report.status = StagingRunStatus::Failed;
                    report.resolved_at_ms = Some(now_ms);
                    report.error = Some(budget_reason.clone());
                    let _ = save_staging_report(&store_dir, &report);
                    let next_state = match ctx.daemon_hooks {
                        Some(ref hooks) => {
                            hooks.dreaming_scheduler.record_skipped_budget(now_ms)?
                        }
                        None => current_state,
                    };
                    return Ok(DaemonDreamReport {
                        status: DreamOutcomeStatus::SkippedBudget,
                        session_id: Some(run_id.clone()),
                        reviewed_sessions,
                        pruned_checkpoints: 0,
                        summary: Some(budget_reason),
                        state: next_state,
                        run_id: Some(run_id),
                        published_revision: None,
                        diff_preview: None,
                        added_pages: Vec::new(),
                        modified_pages: Vec::new(),
                        removed_pages: Vec::new(),
                    });
                }
                if let Some(repair_text) = extract_assistant_text(&repair_out, false) {
                    organizer_summary = Some(repair_text);
                }
            }
            Err(err) => {
                let _ = ctx.owner_manager.close_session(&org_session).await;
                return fail_staging_run(
                    &ctx,
                    &store_dir,
                    &mut report,
                    now_ms,
                    reviewed_sessions,
                    format!("Phase 3 auto-repair turn failed: {err}"),
                    current_state,
                );
            }
        }
        enforce_private_staging_tree_modes(&workspace_dir);
        verify_report = verify_staging_workspace(&workspace_dir, wiki_cfg.max_index_bytes, &[])
            .map_err(map_wiki_err)?;
    }

    let _ = ctx.owner_manager.close_session(&org_session).await;

    if !verify_report.is_ok() {
        let details = format_verification_issues(&verify_report.issues);
        return fail_staging_run(
            &ctx,
            &store_dir,
            &mut report,
            now_ms,
            reviewed_sessions,
            format!("Phase 3 verification rejected staging workspace: {details}"),
            current_state,
        );
    }

    // Phase 4: Compute diff, persist diff.md + report.json, and execute DryRun / Auto / Review.
    let base_dir = ctx
        .wiki_store
        .current_revision_dir()
        .map_err(map_wiki_err)?;
    let diff = compute_staging_diff(base_dir.as_deref(), &workspace_dir).map_err(map_wiki_err)?;
    let diff_path = ctx.wiki_store.staging_root().join(&run_id).join("diff.md");
    atomic_write_private_file_0600(&diff_path, diff.diff_markdown.as_bytes())
        .map_err(map_wiki_err)?;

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
        save_staging_report(&store_dir, &report).map_err(map_wiki_err)?;
        return Ok(DaemonDreamReport {
            status: DreamOutcomeStatus::DryRun,
            session_id: Some(run_id.clone()),
            reviewed_sessions,
            pruned_checkpoints: 0,
            summary: Some(combined_summary),
            state: current_state,
            run_id: Some(run_id),
            published_revision: None,
            diff_preview: Some(diff.diff_markdown),
            added_pages: diff.added_pages,
            modified_pages: diff.modified_pages,
            removed_pages: diff.removed_pages,
        });
    }

    // Case B: `PublishMode::Review` (stage for Owner approval, enqueue control panel card).
    if dream_cfg.publish_mode == PublishMode::Review {
        report.status = StagingRunStatus::PendingReview;
        save_staging_report(&store_dir, &report).map_err(map_wiki_err)?;

        let next_state = match ctx.daemon_hooks {
            Some(ref hooks) => {
                enqueue_review_approval_card(
                    &hooks.outbox,
                    &run_id,
                    reviewed_sessions,
                    &diff.diff_markdown,
                    organizer_summary.as_deref(),
                    now_ms,
                );
                hooks.dreaming_scheduler.record_pending_review(
                    now_ms,
                    &run_id,
                    Some(&combined_summary),
                )?
            }
            None => current_state,
        };

        return Ok(DaemonDreamReport {
            status: DreamOutcomeStatus::PendingReview,
            session_id: Some(run_id.clone()),
            reviewed_sessions,
            pruned_checkpoints: 0,
            summary: Some(combined_summary),
            state: next_state,
            run_id: Some(run_id),
            published_revision: None,
            diff_preview: Some(diff.diff_markdown),
            added_pages: diff.added_pages,
            modified_pages: diff.modified_pages,
            removed_pages: diff.removed_pages,
        });
    }

    // Case C: `PublishMode::Auto` (atomic publish + cursor commit + report update under one lock).
    let session_id_list: Vec<String> = all_run_session_ids.into_iter().collect();
    let ptr = {
        let lock = acquire_publish_lock(&store_dir).map_err(map_wiki_err)?;
        let ptr = ctx
            .wiki_store
            .publish_staging_workspace_locked(&lock, &run_id, base_rev, &inbox_snapshot, now_ms)
            .map_err(map_wiki_err)?;
        let mut cursors = CursorTable::load(&store_dir).map_err(map_wiki_err)?;
        cursors.commit_run_sessions(&session_id_list, now_ms);
        cursors
            .save_locked(&store_dir, &lock)
            .map_err(map_wiki_err)?;
        report.status = StagingRunStatus::Applied;
        report.published_revision = Some(ptr.revision);
        report.resolved_at_ms = Some(now_ms);
        save_staging_report(&store_dir, &report).map_err(map_wiki_err)?;
        ptr
    };

    let _ = ctx
        .wiki_store
        .gc_old_revisions_and_staging(dream_cfg.max_snapshots);

    let mut pruned_checkpoints = 0usize;
    let next_state = match ctx.daemon_hooks {
        Some(ref hooks) => {
            pruned_checkpoints = hooks.dreaming_scheduler.prune_stale_checkpoints(now_ms)?;
            let has_wiki_changes = diff.index_changed
                || !diff.added_pages.is_empty()
                || !diff.modified_pages.is_empty()
                || !diff.removed_pages.is_empty();
            if has_wiki_changes {
                enqueue_auto_publish_digest_card(
                    &hooks.outbox,
                    ptr.revision,
                    base_rev,
                    reviewed_sessions,
                    &diff.diff_markdown,
                    organizer_summary.as_deref(),
                    now_ms,
                );
            }
            hooks.dreaming_scheduler.record_completed(
                now_ms,
                &run_id,
                max_reviewed_mtime_ms,
                Some(&combined_summary),
            )?
        }
        None => current_state,
    };

    Ok(DaemonDreamReport {
        status: DreamOutcomeStatus::Completed,
        session_id: Some(run_id.clone()),
        reviewed_sessions,
        pruned_checkpoints,
        summary: Some(combined_summary),
        state: next_state,
        run_id: Some(run_id),
        published_revision: Some(ptr.revision),
        diff_preview: Some(diff.diff_markdown),
        added_pages: diff.added_pages,
        modified_pages: diff.modified_pages,
        removed_pages: diff.removed_pages,
    })
}

fn preflight_check_budget(ctx: &DreamOrchestratorContext) -> Option<String> {
    let model_id = ctx.default_model.as_deref().unwrap_or("");
    let model_cost = lookup_preflight_model_cost(&ctx.agent_dir, &ctx.default_provider, model_id)?;
    let req = BudgetCheckRequest {
        provider_id: ctx.default_provider.clone(),
        model_id: model_id.to_owned(),
        model_cost: Some(model_cost),
    };
    ctx.budget_service
        .check_pre_flight(&req)
        .err()
        .map(|rej| rej.reason)
}

fn fail_staging_run(
    ctx: &DreamOrchestratorContext,
    store_dir: &Path,
    report: &mut StagingReport,
    now_ms: i64,
    reviewed_sessions: usize,
    err_msg: String,
    fallback_state: DreamingState,
) -> Result<DaemonDreamReport, DaemonError> {
    report.status = StagingRunStatus::Failed;
    report.resolved_at_ms = Some(now_ms);
    report.error = Some(err_msg.clone());
    let _ = save_staging_report(store_dir, report);

    let next_state = match ctx.daemon_hooks {
        Some(ref hooks) => {
            hooks
                .dreaming_scheduler
                .record_failed(now_ms, Some(&report.run_id), Some(&err_msg))?
        }
        None => fallback_state,
    };
    Ok(DaemonDreamReport {
        status: DreamOutcomeStatus::Failed,
        session_id: Some(report.run_id.clone()),
        reviewed_sessions,
        pruned_checkpoints: 0,
        summary: Some(err_msg),
        state: next_state,
        run_id: Some(report.run_id.clone()),
        published_revision: None,
        diff_preview: None,
        added_pages: Vec::new(),
        modified_pages: Vec::new(),
        removed_pages: Vec::new(),
    })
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

fn format_verification_issues(issues: &[pi_plugin_memory_wiki::VerificationIssue]) -> String {
    issues
        .iter()
        .map(|issue| match issue.line {
            Some(line) => format!("{}:{} ({})", issue.rel_path, line, issue.detail),
            None => format!("{} ({})", issue.rel_path, issue.detail),
        })
        .collect::<Vec<_>>()
        .join("; ")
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

fn map_wiki_err(err: WikiMemoryError) -> DaemonError {
    match err {
        WikiMemoryError::Io(io_err) => DaemonError::Io(io_err),
        WikiMemoryError::InsecurePath(msg) => DaemonError::InsecurePath(msg),
        other => DaemonError::InvalidInput(other.to_string()),
    }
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
