//! Unified domain-neutral Dreaming service, store-owned [`DreamState`], and Three-Gate scheduler.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::WikiMemoryError;
use crate::config::{PublishMode, WikiDreamingConfig};
use crate::cursors::{CursorTable, find_pending_review_report};
use crate::dream_ops::{
    DreamRunRequest, WikiDreamActionResult, WikiDreamOutcomeStatus, WikiDreamRunOutput,
    WikiDreamStoreStatus, acquire_dream_run_lock, apply_staging_run, discard_staging_run,
    inspect_wiki_store_status, rollback_wiki_revision, try_acquire_dream_run_lock,
};
use crate::fs_guard::{atomic_write_private_file_0600, read_private_file_nofollow};
use crate::inbox_notes::count_inbox_notes;
use crate::store::{RevisionManifest, WikiMemoryStore};
use crate::transcripts::discover_incremental_sessions_bounded;

use super::orchestrator::{DreamSessionHost, run_wiki_dream};

const DREAM_STATE_FILENAME: &str = "dream-state.json";
const LEGACY_LOCAL_DREAM_STATE_FILENAME: &str = "local-dream-state.json";
const MAX_DREAM_STATE_BYTES: usize = 64 * 1024;
const MAX_FAILURE_BACKOFF_MS: i64 = 5 * 60_000;

/// Minimum interval between disk scans for incremental session work during idle polling.
pub const DREAM_SCAN_THROTTLE_MS: i64 = 60_000;

/// Single-source-of-truth Dreaming scheduler and execution state persisted atomically at
/// `<store_dir>/dream-state.json` (`0600`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct DreamState {
    pub last_dream_at_ms: i64,
    pub cooldown_until_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_id: Option<String>,
    pub last_reviewed_mtime_ms: i64,
    pub last_status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_summary: Option<String>,
}

impl Default for DreamState {
    fn default() -> Self {
        Self {
            last_dream_at_ms: 0,
            cooldown_until_ms: 0,
            last_run_id: None,
            last_reviewed_mtime_ms: 0,
            last_status: "never".to_owned(),
            last_summary: None,
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct LegacyLocalDreamState {
    last_completed_at_ms: i64,
    last_attempt_at_ms: i64,
    last_status: String,
}

fn clean_opt_string(value: Option<String>) -> Option<String> {
    value.map(|s| s.trim().to_owned()).filter(|s| !s.is_empty())
}

/// Loads [`DreamState`] from `<store_dir>/dream-state.json`, transparently falling back to
/// legacy `local-dream-state.json` on first read when `dream-state.json` does not yet exist.
pub fn load_dream_state(store_dir: &Path) -> Result<DreamState, WikiMemoryError> {
    let path = store_dir.join(DREAM_STATE_FILENAME);
    if let Some(bytes) =
        read_private_file_nofollow(&path, MAX_DREAM_STATE_BYTES, DREAM_STATE_FILENAME)?
    {
        return Ok(serde_json::from_slice(&bytes)?);
    }

    let legacy_path = store_dir.join(LEGACY_LOCAL_DREAM_STATE_FILENAME);
    if let Some(bytes) = read_private_file_nofollow(
        &legacy_path,
        MAX_DREAM_STATE_BYTES,
        LEGACY_LOCAL_DREAM_STATE_FILENAME,
    )? {
        let legacy: LegacyLocalDreamState = serde_json::from_slice(&bytes)?;
        let last_status = if legacy.last_status.trim().is_empty() {
            "never".to_owned()
        } else {
            legacy.last_status
        };
        return Ok(DreamState {
            last_dream_at_ms: legacy.last_completed_at_ms,
            cooldown_until_ms: if last_status == WikiDreamOutcomeStatus::Failed.as_str()
                && legacy.last_attempt_at_ms > 0
            {
                legacy
                    .last_attempt_at_ms
                    .saturating_add(DREAM_SCAN_THROTTLE_MS)
            } else {
                0
            },
            last_run_id: None,
            last_reviewed_mtime_ms: 0,
            last_status,
            last_summary: None,
        });
    }

    Ok(DreamState::default())
}

/// Atomically persists [`DreamState`] to `<store_dir>/dream-state.json` (`0600`).
pub fn save_dream_state(store_dir: &Path, state: &DreamState) -> Result<(), WikiMemoryError> {
    let bytes = serde_json::to_vec_pretty(state)?;
    atomic_write_private_file_0600(&store_dir.join(DREAM_STATE_FILENAME), &bytes)
}

/// Pure host-neutral contextual hints passed when constructing an ephemeral Dreaming session host.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DreamExecutionHint {
    pub cwd: Option<PathBuf>,
    pub workspace_preset: Option<String>,
    pub project_trusted: Option<bool>,
    pub active_provider: Option<String>,
    pub active_model: Option<String>,
}

/// Lazy factory supplying a [`DreamSessionHost`] when a Dreaming pass actually executes.
pub trait DreamHostFactory: Send + Sync {
    fn build_session_host(
        &self,
        store_dir: &Path,
        hint: &DreamExecutionHint,
    ) -> Result<Arc<dyn DreamSessionHost>, WikiMemoryError>;
}

/// Trivial [`DreamHostFactory`] returning a prebuilt [`DreamSessionHost`].
#[derive(Clone)]
pub struct StaticDreamHostFactory(pub Arc<dyn DreamSessionHost>);

impl DreamHostFactory for StaticDreamHostFactory {
    fn build_session_host(
        &self,
        _store_dir: &Path,
        _hint: &DreamExecutionHint,
    ) -> Result<Arc<dyn DreamSessionHost>, WikiMemoryError> {
        Ok(Arc::clone(&self.0))
    }
}

/// Event delivered to an optional [`DreamOutcomeObserver`] after a Dreaming pass finishes.
#[derive(Debug, Clone)]
pub struct DreamOutcomeEvent<'a> {
    pub output: &'a WikiDreamRunOutput,
    pub state: &'a DreamState,
    pub request: &'a DreamRunRequest,
    /// `true` when `output.status == PendingReview` merely returned an already-staged proposal
    /// without creating a new staging run.
    pub reused_existing_pending_review: bool,
    pub now_ms: i64,
}

/// Optional host-supplied observer for post-Dreaming side effects outside memory storage.
pub trait DreamOutcomeObserver: Send + Sync {
    fn on_outcome(&self, event: &DreamOutcomeEvent<'_>);
}

/// Combined read-only status snapshot of the Wiki store and persisted [`DreamState`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DreamStatusSnapshot {
    #[serde(flatten)]
    pub store: WikiDreamStoreStatus,
    pub state: DreamState,
}

/// Result returned by [`DreamService::run`] and [`DreamService::poll_auto_dream`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DreamRunOutcome {
    pub output: WikiDreamRunOutput,
    pub state: DreamState,
    pub reused_existing_pending_review: bool,
}

pub type WikiStoreProvider = Arc<dyn Fn() -> Arc<WikiMemoryStore> + Send + Sync>;
pub type DreamingConfigProvider = Arc<dyn Fn() -> WikiDreamingConfig + Send + Sync>;
pub type ActiveSessionsProvider = Arc<dyn Fn() -> BTreeSet<String> + Send + Sync>;
pub type AutoDreamGate = Arc<dyn Fn() -> Result<bool, WikiMemoryError> + Send + Sync>;

/// Domain-neutral Dreaming service unifying execution, status/history inspection, review actions,
/// rollback, cross-process locking, unified [`DreamState`], and Three-Gate idle scheduling.
pub struct DreamService {
    agent_dir: PathBuf,
    store_provider: WikiStoreProvider,
    config_provider: Option<DreamingConfigProvider>,
    host_factory: Arc<dyn DreamHostFactory>,
    active_sessions: Option<ActiveSessionsProvider>,
    auto_gate: Option<AutoDreamGate>,
    observer: Option<Arc<dyn DreamOutcomeObserver>>,
    run_mutex: Arc<tokio::sync::Mutex<()>>,
    last_scan_ms: Arc<Mutex<Option<i64>>>,
}

impl DreamService {
    pub fn new(
        agent_dir: impl Into<PathBuf>,
        store: Arc<WikiMemoryStore>,
        host_factory: Arc<dyn DreamHostFactory>,
    ) -> Self {
        let store_provider: WikiStoreProvider = Arc::new(move || Arc::clone(&store));
        Self {
            agent_dir: agent_dir.into(),
            store_provider,
            config_provider: None,
            host_factory,
            active_sessions: None,
            auto_gate: None,
            observer: None,
            run_mutex: Arc::new(tokio::sync::Mutex::new(())),
            last_scan_ms: Arc::new(Mutex::new(None)),
        }
    }

    pub fn with_store_provider(mut self, provider: WikiStoreProvider) -> Self {
        self.store_provider = provider;
        self
    }

    pub fn with_dreaming_config_provider(mut self, provider: DreamingConfigProvider) -> Self {
        self.config_provider = Some(provider);
        self
    }

    pub fn with_active_sessions_provider(mut self, provider: ActiveSessionsProvider) -> Self {
        self.active_sessions = Some(provider);
        self
    }

    pub fn with_auto_gate(mut self, gate: AutoDreamGate) -> Self {
        self.auto_gate = Some(gate);
        self
    }

    pub fn with_observer(mut self, observer: Arc<dyn DreamOutcomeObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    pub fn with_run_mutex(mut self, run_mutex: Arc<tokio::sync::Mutex<()>>) -> Self {
        self.run_mutex = run_mutex;
        self
    }

    pub fn agent_dir(&self) -> &Path {
        &self.agent_dir
    }

    pub fn current_store(&self) -> Arc<WikiMemoryStore> {
        (self.store_provider)()
    }

    pub fn current_dreaming_config(&self, store: &WikiMemoryStore) -> WikiDreamingConfig {
        match &self.config_provider {
            Some(provider) => provider(),
            None => store.config().dreaming.clone(),
        }
    }

    pub fn run_mutex(&self) -> &Arc<tokio::sync::Mutex<()>> {
        &self.run_mutex
    }

    pub fn is_run_in_progress(&self) -> bool {
        self.run_mutex.try_lock().is_err()
    }

    pub fn reset_scan_throttle(&self) {
        *self
            .last_scan_ms
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }

    pub fn state(&self) -> Result<DreamState, WikiMemoryError> {
        let store = self.current_store();
        load_dream_state(store.store_dir())
    }

    fn merge_active_sessions(&self, extra_active: &BTreeSet<String>) -> BTreeSet<String> {
        let mut active = self
            .active_sessions
            .as_ref()
            .map(|provider| provider())
            .unwrap_or_default();
        active.extend(extra_active.iter().cloned());
        active
    }

    pub fn status(
        &self,
        extra_active: &BTreeSet<String>,
    ) -> Result<DreamStatusSnapshot, WikiMemoryError> {
        let store = self.current_store();
        let active = self.merge_active_sessions(extra_active);
        let store_status = inspect_wiki_store_status(&self.agent_dir, &store, &active)?;
        let state = load_dream_state(store.store_dir())?;
        Ok(DreamStatusSnapshot {
            store: store_status,
            state,
        })
    }

    pub fn history(&self) -> Result<(Option<u64>, Vec<RevisionManifest>), WikiMemoryError> {
        let store = self.current_store();
        let current = store.current_revision()?.map(|ptr| ptr.revision);
        let revisions = store.list_revisions()?;
        Ok((current, revisions))
    }

    fn resolve_pending_review_id(
        &self,
        store: &WikiMemoryStore,
        explicit_run_id: Option<&str>,
    ) -> Result<String, WikiMemoryError> {
        if let Some(id) = explicit_run_id.map(str::trim).filter(|s| !s.is_empty()) {
            return Ok(id.to_owned());
        }
        find_pending_review_report(store.store_dir())?
            .map(|rep| rep.run_id)
            .ok_or_else(|| {
                WikiMemoryError::NotFound("no pending_review Dreaming run found".to_owned())
            })
    }

    pub async fn apply(
        &self,
        explicit_run_id: Option<&str>,
        now_ms: i64,
    ) -> Result<WikiDreamActionResult, WikiMemoryError> {
        let _guard = self.run_mutex.lock().await;
        let store = self.current_store();
        let run_id = self.resolve_pending_review_id(&store, explicit_run_id)?;
        let result = apply_staging_run(&store, &run_id, now_ms)?;
        let mut state = load_dream_state(store.store_dir()).unwrap_or_default();
        state.last_dream_at_ms = now_ms;
        state.cooldown_until_ms = 0;
        state.last_run_id = Some(run_id);
        state.last_status = WikiDreamOutcomeStatus::Completed.as_str().to_owned();
        state.last_summary = clean_opt_string(Some(result.message.clone()));
        let _ = save_dream_state(store.store_dir(), &state);
        self.reset_scan_throttle();
        Ok(result)
    }

    pub async fn discard(
        &self,
        explicit_run_id: Option<&str>,
        now_ms: i64,
    ) -> Result<WikiDreamActionResult, WikiMemoryError> {
        let _guard = self.run_mutex.lock().await;
        let store = self.current_store();
        let run_id = self.resolve_pending_review_id(&store, explicit_run_id)?;
        let result = discard_staging_run(&store, &run_id, now_ms)?;
        let mut state = load_dream_state(store.store_dir()).unwrap_or_default();
        state.cooldown_until_ms = 0;
        state.last_run_id = Some(run_id);
        state.last_status = "discarded".to_owned();
        state.last_summary = clean_opt_string(Some(result.message.clone()));
        let _ = save_dream_state(store.store_dir(), &state);
        self.reset_scan_throttle();
        Ok(result)
    }

    pub async fn rollback(
        &self,
        target_revision: Option<u64>,
        now_ms: i64,
    ) -> Result<WikiDreamActionResult, WikiMemoryError> {
        let _guard = self.run_mutex.lock().await;
        let store = self.current_store();
        let result = rollback_wiki_revision(&store, target_revision, now_ms)?;
        self.reset_scan_throttle();
        Ok(result)
    }

    /// Executes a Dreaming consolidation pass under in-process and cross-process `.dream.lock`
    /// mutual exclusion, updates `<store_dir>/dream-state.json`, and notifies any observer.
    pub async fn run(
        &self,
        req: DreamRunRequest,
        hint: &DreamExecutionHint,
        extra_active: &BTreeSet<String>,
        blocking_lock: bool,
        now_ms: i64,
    ) -> Result<DreamRunOutcome, WikiMemoryError> {
        let _in_proc_guard = if blocking_lock {
            self.run_mutex.lock().await
        } else {
            self.run_mutex
                .try_lock()
                .map_err(|_| WikiMemoryError::AlreadyRunning)?
        };
        let store = self.current_store();
        let _file_lock = if blocking_lock {
            acquire_dream_run_lock(store.store_dir())?
        } else {
            try_acquire_dream_run_lock(store.store_dir())?.ok_or(WikiMemoryError::AlreadyRunning)?
        };
        self.run_locked(store, req, hint, extra_active, now_ms)
            .await
    }

    /// Executes a Dreaming consolidation pass when the caller already holds an owned guard on
    /// [`Self::run_mutex`], acquiring only the cross-process `.dream.lock` before running.
    pub async fn run_with_mutex_guard(
        &self,
        _in_proc_guard: &tokio::sync::OwnedMutexGuard<()>,
        req: DreamRunRequest,
        hint: &DreamExecutionHint,
        extra_active: &BTreeSet<String>,
        blocking_file_lock: bool,
        now_ms: i64,
    ) -> Result<DreamRunOutcome, WikiMemoryError> {
        let store = self.current_store();
        let _file_lock = if blocking_file_lock {
            acquire_dream_run_lock(store.store_dir())?
        } else {
            try_acquire_dream_run_lock(store.store_dir())?.ok_or(WikiMemoryError::AlreadyRunning)?
        };
        self.run_locked(store, req, hint, extra_active, now_ms)
            .await
    }

    /// Evaluates the domain-neutral Three-Gate automatic Dreaming readiness check (`0` LLM tokens)
    /// without executing a run.
    pub fn is_auto_dream_due(
        &self,
        idle_elapsed: Duration,
        extra_active: &BTreeSet<String>,
        now_ms: i64,
    ) -> Result<bool, WikiMemoryError> {
        if self.run_mutex.try_lock().is_err() {
            return Ok(false);
        }
        let store = self.current_store();
        let Some(_file_lock) = try_acquire_dream_run_lock(store.store_dir())? else {
            return Ok(false);
        };
        self.check_three_gates(&store, idle_elapsed, extra_active, now_ms, true)
    }

    /// Acquires the in-process run mutex and non-blocking `.dream.lock`, revalidates all Three
    /// Gates under the locks, and runs an automatic Dreaming pass if still due.
    pub async fn poll_auto_dream(
        &self,
        idle_elapsed: Duration,
        extra_active: &BTreeSet<String>,
        hint: &DreamExecutionHint,
        now_ms: i64,
    ) -> Result<Option<DreamRunOutcome>, WikiMemoryError> {
        if let Some(gate) = &self.auto_gate
            && !gate()?
        {
            return Ok(None);
        }
        let _in_proc_guard = self.run_mutex.lock().await;
        let store = self.current_store();
        let cfg = self.current_dreaming_config(&store);
        let active = self.merge_active_sessions(extra_active);
        let agent_dir = self.agent_dir.clone();
        let auto_gate = self.auto_gate.clone();
        let last_scan_ms = Arc::clone(&self.last_scan_ms);
        let store_for_blocking = Arc::clone(&store);
        let gate_result = tokio::task::spawn_blocking(move || {
            let Some(file_lock) = try_acquire_dream_run_lock(store_for_blocking.store_dir())?
            else {
                return Ok(None);
            };
            let due = check_three_gates_blocking(
                &agent_dir,
                &store_for_blocking,
                &cfg,
                auto_gate.as_ref(),
                &last_scan_ms,
                idle_elapsed,
                &active,
                now_ms,
                true,
            )?;
            Ok::<_, WikiMemoryError>(due.then_some(file_lock))
        })
        .await
        .map_err(|err| {
            WikiMemoryError::Io(std::io::Error::other(format!(
                "auto-dream gate check blocking task failed: {err}"
            )))
        })??;
        let Some(_file_lock) = gate_result else {
            return Ok(None);
        };
        let outcome = self
            .run_locked(
                store,
                DreamRunRequest::default(),
                hint,
                extra_active,
                now_ms,
            )
            .await?;
        Ok(Some(outcome))
    }

    fn check_three_gates(
        &self,
        store: &WikiMemoryStore,
        idle_elapsed: Duration,
        extra_active: &BTreeSet<String>,
        now_ms: i64,
        enforce_scan_throttle: bool,
    ) -> Result<bool, WikiMemoryError> {
        let cfg = self.current_dreaming_config(store);
        let active = self.merge_active_sessions(extra_active);
        check_three_gates_blocking(
            &self.agent_dir,
            store,
            &cfg,
            self.auto_gate.as_ref(),
            &self.last_scan_ms,
            idle_elapsed,
            &active,
            now_ms,
            enforce_scan_throttle,
        )
    }

    async fn run_locked(
        &self,
        store: Arc<WikiMemoryStore>,
        req: DreamRunRequest,
        hint: &DreamExecutionHint,
        extra_active: &BTreeSet<String>,
        now_ms: i64,
    ) -> Result<DreamRunOutcome, WikiMemoryError> {
        let store_dir = store.store_dir().to_path_buf();
        let cfg = self.current_dreaming_config(&store);
        let prior_pending_run_id = find_pending_review_report(&store_dir)
            .ok()
            .flatten()
            .map(|rep| rep.run_id);

        let host = self.host_factory.build_session_host(&store_dir, hint)?;
        let active = self.merge_active_sessions(extra_active);

        let output =
            match run_wiki_dream(&self.agent_dir, &store, host, req.clone(), &active, now_ms).await
            {
                Ok(out) => out,
                Err(err) => {
                    if !req.dry_run {
                        let current = load_dream_state(&store_dir).unwrap_or_default();
                        let next = apply_failed_state(
                            &current,
                            &cfg,
                            None,
                            Some(&err.to_string()),
                            now_ms,
                        );
                        let _ = save_dream_state(&store_dir, &next);
                        self.reset_scan_throttle();
                    }
                    return Err(err);
                }
            };

        let reused_existing_pending_review = output.status == WikiDreamOutcomeStatus::PendingReview
            && !req.force
            && !req.dry_run
            && prior_pending_run_id.is_some()
            && prior_pending_run_id == output.run_id;

        let finished_ms = now_ms;
        let current_state = load_dream_state(&store_dir).unwrap_or_default();
        let next_state = match output.status {
            WikiDreamOutcomeStatus::DryRun | WikiDreamOutcomeStatus::SkippedNoActivity => {
                current_state
            }
            WikiDreamOutcomeStatus::SkippedBudget => {
                let cooldown_ms = cfg.interval_ms.max(DREAM_SCAN_THROTTLE_MS);
                let next = DreamState {
                    last_dream_at_ms: current_state.last_dream_at_ms,
                    cooldown_until_ms: finished_ms.saturating_add(cooldown_ms),
                    last_run_id: current_state.last_run_id,
                    last_reviewed_mtime_ms: current_state.last_reviewed_mtime_ms,
                    last_status: WikiDreamOutcomeStatus::SkippedBudget.as_str().to_owned(),
                    last_summary: current_state.last_summary,
                };
                let _ = save_dream_state(&store_dir, &next);
                self.reset_scan_throttle();
                next
            }
            WikiDreamOutcomeStatus::Failed => {
                let next = apply_failed_state(
                    &current_state,
                    &cfg,
                    output.run_id.as_deref(),
                    output.summary.as_deref(),
                    finished_ms,
                );
                let _ = save_dream_state(&store_dir, &next);
                self.reset_scan_throttle();
                next
            }
            WikiDreamOutcomeStatus::PendingReview => {
                if reused_existing_pending_review {
                    current_state
                } else {
                    let next = DreamState {
                        last_dream_at_ms: finished_ms,
                        cooldown_until_ms: 0,
                        last_run_id: clean_opt_string(output.run_id.clone()),
                        last_reviewed_mtime_ms: current_state.last_reviewed_mtime_ms,
                        last_status: WikiDreamOutcomeStatus::PendingReview.as_str().to_owned(),
                        last_summary: clean_opt_string(output.summary.clone()),
                    };
                    let _ = save_dream_state(&store_dir, &next);
                    self.reset_scan_throttle();
                    next
                }
            }
            WikiDreamOutcomeStatus::Completed => {
                let next = DreamState {
                    last_dream_at_ms: finished_ms,
                    cooldown_until_ms: 0,
                    last_run_id: clean_opt_string(output.run_id.clone()),
                    last_reviewed_mtime_ms: current_state
                        .last_reviewed_mtime_ms
                        .max(output.max_reviewed_mtime_ms),
                    last_status: WikiDreamOutcomeStatus::Completed.as_str().to_owned(),
                    last_summary: clean_opt_string(output.summary.clone()),
                };
                let _ = save_dream_state(&store_dir, &next);
                self.reset_scan_throttle();
                next
            }
        };

        if let Some(observer) = &self.observer {
            observer.on_outcome(&DreamOutcomeEvent {
                output: &output,
                state: &next_state,
                request: &req,
                reused_existing_pending_review,
                now_ms: finished_ms,
            });
        }

        Ok(DreamRunOutcome {
            output,
            state: next_state,
            reused_existing_pending_review,
        })
    }
}

#[allow(clippy::too_many_arguments)]
fn check_three_gates_blocking(
    agent_dir: &Path,
    store: &WikiMemoryStore,
    cfg: &WikiDreamingConfig,
    auto_gate: Option<&AutoDreamGate>,
    last_scan_ms: &Mutex<Option<i64>>,
    idle_elapsed: Duration,
    active: &BTreeSet<String>,
    now_ms: i64,
    enforce_scan_throttle: bool,
) -> Result<bool, WikiMemoryError> {
    if !cfg.enabled {
        return Ok(false);
    }
    if let Some(gate) = auto_gate
        && !gate()?
    {
        return Ok(false);
    }

    // Gate 1: idle window, cooldown, interval, and 60s disk-scan throttle.
    let min_idle_ms = u64::try_from(cfg.min_idle_ms.max(0)).unwrap_or(0);
    if idle_elapsed < Duration::from_millis(min_idle_ms) {
        return Ok(false);
    }

    let store_dir = store.store_dir();
    let state = load_dream_state(store_dir)?;
    if state.cooldown_until_ms > 0 && now_ms < state.cooldown_until_ms {
        return Ok(false);
    }
    let last_published_ms = store
        .current_revision()?
        .map(|ptr| ptr.published_at_ms)
        .unwrap_or(0);
    let last_completed_ms = state.last_dream_at_ms.max(last_published_ms);
    let interval_ms = cfg.interval_ms.max(0);
    if last_completed_ms > 0 && now_ms.saturating_sub(last_completed_ms) < interval_ms {
        return Ok(false);
    }

    if enforce_scan_throttle {
        let mut last_scan = last_scan_ms
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(prev_ms) = *last_scan
            && now_ms >= prev_ms
            && now_ms.saturating_sub(prev_ms) < DREAM_SCAN_THROTTLE_MS
        {
            return Ok(false);
        }
        *last_scan = Some(now_ms);
    }

    // Gate 3 (proposal guard): never launch another staging run while one awaits review.
    if cfg.publish_mode == PublishMode::Review && find_pending_review_report(store_dir)?.is_some() {
        return Ok(false);
    }

    // Gate 2 (evidence threshold): pending inbox notes OR incremental sessions >= min_sessions.
    let inbox_count = count_inbox_notes(store_dir)?;
    if inbox_count == 0 {
        let cursors = CursorTable::load(store_dir)?;
        let pending_reduce = cursors.pending_reduce_count();
        if pending_reduce < cfg.min_sessions {
            let needed = cfg.min_sessions.saturating_sub(pending_reduce);
            let discovered = discover_incremental_sessions_bounded(
                agent_dir,
                cfg,
                &cursors,
                active,
                None,
                Some(needed),
                false,
            )?;
            if discovered.len().saturating_add(pending_reduce) < cfg.min_sessions {
                return Ok(false);
            }
        }
    }

    // Work confirmed: clear scan throttle so an immediate follow-up `poll_auto_dream`
    // re-verification succeeds under locks.
    *last_scan_ms
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    Ok(true)
}

fn apply_failed_state(
    current: &DreamState,
    cfg: &WikiDreamingConfig,
    run_id: Option<&str>,
    error: Option<&str>,
    now_ms: i64,
) -> DreamState {
    let retry_backoff_ms = cfg
        .min_idle_ms
        .max(DREAM_SCAN_THROTTLE_MS)
        .min(MAX_FAILURE_BACKOFF_MS.max(cfg.min_idle_ms));
    DreamState {
        last_dream_at_ms: current.last_dream_at_ms,
        cooldown_until_ms: now_ms.saturating_add(retry_backoff_ms),
        last_run_id: clean_opt_string(run_id.map(str::to_owned))
            .or_else(|| current.last_run_id.clone()),
        last_reviewed_mtime_ms: current.last_reviewed_mtime_ms,
        last_status: WikiDreamOutcomeStatus::Failed.as_str().to_owned(),
        last_summary: clean_opt_string(error.map(str::to_owned)),
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::sync::atomic::{AtomicBool, Ordering};

    use async_trait::async_trait;
    use pi_session::{Session, SessionGenerationOverlay};
    use serde_json::json;

    use super::*;
    use crate::config::{SessionSourceKind, WikiMemoryConfig};

    struct NoopSessionHost;

    #[async_trait]
    impl DreamSessionHost for NoopSessionHost {
        async fn create_ephemeral_session(
            &self,
            _overlay: SessionGenerationOverlay,
            _workspace_dir: &Path,
        ) -> Result<Session, WikiMemoryError> {
            Err(WikiMemoryError::InvalidConfig(
                "noop host does not create sessions".to_owned(),
            ))
        }

        async fn close_session(&self, _session: &Session) {}

        async fn apply_optional_model(
            &self,
            _session: &Session,
            _configured_model: &str,
            _role_label: &str,
        ) {
        }
    }

    fn test_service(
        agent_dir: &Path,
        cfg: WikiMemoryConfig,
    ) -> (Arc<WikiMemoryStore>, DreamService) {
        let store = Arc::new(WikiMemoryStore::open(cfg).unwrap());
        let service = DreamService::new(
            agent_dir,
            Arc::clone(&store),
            Arc::new(StaticDreamHostFactory(Arc::new(NoopSessionHost))),
        );
        (store, service)
    }

    #[test]
    fn test_dream_service_three_gates_respect_idle_interval_active_session_lock_and_legacy_state() {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let agent_dir = root.join("agent");
        fs::create_dir_all(agent_dir.join("sessions/proj")).unwrap();

        let mut cfg = WikiMemoryConfig::default_for_agent_dir(&agent_dir).unwrap();
        cfg.dreaming.interval_ms = 60_000;
        cfg.dreaming.min_idle_ms = 5_000;
        cfg.dreaming.min_sessions = 2;
        cfg.dreaming.session_sources = vec![SessionSourceKind::Interactive];

        let (store, service) = test_service(&agent_dir, cfg);
        let now_ms = 1_750_000_000_000_i64;
        let idle = Duration::from_secs(600);
        let active = BTreeSet::new();

        // 0 sessions -> not due.
        assert!(!service.is_auto_dream_due(idle, &active, now_ms).unwrap());

        for sid in ["s1", "s2"] {
            let body = format!(
                "{}\n{}\n",
                json!({"type":"session","version":4,"id":sid,"timestamp":"2025-06-21T00:00:00Z","cwd":&root}),
                json!({"type":"message","id":"m1","timestamp":"2025-06-21T00:00:01Z","message":{"role":"user","content":[{"type":"text","text":"coding fact"}]}})
            );
            fs::write(agent_dir.join(format!("sessions/proj/{sid}.jsonl")), body).unwrap();
        }
        service.reset_scan_throttle();

        // Insufficient idle -> false.
        assert!(
            !service
                .is_auto_dream_due(Duration::from_secs(1), &active, now_ms)
                .unwrap()
        );

        // Active session exclusion drops eligible count below min_sessions=2 -> false.
        let active_s2 = BTreeSet::from(["s2".to_owned()]);
        assert!(!service.is_auto_dream_due(idle, &active_s2, now_ms).unwrap());
        service.reset_scan_throttle();

        // All gates pass -> true.
        assert!(service.is_auto_dream_due(idle, &active, now_ms).unwrap());

        // Cross-process `.dream.lock` held -> false.
        let lock = try_acquire_dream_run_lock(store.store_dir())
            .unwrap()
            .expect("acquire dream lock");
        assert!(!service.is_auto_dream_due(idle, &active, now_ms).unwrap());
        drop(lock);

        // Legacy `local-dream-state.json` is transparently read when `dream-state.json` is absent.
        atomic_write_private_file_0600(
            &store.store_dir().join(LEGACY_LOCAL_DREAM_STATE_FILENAME),
            serde_json::to_vec(&json!({
                "lastCompletedAtMs": now_ms,
                "lastAttemptAtMs": now_ms,
                "lastStatus": "completed"
            }))
            .unwrap()
            .as_slice(),
        )
        .unwrap();
        let migrated_state = load_dream_state(store.store_dir()).unwrap();
        assert_eq!(migrated_state.last_dream_at_ms, now_ms);
        assert_eq!(migrated_state.last_status, "completed");

        // Within interval -> false; after interval -> true.
        assert!(
            !service
                .is_auto_dream_due(idle, &active, now_ms + 30_000)
                .unwrap()
        );
        assert!(
            service
                .is_auto_dream_due(idle, &active, now_ms + 65_000)
                .unwrap()
        );
    }

    #[tokio::test]
    async fn test_poll_auto_dream_revalidates_enabled_after_acquiring_run_mutex() {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let agent_dir = root.join("agent");
        fs::create_dir_all(agent_dir.join("sessions/proj")).unwrap();
        fs::write(
            agent_dir.join("sessions/proj/s1.jsonl"),
            format!(
                "{}\n{}\n",
                json!({"type":"session","version":4,"id":"s1","timestamp":"2025-06-21T00:00:00Z","cwd":&root}),
                json!({"type":"message","id":"m1","timestamp":"2025-06-21T00:00:01Z","message":{"role":"user","content":[{"type":"text","text":"fact"}]}})
            ),
        )
        .unwrap();

        let enabled = Arc::new(AtomicBool::new(true));
        let mut cfg = WikiMemoryConfig::default_for_agent_dir(&agent_dir).unwrap();
        cfg.dreaming.min_sessions = 1;
        cfg.dreaming.min_idle_ms = 0;
        cfg.dreaming.session_sources = vec![SessionSourceKind::Interactive];

        let base_dream = cfg.dreaming.clone();
        let enabled_for_cfg = Arc::clone(&enabled);
        let store = Arc::new(WikiMemoryStore::open(cfg).unwrap());
        let service = Arc::new(
            DreamService::new(
                &agent_dir,
                store,
                Arc::new(StaticDreamHostFactory(Arc::new(NoopSessionHost))),
            )
            .with_dreaming_config_provider(Arc::new(move || {
                let mut next = base_dream.clone();
                next.enabled = enabled_for_cfg.load(Ordering::Acquire);
                next
            })),
        );

        let guard = service.run_mutex().clone().lock_owned().await;
        let svc_task = Arc::clone(&service);
        let handle = tokio::spawn(async move {
            svc_task
                .poll_auto_dream(
                    Duration::from_secs(60),
                    &BTreeSet::new(),
                    &DreamExecutionHint::default(),
                    1_750_000_000_000,
                )
                .await
        });
        tokio::task::yield_now().await;
        enabled.store(false, Ordering::Release);
        drop(guard);

        let res = handle.await.unwrap().unwrap();
        assert!(
            res.is_none(),
            "poll_auto_dream must revalidate dreaming.enabled after acquiring run_mutex"
        );
    }
}
