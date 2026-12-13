use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::WikiMemoryError;
use crate::config::{WIKI_MEMORY_PROVIDER_ID, load_memory_profile_for_terminal};
use crate::cursors::{CursorTable, find_pending_review_report};
use crate::dream_ops::{
    DreamRunLockGuard, DreamRunRequest, WikiDreamOutcomeStatus, WikiDreamRunOutput,
    try_acquire_dream_run_lock,
};
use crate::fs_guard::{atomic_write_private_file_0600, read_private_file_nofollow};
use crate::inbox_notes::snapshot_inbox_notes;
use crate::store::WikiMemoryStore;
use crate::transcripts::discover_incremental_sessions;

use super::orchestrator::{DreamSessionHost, run_wiki_dream};

const LOCAL_DREAM_STATE_FILENAME: &str = "local-dream-state.json";
const MAX_LOCAL_DREAM_STATE_BYTES: usize = 64 * 1024;
const MAX_FAILURE_BACKOFF_MS: i64 = 5 * 60_000;

/// Lightweight file-backed Dreaming scheduler state (`<store_dir>/local-dream-state.json`, `0600`)
/// used by non-daemon hosts (such as interactive Coding Auto-Dream).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", default)]
pub struct LocalDreamState {
    pub last_completed_at_ms: i64,
    pub last_attempt_at_ms: i64,
    pub last_status: String,
}

/// Verified lease proving all Three Gates passed and `<store_dir>/.dream.lock` is held.
#[derive(Debug)]
pub struct LocalAutoDreamLease {
    pub store: Arc<WikiMemoryStore>,
    pub lock: DreamRunLockGuard,
}

/// Evaluates the domain-neutral Three-Gate Auto-Dream policy for interactive / non-daemon sessions:
/// 1. Opt-in `memory.json` (`enabled: true`, `provider: "wiki"`, `dreaming.enabled: true`).
/// 2. Gate 1: `idle_elapsed >= min_idle_ms`, `now_ms - last_completed_ms >= interval_ms`, failure backoff, and no `PendingReview` run awaiting decision.
/// 3. Gate 2: `discovered + pending_reduce >= min_sessions` OR non-empty `inbox-notes/`.
/// 4. Gate 3: Non-blocking exclusive OS lock on `<store_dir>/.dream.lock`.
pub fn evaluate_local_auto_dream_readiness(
    agent_dir: &Path,
    active_session_ids: &BTreeSet<String>,
    idle_elapsed: Duration,
    now_ms: i64,
) -> Result<Option<LocalAutoDreamLease>, WikiMemoryError> {
    let profile = load_memory_profile_for_terminal(agent_dir)?;
    if !profile.terminal_enabled || profile.provider != WIKI_MEMORY_PROVIDER_ID {
        return Ok(None);
    }
    let Some(wiki_cfg) = profile.wiki else {
        return Ok(None);
    };
    if !wiki_cfg.dreaming.enabled {
        return Ok(None);
    }

    let min_idle_ms = u64::try_from(wiki_cfg.dreaming.min_idle_ms.max(0)).unwrap_or(0);
    if idle_elapsed < Duration::from_millis(min_idle_ms) {
        return Ok(None);
    }

    let store = Arc::new(WikiMemoryStore::open(wiki_cfg.clone())?);
    let store_dir = store.store_dir();

    let local_state = load_local_dream_state(store_dir).unwrap_or_default();
    let last_published_ms = store
        .current_revision()?
        .map(|ptr| ptr.published_at_ms)
        .unwrap_or(0);
    let last_completed_ms = local_state.last_completed_at_ms.max(last_published_ms);
    let interval_ms = wiki_cfg.dreaming.interval_ms.max(0);
    if last_completed_ms > 0 && now_ms.saturating_sub(last_completed_ms) < interval_ms {
        return Ok(None);
    }
    let backoff_ms = interval_ms.min(MAX_FAILURE_BACKOFF_MS);
    if local_state.last_attempt_at_ms > 0
        && now_ms.saturating_sub(local_state.last_attempt_at_ms) < backoff_ms
    {
        return Ok(None);
    }

    if find_pending_review_report(store_dir)?.is_some() {
        return Ok(None);
    }

    let cursors = CursorTable::load(store_dir)?;
    let inbox = snapshot_inbox_notes(store_dir)?;
    let discovered = discover_incremental_sessions(
        agent_dir,
        &wiki_cfg.dreaming,
        &cursors,
        active_session_ids,
        None,
    )?;
    let pending_sessions = discovered
        .len()
        .saturating_add(cursors.pending_reduce_count());
    if pending_sessions < wiki_cfg.dreaming.min_sessions && inbox.entries.is_empty() {
        return Ok(None);
    }

    let Some(lock) = try_acquire_dream_run_lock(store_dir)? else {
        return Ok(None);
    };

    Ok(Some(LocalAutoDreamLease { store, lock }))
}

/// Executes a leased local Auto-Dream pass while holding `<store_dir>/.dream.lock` and updates
/// `<store_dir>/local-dream-state.json`.
pub async fn run_leased_local_auto_dream(
    agent_dir: &Path,
    host: Arc<dyn DreamSessionHost>,
    active_session_ids: &BTreeSet<String>,
    lease: LocalAutoDreamLease,
    now_ms: i64,
    finished_now_fn: impl FnOnce() -> i64,
) -> Result<WikiDreamRunOutput, WikiMemoryError> {
    let LocalAutoDreamLease { store, lock: _lock } = lease;
    let legacy_home = agent_dir.join("daemon").join("home");
    let _ = store.migrate_legacy_daemon_home_if_needed(&legacy_home, now_ms);

    let res = run_wiki_dream(
        agent_dir,
        &store,
        host,
        DreamRunRequest::default(),
        active_session_ids,
        now_ms,
    )
    .await;

    let finished_ms = finished_now_fn();
    match &res {
        Ok(out) => record_local_dream_outcome(store.store_dir(), out.status, finished_ms),
        Err(_) => record_local_dream_outcome(
            store.store_dir(),
            WikiDreamOutcomeStatus::Failed,
            finished_ms,
        ),
    }
    res
}

pub fn load_local_dream_state(store_dir: &Path) -> Result<LocalDreamState, WikiMemoryError> {
    let path = store_dir.join(LOCAL_DREAM_STATE_FILENAME);
    let Some(bytes) =
        read_private_file_nofollow(&path, MAX_LOCAL_DREAM_STATE_BYTES, "local-dream-state.json")?
    else {
        return Ok(LocalDreamState::default());
    };
    Ok(serde_json::from_slice(&bytes)?)
}

pub fn record_local_dream_outcome(store_dir: &Path, status: WikiDreamOutcomeStatus, now_ms: i64) {
    let mut state = load_local_dream_state(store_dir).unwrap_or_default();
    state.last_attempt_at_ms = now_ms;
    state.last_status = status.as_str().to_owned();
    if matches!(
        status,
        WikiDreamOutcomeStatus::Completed
            | WikiDreamOutcomeStatus::PendingReview
            | WikiDreamOutcomeStatus::SkippedNoActivity
    ) {
        state.last_completed_at_ms = now_ms;
    }
    if let Ok(bytes) = serde_json::to_vec_pretty(&state) {
        let _ = atomic_write_private_file_0600(&store_dir.join(LOCAL_DREAM_STATE_FILENAME), &bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::fs;

    #[test]
    fn test_local_auto_dream_three_gates_respect_opt_in_idle_interval_active_session_and_lock() {
        let temp = tempfile::tempdir().unwrap();
        let root = fs::canonicalize(temp.path()).unwrap();
        let agent_dir = root.join("agent");
        fs::create_dir_all(agent_dir.join("sessions/proj")).unwrap();

        let now_ms = 1_750_000_000_000_i64;
        let idle = Duration::from_secs(600);
        let active = BTreeSet::new();

        // Missing `memory.json` defaults to Wiki (`minSessions = 3`); with 0 sessions -> None.
        assert!(
            evaluate_local_auto_dream_readiness(&agent_dir, &active, idle, now_ms)
                .unwrap()
                .is_none()
        );

        for sid in ["s1", "s2", "s3"] {
            let body = format!(
                "{}\n{}\n",
                json!({"type":"session","version":4,"id":sid,"timestamp":"2025-06-21T00:00:00Z","cwd":&root}),
                json!({"type":"message","id":"m1","timestamp":"2025-06-21T00:00:01Z","message":{"role":"user","content":[{"type":"text","text":"coding fact"}]}})
            );
            fs::write(agent_dir.join(format!("sessions/proj/{sid}.jsonl")), body).unwrap();
        }
        // With 3 sessions and missing `memory.json`, default Wiki passes all Three Gates -> Some!
        let default_lease = evaluate_local_auto_dream_readiness(&agent_dir, &active, idle, now_ms)
            .unwrap()
            .expect("missing memory.json should default to wiki auto-dream readiness");
        drop(default_lease);
        fs::remove_file(agent_dir.join("sessions/proj/s3.jsonl")).unwrap();

        // Explicit `provider: "hermes"` -> None.
        fs::write(
            agent_dir.join("memory.json"),
            json!({ "version": 1, "enabled": true, "provider": "hermes" }).to_string(),
        )
        .unwrap();
        assert!(
            evaluate_local_auto_dream_readiness(&agent_dir, &active, idle, now_ms)
                .unwrap()
                .is_none()
        );

        fs::write(
            agent_dir.join("memory.json"),
            json!({
                "version": 1,
                "enabled": true,
                "provider": "wiki",
                "providers": {
                    "wiki": {
                        "dreaming": {
                            "enabled": true,
                            "intervalMs": 60_000,
                            "minIdleMs": 5_000,
                            "minSessions": 2,
                            "sessionSources": ["interactive"]
                        }
                    }
                }
            })
            .to_string(),
        )
        .unwrap();

        // Insufficient idle -> None.
        assert!(
            evaluate_local_auto_dream_readiness(
                &agent_dir,
                &active,
                Duration::from_secs(1),
                now_ms
            )
            .unwrap()
            .is_none()
        );

        // Active session exclusion drops eligible sessions below minSessions=2 -> None.
        let active_s2 = BTreeSet::from(["s2".to_owned()]);
        assert!(
            evaluate_local_auto_dream_readiness(&agent_dir, &active_s2, idle, now_ms)
                .unwrap()
                .is_none()
        );

        // All gates pass -> holds `.dream.lock`.
        let lease = evaluate_local_auto_dream_readiness(&agent_dir, &active, idle, now_ms)
            .unwrap()
            .expect("all three gates should pass");

        // Concurrent caller sees `.dream.lock` held -> None!
        assert!(
            evaluate_local_auto_dream_readiness(&agent_dir, &active, idle, now_ms)
                .unwrap()
                .is_none()
        );

        let store_dir = lease.store.store_dir().to_path_buf();
        drop(lease);
        record_local_dream_outcome(&store_dir, WikiDreamOutcomeStatus::Completed, now_ms);

        // Within interval -> None; after interval -> Some.
        assert!(
            evaluate_local_auto_dream_readiness(&agent_dir, &active, idle, now_ms + 30_000)
                .unwrap()
                .is_none()
        );
        assert!(
            evaluate_local_auto_dream_readiness(&agent_dir, &active, idle, now_ms + 65_000)
                .unwrap()
                .is_some()
        );
    }
}
