//! Background self-improvement review scheduling, RAII invocation state,
//! detached ephemeral transport, and lifecycle flushes.

pub(crate) mod execution;
pub(crate) mod flush;
pub(crate) mod review_plugin;
pub(crate) mod transport;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pi_core::{AbortHandle, AbortSignal};

#[derive(Default)]
struct SessionActivity {
    user_turn_count: u64,
    turns_since_review: u64,
    memory_due: bool,
    final_response: bool,
    running: Option<Arc<ReviewRun>>,
}

struct ReviewRun {
    abort: AbortHandle,
    finished: AbortSignal,
}

pub(crate) struct ReviewCompletion(AbortHandle);

impl Drop for ReviewCompletion {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Session-local review scheduling and single-flight cancellation coordinator.
#[derive(Default)]
pub(crate) struct ReviewScheduler {
    activity: Mutex<HashMap<String, SessionActivity>>,
}

impl ReviewScheduler {
    pub(crate) fn hydrate_session(
        &self,
        session_id: String,
        user_turn_count: u64,
        nudge_interval: u64,
    ) {
        let turns_since_review = if nudge_interval > 0 {
            user_turn_count % nudge_interval
        } else {
            0
        };
        self.activity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                session_id,
                SessionActivity {
                    user_turn_count,
                    turns_since_review,
                    ..Default::default()
                },
            );
    }

    pub(crate) fn record_user_turn(
        &self,
        session_id: String,
        nudge_interval: u64,
        memory_tool_active: bool,
    ) {
        let mut activities = self
            .activity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let state = activities.entry(session_id).or_default();
        state.user_turn_count = state.user_turn_count.saturating_add(1);
        state.final_response = false;
        if nudge_interval > 0 && memory_tool_active {
            state.turns_since_review += 1;
            if state.turns_since_review >= nudge_interval {
                state.turns_since_review = 0;
                state.memory_due = true;
            }
        }
    }

    pub(crate) fn record_assistant_turn(&self, session_id: String, final_response: bool) {
        self.activity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(session_id)
            .or_default()
            .final_response = final_response;
    }

    pub(crate) fn take_due_review(&self, session_id: &str, review_enabled: bool) -> bool {
        let mut activities = self
            .activity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let state = activities.entry(session_id.to_string()).or_default();
        let due = std::mem::take(&mut state.memory_due);
        if !review_enabled || !state.final_response || !due {
            return false;
        }
        state.final_response = false;
        true
    }

    pub(crate) fn begin_review(
        &self,
        session_id: String,
    ) -> Option<(AbortSignal, ReviewCompletion)> {
        let mut activities = self
            .activity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let state = activities.entry(session_id).or_default();
        if state
            .running
            .as_ref()
            .is_some_and(|run| !run.finished.is_aborted())
        {
            return None;
        }
        let (abort, signal) = AbortHandle::new();
        let (finish, finished) = AbortHandle::new();
        state.running = Some(Arc::new(ReviewRun { abort, finished }));
        Some((signal, ReviewCompletion(finish)))
    }

    /// Non-blocking cancellation invoked on `before_agent_start` (zero wait latency).
    pub(crate) fn cancel_review_nonblocking(&self, session_id: &str) {
        if let Some(run) = self
            .activity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_mut(session_id)
            .and_then(|s| s.running.take())
        {
            run.abort.abort();
        }
    }

    pub(crate) async fn cancel_review(&self, session_id: &str) {
        let run = self
            .activity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_mut(session_id)
            .and_then(|s| s.running.take());
        if let Some(run) = run {
            run.abort.abort();
            let _ = tokio::time::timeout(Duration::from_secs(2), run.finished.wait()).await;
        }
    }

    pub(crate) fn user_turns(&self, session_id: &str) -> u64 {
        self.activity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(session_id)
            .map_or(0, |s| s.user_turn_count)
    }

    pub(crate) fn remove_session(&self, session_id: &str) {
        self.activity
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(session_id);
    }
}
