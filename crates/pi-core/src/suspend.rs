use std::sync::{Arc, OnceLock};

use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

/// High-level reason category for a cooperative safepoint suspension.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SuspendKind {
    /// Explicitly paused by a user or supervising agent.
    UserPaused,
    /// Waiting for an explicit human approval decision before executing a gated action.
    AwaitingApproval,
    /// Waiting for additional user input or clarification.
    AwaitingInput,
    /// Waiting for an external asynchronous callback, timer, or pipeline event.
    AwaitingExternal,
}

/// Structured reason explaining why a run paused at a safepoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SuspendReason {
    pub kind: SuspendKind,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suspend_id: Option<String>,
}

impl SuspendReason {
    pub fn new(kind: SuspendKind, summary: impl Into<String>) -> Self {
        Self {
            kind,
            summary: summary.into(),
            suspend_id: None,
        }
    }

    pub fn user_paused(summary: impl Into<String>) -> Self {
        Self::new(SuspendKind::UserPaused, summary)
    }

    pub fn awaiting_approval(summary: impl Into<String>) -> Self {
        Self::new(SuspendKind::AwaitingApproval, summary)
    }

    pub fn awaiting_input(summary: impl Into<String>) -> Self {
        Self::new(SuspendKind::AwaitingInput, summary)
    }

    pub fn awaiting_external(summary: impl Into<String>) -> Self {
        Self::new(SuspendKind::AwaitingExternal, summary)
    }

    pub fn with_suspend_id(mut self, suspend_id: impl Into<String>) -> Self {
        self.suspend_id = Some(suspend_id.into());
        self
    }
}

/// Control handle requesting cooperative suspension of an active run at its next safepoint.
#[derive(Debug, Clone)]
pub struct SuspendHandle {
    token: CancellationToken,
    reason: Arc<OnceLock<SuspendReason>>,
}

/// Read-only view observed by an active run to stop cleanly at its next safepoint.
#[derive(Debug, Clone)]
pub struct SuspendSignal {
    token: CancellationToken,
    reason: Arc<OnceLock<SuspendReason>>,
}

impl Default for SuspendSignal {
    fn default() -> Self {
        Self::none()
    }
}

impl SuspendHandle {
    pub fn new() -> (Self, SuspendSignal) {
        let token = CancellationToken::new();
        let reason = Arc::new(OnceLock::new());
        (
            Self {
                token: token.clone(),
                reason: Arc::clone(&reason),
            },
            SuspendSignal { token, reason },
        )
    }

    /// Requests safepoint suspension with `reason`.
    ///
    /// Returns `true` if this call was the first to request suspension; subsequent calls
    /// are idempotent and preserve the original [`SuspendReason`].
    pub fn suspend(&self, reason: SuspendReason) -> bool {
        let first = self.reason.set(reason).is_ok();
        self.token.cancel();
        first
    }

    pub fn is_suspended(&self) -> bool {
        self.token.is_cancelled()
    }

    pub fn reason(&self) -> Option<SuspendReason> {
        self.reason.get().cloned()
    }

    pub fn signal(&self) -> SuspendSignal {
        SuspendSignal {
            token: self.token.clone(),
            reason: Arc::clone(&self.reason),
        }
    }
}

impl SuspendSignal {
    /// Returns a zero-allocation singleton signal that can never be suspended.
    pub fn none() -> Self {
        static NONE: OnceLock<SuspendSignal> = OnceLock::new();
        NONE.get_or_init(|| Self {
            token: CancellationToken::new(),
            reason: Arc::new(OnceLock::new()),
        })
        .clone()
    }

    pub fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.reason, &other.reason)
    }

    pub fn is_suspended(&self) -> bool {
        self.token.is_cancelled()
    }

    pub fn reason(&self) -> Option<SuspendReason> {
        self.reason.get().cloned()
    }

    pub async fn wait(&self) {
        self.token.cancelled().await;
    }

    pub fn child(&self) -> Self {
        Self {
            token: self.token.child_token(),
            reason: Arc::clone(&self.reason),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn suspend_is_idempotent_preserves_first_reason_and_wakes_children() {
        let (handle, signal) = SuspendHandle::new();
        let child = signal.child();
        let parent_wait = tokio::spawn({
            let signal = signal.clone();
            async move { signal.wait().await }
        });
        let child_wait = tokio::spawn({
            let child = child.clone();
            async move { child.wait().await }
        });

        assert!(!handle.is_suspended());
        assert!(!signal.is_suspended());
        assert_eq!(signal.reason(), None);

        let first = SuspendReason::user_paused("Paused by user").with_suspend_id("susp-1");
        assert!(handle.suspend(first.clone()));
        assert!(!handle.suspend(SuspendReason::awaiting_input("second")));

        parent_wait.await.unwrap();
        child_wait.await.unwrap();

        assert!(handle.is_suspended());
        assert!(signal.is_suspended());
        assert!(child.is_suspended());
        assert_eq!(handle.reason(), Some(first.clone()));
        assert_eq!(signal.reason(), Some(first.clone()));
        assert_eq!(child.reason(), Some(first));
    }

    #[test]
    fn suspend_reason_json_round_trips_compactly() {
        let reason = SuspendReason::awaiting_approval("git push").with_suspend_id("appr-42");
        let value = serde_json::to_value(&reason).unwrap();
        assert_eq!(value["kind"], "awaiting_approval");
        assert_eq!(value["summary"], "git push");
        assert_eq!(value["suspendId"], "appr-42");
        let decoded: SuspendReason = serde_json::from_value(value).unwrap();
        assert_eq!(decoded, reason);

        let without_id = SuspendReason::user_paused("pause");
        let value = serde_json::to_value(&without_id).unwrap();
        assert!(value.get("suspendId").is_none());
    }
}
