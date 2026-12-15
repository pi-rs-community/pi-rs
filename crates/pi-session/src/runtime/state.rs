//! Typed lifecycle phase, run-scoped flags and grouped session configuration.

use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, Ordering};
use std::sync::{Arc, RwLock};

use super::{
    AutoRetrySettings, CompactionSettingsResolver, ModelSwitchPolicy, SessionSettingsWriter,
    SessionShellExecutor,
};
use crate::{CompactionSettings, SessionCompactionPolicy};

/// Lifecycle of one session `Generation`.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LifecyclePhase {
    Open = 0,
    Transitioning = 1,
    Closed = 2,
    ShuttingDown = 3,
}

impl LifecyclePhase {
    fn from_raw(raw: u8) -> Self {
        match raw {
            0 => Self::Open,
            1 => Self::Transitioning,
            2 => Self::Closed,
            3 => Self::ShuttingDown,
            // Only `SessionLifecycle` writes the cell, always from a phase.
            _ => unreachable!("invalid session lifecycle phase {raw}"),
        }
    }
}

/// Shared lifecycle cell. Transition guards clone the handle so they can
/// release a reservation after the session borrow ends.
#[derive(Clone)]
pub(super) struct SessionLifecycle(Arc<AtomicU8>);

impl SessionLifecycle {
    pub(super) fn new() -> Self {
        Self(Arc::new(AtomicU8::new(LifecyclePhase::Open as u8)))
    }

    pub(super) fn phase(&self) -> LifecyclePhase {
        LifecyclePhase::from_raw(self.0.load(Ordering::Acquire))
    }

    /// Moves `from -> to` atomically; on mismatch reports the actual phase.
    pub(super) fn transition(
        &self,
        from: LifecyclePhase,
        to: LifecyclePhase,
    ) -> Result<(), LifecyclePhase> {
        self.0
            .compare_exchange(from as u8, to as u8, Ordering::AcqRel, Ordering::Acquire)
            .map(|_| ())
            .map_err(LifecyclePhase::from_raw)
    }

    pub(super) fn force(&self, to: LifecyclePhase) {
        self.0.store(to as u8, Ordering::Release);
    }
}

/// Run-control flags owned by `SessionActivity`.
///
/// `aborted`, `stopped` and `continuation` are scoped to one admitted activity
/// and cleared together by [`RunFlags::reset_for_new_run`]. The overflow
/// recovery marker is scoped to one user/assistant attempt and the retry
/// attempt counter to the active retry loop; both keep their own reset points.
#[derive(Default)]
pub(super) struct RunFlags {
    aborted: AtomicBool,
    stopped: AtomicBool,
    continuation: AtomicBool,
    overflow_recovery_attempted: AtomicBool,
    retry_attempt: AtomicU32,
}

impl RunFlags {
    pub(super) fn reset_for_new_run(&self) {
        self.aborted.store(false, Ordering::Release);
        self.stopped.store(false, Ordering::Release);
        self.continuation.store(false, Ordering::Release);
    }

    pub(super) fn set_aborted(&self) {
        self.aborted.store(true, Ordering::Release);
    }

    pub(super) fn is_aborted(&self) -> bool {
        self.aborted.load(Ordering::Acquire)
    }

    pub(super) fn set_stopped(&self) {
        self.stopped.store(true, Ordering::Release);
    }

    pub(super) fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    pub(super) fn request_continuation(&self, requested: bool) {
        self.continuation.store(requested, Ordering::Release);
    }

    pub(super) fn take_continuation(&self) -> bool {
        self.continuation.swap(false, Ordering::AcqRel)
    }

    /// Returns whether this call claimed the single recovery for the attempt.
    pub(super) fn start_overflow_recovery(&self) -> bool {
        !self
            .overflow_recovery_attempted
            .swap(true, Ordering::AcqRel)
    }

    pub(super) fn set_overflow_recovery_attempted(&self, attempted: bool) {
        self.overflow_recovery_attempted
            .store(attempted, Ordering::Release);
    }

    pub(super) fn retry_attempt(&self) -> u32 {
        self.retry_attempt.load(Ordering::Acquire)
    }

    pub(super) fn set_retry_attempt(&self, attempt: u32) {
        self.retry_attempt.store(attempt, Ordering::Release);
    }
}

/// Generation-scoped configuration and policy inputs of one `Generation`.
#[allow(dead_code)] // Remaining config fields read by SessionConfig / execute_shell in Task C2.
pub(super) struct SessionConfigState {
    pub(super) model_switch: ModelSwitchPolicy,
    pub(super) scoped_models: Vec<pi_plugin::ScopedModel>,
    pub(super) settings_writer: Option<Arc<dyn SessionSettingsWriter>>,
    pub(super) compaction_settings: Arc<RwLock<CompactionSettings>>,
    pub(super) compaction_settings_resolver: Option<Arc<dyn CompactionSettingsResolver>>,
    pub(super) compaction_policy: Arc<dyn SessionCompactionPolicy>,
    pub(super) context_window: Option<u64>,
    pub(super) branch_summary_reserve_tokens: u64,
    pub(super) retry_settings: Arc<RwLock<AutoRetrySettings>>,
    pub(super) shell_executor: Option<Arc<dyn SessionShellExecutor>>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lifecycle_transition_from_open_to_closed_succeeds() {
        let lifecycle = SessionLifecycle::new();
        assert_eq!(lifecycle.phase(), LifecyclePhase::Open);
        assert_eq!(
            lifecycle.transition(LifecyclePhase::Open, LifecyclePhase::Closed),
            Ok(())
        );
        assert_eq!(lifecycle.phase(), LifecyclePhase::Closed);
    }

    #[test]
    fn lifecycle_transition_from_wrong_phase_reports_actual() {
        let lifecycle = SessionLifecycle::new();
        lifecycle.force(LifecyclePhase::Closed);
        assert_eq!(
            lifecycle.transition(LifecyclePhase::Open, LifecyclePhase::Transitioning),
            Err(LifecyclePhase::Closed)
        );
        assert_eq!(lifecycle.phase(), LifecyclePhase::Closed);
    }

    #[test]
    fn run_flags_reset_clears_every_flag() {
        let flags = RunFlags::default();
        flags.set_aborted();
        flags.set_stopped();
        flags.request_continuation(true);
        assert!(flags.is_aborted());
        assert!(flags.is_stopped());

        flags.reset_for_new_run();

        assert!(!flags.is_aborted());
        assert!(!flags.is_stopped());
        assert!(!flags.take_continuation());
    }

    #[test]
    fn run_flags_reset_keeps_attempt_scoped_state() {
        let flags = RunFlags::default();
        assert!(flags.start_overflow_recovery());
        flags.set_retry_attempt(2);

        flags.reset_for_new_run();

        assert!(!flags.start_overflow_recovery());
        assert_eq!(flags.retry_attempt(), 2);
    }
}
