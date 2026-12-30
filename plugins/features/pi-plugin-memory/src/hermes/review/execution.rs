//! Typed per-invocation state owned by Hermes (isolated across foreground runs & reviews).

use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};

use pi_core::RunId;

use crate::hermes::core_memory::consolidation::ConsolidationBudget;

/// Weak directory mapping active `RunId`s to their Hermes invocation state.
#[derive(Default)]
pub(crate) struct HermesRuns(Mutex<HashMap<RunId, Weak<HermesRunState>>>);

impl HermesRuns {
    pub(crate) fn get(&self, run_id: Option<&RunId>) -> Option<Arc<HermesRunState>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(run_id?)
            .and_then(Weak::upgrade)
    }

    pub(crate) fn attach(
        self: &Arc<Self>,
        run_id: RunId,
        state: Arc<HermesRunState>,
    ) -> Result<HermesRunLease, &'static str> {
        let mut runs = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if runs.get(&run_id).and_then(Weak::upgrade).is_some() {
            return Err("Hermes execution already has an owner");
        }
        runs.insert(run_id.clone(), Arc::downgrade(&state));
        Ok(HermesRunLease {
            runs: Arc::clone(self),
            run_id,
            state,
        })
    }
}

#[derive(Default)]
pub(crate) struct HermesRunState {
    pub(crate) kind: HermesRunKind,
    pub(crate) consolidation: ConsolidationBudget,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum HermesRunKind {
    #[default]
    Foreground,
    Review,
}

impl HermesRunState {
    pub(crate) fn with_kind(kind: HermesRunKind) -> Self {
        Self {
            kind,
            ..Self::default()
        }
    }
}

/// Owns a single invocation's state and removes its directory entry on drop.
pub(crate) struct HermesRunLease {
    runs: Arc<HermesRuns>,
    pub(crate) run_id: RunId,
    state: Arc<HermesRunState>,
}

impl Drop for HermesRunLease {
    fn drop(&mut self) {
        let mut runs = self
            .runs
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if runs
            .get(&self.run_id)
            .is_some_and(|state| state.ptr_eq(&Arc::downgrade(&self.state)))
        {
            runs.remove(&self.run_id);
        }
    }
}
