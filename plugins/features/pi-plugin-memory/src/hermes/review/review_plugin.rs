//! Internal hook-only plugin bound to a single background review execution.

use std::sync::{Arc, Mutex};

use pi_contract::{AgentPluginContext, Plugin, PluginError, ToolCallEvent, ToolCallPatch};
use pi_core::PluginId;

use super::execution::{HermesRunKind, HermesRunLease, HermesRunState, HermesRuns};

pub(crate) struct HermesReviewPlugin {
    runs: Arc<HermesRuns>,
    state: Arc<HermesRunState>,
    binding: Mutex<Option<HermesRunLease>>,
}

impl HermesReviewPlugin {
    pub(crate) fn new(runs: Arc<HermesRuns>) -> Self {
        Self {
            runs,
            state: Arc::new(HermesRunState::with_kind(HermesRunKind::Review)),
            binding: Mutex::new(None),
        }
    }

    fn bind(&self, context: &AgentPluginContext) -> Result<(), PluginError> {
        let mut binding = self.binding.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(lease) = &*binding {
            if &lease.run_id != context.run_id() {
                return Err(crate::hermes::hook_error(
                    self,
                    "tool_call",
                    "A Hermes review plugin cannot be reused across executions",
                ));
            }
            return Ok(());
        }
        *binding = Some(
            self.runs
                .attach(context.run_id().clone(), Arc::clone(&self.state))
                .map_err(|e| crate::hermes::hook_error(self, "tool_call", e))?,
        );
        Ok(())
    }
}

#[pi_contract::plugin]
impl Plugin for HermesReviewPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("memory-hermes-review")
    }

    async fn tool_call(
        &self,
        context: AgentPluginContext,
        _: ToolCallEvent,
    ) -> Result<ToolCallPatch, PluginError> {
        self.bind(&context)?;
        Ok(ToolCallPatch::default())
    }
}
