use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use pi_contract::{
    AgentPluginContext, Plugin, PluginError, ToolCallBlock, ToolCallEvent, ToolCallPatch,
    TurnStartEvent,
};
use pi_core::PluginId;

pub(crate) fn max_turns_error_message(max_turns: u32) -> String {
    format!("eval max turns limit ({max_turns}) reached")
}

/// Enforces a per-step ceiling on assistant turns by blocking further tool
/// calls on turn `max_turns` with `terminate = true`.
#[derive(Debug, Clone)]
pub struct MaxTurnsPlugin {
    max_turns: u32,
    turns: Arc<AtomicU32>,
    limit_reached: Arc<AtomicBool>,
}

impl MaxTurnsPlugin {
    pub fn new(max_turns: u32) -> Self {
        Self {
            max_turns,
            turns: Arc::new(AtomicU32::new(0)),
            limit_reached: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn max_turns(&self) -> u32 {
        self.max_turns
    }

    /// Resets the per-step turn counter without clearing `reached_limit()`.
    pub fn reset_turns(&self) {
        self.turns.store(0, Ordering::SeqCst);
    }

    pub fn reached_limit(&self) -> bool {
        self.limit_reached.load(Ordering::SeqCst)
    }
}

#[pi_contract::plugin]
impl Plugin for MaxTurnsPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("pi-eval-max-turns")
    }

    async fn turn_start(
        &self,
        _context: AgentPluginContext,
        _event: TurnStartEvent,
    ) -> Result<(), PluginError> {
        self.turns.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn tool_call(
        &self,
        _context: AgentPluginContext,
        _event: ToolCallEvent,
    ) -> Result<ToolCallPatch, PluginError> {
        if self.turns.load(Ordering::SeqCst) >= self.max_turns {
            self.limit_reached.store(true, Ordering::SeqCst);
            return Ok(ToolCallPatch {
                arguments: None,
                block: Some(ToolCallBlock {
                    reason: max_turns_error_message(self.max_turns),
                    terminate: true,
                }),
                ..ToolCallPatch::default()
            });
        }
        Ok(ToolCallPatch::default())
    }
}
