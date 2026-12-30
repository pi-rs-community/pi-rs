use std::collections::{HashMap, HashSet};
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use futures::FutureExt;
use pi_core::time::unix_timestamp_ms_u64 as now_ms;
use pi_core::{
    AbortHandle, AbortSignal, ContentBlock, CustomMessageContent, CustomMessageInput, Message,
    SuspendReason, ToolCallId, ToolResult, Usage,
};
use pi_plugin::session::SharedSessionRecord;
use pi_plugin::{
    ActivityId, ActivitySnapshot, ActivityStatus, IsolatedMessageDelivery, IsolatedSessionHandle,
    IsolatedSessionOutcome, IsolatedSessionProgressEvent, IsolatedSessionRequest,
    IsolatedSessionStop, IsolatedSessionTurnHandle, IsolatedToolProgressStatus,
    IsolatedToolProgressStep, MessageDelivery, SendMessageOptions, SessionContext, SessionSnapshot,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::watch;
use uuid::Uuid;

use crate::collaboration::{
    COLLABORATION_ENTRY_TYPE, CollaborationMessage, consumed_event_ids_from_messages,
    consumed_event_ids_from_records, message_event_data, messages_for_recipient,
    projection_details, remove_consumed_projections,
};
use crate::presentation::{compact_preview_line, summarize_child_tool_args};
use crate::profiles::SubagentProfile;
use crate::{parse_json, raw_json};

pub(crate) const DEFAULT_MAX_DEPTH: usize = 4;
pub(crate) const DEFAULT_MAX_SPAWNS_PER_ROOT: usize = 64;
pub(crate) const DEFAULT_MAX_ACTIVE_AGENTS: usize = 8;
pub(crate) const MAX_TASK_REPORT_BYTES: usize = 16 * 1024;
pub(crate) const MAX_LIVE_STEPS: usize = 24;
pub(crate) const MAX_STREAMING_TEXT_BYTES: usize = 2048;
pub(crate) const RECOVERY_ENTRY_TYPE: &str = "pi.subagents.agent";
pub(crate) const LEGACY_RECOVERY_VERSION: u64 = 1;
pub(crate) const RECOVERY_VERSION: u64 = 2;
pub(crate) const MARKER_PREFIX: &str = "<!-- pi-rs-agent:";
pub(crate) const MARKER_SUFFIX: &str = " -->";

#[derive(Clone)]
pub struct SubagentRuntime {
    pub(crate) inner: Arc<RuntimeInner>,
}

#[derive(Clone)]
pub(crate) struct WeakSubagentRuntime(Weak<RuntimeInner>);

impl WeakSubagentRuntime {
    pub(crate) fn upgrade(&self) -> Option<SubagentRuntime> {
        self.0.upgrade().map(|inner| SubagentRuntime { inner })
    }
}

mod checkpoint;
mod lifecycle;
mod progress;
mod state;
mod wait;

#[cfg(test)]
mod tests;

pub(crate) use checkpoint::*;
pub(crate) use progress::*;
pub(crate) use state::*;
pub(crate) use wait::*;

impl Default for SubagentRuntime {
    fn default() -> Self {
        Self::with_limits(RuntimeLimits {
            max_depth: DEFAULT_MAX_DEPTH,
            max_spawns_per_root: DEFAULT_MAX_SPAWNS_PER_ROOT,
            max_active_agents: DEFAULT_MAX_ACTIVE_AGENTS,
        })
    }
}

impl SubagentRuntime {
    pub(crate) fn with_limits(limits: RuntimeLimits) -> Self {
        Self::with_limits_and_checkpointing(limits, true)
    }

    pub(crate) fn with_limits_and_checkpointing(
        limits: RuntimeLimits,
        checkpointing: bool,
    ) -> Self {
        Self {
            inner: Arc::new(RuntimeInner {
                limits,
                checkpointing,
                checkpoint_gate: tokio::sync::Mutex::new(()),
                state: Mutex::new(RuntimeState::default()),
                changed: watch::channel(0).0,
                monitors: Mutex::new(HashMap::new()),
            }),
        }
    }

    #[cfg(test)]
    pub(crate) fn without_persistence_for_testing() -> Self {
        Self::with_limits_and_checkpointing(
            RuntimeLimits {
                max_depth: DEFAULT_MAX_DEPTH,
                max_spawns_per_root: DEFAULT_MAX_SPAWNS_PER_ROOT,
                max_active_agents: DEFAULT_MAX_ACTIVE_AGENTS,
            },
            false,
        )
    }

    pub(crate) fn lock(&self) -> MutexGuard<'_, RuntimeState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn wake(&self) {
        self.inner
            .changed
            .send_modify(|revision| *revision = revision.wrapping_add(1));
    }
    pub(crate) fn downgrade(&self) -> WeakSubagentRuntime {
        WeakSubagentRuntime(Arc::downgrade(&self.inner))
    }
}

pub(crate) fn run_marker(text: &str) -> Option<&str> {
    let first_line = text.lines().next()?;
    first_line
        .strip_prefix(MARKER_PREFIX)?
        .strip_suffix(MARKER_SUFFIX)
        .filter(|id| !id.is_empty())
}

pub(crate) fn marker(id: &str) -> String {
    format!("{MARKER_PREFIX}{id}{MARKER_SUFFIX}")
}

pub(crate) fn result_with_details(text: impl Into<String>, details: Value) -> ToolResult {
    let mut result = ToolResult::text(text.into());
    result.details = Some(raw_json(&details));
    result
}
