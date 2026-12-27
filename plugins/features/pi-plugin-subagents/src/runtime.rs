use std::collections::{HashMap, HashSet};
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;

use futures::FutureExt;
use pi_contract::session::SharedSessionRecord;
use pi_contract::{
    ActivityId, ActivitySnapshot, ActivityStatus, IsolatedMessageDelivery, IsolatedSessionHandle,
    IsolatedSessionOutcome, IsolatedSessionProgressEvent, IsolatedSessionRequest,
    IsolatedSessionStop, IsolatedSessionTurnHandle, IsolatedToolProgressStatus,
    IsolatedToolProgressStep, MessageDelivery, SendMessageOptions, SessionContext, SessionSnapshot,
};
use pi_core::time::unix_timestamp_ms_u64 as now_ms;
use pi_core::{
    AbortHandle, AbortSignal, ContentBlock, CustomMessageContent, CustomMessageInput, Message,
    SuspendReason, ToolCallId, ToolResult, Usage,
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
const DEFAULT_MAX_SPAWNS_PER_ROOT: usize = 64;
const DEFAULT_MAX_ACTIVE_AGENTS: usize = 8;
const MAX_TASK_REPORT_BYTES: usize = 16 * 1024;
const MAX_LIVE_STEPS: usize = 24;
const MAX_STREAMING_TEXT_BYTES: usize = 2048;
const RECOVERY_ENTRY_TYPE: &str = "pi.subagents.agent";
const LEGACY_RECOVERY_VERSION: u64 = 1;
const RECOVERY_VERSION: u64 = 2;
const MARKER_PREFIX: &str = "<!-- pi-rs-agent:";
const MARKER_SUFFIX: &str = " -->";

#[derive(Clone)]
pub struct SubagentRuntime {
    inner: Arc<RuntimeInner>,
}

#[derive(Clone)]
pub(crate) struct WeakSubagentRuntime(Weak<RuntimeInner>);

impl WeakSubagentRuntime {
    fn upgrade(&self) -> Option<SubagentRuntime> {
        self.0.upgrade().map(|inner| SubagentRuntime { inner })
    }
}

struct RuntimeInner {
    limits: RuntimeLimits,
    checkpointing: bool,
    checkpoint_gate: tokio::sync::Mutex<()>,
    state: Mutex<RuntimeState>,
    changed: watch::Sender<u64>,
    monitors: Mutex<HashMap<String, (String, Arc<MonitorTask>)>>,
}

struct MonitorTask {
    task: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    abort: tokio::task::AbortHandle,
    stop: Option<AbortSignal>,
    accounting: Arc<AtomicBool>,
}

impl Drop for MonitorTask {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

const SHUTDOWN_MONITOR_GRACE: Duration = Duration::from_secs(2);
const USAGE_COST_EPSILON: f64 = 1e-12;

impl MonitorTask {
    async fn drain_with_grace(&self, grace: Duration) {
        let mut task = self.task.lock().await;
        if let Some(handle) = task.as_mut()
            && tokio::time::timeout(grace, &mut *handle).await.is_err()
        {
            self.abort.abort();
            let _ = handle.await;
        }
        task.take();
    }

    async fn wait(&self) {
        let mut task = self.task.lock().await;
        if let Some(handle) = task.as_mut() {
            let _ = handle.await;
        }
        task.take();
    }
}

#[derive(Debug, Clone, Copy)]
struct RuntimeLimits {
    max_depth: usize,
    max_spawns_per_root: usize,
    max_active_agents: usize,
}

#[derive(Default)]
struct RuntimeState {
    sessions: HashMap<String, OwnerSession>,
    agents: HashMap<String, AgentRecord>,
    assignments: HashMap<String, String>,
    roots: HashMap<String, RootBudget>,
    observed_messages: HashMap<String, HashSet<String>>,
    active_waits: HashMap<String, usize>,
    recovering_roots: HashSet<String>,
    closing_owners: HashSet<String>,
    next_submission_seq: u64,
}

#[derive(Clone)]
struct OwnerSession {
    session: SessionContext,
    path: Option<PathBuf>,
}

#[derive(Default)]
struct RootBudget {
    spawns: usize,
}

struct AgentRecord {
    id: String,
    parent_session_id: String,
    parent_agent_id: Option<String>,
    root_session_id: String,
    child_session_id: Option<String>,
    child_path: Option<PathBuf>,
    depth: usize,
    max_depth: usize,
    profile: SubagentProfile,
    task: Option<String>,
    init_checkpointed: bool,
    task_checkpointed: bool,
    pending_request: Option<IsolatedSessionRequest>,
    detached: bool,
    handle: Option<IsolatedSessionHandle>,
    current_turn: Option<IsolatedSessionTurnHandle>,
    state: AgentState,
    suspend_reason: Option<SuspendReason>,
    last_report: Option<AgentTaskReport>,
    usage: Usage,
    warnings: Vec<String>,
    submission_seq: u64,
    owner_stop: Option<AbortSignal>,
    recovery_stop: Option<AbortSignal>,
    launch_abort: AbortHandle,
    submission_gate: Arc<tokio::sync::Mutex<()>>,
    created_at: u64,
    updated_at: u64,
    spawn_tool_call_id: Option<ToolCallId>,
    live: AgentLiveProgress,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum LiveToolStepStatus {
    Running,
    Succeeded,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LiveToolStep {
    pub(crate) id: String,
    pub(crate) name: String,
    pub(crate) summary: String,
    pub(crate) status: LiveToolStepStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) duration_ms: Option<f64>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct AgentLiveProgress {
    pub(crate) started_at_ms: Option<u64>,
    pub(crate) active_tool: Option<LiveToolStep>,
    pub(crate) recent_steps: Vec<LiveToolStep>,
    pub(crate) step_count: usize,
    pub(crate) streaming_text: String,
    pub(crate) streaming_preview: Option<String>,
    pub(crate) live_tokens: u64,
}

#[derive(Debug, Clone)]
pub(crate) struct AgentView {
    pub(crate) id: String,
    pub(crate) profile: String,
    pub(crate) model: Option<String>,
    pub(crate) task: Option<String>,
    pub(crate) state: AgentState,
    pub(crate) detached: bool,
    pub(crate) depth: usize,
    pub(crate) last_report: Option<AgentTaskReport>,
    pub(crate) total_tokens: u64,
    pub(crate) created_at: u64,
    pub(crate) updated_at: u64,
    pub(crate) live: AgentLiveProgress,
}

impl AgentView {
    pub(crate) fn effective_activity_status(&self) -> ActivityStatus {
        agent_activity_status(self.state, self.last_report.as_ref())
    }

    pub(crate) fn effective_tokens(&self) -> u64 {
        self.total_tokens.max(self.live.live_tokens)
    }

    pub(crate) fn elapsed_seconds(&self) -> Option<u64> {
        let start = self.live.started_at_ms.unwrap_or(self.created_at);
        if start == 0 {
            return None;
        }
        let end = if self.state.is_active() || self.state == AgentState::Queued {
            now_ms()
        } else {
            self.updated_at
        };
        (end >= start).then(|| end.saturating_sub(start) / 1_000)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum AgentState {
    Queued,
    Starting,
    Running,
    Suspending,
    Suspended,
    Interrupting,
    Idle,
    Failed,
    Interrupted,
    TimedOut,
}

impl AgentState {
    fn is_active(self) -> bool {
        matches!(
            self,
            Self::Starting | Self::Running | Self::Suspending | Self::Interrupting
        )
    }

    fn is_settled(self) -> bool {
        matches!(
            self,
            Self::Suspended | Self::Idle | Self::Failed | Self::Interrupted | Self::TimedOut
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum TaskOutcome {
    Succeeded,
    Suspended,
    Failed,
    Interrupted,
    TimedOut,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AgentTaskReport {
    pub(crate) turn_id: Option<String>,
    pub(crate) outcome: TaskOutcome,
    pub(crate) summary: String,
    pub(crate) truncated: bool,
    usage: Usage,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PersistedAgent {
    id: String,
    parent_session_id: String,
    parent_agent_id: Option<String>,
    root_session_id: String,
    child_session_id: Option<String>,
    child_path: Option<PathBuf>,
    depth: usize,
    max_depth: usize,
    profile: SubagentProfile,
    task: Option<String>,
    pending_request: Option<IsolatedSessionRequest>,
    detached: bool,
    state: AgentState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    suspend_reason: Option<SuspendReason>,
    current_turn_id: Option<String>,
    last_report: Option<AgentTaskReport>,
    usage: Usage,
    warnings: Vec<String>,
    submission_seq: u64,
    created_at: u64,
    updated_at: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PersistedAgentPatch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    child_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    child_path: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    task: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending_request: Option<IsolatedSessionRequest>,
    state: AgentState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    suspend_reason: Option<SuspendReason>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    current_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_report: Option<AgentTaskReport>,
    #[serde(default, skip_serializing_if = "is_default_usage")]
    usage: Usage,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    warnings: Vec<String>,
    updated_at: u64,
}

fn is_default_usage(usage: &Usage) -> bool {
    *usage == Usage::default()
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct LegacyAgentCheckpoint {
    version: u64,
    root_session_id: String,
    agent_id: String,
    agent: Option<PersistedAgent>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AgentCheckpointV2 {
    version: u64,
    root_session_id: String,
    agent_id: String,
    #[serde(flatten)]
    payload: CheckpointPayloadV2,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum CheckpointPayloadV2 {
    Init { agent: Box<PersistedAgent> },
    Update { patch: Box<PersistedAgentPatch> },
    Tombstone,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AgentSnapshot {
    pub id: String,
    pub agent: String,
    pub parent_agent_id: Option<String>,
    pub child_session_id: Option<String>,
    pub depth: usize,
    pub detached: bool,
    pub state: AgentState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suspend_reason: Option<SuspendReason>,
    pub current_turn_id: Option<String>,
    pub last_report: Option<AgentTaskReport>,
    pub usage: Usage,
    pub warnings: Vec<String>,
    pub created_at: u64,
    pub updated_at: u64,
}

impl AgentState {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Suspending => "suspending",
            Self::Suspended => "suspended",
            Self::Interrupting => "interrupting",
            Self::Idle => "idle",
            Self::Failed => "failed",
            Self::Interrupted => "interrupted",
            Self::TimedOut => "timed_out",
        }
    }
}

impl TaskOutcome {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Suspended => "suspended",
            Self::Failed => "failed",
            Self::Interrupted => "interrupted",
            Self::TimedOut => "timed_out",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WaitMode {
    Any,
    All,
}

pub(crate) enum WaitEvaluation {
    Pending,
    Ready {
        agents: Vec<AgentSnapshot>,
        messages: Vec<CollaborationMessage>,
    },
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub(crate) enum LaunchError {
    #[error("agent nesting limit reached (depth {depth}, maximum {maximum})")]
    Depth { depth: usize, maximum: usize },
    #[error("agent spawn budget reached for this root session ({used}/{maximum})")]
    SpawnBudget { used: usize, maximum: usize },
    #[error("agent concurrency limit reached ({active}/{maximum} active)")]
    Concurrency { active: usize, maximum: usize },
    #[error("agent profile {profile:?} does not authorize nested delegation")]
    NestedDelegationDisabled { profile: String },
    #[error("unknown agent: {0}")]
    UnknownAgent(String),
    #[error("agent {0} is not a direct child of the current session")]
    NotOwned(String),
    #[error("agent {0} has not finished launching")]
    NotLaunched(String),
    #[error("agent {0} was cancelled before launch completed")]
    LaunchCancelled(String),
    #[error("agent {0} is already bound to another child session")]
    AlreadyBound(String),
    #[error("subagent recovery checkpoint failed: {0}")]
    Persistence(String),
}

#[derive(Debug)]
pub(crate) struct LaunchTicket {
    id: String,
    depth: usize,
    state: AgentState,
}

impl LaunchTicket {
    pub(crate) fn id(&self) -> &str {
        &self.id
    }

    pub(crate) fn depth(&self) -> usize {
        self.depth
    }

    pub(crate) fn state(&self) -> AgentState {
        self.state
    }

    pub(crate) fn is_queued(&self) -> bool {
        self.state == AgentState::Queued
    }

    pub(crate) fn child_prompt(&self, task: &str) -> String {
        format!("{}\n{task}", marker(&self.id))
    }
}

pub(crate) struct WaitRegistration {
    runtime: WeakSubagentRuntime,
    session_id: String,
}

impl Drop for WaitRegistration {
    fn drop(&mut self) {
        let Some(runtime) = self.runtime.upgrade() else {
            return;
        };
        let mut state = runtime.lock();
        if let Some(count) = state.active_waits.get_mut(&self.session_id) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                state.active_waits.remove(&self.session_id);
            }
        }
    }
}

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
    fn with_limits(limits: RuntimeLimits) -> Self {
        Self::with_limits_and_checkpointing(limits, true)
    }

    fn with_limits_and_checkpointing(limits: RuntimeLimits, checkpointing: bool) -> Self {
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

    fn lock(&self) -> MutexGuard<'_, RuntimeState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn wake(&self) {
        self.inner
            .changed
            .send_modify(|revision| *revision = revision.wrapping_add(1));
    }

    async fn checkpoint_agent(&self, id: &str) -> Result<(), String> {
        self.publish_agent_activity(id);
        if !self.inner.checkpointing {
            return Ok(());
        }
        let _checkpoint_gate = self.inner.checkpoint_gate.lock().await;
        let (context, checkpoint, sent_init, sent_task) = {
            let state = self.lock();
            let agent = state
                .agents
                .get(id)
                .ok_or_else(|| LaunchError::UnknownAgent(id.to_string()).to_string())?;
            let context = state
                .sessions
                .get(&agent.root_session_id)
                .map(|registered| registered.session.clone())
                .ok_or_else(|| {
                    format!(
                        "root session {} is unavailable for subagent recovery checkpoint",
                        agent.root_session_id
                    )
                })?;
            if !agent.init_checkpointed {
                let sent_task = agent.task.is_some();
                (
                    context,
                    AgentCheckpointV2 {
                        version: RECOVERY_VERSION,
                        root_session_id: agent.root_session_id.clone(),
                        agent_id: agent.id.clone(),
                        payload: CheckpointPayloadV2::Init {
                            agent: Box::new(PersistedAgent::from(agent)),
                        },
                    },
                    true,
                    sent_task,
                )
            } else {
                let task = (!agent.task_checkpointed)
                    .then(|| agent.task.clone())
                    .flatten();
                let sent_task = task.is_some();
                (
                    context,
                    AgentCheckpointV2 {
                        version: RECOVERY_VERSION,
                        root_session_id: agent.root_session_id.clone(),
                        agent_id: agent.id.clone(),
                        payload: CheckpointPayloadV2::Update {
                            patch: Box::new(PersistedAgentPatch {
                                child_session_id: agent.child_session_id.clone(),
                                child_path: agent.child_path.clone(),
                                task,
                                pending_request: agent.pending_request.clone(),
                                state: agent.state,
                                suspend_reason: agent.suspend_reason.clone(),
                                current_turn_id: agent
                                    .current_turn
                                    .as_ref()
                                    .map(|turn| turn.id().as_str().to_string()),
                                last_report: agent.last_report.clone(),
                                usage: agent.usage.clone(),
                                warnings: agent.warnings.clone(),
                                updated_at: agent.updated_at,
                            }),
                        },
                    },
                    false,
                    sent_task,
                )
            }
        };
        let data = serde_json::to_value(checkpoint).map_err(|error| error.to_string())?;
        context
            .append_entry(RECOVERY_ENTRY_TYPE, Some(raw_json(&data)))
            .await
            .map_err(|error| error.to_string())?;
        if sent_init || sent_task {
            let mut state = self.lock();
            if let Some(agent) = state.agents.get_mut(id) {
                if sent_init {
                    agent.init_checkpointed = true;
                }
                if sent_task {
                    agent.task_checkpointed = true;
                }
            }
        }
        Ok(())
    }

    fn publish_agent_activity(&self, id: &str) {
        let targets = {
            let state = self.lock();
            let Some(agent) = state.agents.get(id) else {
                return;
            };
            let snapshot = agent_activity_snapshot(agent);
            let mut sessions = Vec::with_capacity(2);
            if let Some(root) = state.sessions.get(&agent.root_session_id) {
                sessions.push(root.session.clone());
            }
            if agent.parent_session_id != agent.root_session_id
                && let Some(parent) = state.sessions.get(&agent.parent_session_id)
            {
                sessions.push(parent.session.clone());
            }
            (sessions, snapshot)
        };
        let (sessions, snapshot) = targets;
        for session in sessions {
            let _ = session.publish_activity(snapshot.clone());
        }
    }

    fn abort_progress_monitor(&self, id: &str) {
        let monitor_key = format!("progress:{id}");
        if let Some((_, task)) = self
            .inner
            .monitors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&monitor_key)
        {
            task.abort.abort();
        }
    }

    fn spawn_progress_observer(
        &self,
        owner: String,
        agent_id: String,
        handle: IsolatedSessionHandle,
    ) {
        {
            let state = self.lock();
            if state
                .agents
                .get(&agent_id)
                .is_none_or(|agent| !agent.state.is_active())
            {
                return;
            }
        }
        let Ok(mut subscription) = handle.subscribe_progress() else {
            return;
        };
        let weak = self.downgrade();
        let observed_id = agent_id.clone();
        let task = tokio::spawn(async move {
            while let Some(event) = subscription.recv().await {
                let Some(runtime) = weak.upgrade() else {
                    break;
                };
                let stop = runtime.apply_progress_event(&observed_id, event);
                runtime.publish_agent_activity(&observed_id);
                if stop {
                    break;
                }
            }
        });
        self.register_monitor(
            format!("progress:{agent_id}"),
            owner,
            task,
            None,
            Arc::default(),
        );
    }

    fn apply_progress_event(&self, agent_id: &str, event: IsolatedSessionProgressEvent) -> bool {
        let mut state = self.lock();
        let Some(agent) = state.agents.get_mut(agent_id) else {
            return true;
        };
        match event {
            IsolatedSessionProgressEvent::Snapshot(snap) => {
                if snap.is_running && agent.live.started_at_ms.is_none() {
                    agent.live.started_at_ms = Some(now_ms());
                }
                let mut steps: Vec<LiveToolStep> = snap
                    .completed_steps
                    .into_iter()
                    .map(live_step_from_progress)
                    .collect();
                let completed_len = steps.len();
                if steps.len() > MAX_LIVE_STEPS {
                    let drop_n = steps.len() - MAX_LIVE_STEPS;
                    steps.drain(..drop_n);
                }
                agent.live.recent_steps = steps;
                agent.live.active_tool = snap.active_tool.map(live_step_from_progress);
                let observed_total =
                    completed_len.saturating_add(usize::from(agent.live.active_tool.is_some()));
                agent.live.step_count = agent.live.step_count.max(observed_total);
                if let Some(preview) = snap.streaming_preview {
                    agent.live.streaming_preview = Some(preview);
                }
                agent.live.live_tokens = agent.live.live_tokens.max(snap.total_tokens);
                agent.updated_at = now_ms();
                false
            }
            IsolatedSessionProgressEvent::AgentStarted => {
                if agent.live.started_at_ms.is_none() {
                    agent.live.started_at_ms = Some(now_ms());
                }
                agent.live.streaming_text.clear();
                agent.live.streaming_preview = None;
                agent.updated_at = now_ms();
                false
            }
            IsolatedSessionProgressEvent::ToolStarted {
                call_id,
                tool_name,
                args,
            } => {
                if agent.live.started_at_ms.is_none() {
                    agent.live.started_at_ms = Some(now_ms());
                }
                if let Some(mut previous) = agent.live.active_tool.take()
                    && previous.id != call_id.as_str()
                {
                    previous.status = LiveToolStepStatus::Succeeded;
                    push_live_step(&mut agent.live.recent_steps, previous);
                }
                agent.live.step_count = agent.live.step_count.saturating_add(1);
                agent.live.active_tool = Some(LiveToolStep {
                    id: call_id.as_str().to_string(),
                    summary: summarize_child_tool_args(&tool_name, Some(&args)),
                    name: tool_name,
                    status: LiveToolStepStatus::Running,
                    duration_ms: None,
                });
                agent.live.streaming_preview = None;
                agent.updated_at = now_ms();
                false
            }
            IsolatedSessionProgressEvent::ToolFinished {
                call_id,
                tool_name,
                is_error,
                duration_ms,
            } => {
                let status = if is_error {
                    LiveToolStepStatus::Failed
                } else {
                    LiveToolStepStatus::Succeeded
                };
                let finished = if agent
                    .live
                    .active_tool
                    .as_ref()
                    .is_some_and(|active| active.id == call_id.as_str())
                {
                    let mut step = agent.live.active_tool.take().expect("checked active tool");
                    step.status = status;
                    step.duration_ms = duration_ms;
                    step
                } else {
                    LiveToolStep {
                        id: call_id.as_str().to_string(),
                        name: tool_name,
                        summary: String::new(),
                        status,
                        duration_ms,
                    }
                };
                push_live_step(&mut agent.live.recent_steps, finished);
                agent.live.step_count = agent.live.step_count.max(agent.live.recent_steps.len());
                agent.updated_at = now_ms();
                false
            }
            IsolatedSessionProgressEvent::TextDelta { delta } => {
                if !delta.is_empty() {
                    agent.live.streaming_text.push_str(&delta);
                    if agent.live.streaming_text.len() > MAX_STREAMING_TEXT_BYTES {
                        let mut cut = agent.live.streaming_text.len() - MAX_STREAMING_TEXT_BYTES;
                        while !agent.live.streaming_text.is_char_boundary(cut) {
                            cut += 1;
                        }
                        agent.live.streaming_text.drain(..cut);
                    }
                    agent.live.streaming_preview =
                        compact_preview_line(&agent.live.streaming_text, 64);
                    agent.updated_at = now_ms();
                }
                false
            }
            IsolatedSessionProgressEvent::TokensUpdated { total_tokens } => {
                agent.live.live_tokens = agent.live.live_tokens.max(total_tokens);
                agent.updated_at = now_ms();
                false
            }
            IsolatedSessionProgressEvent::Settled | IsolatedSessionProgressEvent::Closed => {
                agent.live.active_tool = None;
                agent.live.streaming_preview = None;
                agent.updated_at = now_ms();
                true
            }
        }
    }

    pub(crate) fn set_spawn_tool_call_id(&self, id: &str, call_id: ToolCallId) {
        if let Some(agent) = self.lock().agents.get_mut(id) {
            agent.spawn_tool_call_id = Some(call_id);
        }
        self.publish_agent_activity(id);
    }

    pub(crate) fn view_agent(&self, id: &str) -> Option<AgentView> {
        self.lock().agents.get(id).map(agent_view)
    }

    pub(crate) fn view_agent_by_tool_call(&self, call_id: &ToolCallId) -> Option<AgentView> {
        self.lock()
            .agents
            .values()
            .find(|agent| agent.spawn_tool_call_id.as_ref() == Some(call_id))
            .map(agent_view)
    }

    pub(crate) fn find_unlinked_in_flight(&self, profile: &str, task: &str) -> Option<AgentView> {
        let trimmed_task = task.trim();
        let state = self.lock();
        state
            .agents
            .values()
            .filter(|agent| {
                agent.spawn_tool_call_id.is_none()
                    && (agent.state.is_active() || agent.state == AgentState::Queued)
                    && agent.profile.name == profile
                    && (trimmed_task.is_empty()
                        || agent
                            .task
                            .as_deref()
                            .is_some_and(|t| t.trim() == trimmed_task))
            })
            .max_by_key(|agent| agent.created_at)
            .map(agent_view)
    }

    async fn checkpoint_tombstone(
        &self,
        context: SessionContext,
        root_session_id: String,
        agent_id: String,
    ) -> Result<(), String> {
        if !self.inner.checkpointing {
            return Ok(());
        }
        let _checkpoint_gate = self.inner.checkpoint_gate.lock().await;
        let data = serde_json::to_value(AgentCheckpointV2 {
            version: RECOVERY_VERSION,
            root_session_id,
            agent_id,
            payload: CheckpointPayloadV2::Tombstone,
        })
        .map_err(|error| error.to_string())?;
        context
            .append_entry(RECOVERY_ENTRY_TYPE, Some(raw_json(&data)))
            .await
            .map_err(|error| error.to_string())
    }

    async fn install_recovery_state(&self, root_session_id: &str) -> Result<bool, String> {
        let (snapshot, root_stop) = {
            let state = self.lock();
            if state.recovering_roots.contains(root_session_id)
                || state
                    .agents
                    .values()
                    .any(|agent| agent.root_session_id == root_session_id)
            {
                return Ok(false);
            }
            let Some(root) = state.sessions.get(root_session_id) else {
                return Ok(false);
            };
            (
                root.session.snapshot().map_err(|error| error.to_string())?,
                root.session
                    .stop_signal()
                    .map_err(|error| error.to_string())?,
            )
        };
        let mut recovered = recovery_agents(&snapshot)?;
        if recovered.is_empty() {
            return Ok(false);
        }
        if recovered.len() > self.inner.limits.max_spawns_per_root {
            return Err(format!(
                "subagent recovery contains {} agents, exceeding the root limit {}",
                recovered.len(),
                self.inner.limits.max_spawns_per_root
            ));
        }
        reconcile_recovered_agents(&mut recovered);
        validate_recovered_agents(root_session_id, &recovered)?;

        let recovered_ids = {
            let mut state = self.lock();
            if state.recovering_roots.contains(root_session_id)
                || state
                    .agents
                    .values()
                    .any(|agent| agent.root_session_id == root_session_id)
            {
                return Ok(false);
            }
            let mut next_submission_seq = state.next_submission_seq;
            for persisted in recovered {
                next_submission_seq =
                    next_submission_seq.max(persisted.submission_seq.wrapping_add(1));
                if persisted.child_path.is_some()
                    && let Some(child_session_id) = &persisted.child_session_id
                {
                    state
                        .assignments
                        .insert(child_session_id.clone(), persisted.id.clone());
                }
                let direct_child = persisted.parent_session_id == root_session_id;
                state.agents.insert(
                    persisted.id.clone(),
                    AgentRecord {
                        id: persisted.id,
                        parent_session_id: persisted.parent_session_id,
                        parent_agent_id: persisted.parent_agent_id,
                        root_session_id: persisted.root_session_id,
                        child_session_id: persisted.child_session_id,
                        child_path: persisted.child_path,
                        depth: persisted.depth,
                        max_depth: persisted.max_depth,
                        profile: persisted.profile,
                        task_checkpointed: persisted.task.is_some(),
                        task: persisted.task,
                        init_checkpointed: true,
                        pending_request: persisted.pending_request,
                        detached: persisted.detached,
                        handle: None,
                        current_turn: None,
                        state: persisted.state,
                        suspend_reason: persisted.suspend_reason,
                        last_report: persisted.last_report,
                        usage: persisted.usage,
                        warnings: persisted.warnings,
                        submission_seq: persisted.submission_seq,
                        owner_stop: direct_child.then(|| root_stop.clone()).flatten(),
                        recovery_stop: (!direct_child).then(|| root_stop.clone()).flatten(),
                        launch_abort: AbortHandle::new().0,
                        submission_gate: Arc::default(),
                        created_at: persisted.created_at,
                        updated_at: persisted.updated_at,
                        spawn_tool_call_id: None,
                        live: AgentLiveProgress::default(),
                    },
                );
            }
            state.next_submission_seq = next_submission_seq;
            state
                .roots
                .entry(root_session_id.to_string())
                .or_default()
                .spawns = state
                .agents
                .values()
                .filter(|agent| agent.root_session_id == root_session_id)
                .count();
            state.recovering_roots.insert(root_session_id.to_string());
            state
                .agents
                .values()
                .filter(|agent| agent.root_session_id == root_session_id)
                .map(|agent| agent.id.clone())
                .collect::<Vec<_>>()
        };
        for id in recovered_ids {
            let _ = self.checkpoint_agent(&id).await;
        }
        self.wake();
        Ok(true)
    }

    async fn restore_root(&self, root_session_id: &str) {
        let mut recoverable = {
            let state = self.lock();
            state
                .agents
                .values()
                .filter(|agent| {
                    agent.root_session_id == root_session_id
                        && agent.child_path.is_some()
                        && agent.child_session_id.is_some()
                })
                .map(|agent| {
                    (
                        agent.depth,
                        agent.submission_seq,
                        agent.id.clone(),
                        agent.parent_session_id.clone(),
                        agent.child_session_id.clone().expect("filtered child id"),
                        agent.child_path.clone().expect("filtered child path"),
                    )
                })
                .collect::<Vec<_>>()
        };
        recoverable.sort_by_key(|(depth, submission, ..)| (*depth, *submission));

        let mut restored = Vec::new();
        for (depth, submission_seq, agent_id, parent_session_id, child_session_id, child_path) in
            recoverable
        {
            let parent = self
                .lock()
                .sessions
                .get(&parent_session_id)
                .map(|registered| registered.session.clone());
            let result = match parent {
                Some(parent) => parent
                    .restore_isolated_session(&child_path, &child_session_id)
                    .await
                    .map_err(|error| error.to_string()),
                None => Err(format!(
                    "parent session {parent_session_id:?} was not restored"
                )),
            };
            match result {
                Ok(handle) => {
                    restored.push((depth, submission_seq, agent_id, parent_session_id, handle));
                }
                Err(error) => {
                    if let Some(agent) = self.lock().agents.get_mut(&agent_id) {
                        agent.warnings.push(format!(
                            "agent session recovery failed; follow-up is unavailable: {error}"
                        ));
                        agent.updated_at = now_ms();
                    }
                    let _ = self.checkpoint_agent(&agent_id).await;
                    self.wake();
                }
            }
        }

        // Reconcile persisted child usage bottom-up (deepest children first) so nested
        // child usage rolls into its immediate parent before that parent rolls into root.
        restored.sort_by_key(|(depth, submission, ..)| (std::cmp::Reverse(*depth), *submission));
        for (_, _, agent_id, parent_session_id, handle) in restored {
            self.reconcile_recovered_agent_usage(&agent_id, &parent_session_id, handle)
                .await;
            let _ = self.checkpoint_agent(&agent_id).await;
            self.wake();
        }

        let mut queued = {
            let state = self.lock();
            state
                .agents
                .values()
                .filter(|agent| {
                    agent.root_session_id == root_session_id && agent.state == AgentState::Queued
                })
                .map(|agent| {
                    (
                        agent.submission_seq,
                        agent.id.clone(),
                        agent.parent_session_id.clone(),
                        agent.pending_request.clone(),
                        agent.profile.timeout,
                    )
                })
                .collect::<Vec<_>>()
        };
        queued.sort_by_key(|(submission, ..)| *submission);
        for (_, agent_id, owner, request, timeout) in queued {
            let session = self
                .lock()
                .sessions
                .get(&owner)
                .map(|registered| registered.session.clone());
            match (session, request) {
                (Some(session), Some(request)) => {
                    if let Err(error) = self
                        .spawn_queued_launch(owner, agent_id.clone(), session, request, timeout)
                        .await
                    {
                        if let Some(agent) = self.lock().agents.get_mut(&agent_id) {
                            reconcile_as_interrupted(
                                agent,
                                &format!("Queued agent recovery failed before launch: {error}"),
                            );
                        }
                        let _ = self.checkpoint_agent(&agent_id).await;
                    }
                }
                _ => {
                    if let Some(agent) = self.lock().agents.get_mut(&agent_id) {
                        reconcile_as_interrupted(
                            agent,
                            "Queued agent could not be restored because its owner or request was unavailable.",
                        );
                    }
                    let _ = self.checkpoint_agent(&agent_id).await;
                }
            }
        }
        self.lock().recovering_roots.remove(root_session_id);
        self.wake();
    }

    async fn reconcile_recovered_agent_usage(
        &self,
        agent_id: &str,
        parent_session_id: &str,
        handle: IsolatedSessionHandle,
    ) {
        let parent = self
            .lock()
            .sessions
            .get(parent_session_id)
            .map(|registered| registered.session.clone());
        let child_usage = handle.usage().ok();
        if let (Some(parent), Some(child_usage)) = (parent, child_usage.as_ref())
            && has_meaningful_usage(child_usage)
            && let Ok(adjustments) = parent.usage_adjustments()
        {
            let mut recorded_in_parent = Usage::default();
            for adjustment in &adjustments {
                if adjustment_matches_agent(adjustment.details.as_deref(), agent_id) {
                    add_usage(&mut recorded_in_parent, &adjustment.usage);
                }
            }
            let missing_in_parent = usage_delta(child_usage, &recorded_in_parent);
            if has_meaningful_usage(&missing_in_parent) {
                let _ = parent
                    .record_usage(
                        missing_in_parent,
                        Some(raw_json(&json!({
                            "source": "agent",
                            "agentId": agent_id,
                            "recovered": true
                        }))),
                    )
                    .await;
            }
        }

        if let Some(agent) = self.lock().agents.get_mut(agent_id) {
            if let Some(child_usage) = child_usage.as_ref() {
                let missing_in_agent = usage_delta(child_usage, &agent.usage);
                if has_meaningful_usage(&missing_in_agent) {
                    add_usage(&mut agent.usage, &missing_in_agent);
                    if let Some(report) = agent.last_report.as_mut()
                        && report.outcome == TaskOutcome::Interrupted
                        && !has_meaningful_usage(&report.usage)
                    {
                        report.usage = missing_in_agent;
                    }
                }
            }
            agent.handle = Some(handle);
            agent.updated_at = now_ms();
        }
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<u64> {
        self.inner.changed.subscribe()
    }

    pub(crate) fn default_max_depth(&self) -> usize {
        self.inner.limits.max_depth
    }

    pub(crate) fn bind_session(&self, id: String, session: SessionContext) {
        let mut state = self.lock();
        let path = state
            .sessions
            .get(&id)
            .and_then(|registered| registered.path.clone());
        let path = path.or_else(|| {
            session
                .path()
                .ok()
                .filter(|path| !path.as_os_str().is_empty())
        });
        state.sessions.insert(id, OwnerSession { session, path });
        drop(state);
        self.wake();
    }

    pub(crate) fn register_session(&self, id: String, path: PathBuf, session: SessionContext) {
        let stop = session.stop_signal().ok().flatten();
        let mut state = self.lock();
        for agent in state
            .agents
            .values_mut()
            .filter(|agent| agent.parent_session_id == id)
        {
            // Capture at startup, before reattachment returns to the recovery task.
            if agent.recovery_stop.is_some() && agent.owner_stop.is_none() {
                agent.owner_stop = stop.clone();
            }
        }
        state.sessions.insert(
            id,
            OwnerSession {
                session,
                path: (!path.as_os_str().is_empty()).then_some(path),
            },
        );
        drop(state);
        self.wake();
    }

    /// Installs durable recovery state from the root journal and spawns an
    /// owned task to reattach materialized child sessions and queued launches.
    pub(crate) async fn begin_recovery(&self, session_id: &str) -> Result<(), String> {
        if self.install_recovery_state(session_id).await? {
            let weak = self.downgrade();
            let root_id = session_id.to_string();
            let monitor_id = format!("recovery:{root_id}");
            let owner = root_id.clone();
            let task = tokio::spawn(async move {
                if let Some(runtime) = weak.upgrade() {
                    runtime.restore_root(&root_id).await;
                }
            });
            self.register_monitor(monitor_id, owner, task, None, Arc::default());
        }
        Ok(())
    }

    pub(crate) async fn set_task(&self, id: &str, task: &str) -> Result<(), LaunchError> {
        if let Some(agent) = self.lock().agents.get_mut(id) {
            agent.task = Some(task.to_string());
        } else {
            return Err(LaunchError::UnknownAgent(id.to_string()));
        }
        self.checkpoint_agent(id)
            .await
            .map_err(LaunchError::Persistence)?;
        self.wake();
        Ok(())
    }

    pub(crate) async fn begin_launch(
        &self,
        parent_session_id: &str,
        profile: SubagentProfile,
        configured_max_depth: usize,
        detached: bool,
    ) -> Result<LaunchTicket, LaunchError> {
        let (id, depth, initial_state) = {
            let mut state = self.lock();
            let owner_stop =
                owner_stop_signal(&state, parent_session_id).map_err(LaunchError::Persistence)?;
            let (root_session_id, parent_agent_id, parent_depth, inherited_max_depth) =
                if let Some(parent_id) = state.assignments.get(parent_session_id).cloned() {
                    let parent = state
                        .agents
                        .get(&parent_id)
                        .ok_or_else(|| LaunchError::UnknownAgent(parent_id.clone()))?;
                    if !parent.profile.allow_nested_subagents {
                        return Err(LaunchError::NestedDelegationDisabled {
                            profile: parent.profile.name.clone(),
                        });
                    }
                    (
                        parent.root_session_id.clone(),
                        Some(parent.id.clone()),
                        parent.depth,
                        parent.max_depth,
                    )
                } else {
                    (parent_session_id.to_string(), None, 0, configured_max_depth)
                };
            if parent_depth >= inherited_max_depth {
                return Err(LaunchError::Depth {
                    depth: parent_depth,
                    maximum: inherited_max_depth,
                });
            }
            let active = active_agents_for_root(&state, &root_session_id);
            let budget = state.roots.entry(root_session_id.clone()).or_default();
            if budget.spawns >= self.inner.limits.max_spawns_per_root {
                return Err(LaunchError::SpawnBudget {
                    used: budget.spawns,
                    maximum: self.inner.limits.max_spawns_per_root,
                });
            }
            budget.spawns += 1;

            let id = Uuid::now_v7().to_string();
            let submission_seq = state.next_submission_seq;
            state.next_submission_seq = state.next_submission_seq.wrapping_add(1);
            let depth = parent_depth + 1;
            let max_depth = profile
                .max_subagent_depth
                .map_or(inherited_max_depth, |maximum| {
                    inherited_max_depth.min(maximum)
                });
            let now = now_ms();
            let initial_state = if active < self.inner.limits.max_active_agents {
                AgentState::Starting
            } else {
                AgentState::Queued
            };
            state.agents.insert(
                id.clone(),
                AgentRecord {
                    id: id.clone(),
                    parent_session_id: parent_session_id.to_string(),
                    parent_agent_id,
                    root_session_id,
                    child_session_id: None,
                    child_path: None,
                    depth,
                    max_depth,
                    profile,
                    task: None,
                    init_checkpointed: false,
                    task_checkpointed: false,
                    pending_request: None,
                    detached,
                    handle: None,
                    current_turn: None,
                    state: initial_state,
                    suspend_reason: None,
                    last_report: None,
                    usage: Usage::default(),
                    warnings: Vec::new(),
                    submission_seq,
                    owner_stop,
                    recovery_stop: None,
                    launch_abort: AbortHandle::new().0,
                    submission_gate: Arc::default(),
                    created_at: now,
                    updated_at: now,
                    spawn_tool_call_id: None,
                    live: AgentLiveProgress::default(),
                },
            );
            (id, depth, initial_state)
        };
        struct BeginLaunchGuard<'a> {
            runtime: &'a SubagentRuntime,
            id: String,
            armed: bool,
        }

        impl Drop for BeginLaunchGuard<'_> {
            fn drop(&mut self) {
                if self.armed {
                    self.runtime.cancel_launch_in_drop(&self.id);
                }
            }
        }

        let mut guard = BeginLaunchGuard {
            runtime: self,
            id: id.clone(),
            armed: true,
        };
        if let Err(error) = self.checkpoint_agent(&id).await {
            guard.armed = false;
            self.cancel_launch(&id).await;
            return Err(LaunchError::Persistence(error));
        }
        guard.armed = false;
        self.wake();
        Ok(LaunchTicket {
            id,
            depth,
            state: initial_state,
        })
    }

    fn cancel_launch_sync(&self, id: &str) -> Option<(SessionContext, String, String)> {
        let mut state = self.lock();
        let agent = state.agents.remove(id)?;
        let checkpoint = state
            .sessions
            .get(&agent.root_session_id)
            .map(|registered| {
                (
                    registered.session.clone(),
                    agent.root_session_id.clone(),
                    agent.id.clone(),
                )
            });
        let parent_clear = (agent.parent_session_id != agent.root_session_id)
            .then(|| {
                state
                    .sessions
                    .get(&agent.parent_session_id)
                    .map(|registered| registered.session.clone())
            })
            .flatten();
        if let Some(child_session_id) = agent.child_session_id {
            state.assignments.remove(&child_session_id);
        }
        if let Some(budget) = state.roots.get_mut(&agent.root_session_id) {
            budget.spawns = budget.spawns.saturating_sub(1);
        }
        drop(state);
        self.abort_progress_monitor(id);
        let activity_id = ActivityId::new(id);
        if let Some(parent_session) = parent_clear {
            let _ = parent_session.clear_activity(activity_id.clone());
        }
        if let Some((context, _, _)) = &checkpoint {
            let _ = context.clear_activity(activity_id);
        }
        self.wake();
        checkpoint
    }

    pub(crate) async fn cancel_launch(&self, id: &str) {
        if let Some((context, root_session_id, agent_id)) = self.cancel_launch_sync(id) {
            let _ = self
                .checkpoint_tombstone(context, root_session_id, agent_id)
                .await;
        }
    }

    pub(crate) fn cancel_launch_in_drop(&self, id: &str) {
        if let Some((context, root_session_id, agent_id)) = self.cancel_launch_sync(id)
            && self.inner.checkpointing
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            let runtime = self.clone();
            handle.spawn(async move {
                let _ = runtime
                    .checkpoint_tombstone(context, root_session_id, agent_id)
                    .await;
            });
        }
    }

    pub(crate) async fn attach_handle(
        &self,
        owner: &str,
        id: &str,
        handle: IsolatedSessionHandle,
    ) -> Result<IsolatedSessionTurnHandle, LaunchError> {
        let turn = handle.initial_turn();
        {
            let mut state = self.lock();
            let agent = state
                .agents
                .get(id)
                .filter(|agent| agent.parent_session_id == owner)
                .ok_or_else(|| LaunchError::NotOwned(id.to_string()))?;
            if !matches!(agent.state, AgentState::Starting | AgentState::Interrupting) {
                return Err(LaunchError::LaunchCancelled(id.to_string()));
            }
            // A returned handle may already have billable work. Keep it and monitor
            // its terminal result even if the owner stopped after admission.
            let agent = state
                .agents
                .get_mut(id)
                .filter(|agent| agent.parent_session_id == owner)
                .ok_or_else(|| LaunchError::NotOwned(id.to_string()))?;
            agent.handle = Some(handle.clone());
            agent.current_turn = Some(turn.clone());
            agent.pending_request = None;
            if agent.state == AgentState::Starting {
                agent.state = AgentState::Running;
            }
            let now = now_ms();
            agent.updated_at = now;
            if agent.live.started_at_ms.is_none() {
                agent.live.started_at_ms = Some(now);
            }
        }
        if self
            .lock()
            .agents
            .get(id)
            .is_some_and(|agent| agent.state == AgentState::Interrupting)
        {
            let _ = turn.abort();
        }
        if let Err(error) = self.checkpoint_agent(id).await {
            self.record_warnings(
                id,
                vec![format!("could not persist active launch: {error}")],
            );
        }
        self.spawn_progress_observer(owner.to_string(), id.to_string(), handle);
        self.wake();
        Ok(turn)
    }

    pub(crate) fn child_session_id(
        &self,
        owner: &str,
        id: &str,
    ) -> Result<Option<String>, LaunchError> {
        let state = self.lock();
        let agent = state
            .agents
            .get(id)
            .filter(|agent| agent.parent_session_id == owner)
            .ok_or_else(|| LaunchError::NotOwned(id.to_string()))?;
        Ok(agent.child_session_id.clone())
    }

    pub(crate) async fn bind_child(
        &self,
        id: &str,
        child_session_id: &str,
    ) -> Result<SubagentProfile, LaunchError> {
        let profile = {
            let mut state = self.lock();
            let child_path = state.sessions.get(child_session_id).and_then(|registered| {
                registered
                    .path
                    .clone()
                    .or_else(|| {
                        registered
                            .session
                            .path()
                            .ok()
                            .filter(|path| !path.as_os_str().is_empty())
                    })
                    .or_else(|| {
                        registered
                            .session
                            .snapshot()
                            .ok()
                            .and_then(|snapshot| snapshot.file().map(Path::to_path_buf))
                    })
            });
            let agent = state
                .agents
                .get_mut(id)
                .ok_or_else(|| LaunchError::UnknownAgent(id.to_string()))?;
            if agent
                .child_session_id
                .as_deref()
                .is_some_and(|bound| bound != child_session_id)
            {
                return Err(LaunchError::AlreadyBound(id.to_string()));
            }
            agent.child_session_id = Some(child_session_id.to_string());
            agent.child_path = child_path;
            let profile = agent.profile.clone();
            state
                .assignments
                .insert(child_session_id.to_string(), id.to_string());
            profile
        };
        self.checkpoint_agent(id)
            .await
            .map_err(LaunchError::Persistence)?;
        self.wake();
        Ok(profile)
    }

    pub(crate) fn assignment_for_session(
        &self,
        session_id: &str,
    ) -> Option<(String, SubagentProfile)> {
        let state = self.lock();
        let id = state.assignments.get(session_id)?;
        let profile = state.agents.get(id)?.profile.clone();
        Some((id.clone(), profile))
    }

    pub(crate) fn profile_for_run(&self, id: &str) -> Option<SubagentProfile> {
        self.lock()
            .agents
            .get(id)
            .map(|agent| agent.profile.clone())
    }

    pub(crate) fn record_warnings(&self, id: &str, warnings: Vec<String>) {
        let changed = {
            let mut state = self.lock();
            if let Some(agent) = state.agents.get_mut(id) {
                let changed = agent.warnings != warnings;
                agent.warnings = warnings;
                changed
            } else {
                false
            }
        };
        self.wake();
        if changed
            && self.inner.checkpointing
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            let runtime = self.clone();
            let id = id.to_string();
            handle.spawn(async move {
                let _ = runtime.checkpoint_agent(&id).await;
            });
        }
    }

    async fn monitor_turn(
        &self,
        id: &str,
        turn: IsolatedSessionTurnHandle,
        timeout: Option<Duration>,
    ) {
        let turn_id = turn.id().as_str().to_string();
        let result = AssertUnwindSafe(wait_for_turn(turn, timeout))
            .catch_unwind()
            .await
            .unwrap_or_else(|_| Err("agent monitor panicked".to_string()));
        self.complete_turn(id, &turn_id, result).await;
    }

    pub(crate) async fn spawn_queued_launch(
        &self,
        owner: String,
        agent_id: String,
        session: SessionContext,
        request: IsolatedSessionRequest,
        timeout: Option<Duration>,
    ) -> Result<(), LaunchError> {
        let (stop, stops) = {
            let mut state = self.lock();
            let agent = state
                .agents
                .get_mut(&agent_id)
                .ok_or_else(|| LaunchError::UnknownAgent(agent_id.clone()))?;
            if agent.state != AgentState::Queued {
                return Err(LaunchError::LaunchCancelled(agent_id));
            }
            agent.pending_request = Some(request.clone());
            agent.updated_at = now_ms();
            (agent.owner_stop.clone(), launch_stops(agent))
        };
        self.checkpoint_agent(&agent_id)
            .await
            .map_err(LaunchError::Persistence)?;
        self.wake();

        let weak = self.downgrade();
        let monitor_id = format!("launch:{agent_id}");
        let launch_agent_id = agent_id.clone();
        let launch_owner = owner.clone();
        let accounting = Arc::new(AtomicBool::new(false));
        let admission_started = Arc::clone(&accounting);
        let task = async move {
            let Some(runtime) = weak.upgrade() else {
                return;
            };
            if !runtime.wait_for_admission(&launch_agent_id, &stops).await {
                return;
            }
            // If Stop has already reached its accounting snapshot, the host
            // will reject these original stops before admission.
            admission_started.store(true, Ordering::Release);
            if let Ok((_, turn)) = runtime
                .launch_agent(&launch_owner, &launch_agent_id, session, request, stops)
                .await
            {
                runtime.monitor_turn(&launch_agent_id, turn, timeout).await;
            }
        };
        self.start_registered_monitor(monitor_id, owner, stop, accounting, task);
        Ok(())
    }

    pub(crate) fn spawn_starting_launch(
        &self,
        owner: String,
        id: String,
        session: SessionContext,
        request: IsolatedSessionRequest,
        timeout: Option<Duration>,
    ) -> tokio::sync::oneshot::Receiver<Result<IsolatedSessionHandle, String>> {
        let (ready, receiver) = tokio::sync::oneshot::channel();
        let weak = self.downgrade();
        let launch_owner = owner.clone();
        let launch_id = id.clone();
        let (stop, stops) = self
            .lock()
            .agents
            .get(&id)
            .map(|agent| (agent.owner_stop.clone(), launch_stops(agent)))
            .unwrap_or_default();
        let task = async move {
            if let Some(runtime) = weak.upgrade() {
                match runtime
                    .launch_agent(&launch_owner, &launch_id, session, request, stops)
                    .await
                {
                    Ok((handle, turn)) => {
                        let _ = ready.send(Ok(handle));
                        runtime.monitor_turn(&launch_id, turn, timeout).await;
                    }
                    Err(error) => {
                        let _ = ready.send(Err(error));
                    }
                }
            }
        };
        self.start_registered_monitor(
            format!("launch:{id}"),
            owner,
            stop,
            Arc::new(AtomicBool::new(true)),
            task,
        );
        receiver
    }

    async fn launch_agent(
        &self,
        owner: &str,
        id: &str,
        session: SessionContext,
        request: IsolatedSessionRequest,
        stops: Vec<AbortSignal>,
    ) -> Result<(IsolatedSessionHandle, IsolatedSessionTurnHandle), String> {
        {
            let state = self.lock();
            let agent = owned_agent(&state, owner, id).map_err(|error| error.to_string())?;
            if !matches!(agent.state, AgentState::Starting | AgentState::Interrupting) {
                return Err(LaunchError::LaunchCancelled(id.to_string()).to_string());
            }
        }
        let result = session
            .launch_isolated_session_until_stop(request, stops)
            .await;
        let handle = match result {
            Ok(handle) => handle,
            Err(error) => {
                if self.is_agent_aborted(id) {
                    self.interrupt_launch(
                        id,
                        "Agent interrupted because the parent session was stopped.",
                    )
                    .await;
                } else {
                    self.fail_launch(id, error.to_string()).await;
                }
                return Err(error.to_string());
            }
        };
        let turn = match self.attach_handle(owner, id, handle.clone()).await {
            Ok(turn) => turn,
            Err(error) => {
                let _ = handle.initial_turn().abort();
                return Err(error.to_string());
            }
        };
        Ok((handle, turn))
    }

    fn start_registered_monitor(
        &self,
        id: String,
        owner: String,
        stop: Option<AbortSignal>,
        accounting: Arc<AtomicBool>,
        future: impl std::future::Future<Output = ()> + Send + 'static,
    ) {
        let (begin, registered) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            if registered.await.is_ok() {
                future.await;
            }
        });
        self.register_monitor(id, owner, task, stop, accounting);
        let _ = begin.send(());
    }

    fn register_monitor(
        &self,
        monitor_id: String,
        owner: String,
        task: tokio::task::JoinHandle<()>,
        stop: Option<AbortSignal>,
        accounting: Arc<AtomicBool>,
    ) {
        let abort = task.abort_handle();
        let mut monitors = self
            .inner
            .monitors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        monitors.retain(|_, (_, task)| !task.abort.is_finished());
        monitors.insert(
            monitor_id,
            (
                owner,
                Arc::new(MonitorTask {
                    task: tokio::sync::Mutex::new(Some(task)),
                    abort,
                    stop,
                    accounting,
                }),
            ),
        );
    }

    async fn wait_for_admission(&self, id: &str, stops: &[AbortSignal]) -> bool {
        enum AdmissionDecision {
            Admitted,
            Aborted,
            Wait,
        }

        let mut changed = self.subscribe();
        loop {
            let decision = {
                let mut state = self.lock();
                let Some(agent) = state.agents.get(id) else {
                    return false;
                };
                if agent.state != AgentState::Queued {
                    return false;
                }
                if is_agent_owner_aborted(&state, agent)
                    || stops.iter().any(AbortSignal::is_aborted)
                {
                    let agent = state.agents.get_mut(id).expect("queued agent still exists");
                    mark_agent_interrupted(
                        agent,
                        "Agent interrupted because the parent run was aborted.",
                    );
                    AdmissionDecision::Aborted
                } else {
                    let root = agent.root_session_id.clone();
                    let first_queued = state
                        .agents
                        .values()
                        .filter(|candidate| {
                            candidate.root_session_id == root
                                && candidate.state == AgentState::Queued
                        })
                        .min_by(|left, right| {
                            left.submission_seq
                                .cmp(&right.submission_seq)
                                .then_with(|| left.id.cmp(&right.id))
                        })
                        .map(|candidate| candidate.id.as_str());
                    let has_capacity =
                        active_agents_for_root(&state, &root) < self.inner.limits.max_active_agents;
                    if first_queued == Some(id) && has_capacity {
                        let agent = state.agents.get_mut(id).expect("queued agent still exists");
                        agent.state = AgentState::Starting;
                        agent.updated_at = now_ms();
                        AdmissionDecision::Admitted
                    } else {
                        AdmissionDecision::Wait
                    }
                }
            };
            match decision {
                AdmissionDecision::Aborted => {
                    let _ = self.checkpoint_agent(id).await;
                    self.wake();
                    return false;
                }
                AdmissionDecision::Admitted => {
                    if let Err(error) = self.checkpoint_agent(id).await {
                        self.fail_launch(
                            id,
                            format!("could not persist queued-agent admission: {error}"),
                        )
                        .await;
                        return false;
                    }
                    self.wake();
                    return true;
                }
                AdmissionDecision::Wait => {}
            }
            tokio::select! {
                () = wait_for_stop(stops) => {},
                changed = changed.changed() => {
                    if changed.is_err() {
                        return false;
                    }
                }
            }
        }
    }

    // The registered task owns the admitted turn through usage accounting; dropping
    // a command/tool's readiness waiter must not abandon that work.
    fn own_admission<T: Send + 'static>(
        &self,
        owner: String,
        id: String,
        stop: Option<AbortSignal>,
        timeout: Option<Duration>,
        admission: impl std::future::Future<
            Output = Result<(T, Option<IsolatedSessionTurnHandle>), String>,
        > + Send
        + 'static,
    ) -> tokio::sync::oneshot::Receiver<Result<T, String>> {
        let (ready, receiver) = tokio::sync::oneshot::channel();
        let weak = self.downgrade();
        let task = async move {
            match admission.await {
                Ok((receipt, turn)) => {
                    let _ = ready.send(Ok(receipt));
                    if let Some(turn) = turn
                        && let Some(runtime) = weak.upgrade()
                    {
                        runtime.monitor_turn(&id, turn, timeout).await;
                    }
                }
                Err(error) => {
                    let _ = ready.send(Err(error));
                }
            }
        };
        self.start_registered_monitor(
            format!("admit:{}", Uuid::now_v7()),
            owner,
            stop,
            Arc::new(AtomicBool::new(true)),
            task,
        );
        receiver
    }

    fn is_agent_aborted(&self, id: &str) -> bool {
        let state = self.lock();
        state.agents.get(id).is_some_and(|agent| {
            is_agent_owner_aborted(&state, agent) || agent.state == AgentState::Interrupting
        })
    }

    async fn interrupt_launch(&self, id: &str, summary: &str) {
        {
            let mut state = self.lock();
            let Some(agent) = state.agents.get_mut(id) else {
                return;
            };
            if agent.state == AgentState::Interrupted {
                return;
            }
            mark_agent_interrupted(agent, summary);
        }
        self.abort_progress_monitor(id);
        let _ = self.checkpoint_agent(id).await;
        self.wake();
    }

    async fn fail_launch(&self, id: &str, error: String) {
        let notification = {
            let mut state = self.lock();
            let Some(agent) = state.agents.get_mut(id) else {
                return;
            };
            if agent.state == AgentState::Interrupted {
                return;
            }
            let (summary, truncated) = bounded_task_summary(&error);
            agent.state = AgentState::Failed;
            agent.updated_at = now_ms();
            agent.live.active_tool = None;
            agent.live.streaming_preview = None;
            agent.last_report = Some(AgentTaskReport {
                turn_id: None,
                outcome: TaskOutcome::Failed,
                summary,
                truncated,
                usage: Usage::default(),
            });
            TurnNotification::from_agent(agent)
        };
        self.abort_progress_monitor(id);
        let _ = self.checkpoint_agent(id).await;
        if let Some(notification) = notification {
            self.notify_parent_if_joined(id, notification).await;
        }
        self.wake();
    }

    pub(crate) async fn follow_up(
        &self,
        owner: &str,
        id: &str,
        task: String,
    ) -> Result<(bool, String), String> {
        let stop = owner_stop_signal(&self.lock(), owner)?;
        let submission = self.lock_turn_submission(owner, id).await?;
        self.follow_up_until_stop(owner, id, task, stop, submission)
            .await
    }

    async fn follow_up_until_stop(
        &self,
        owner: &str,
        id: &str,
        task: String,
        stop: Option<AbortSignal>,
        submission: tokio::sync::OwnedMutexGuard<()>,
    ) -> Result<(bool, String), String> {
        self.wait_for_recovered_handle(owner, id).await?;
        let (handle, profile_timeout, reserved_state, stops) = {
            let mut state = self.lock();
            let (should_reserve, root_session_id) = {
                let agent = owned_agent(&state, owner, id)?;
                (agent.state.is_settled(), agent.root_session_id.clone())
            };
            if should_reserve {
                let active = active_agents_for_root(&state, &root_session_id);
                if active >= self.inner.limits.max_active_agents {
                    return Err(LaunchError::Concurrency {
                        active,
                        maximum: self.inner.limits.max_active_agents,
                    }
                    .to_string());
                }
            }
            let agent = owned_agent_mut(&mut state, owner, id)?;
            let handle = agent
                .handle
                .clone()
                .ok_or_else(|| LaunchError::NotLaunched(id.to_string()).to_string())?;
            let profile_timeout = agent.profile.timeout;
            let reserved_state = should_reserve.then_some(agent.state);
            let local_stop = if should_reserve {
                agent.state = AgentState::Starting;
                agent.updated_at = now_ms();
                agent.launch_abort = AbortHandle::new().0;
                Some(agent.launch_abort.signal())
            } else {
                None
            };
            let stops = stop.iter().cloned().chain(local_stop).collect();
            (handle, profile_timeout, reserved_state, stops)
        };
        let mut reservation_guard = TurnReservation {
            runtime: self.clone(),
            owner: owner.to_string(),
            id: id.to_string(),
            previous: reserved_state,
        };
        if reserved_state.is_some() {
            if let Err(error) = self.checkpoint_agent(id).await {
                drop(reservation_guard);
                return Err(format!("could not persist follow-up admission: {error}"));
            }
            self.wake();
        }
        let runtime = self.clone();
        let owned_parent = owner.to_string();
        let owned_id = id.to_string();
        self.own_admission(
            owner.to_string(),
            id.to_string(),
            stop.clone(),
            profile_timeout,
            async move {
                let owner = owned_parent.as_str();
                let id = owned_id.as_str();
                let _submission = submission;
                let follow_up = match handle
                    .follow_up_until_stop(CustomMessageContent::Text(task), stops)
                    .await
                {
                    Ok(follow_up) => follow_up,
                    Err(error) => {
                        if reservation_guard.restore() {
                            let _ = runtime.checkpoint_agent(id).await;
                        }
                        return Err(error.to_string());
                    }
                };
                let turn_id = follow_up.receipt.turn_id.as_str().to_string();
                if follow_up.receipt.started || reserved_state.is_some() {
                    runtime
                        .wait_until_old_turn_settles(owner, id, &turn_id)
                        .await?;
                    {
                        let mut state = runtime.lock();
                        let agent = owned_agent_mut(&mut state, owner, id)?;
                        agent.current_turn = Some(follow_up.turn.clone());
                        if agent.state != AgentState::Interrupting {
                            agent.state = AgentState::Running;
                        }
                        agent.suspend_reason = None;
                        agent.owner_stop = stop;
                        agent.recovery_stop = None;
                        let now = now_ms();
                        agent.updated_at = now;
                        agent.live.active_tool = None;
                        agent.live.streaming_text.clear();
                        agent.live.streaming_preview = None;
                        agent.live.started_at_ms = Some(now);
                    }
                    reservation_guard.disarm();
                    if runtime
                        .lock()
                        .agents
                        .get(id)
                        .is_some_and(|agent| agent.state == AgentState::Interrupting)
                    {
                        let _ = follow_up.turn.abort();
                    }
                    if let Err(error) = runtime.checkpoint_agent(id).await {
                        runtime.record_warnings(
                            id,
                            vec![format!("could not persist active follow-up: {error}")],
                        );
                    }
                    runtime.wake();
                    runtime.spawn_progress_observer(owner.to_string(), id.to_string(), handle);
                    return Ok(((follow_up.receipt.started, turn_id), Some(follow_up.turn)));
                }
                reservation_guard.disarm();
                Ok(((follow_up.receipt.started, turn_id), None))
            },
        )
        .await
        .map_err(|_| "subagent turn admission was cancelled".to_string())?
    }

    async fn lock_turn_submission(
        &self,
        owner: &str,
        id: &str,
    ) -> Result<tokio::sync::OwnedMutexGuard<()>, String> {
        let gate = Arc::clone(&owned_agent(&self.lock(), owner, id)?.submission_gate);
        Ok(gate.lock_owned().await)
    }

    async fn wait_until_old_turn_settles(
        &self,
        owner: &str,
        id: &str,
        turn: &str,
    ) -> Result<(), String> {
        let mut changed = self.subscribe();
        loop {
            let pending = owned_agent(&self.lock(), owner, id)?
                .current_turn
                .as_ref()
                .is_some_and(|current| current.id().as_str() != turn);
            if !pending {
                return Ok(());
            }
            changed
                .changed()
                .await
                .map_err(|_| "subagent turn monitor closed".to_string())?;
        }
    }

    async fn wait_for_recovered_handle(&self, owner: &str, id: &str) -> Result<(), String> {
        let mut changed = self.subscribe();
        loop {
            let pending = {
                let state = self.lock();
                let agent = owned_agent(&state, owner, id)?;
                agent.handle.is_none()
                    && agent.child_path.is_some()
                    && state.recovering_roots.contains(&agent.root_session_id)
            };
            if !pending {
                return Ok(());
            }
            changed
                .changed()
                .await
                .map_err(|_| "subagent recovery runtime closed".to_string())?;
        }
    }

    pub(crate) async fn send_message(
        &self,
        sender_session_id: &str,
        target: &str,
        message: String,
    ) -> Result<Value, String> {
        if target == "parent" {
            return self.send_to_parent(sender_session_id, message).await;
        }
        let (handle, child_session_id, agent_id, root_session_id, root) = {
            let state = self.lock();
            let agent = owned_agent(&state, sender_session_id, target)?;
            (
                agent
                    .handle
                    .clone()
                    .ok_or_else(|| LaunchError::NotLaunched(target.to_string()).to_string())?,
                agent.child_session_id.clone(),
                agent.id.clone(),
                agent.root_session_id.clone(),
                state
                    .sessions
                    .get(&agent.root_session_id)
                    .map(|registered| registered.session.clone())
                    .ok_or_else(|| "root session is no longer available".to_string())?,
            )
        };
        let child_session_id = child_session_id
            .ok_or_else(|| LaunchError::NotLaunched(target.to_string()).to_string())?;
        let event = persist_message_event(
            &root,
            &root_session_id,
            &child_session_id,
            "parent",
            &message,
        )
        .await?;
        let receipt = handle
            .send_custom_message(CustomMessageInput {
                custom_type: "agent_message".into(),
                content: CustomMessageContent::Text(message),
                display: true,
                details: Some(projection_details(&event, &child_session_id)),
            })
            .await
            .map_err(|error| format!("could not project collaboration message: {error}"))?;
        self.wake();
        Ok(json!({
            "target": agent_id,
            "eventRecordId": event.id,
            "eventRecordSeq": event.sequence,
            "acceptedAs": match receipt.accepted_as {
                IsolatedMessageDelivery::Steer => "steer",
                IsolatedMessageDelivery::Mailbox => "mailbox",
            },
            "turnId": receipt.turn_id.map(|id| id.as_str().to_string()),
        }))
    }

    async fn send_to_parent(
        &self,
        sender_session_id: &str,
        message: String,
    ) -> Result<Value, String> {
        let (agent_id, parent_session_id, root_session_id, root, parent, stop) = {
            let state = self.lock();
            let agent_id = state.assignments.get(sender_session_id).ok_or_else(|| {
                "target \"parent\" is available only inside an assigned agent".to_string()
            })?;
            let agent = state
                .agents
                .get(agent_id)
                .ok_or_else(|| LaunchError::UnknownAgent(agent_id.clone()).to_string())?;
            if is_agent_owner_aborted(&state, agent) {
                return Err("parent session run was aborted".to_string());
            }
            (
                agent.id.clone(),
                agent.parent_session_id.clone(),
                agent.root_session_id.clone(),
                state
                    .sessions
                    .get(&agent.root_session_id)
                    .map(|registered| registered.session.clone())
                    .ok_or_else(|| "root session is no longer available".to_string())?,
                state
                    .sessions
                    .get(&agent.parent_session_id)
                    .map(|registered| registered.session.clone()),
                agent.owner_stop.clone(),
            )
        };
        let event = persist_message_event(
            &root,
            &root_session_id,
            &parent_session_id,
            &agent_id,
            &message,
        )
        .await?;
        {
            let state = self.lock();
            if let Some(agent) = state.agents.get(&agent_id)
                && is_agent_owner_aborted(&state, agent)
            {
                return Err("parent session run was aborted".to_string());
            }
        }
        let parent = parent.ok_or_else(|| "parent session is no longer available".to_string())?;
        parent
            .send_message_until_stop(
                CustomMessageInput {
                    custom_type: "agent_message".into(),
                    content: CustomMessageContent::Text(format!(
                        "Message from agent {agent_id}:\n{message}"
                    )),
                    display: true,
                    details: Some(projection_details(&event, &parent_session_id)),
                },
                SendMessageOptions {
                    trigger_turn: Some(true),
                    deliver_as: Some(MessageDelivery::Steer),
                },
                stop,
            )
            .await
            .map_err(|error| format!("could not project collaboration message: {error}"))?;
        self.wake();
        Ok(json!({
            "target":"parent",
            "acceptedAs":"steer",
            "eventRecordId":event.id,
            "eventRecordSeq":event.sequence,
        }))
    }

    pub(crate) async fn suspend(
        &self,
        owner: &str,
        id: &str,
        reason: Option<String>,
    ) -> Result<AgentSnapshot, String> {
        let suspend_reason = SuspendReason::user_paused(
            reason
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("Paused by user"),
        );
        let (turn, abort_launch, immediate) = {
            let mut state = self.lock();
            let agent = owned_agent_mut(&mut state, owner, id)?;
            match agent.state {
                AgentState::Suspended | AgentState::Suspending => {
                    return Ok(snapshot(agent));
                }
                AgentState::Queued if agent.current_turn.is_none() => {
                    agent.state = AgentState::Suspended;
                    agent.suspend_reason = Some(suspend_reason.clone());
                    agent.updated_at = now_ms();
                    agent.last_report = Some(AgentTaskReport {
                        turn_id: None,
                        outcome: TaskOutcome::Suspended,
                        summary: format!("Paused while queued: {}", suspend_reason.summary),
                        truncated: false,
                        usage: Usage::default(),
                    });
                    (None, true, Some(snapshot(agent)))
                }
                AgentState::Starting | AgentState::Running => {
                    let Some(turn) = agent.current_turn.clone() else {
                        return Err(format!("agent {id} has not started a turn yet"));
                    };
                    agent.state = AgentState::Suspending;
                    agent.suspend_reason = Some(suspend_reason.clone());
                    agent.updated_at = now_ms();
                    (Some(turn), false, None)
                }
                other => {
                    return Err(format!(
                        "cannot suspend agent {id} because it is already {}",
                        other.as_str()
                    ));
                }
            }
        };
        if abort_launch
            && let Some((_, task)) = self
                .inner
                .monitors
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(&format!("launch:{id}"))
        {
            task.abort.abort();
        }
        if let Some(turn) = turn {
            turn.suspend(suspend_reason)
                .map_err(|error| error.to_string())?;
        }
        self.checkpoint_agent(id).await?;
        self.wake();
        if let Some(snapshot) = immediate {
            return Ok(snapshot);
        }
        let state = self.lock();
        Ok(snapshot(owned_agent(&state, owner, id)?))
    }

    pub(crate) async fn resume(
        &self,
        owner: &str,
        id: &str,
        task: Option<String>,
    ) -> Result<(bool, String), String> {
        let stop = owner_stop_signal(&self.lock(), owner)?;
        let submission = self.lock_turn_submission(owner, id).await?;
        self.wait_for_recovered_handle(owner, id).await?;
        enum ResumeMode {
            QueuedLaunch {
                session: SessionContext,
                request: IsolatedSessionRequest,
                timeout: Option<Duration>,
            },
            FollowUp(String),
            ContinueInPlace {
                handle: IsolatedSessionHandle,
                profile_timeout: Option<Duration>,
                stops: Vec<AbortSignal>,
            },
        }
        let mode = {
            let mut state = self.lock();
            let (root_session_id, is_queued_suspended) = {
                let agent = owned_agent(&state, owner, id)?;
                if agent.state != AgentState::Suspended {
                    return Err(format!(
                        "cannot resume agent {id} because its state is {} (expected suspended)",
                        agent.state.as_str()
                    ));
                }
                (
                    agent.root_session_id.clone(),
                    agent.handle.is_none() && agent.pending_request.is_some(),
                )
            };
            if is_queued_suspended {
                let session = state
                    .sessions
                    .get(owner)
                    .map(|registered| registered.session.clone())
                    .ok_or_else(|| format!("owner session {owner} is no longer bound"))?;
                let agent = owned_agent_mut(&mut state, owner, id)?;
                let mut request = agent
                    .pending_request
                    .clone()
                    .ok_or_else(|| LaunchError::NotLaunched(id.to_string()).to_string())?;
                if let Some(extra) = task.as_deref().map(str::trim).filter(|s| !s.is_empty())
                    && let CustomMessageContent::Text(existing) = &mut request.input
                {
                    existing.push_str("\n\n");
                    existing.push_str(extra);
                }
                let timeout = agent.profile.timeout;
                agent.state = AgentState::Queued;
                agent.suspend_reason = None;
                agent.owner_stop = stop.clone();
                agent.recovery_stop = None;
                agent.launch_abort = AbortHandle::new().0;
                agent.updated_at = now_ms();
                ResumeMode::QueuedLaunch {
                    session,
                    request,
                    timeout,
                }
            } else if let Some(task) = task.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
            {
                ResumeMode::FollowUp(task)
            } else {
                let active = active_agents_for_root(&state, &root_session_id);
                if active >= self.inner.limits.max_active_agents {
                    return Err(LaunchError::Concurrency {
                        active,
                        maximum: self.inner.limits.max_active_agents,
                    }
                    .to_string());
                }
                let agent = owned_agent_mut(&mut state, owner, id)?;
                let handle = agent
                    .handle
                    .clone()
                    .ok_or_else(|| LaunchError::NotLaunched(id.to_string()).to_string())?;
                let profile_timeout = agent.profile.timeout;
                agent.state = AgentState::Starting;
                agent.updated_at = now_ms();
                agent.launch_abort = AbortHandle::new().0;
                let stops = stop
                    .iter()
                    .cloned()
                    .chain([agent.launch_abort.signal()])
                    .collect();
                ResumeMode::ContinueInPlace {
                    handle,
                    profile_timeout,
                    stops,
                }
            }
        };

        match mode {
            ResumeMode::QueuedLaunch {
                session,
                request,
                timeout,
            } => {
                self.spawn_queued_launch(
                    owner.to_string(),
                    id.to_string(),
                    session,
                    request,
                    timeout,
                )
                .await
                .map_err(|error| error.to_string())?;
                Ok((true, id.to_string()))
            }
            ResumeMode::FollowUp(task) => {
                self.follow_up_until_stop(owner, id, task, stop, submission)
                    .await
            }
            ResumeMode::ContinueInPlace {
                handle,
                profile_timeout,
                stops,
            } => {
                let mut reservation_guard = TurnReservation {
                    runtime: self.clone(),
                    owner: owner.to_string(),
                    id: id.to_string(),
                    previous: Some(AgentState::Suspended),
                };
                if let Err(error) = self.checkpoint_agent(id).await {
                    drop(reservation_guard);
                    return Err(format!("could not persist resume admission: {error}"));
                }
                self.wake();
                let runtime = self.clone();
                let owned_parent = owner.to_string();
                let owned_id = id.to_string();
                self.own_admission(
                    owner.to_string(),
                    id.to_string(),
                    stop.clone(),
                    profile_timeout,
                    async move {
                        let owner = owned_parent.as_str();
                        let id = owned_id.as_str();
                        let _submission = submission;
                        let resumed = match handle.continue_suspended_until_stop(stops).await {
                            Ok(resumed) => resumed,
                            Err(error) => {
                                if reservation_guard.restore() {
                                    let _ = runtime.checkpoint_agent(id).await;
                                }
                                return Err(error.to_string());
                            }
                        };
                        let turn_id = resumed.receipt.turn_id.as_str().to_string();
                        {
                            let mut state = runtime.lock();
                            let agent = owned_agent_mut(&mut state, owner, id)?;
                            agent.current_turn = Some(resumed.turn.clone());
                            if agent.state != AgentState::Interrupting {
                                agent.state = AgentState::Running;
                            }
                            agent.suspend_reason = None;
                            agent.owner_stop = stop;
                            agent.recovery_stop = None;
                            let now = now_ms();
                            agent.updated_at = now;
                            agent.live.active_tool = None;
                            agent.live.streaming_text.clear();
                            agent.live.streaming_preview = None;
                            agent.live.started_at_ms = Some(now);
                        }
                        reservation_guard.disarm();
                        if runtime
                            .lock()
                            .agents
                            .get(id)
                            .is_some_and(|agent| agent.state == AgentState::Interrupting)
                        {
                            let _ = resumed.turn.abort();
                        }
                        if let Err(error) = runtime.checkpoint_agent(id).await {
                            runtime.record_warnings(
                                id,
                                vec![format!("could not persist resumed turn: {error}")],
                            );
                        }
                        runtime.wake();
                        runtime.spawn_progress_observer(owner.to_string(), id.to_string(), handle);
                        Ok(((resumed.receipt.started, turn_id), Some(resumed.turn)))
                    },
                )
                .await
                .map_err(|_| "subagent turn admission was cancelled".to_string())?
            }
        }
    }

    pub(crate) async fn interrupt(&self, owner: &str, id: &str) -> Result<AgentSnapshot, String> {
        let (turn, abort_launch, immediate, notification) = {
            let mut state = self.lock();
            let agent = owned_agent_mut(&mut state, owner, id)?;
            if agent.state == AgentState::Suspended {
                agent.state = AgentState::Interrupted;
                agent.suspend_reason = None;
                agent.pending_request = None;
                agent.updated_at = now_ms();
                agent.last_report = Some(AgentTaskReport {
                    turn_id: None,
                    outcome: TaskOutcome::Interrupted,
                    summary: "Suspended agent interrupted.".to_string(),
                    truncated: false,
                    usage: Usage::default(),
                });
                (
                    None,
                    true,
                    Some(snapshot(agent)),
                    TurnNotification::from_agent(agent),
                )
            } else if agent.state == AgentState::Starting && agent.current_turn.is_none() {
                agent.launch_abort.abort();
                agent.state = AgentState::Interrupting;
                agent.updated_at = now_ms();
                (None, false, None, None)
            } else if agent.state == AgentState::Queued && agent.current_turn.is_none() {
                agent.state = AgentState::Interrupted;
                agent.suspend_reason = None;
                agent.updated_at = now_ms();
                agent.last_report = Some(AgentTaskReport {
                    turn_id: None,
                    outcome: TaskOutcome::Interrupted,
                    summary: "Agent launch interrupted before its first turn.".to_string(),
                    truncated: false,
                    usage: Usage::default(),
                });
                (
                    None,
                    true,
                    Some(snapshot(agent)),
                    TurnNotification::from_agent(agent),
                )
            } else {
                let Some(turn) = agent
                    .current_turn
                    .clone()
                    .filter(|_| agent.state.is_active())
                else {
                    return Ok(snapshot(agent));
                };
                agent.state = AgentState::Interrupting;
                agent.updated_at = now_ms();
                (Some(turn), false, None, None)
            }
        };
        if abort_launch
            && let Some((_, task)) = self
                .inner
                .monitors
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(&format!("launch:{id}"))
        {
            task.abort.abort();
        }
        if let Some(turn) = turn {
            turn.abort().map_err(|error| error.to_string())?;
        }
        self.checkpoint_agent(id).await?;
        if let Some(notification) = notification {
            self.notify_parent_if_joined(id, notification).await;
        }
        self.wake();
        if let Some(snapshot) = immediate {
            return Ok(snapshot);
        }
        let state = self.lock();
        Ok(snapshot(owned_agent(&state, owner, id)?))
    }

    pub(crate) fn list(&self, owner: &str) -> Vec<AgentSnapshot> {
        let state = self.lock();
        let owner_agent = state.assignments.get(owner).cloned();
        let mut agents = state
            .agents
            .values()
            .filter(|agent| match &owner_agent {
                Some(owner_agent) => is_descendant(&state, agent, owner_agent),
                None => agent.root_session_id == owner,
            })
            .map(snapshot)
            .collect::<Vec<_>>();
        agents.sort_by(|left, right| {
            left.created_at
                .cmp(&right.created_at)
                .then_with(|| left.id.cmp(&right.id))
        });
        agents
    }

    pub(crate) fn validate_targets(&self, owner: &str, targets: &[String]) -> Result<(), String> {
        let state = self.lock();
        for id in targets {
            if id == "parent" {
                if !state.assignments.contains_key(owner) {
                    return Err(
                        "target \"parent\" is available only inside an assigned agent".into(),
                    );
                }
                continue;
            }
            owned_agent(&state, owner, id)?;
        }
        Ok(())
    }

    pub(crate) fn register_wait(&self, session_id: &str) -> Result<WaitRegistration, String> {
        self.ensure_root_session_available(session_id)?;
        *self
            .lock()
            .active_waits
            .entry(session_id.to_string())
            .or_default() += 1;
        Ok(WaitRegistration {
            runtime: self.downgrade(),
            session_id: session_id.to_string(),
        })
    }

    pub(crate) fn evaluate_wait(
        &self,
        owner: &str,
        targets: &[String],
        mode: WaitMode,
    ) -> Result<WaitEvaluation, String> {
        let (root_session_id, root, recipient) = {
            let state = self.lock();
            let root_session_id = state
                .assignments
                .get(owner)
                .and_then(|id| state.agents.get(id))
                .map_or_else(|| owner.to_string(), |agent| agent.root_session_id.clone());
            let root = state
                .sessions
                .get(&root_session_id)
                .map(|session| session.session.clone())
                .ok_or_else(|| format!("root session {root_session_id} is unavailable"))?;
            let recipient = state
                .sessions
                .get(owner)
                .map(|session| session.session.clone())
                .ok_or_else(|| format!("session {owner} is unavailable"))?;
            (root_session_id, root, recipient)
        };
        let root_records = snapshot_records(&root.snapshot().map_err(|error| error.to_string())?)?;
        let recipient_records =
            snapshot_records(&recipient.snapshot().map_err(|error| error.to_string())?)?;
        let consumed = consumed_event_ids_from_records(recipient_records.iter().map(AsRef::as_ref));
        let pending_messages = messages_for_recipient(
            root_records.iter().map(AsRef::as_ref),
            &root_session_id,
            owner,
        );

        let mut state = self.lock();
        let agents = targets
            .iter()
            .filter(|id| id.as_str() != "parent")
            .map(|id| owned_agent(&state, owner, id).map(snapshot))
            .collect::<Result<Vec<_>, _>>()?;
        let messages = pending_messages
            .into_iter()
            .filter(|message| targets.iter().any(|id| id == &message.from))
            .filter(|message| !consumed.contains(&message.id))
            .filter(|message| {
                state
                    .observed_messages
                    .entry(owner.to_string())
                    .or_default()
                    .insert(message.id.clone())
            })
            .collect::<Vec<_>>();
        if !messages.is_empty() {
            return Ok(WaitEvaluation::Ready { agents, messages });
        }
        let settled = agents
            .iter()
            .filter(|agent| agent.state.is_settled())
            .count();
        let waits_for_parent = targets.iter().any(|id| id == "parent");
        let ready = match mode {
            WaitMode::Any => settled > 0,
            WaitMode::All => !waits_for_parent && settled == agents.len(),
        };
        if ready {
            Ok(WaitEvaluation::Ready { agents, messages })
        } else {
            Ok(WaitEvaluation::Pending)
        }
    }

    pub(crate) fn clear_observed_messages(&self, session_id: &str) {
        self.lock().observed_messages.remove(session_id);
    }

    pub(crate) fn project_collaboration_context(
        &self,
        session_id: &str,
        messages: Vec<Message>,
    ) -> Vec<Message> {
        let consumed = consumed_event_ids_from_messages(&messages);
        // Claims only serialize concurrent wait calls until a real tool result
        // is available. Never use a claim itself as proof of consumption: if
        // tool-result persistence fails, the semantic projection must remain
        // visible on the next provider request.
        self.lock().observed_messages.remove(session_id);
        remove_consumed_projections(messages, &consumed)
    }

    fn ensure_root_session_available(&self, owner: &str) -> Result<(), String> {
        let state = self.lock();
        let root_session_id = state
            .assignments
            .get(owner)
            .and_then(|id| state.agents.get(id))
            .map_or(owner, |agent| agent.root_session_id.as_str());
        state
            .sessions
            .get(root_session_id)
            .map(|_| ())
            .ok_or_else(|| format!("root session {root_session_id} is no longer available"))
    }

    pub(crate) async fn drain_monitors(&self, owner: &str) {
        let tasks = self
            .inner
            .monitors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|(_, (task_owner, _))| task_owner == owner)
            .map(|(id, (_, task))| (id.clone(), Arc::clone(task)))
            .collect::<Vec<_>>();
        futures::future::join_all(tasks.iter().map(|(_, task)| async {
            task.drain_with_grace(SHUTDOWN_MONITOR_GRACE).await;
        }))
        .await;
        let mut monitors = self
            .inner
            .monitors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (id, _) in tasks {
            monitors.remove(&id);
        }
    }

    /// Wait only for monitors whose real Stop boundary has been invalidated.
    /// A settlement hook never cancels new work or manufactures a new cutoff.
    pub(crate) async fn drain_stopped_monitors(&self, owner: &str) {
        let tasks = self
            .inner
            .monitors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .filter(|(task_owner, task)| {
                task_owner == owner
                    && !task.abort.is_finished()
                    && task.stop.as_ref().is_some_and(AbortSignal::is_aborted)
                    && task.accounting.load(Ordering::Acquire)
            })
            .map(|(_, task)| Arc::clone(task))
            .collect::<Vec<_>>();
        // Child usage must be recorded before the owner's isolated turn samples its
        // journal. No task here is owned by the current turn's own parent.
        futures::future::join_all(tasks.iter().map(|task| task.wait())).await;
    }

    pub(crate) fn close_owner(&self, owner: &str) {
        let handles = {
            let mut state = self.lock();
            state.closing_owners.insert(owner.to_string());
            let mut handles = Vec::new();
            for agent in state.agents.values() {
                if (agent.parent_session_id == owner || agent.root_session_id == owner)
                    && agent.state.is_active()
                    && let Some(turn) = agent.current_turn.as_ref()
                {
                    handles.push(turn.clone());
                }
            }
            handles
        };
        for handle in handles {
            let _ = handle.abort();
        }
        // Stop observation and recovery immediately, but let launch/turn monitors
        // finish their final checkpoint and accounting during the bounded drain.
        let immediate_abort = self
            .inner
            .monitors
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|(id, (task_owner, _))| {
                if task_owner != owner {
                    return false;
                }
                if id.starts_with("progress:") || id.starts_with("recovery:") {
                    return true;
                }
                false
            })
            .map(|(_, (_, task))| Arc::clone(task))
            .collect::<Vec<_>>();
        for task in immediate_abort {
            task.abort.abort();
        }
    }

    pub(crate) fn forget_session(&self, session_id: &str) {
        let mut state = self.lock();
        state.sessions.remove(session_id);
        state.closing_owners.remove(session_id);
        state.observed_messages.remove(session_id);
        state.active_waits.remove(session_id);
        let closing_root = !state.assignments.contains_key(session_id);
        let removed = state
            .agents
            .values()
            .filter(|agent| {
                if closing_root {
                    agent.root_session_id == session_id
                } else {
                    agent.parent_session_id == session_id
                        || agent.child_session_id.as_deref() == Some(session_id)
                }
            })
            .map(|agent| agent.id.clone())
            .collect::<Vec<_>>();
        for id in removed {
            if let Some(agent) = state.agents.remove(&id)
                && let Some(child_session_id) = agent.child_session_id
            {
                state.assignments.remove(&child_session_id);
            }
        }
        state.assignments.remove(session_id);
        if closing_root {
            state.roots.remove(session_id);
            state.recovering_roots.remove(session_id);
        }
        drop(state);
        self.wake();
    }

    fn downgrade(&self) -> WeakSubagentRuntime {
        WeakSubagentRuntime(Arc::downgrade(&self.inner))
    }

    async fn complete_turn(&self, id: &str, turn_id: &str, result: Result<TurnCompletion, String>) {
        let (parent_handle, usage, notification) = {
            let mut state = self.lock();
            let Some(agent) = state.agents.get_mut(id) else {
                return;
            };
            if agent.current_turn.as_ref().map(|turn| turn.id().as_str()) != Some(turn_id) {
                return;
            }
            let prev_state = agent.state;
            let completion = result.unwrap_or_else(|error| TurnCompletion {
                outcome: None,
                state: AgentState::Failed,
                suspend_reason: None,
                text: error,
            });
            let usage = completion
                .outcome
                .as_ref()
                .map(|outcome| outcome.usage.clone())
                .unwrap_or_default();
            add_usage(&mut agent.usage, &usage);
            agent.state = completion.state;
            agent.suspend_reason = completion.suspend_reason;
            agent.current_turn = None;
            agent.updated_at = now_ms();
            agent.live.active_tool = None;
            agent.live.streaming_preview = None;
            let (summary, truncated) = bounded_task_summary(&completion.text);
            agent.last_report = Some(AgentTaskReport {
                turn_id: Some(turn_id.to_string()),
                outcome: task_outcome(completion.state),
                summary,
                truncated,
                usage: usage.clone(),
            });
            let owner = agent.parent_session_id.clone();
            let externally_aborted = completion.state == AgentState::Interrupted
                && prev_state != AgentState::Interrupting;
            let owner_aborted = is_agent_owner_aborted(&state, state.agents.get(id).unwrap());
            (
                state
                    .sessions
                    .get(&owner)
                    .map(|registered| registered.session.clone()),
                usage,
                if externally_aborted || owner_aborted {
                    None
                } else {
                    TurnNotification::from_agent(&state.agents[id])
                },
            )
        };
        self.abort_progress_monitor(id);
        let _ = self.checkpoint_agent(id).await;
        if has_meaningful_usage(&usage)
            && let Some(session) = parent_handle.as_ref()
        {
            let _ = session
                .record_usage(
                    usage,
                    Some(raw_json(
                        &json!({"source":"agent","agentId":id,"turnId":turn_id}),
                    )),
                )
                .await;
        }
        if let Some(notification) = notification {
            self.notify_parent_if_joined(id, notification).await;
        }
        self.wake();
    }

    async fn notify_parent_if_joined(
        &self,
        id: &str,
        TurnNotification { report, stop }: TurnNotification,
    ) {
        let notification = {
            let state = self.lock();
            let Some(agent) = state.agents.get(id) else {
                return;
            };
            if agent.detached
                || is_agent_owner_aborted(&state, agent)
                || state
                    .active_waits
                    .get(&agent.parent_session_id)
                    .copied()
                    .unwrap_or_default()
                    > 0
            {
                return;
            }
            if stop.as_ref().is_some_and(AbortSignal::is_aborted) {
                return;
            }
            let Some(parent) = state.sessions.get(&agent.parent_session_id) else {
                return;
            };
            (
                parent.session.clone(),
                agent.profile.name.clone(),
                report,
                stop,
            )
        };
        let (parent_session, agent_name, report, stop) = notification;
        if let Err(error) = parent_session
            .send_message_until_stop(
                CustomMessageInput {
                    custom_type: "agent_settled".into(),
                    content: CustomMessageContent::Text(format!(
                        "Agent {id} ({agent_name}) finished with outcome {}.\n\n{}",
                        task_outcome_name(report.outcome),
                        report.summary
                    )),
                    display: true,
                    details: Some(raw_json(
                        &json!({"agentId":id,"agent":agent_name,"report":report}),
                    )),
                },
                SendMessageOptions {
                    trigger_turn: Some(true),
                    deliver_as: None,
                },
                stop.clone(),
            )
            .await
            && !stop.as_ref().is_some_and(AbortSignal::is_aborted)
        {
            if let Some(agent) = self.lock().agents.get_mut(id) {
                agent
                    .warnings
                    .push(format!("automatic task report delivery failed: {error}"));
            }
            let _ = self.checkpoint_agent(id).await;
            self.wake();
        }
    }
}

struct TurnNotification {
    report: AgentTaskReport,
    stop: Option<AbortSignal>,
}

impl TurnNotification {
    fn from_agent(agent: &AgentRecord) -> Option<Self> {
        Some(Self {
            report: agent.last_report.clone()?,
            stop: agent.owner_stop.clone(),
        })
    }
}

struct TurnReservation {
    runtime: SubagentRuntime,
    owner: String,
    id: String,
    previous: Option<AgentState>,
}

impl TurnReservation {
    fn disarm(&mut self) {
        self.previous = None;
    }

    fn restore(&mut self) -> bool {
        let Some(previous) = self.previous.take() else {
            return false;
        };
        let mut state = self.runtime.lock();
        let Ok(agent) = owned_agent_mut(&mut state, &self.owner, &self.id) else {
            return false;
        };
        if agent.current_turn.is_some() {
            return false;
        }
        match agent.state {
            AgentState::Starting => {
                agent.state = previous;
                agent.updated_at = now_ms();
            }
            AgentState::Interrupting => {
                mark_agent_interrupted(agent, "Agent interrupted before its next turn.")
            }
            _ => return false,
        }
        drop(state);
        self.runtime.wake();
        true
    }
}

impl Drop for TurnReservation {
    fn drop(&mut self) {
        let _ = self.restore();
    }
}

struct TurnCompletion {
    outcome: Option<IsolatedSessionOutcome>,
    state: AgentState,
    suspend_reason: Option<SuspendReason>,
    text: String,
}

async fn wait_for_turn(
    turn: IsolatedSessionTurnHandle,
    timeout: Option<Duration>,
) -> Result<TurnCompletion, String> {
    let outcome = if let Some(timeout) = timeout {
        match tokio::time::timeout(timeout, turn.wait()).await {
            Ok(result) => result.map_err(|error| error.to_string())?,
            Err(_) => {
                turn.abort().map_err(|error| error.to_string())?;
                let outcome = turn.wait().await.map_err(|error| error.to_string())?;
                return Ok(TurnCompletion {
                    outcome: Some(outcome),
                    state: AgentState::TimedOut,
                    suspend_reason: None,
                    text: format!("Agent turn timed out after {} ms.", timeout.as_millis()),
                });
            }
        }
    } else {
        turn.wait().await.map_err(|error| error.to_string())?
    };
    let failure = outcome
        .messages
        .iter()
        .rev()
        .find_map(|message| match message {
            pi_core::Message::Assistant(message) => Some(message),
            _ => None,
        })
        .filter(|message| message.stop_reason == pi_core::StopReason::Error)
        .and_then(|message| message.error_message.clone());
    let base_text = failure
        .clone()
        .unwrap_or_else(|| final_text(&outcome.messages));
    let (state, suspend_reason, text) = match &outcome.stop {
        IsolatedSessionStop::Aborted => (AgentState::Interrupted, None, base_text),
        IsolatedSessionStop::Suspended { reason } => {
            let summary = if base_text == "Agent completed without a textual response." {
                format!("Paused: {}", reason.summary)
            } else {
                base_text
            };
            (AgentState::Suspended, Some(reason.clone()), summary)
        }
        IsolatedSessionStop::Completed => {
            if failure.is_some() {
                (AgentState::Failed, None, base_text)
            } else {
                (AgentState::Idle, None, base_text)
            }
        }
    };
    Ok(TurnCompletion {
        outcome: Some(outcome),
        state,
        suspend_reason,
        text,
    })
}

fn owner_stop_signal(
    state: &RuntimeState,
    session_id: &str,
) -> Result<Option<AbortSignal>, String> {
    state.sessions.get(session_id).map_or(Ok(None), |owner| {
        owner
            .session
            .stop_signal()
            .map_err(|error| error.to_string())
    })
}

fn launch_stops(agent: &AgentRecord) -> Vec<AbortSignal> {
    agent
        .owner_stop
        .iter()
        .chain(agent.recovery_stop.iter())
        .cloned()
        .chain([agent.launch_abort.signal()])
        .collect()
}

async fn wait_for_stop(stops: &[AbortSignal]) {
    let _ = futures::future::select_all(stops.iter().map(|stop| Box::pin(stop.wait()))).await;
}

fn is_agent_owner_aborted(state: &RuntimeState, agent: &AgentRecord) -> bool {
    state.closing_owners.contains(&agent.parent_session_id)
        || state.closing_owners.contains(&agent.root_session_id)
        || agent
            .owner_stop
            .as_ref()
            .is_some_and(AbortSignal::is_aborted)
        || agent
            .recovery_stop
            .as_ref()
            .is_some_and(AbortSignal::is_aborted)
}

fn mark_agent_interrupted(agent: &mut AgentRecord, summary: &str) {
    agent.state = AgentState::Interrupted;
    agent.suspend_reason = None;
    agent.pending_request = None;
    agent.updated_at = now_ms();
    agent.live.active_tool = None;
    agent.live.streaming_preview = None;
    agent.last_report = Some(AgentTaskReport {
        turn_id: None,
        outcome: TaskOutcome::Interrupted,
        summary: summary.to_string(),
        truncated: false,
        usage: Usage::default(),
    });
}

fn owned_agent<'a>(
    state: &'a RuntimeState,
    owner: &str,
    id: &str,
) -> Result<&'a AgentRecord, String> {
    state
        .agents
        .get(id)
        .ok_or_else(|| LaunchError::UnknownAgent(id.to_string()).to_string())
        .and_then(|agent| {
            (agent.parent_session_id == owner)
                .then_some(agent)
                .ok_or_else(|| LaunchError::NotOwned(id.to_string()).to_string())
        })
}

fn owned_agent_mut<'a>(
    state: &'a mut RuntimeState,
    owner: &str,
    id: &str,
) -> Result<&'a mut AgentRecord, String> {
    state
        .agents
        .get_mut(id)
        .ok_or_else(|| LaunchError::UnknownAgent(id.to_string()).to_string())
        .and_then(|agent| {
            (agent.parent_session_id == owner)
                .then_some(agent)
                .ok_or_else(|| LaunchError::NotOwned(id.to_string()).to_string())
        })
}

fn is_descendant(state: &RuntimeState, candidate: &AgentRecord, ancestor_id: &str) -> bool {
    let mut parent = candidate.parent_agent_id.as_deref();
    while let Some(id) = parent {
        if id == ancestor_id {
            return true;
        }
        parent = state
            .agents
            .get(id)
            .and_then(|agent| agent.parent_agent_id.as_deref());
    }
    false
}

fn snapshot(agent: &AgentRecord) -> AgentSnapshot {
    AgentSnapshot {
        id: agent.id.clone(),
        agent: agent.profile.name.clone(),
        parent_agent_id: agent.parent_agent_id.clone(),
        child_session_id: agent.child_session_id.clone(),
        depth: agent.depth,
        detached: agent.detached,
        state: agent.state,
        suspend_reason: agent.suspend_reason.clone(),
        current_turn_id: agent
            .current_turn
            .as_ref()
            .map(|turn| turn.id().as_str().to_string()),
        last_report: agent.last_report.clone(),
        usage: agent.usage.clone(),
        warnings: agent.warnings.clone(),
        created_at: agent.created_at,
        updated_at: agent.updated_at,
    }
}

fn agent_activity_status(state: AgentState, report: Option<&AgentTaskReport>) -> ActivityStatus {
    match state {
        AgentState::Queued => ActivityStatus::Queued,
        AgentState::Starting => ActivityStatus::Starting,
        AgentState::Running => ActivityStatus::Running,
        AgentState::Suspending => ActivityStatus::Suspending,
        AgentState::Suspended => ActivityStatus::Suspended,
        AgentState::Interrupting => ActivityStatus::Interrupting,
        AgentState::Idle => match report.map(|r| r.outcome) {
            Some(TaskOutcome::Suspended) => ActivityStatus::Suspended,
            Some(TaskOutcome::Failed) => ActivityStatus::Failed,
            Some(TaskOutcome::Interrupted) => ActivityStatus::Interrupted,
            Some(TaskOutcome::TimedOut) => ActivityStatus::TimedOut,
            _ => ActivityStatus::Completed,
        },
        AgentState::Failed => ActivityStatus::Failed,
        AgentState::Interrupted => ActivityStatus::Interrupted,
        AgentState::TimedOut => ActivityStatus::TimedOut,
    }
}

fn usage_total_tokens(usage: &Usage) -> u64 {
    if usage.total_tokens > 0 {
        usage.total_tokens
    } else {
        usage
            .input
            .saturating_add(usage.output)
            .saturating_add(usage.cache_read)
            .saturating_add(usage.cache_write)
    }
}

fn agent_view(agent: &AgentRecord) -> AgentView {
    let total_tokens = usage_total_tokens(&agent.usage).max(
        agent
            .last_report
            .as_ref()
            .map_or(0, |report| usage_total_tokens(&report.usage)),
    );
    AgentView {
        id: agent.id.clone(),
        profile: agent.profile.name.clone(),
        model: agent.profile.model.clone(),
        task: agent.task.clone(),
        state: agent.state,
        detached: agent.detached,
        depth: agent.depth,
        last_report: agent.last_report.clone(),
        total_tokens,
        created_at: agent.created_at,
        updated_at: agent.updated_at,
        live: agent.live.clone(),
    }
}

fn agent_activity_snapshot(agent: &AgentRecord) -> ActivitySnapshot {
    let status = agent_activity_status(agent.state, agent.last_report.as_ref());
    let status_bar_label = if status == ActivityStatus::Queued {
        Some(format!("{}: queued", agent.profile.name))
    } else if status == ActivityStatus::Suspending {
        Some(format!("{}: suspending", agent.profile.name))
    } else if status == ActivityStatus::Suspended {
        Some(format!("{}: paused", agent.profile.name))
    } else if let Some(active) = &agent.live.active_tool {
        Some(format!("{}: {}", agent.profile.name, active.name))
    } else {
        Some(agent.profile.name.clone())
    };
    let tokens = usage_total_tokens(&agent.usage)
        .max(agent.live.live_tokens)
        .max(
            agent
                .last_report
                .as_ref()
                .map_or(0, |report| usage_total_tokens(&report.usage)),
        );
    let detail = json!({
        "agent": agent.profile.name,
        "task": agent.task,
        "model": agent.profile.model,
        "depth": agent.depth,
        "detached": agent.detached,
        "stepCount": agent.live.step_count,
        "tokens": tokens,
        "recentSteps": agent.live.recent_steps,
        "activeTool": agent.live.active_tool,
        "streamingPreview": agent.live.streaming_preview,
        "lastReport": agent.last_report,
    });
    ActivitySnapshot {
        id: ActivityId::new(agent.id.clone()),
        parent_id: agent
            .parent_agent_id
            .as_ref()
            .map(|id| ActivityId::new(id.clone())),
        linked_tool_call_id: agent.spawn_tool_call_id.clone(),
        kind: "subagent".to_string(),
        status,
        status_bar_label,
        status_bar_compact_label: Some(agent.profile.name.clone()),
        started_at_ms: Some(agent.live.started_at_ms.unwrap_or(agent.created_at)),
        updated_at_ms: Some(agent.updated_at),
        detail: Some(raw_json(&detail)),
    }
}

fn live_step_from_progress(step: IsolatedToolProgressStep) -> LiveToolStep {
    LiveToolStep {
        id: step.call_id.as_str().to_string(),
        summary: summarize_child_tool_args(&step.tool_name, step.args.as_ref()),
        name: step.tool_name,
        status: match step.status {
            IsolatedToolProgressStatus::Running => LiveToolStepStatus::Running,
            IsolatedToolProgressStatus::Succeeded => LiveToolStepStatus::Succeeded,
            IsolatedToolProgressStatus::Failed => LiveToolStepStatus::Failed,
        },
        duration_ms: step.duration_ms,
    }
}

fn push_live_step(steps: &mut Vec<LiveToolStep>, step: LiveToolStep) {
    if let Some(existing) = steps.iter_mut().find(|item| item.id == step.id) {
        *existing = step;
        return;
    }
    steps.push(step);
    if steps.len() > MAX_LIVE_STEPS {
        let drop_n = steps.len() - MAX_LIVE_STEPS;
        steps.drain(..drop_n);
    }
}

async fn persist_message_event(
    root: &SessionContext,
    root_session_id: &str,
    recipient_session_id: &str,
    from: &str,
    message: &str,
) -> Result<CollaborationMessage, String> {
    let receipt = root
        .append_entry_with_receipt(
            COLLABORATION_ENTRY_TYPE,
            Some(message_event_data(
                root_session_id,
                recipient_session_id,
                from,
                message,
            )),
        )
        .await
        .map_err(|error| format!("could not persist collaboration event: {error}"))?;
    Ok(CollaborationMessage {
        id: receipt.id,
        sequence: receipt.sequence,
        from: from.to_string(),
        message: message.to_string(),
        created_at: u64::try_from(receipt.timestamp_ms).unwrap_or_default(),
    })
}

fn snapshot_records(snapshot: &SessionSnapshot) -> Result<Vec<SharedSessionRecord>, String> {
    snapshot
        .branch()
        .iter()
        .map(|entry| {
            entry
                .shared_record()
                .cloned()
                .ok_or_else(|| "session snapshot entry is missing its canonical record".to_string())
        })
        .collect()
}

fn add_usage(total: &mut Usage, usage: &Usage) {
    total.input = total.input.saturating_add(usage.input);
    total.output = total.output.saturating_add(usage.output);
    total.cache_read = total.cache_read.saturating_add(usage.cache_read);
    total.cache_write = total.cache_write.saturating_add(usage.cache_write);
    total.cache_write_1h = add_optional(total.cache_write_1h, usage.cache_write_1h);
    total.reasoning = add_optional(total.reasoning, usage.reasoning);
    total.image_output = add_optional(total.image_output, usage.image_output);
    total.total_tokens = total.total_tokens.saturating_add(usage.total_tokens);
    total.cost.input += usage.cost.input;
    total.cost.output += usage.cost.output;
    total.cost.cache_read += usage.cost.cache_read;
    total.cost.cache_write += usage.cost.cache_write;
    total.cost.total += usage.cost.total;
}

fn usage_delta(after: &Usage, before: &Usage) -> Usage {
    let optional_delta = |after: Option<u64>, before: Option<u64>| match (after, before) {
        (Some(after), Some(before)) => {
            let diff = after.saturating_sub(before);
            (diff > 0).then_some(diff)
        }
        (Some(after), None) => (after > 0).then_some(after),
        (None, _) => None,
    };
    let cost_delta = |after: f64, before: f64| {
        let diff = after - before;
        if diff > USAGE_COST_EPSILON { diff } else { 0.0 }
    };
    let input = after.input.saturating_sub(before.input);
    let output = after.output.saturating_sub(before.output);
    let cache_read = after.cache_read.saturating_sub(before.cache_read);
    let cache_write = after.cache_write.saturating_sub(before.cache_write);
    let total_tokens = after.total_tokens.saturating_sub(before.total_tokens).max(
        input
            .saturating_add(output)
            .saturating_add(cache_read)
            .saturating_add(cache_write),
    );
    Usage {
        input,
        output,
        cache_read,
        cache_write,
        cache_write_1h: optional_delta(after.cache_write_1h, before.cache_write_1h),
        reasoning: optional_delta(after.reasoning, before.reasoning),
        image_output: optional_delta(after.image_output, before.image_output),
        total_tokens,
        cost: pi_core::UsageCost {
            total_from_provider: None,
            input: cost_delta(after.cost.input, before.cost.input),
            output: cost_delta(after.cost.output, before.cost.output),
            cache_read: cost_delta(after.cost.cache_read, before.cost.cache_read),
            cache_write: cost_delta(after.cost.cache_write, before.cost.cache_write),
            total: cost_delta(after.cost.total, before.cost.total),
        },
    }
}

fn has_meaningful_usage(usage: &Usage) -> bool {
    usage.input > 0
        || usage.output > 0
        || usage.cache_read > 0
        || usage.cache_write > 0
        || usage.cache_write_1h.unwrap_or(0) > 0
        || usage.reasoning.unwrap_or(0) > 0
        || usage.image_output.unwrap_or(0) > 0
        || usage.total_tokens > 0
        || usage.cost.total > USAGE_COST_EPSILON
        || usage.cost.input > USAGE_COST_EPSILON
        || usage.cost.output > USAGE_COST_EPSILON
        || usage.cost.cache_read > USAGE_COST_EPSILON
        || usage.cost.cache_write > USAGE_COST_EPSILON
}

fn adjustment_matches_agent(details: Option<&serde_json::value::RawValue>, agent_id: &str) -> bool {
    let Some(raw) = details else {
        return false;
    };
    let Ok(value) = serde_json::from_str::<Value>(raw.get()) else {
        return false;
    };
    value.get("source").and_then(Value::as_str) == Some("agent")
        && value.get("agentId").and_then(Value::as_str) == Some(agent_id)
}

fn add_optional(left: Option<u64>, right: Option<u64>) -> Option<u64> {
    match (left, right) {
        (None, None) => None,
        (left, right) => Some(
            left.unwrap_or_default()
                .saturating_add(right.unwrap_or_default()),
        ),
    }
}

fn final_text(messages: &[pi_core::Message]) -> String {
    messages
        .iter()
        .rev()
        .filter_map(|message| match message {
            pi_core::Message::Assistant(message) => Some(message),
            _ => None,
        })
        .find_map(|message| {
            let text = message
                .content
                .iter()
                .filter_map(|content| match content {
                    ContentBlock::Text(text) => Some(text.text.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("\n");
            (!text.trim().is_empty()).then_some(text)
        })
        .unwrap_or_else(|| "Agent completed without a textual response.".to_string())
}

fn task_outcome(state: AgentState) -> TaskOutcome {
    match state {
        AgentState::Idle => TaskOutcome::Succeeded,
        AgentState::Suspended => TaskOutcome::Suspended,
        AgentState::Interrupted => TaskOutcome::Interrupted,
        AgentState::TimedOut => TaskOutcome::TimedOut,
        AgentState::Failed => TaskOutcome::Failed,
        AgentState::Queued
        | AgentState::Starting
        | AgentState::Running
        | AgentState::Suspending
        | AgentState::Interrupting => {
            debug_assert!(false, "active agent state cannot produce a terminal report");
            TaskOutcome::Failed
        }
    }
}

fn task_outcome_name(outcome: TaskOutcome) -> &'static str {
    match outcome {
        TaskOutcome::Succeeded => "succeeded",
        TaskOutcome::Suspended => "suspended",
        TaskOutcome::Failed => "failed",
        TaskOutcome::Interrupted => "interrupted",
        TaskOutcome::TimedOut => "timed_out",
    }
}

fn active_agents_for_root(state: &RuntimeState, root: &str) -> usize {
    state
        .agents
        .values()
        .filter(|agent| agent.root_session_id == root && agent.state.is_active())
        .count()
}

fn bounded_task_summary(value: &str) -> (String, bool) {
    if value.len() <= MAX_TASK_REPORT_BYTES {
        return (value.to_string(), false);
    }
    let mut end = MAX_TASK_REPORT_BYTES.saturating_sub('…'.len_utf8());
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    (format!("{}…", &value[..end]), true)
}

impl From<&AgentRecord> for PersistedAgent {
    fn from(agent: &AgentRecord) -> Self {
        Self {
            id: agent.id.clone(),
            parent_session_id: agent.parent_session_id.clone(),
            parent_agent_id: agent.parent_agent_id.clone(),
            root_session_id: agent.root_session_id.clone(),
            child_session_id: agent.child_session_id.clone(),
            child_path: agent.child_path.clone(),
            depth: agent.depth,
            max_depth: agent.max_depth,
            profile: agent.profile.clone(),
            task: agent.task.clone(),
            pending_request: agent.pending_request.clone(),
            detached: agent.detached,
            state: agent.state,
            suspend_reason: agent.suspend_reason.clone(),
            current_turn_id: agent
                .current_turn
                .as_ref()
                .map(|turn| turn.id().as_str().to_string()),
            last_report: agent.last_report.clone(),
            usage: agent.usage.clone(),
            warnings: agent.warnings.clone(),
            submission_seq: agent.submission_seq,
            created_at: agent.created_at,
            updated_at: agent.updated_at,
        }
    }
}

fn recovery_agents(snapshot: &SessionSnapshot) -> Result<Vec<PersistedAgent>, String> {
    let mut latest = HashMap::<String, Option<PersistedAgent>>::new();
    for entry in snapshot.branch() {
        let raw: Value = parse_json(entry.raw()).map_err(|error| error.to_string())?;
        if raw.get("customType").and_then(Value::as_str) != Some(RECOVERY_ENTRY_TYPE) {
            continue;
        }
        let data = raw
            .get("data")
            .cloned()
            .ok_or_else(|| "subagent recovery entry is missing data".to_string())?;
        let version = data
            .get("version")
            .and_then(Value::as_u64)
            .ok_or_else(|| "subagent recovery entry is missing version".to_string())?;
        match version {
            LEGACY_RECOVERY_VERSION => {
                let checkpoint: LegacyAgentCheckpoint =
                    serde_json::from_value(data).map_err(|error| error.to_string())?;
                validate_checkpoint_envelope(
                    &checkpoint.root_session_id,
                    snapshot.id(),
                    &checkpoint.agent_id,
                    checkpoint.agent.as_ref().map(|agent| agent.id.as_str()),
                )?;
                latest.insert(checkpoint.agent_id, checkpoint.agent);
            }
            RECOVERY_VERSION => {
                let checkpoint: AgentCheckpointV2 =
                    serde_json::from_value(data).map_err(|error| error.to_string())?;
                match checkpoint.payload {
                    CheckpointPayloadV2::Init { agent } => {
                        validate_checkpoint_envelope(
                            &checkpoint.root_session_id,
                            snapshot.id(),
                            &checkpoint.agent_id,
                            Some(agent.id.as_str()),
                        )?;
                        latest.insert(checkpoint.agent_id, Some(*agent));
                    }
                    CheckpointPayloadV2::Update { patch } => {
                        validate_checkpoint_envelope(
                            &checkpoint.root_session_id,
                            snapshot.id(),
                            &checkpoint.agent_id,
                            None,
                        )?;
                        let Some(Some(existing)) = latest.get_mut(&checkpoint.agent_id) else {
                            return Err(format!(
                                "subagent recovery delta for {} has no preceding init checkpoint",
                                checkpoint.agent_id
                            ));
                        };
                        apply_agent_patch(existing, *patch);
                    }
                    CheckpointPayloadV2::Tombstone => {
                        validate_checkpoint_envelope(
                            &checkpoint.root_session_id,
                            snapshot.id(),
                            &checkpoint.agent_id,
                            None,
                        )?;
                        latest.insert(checkpoint.agent_id, None);
                    }
                }
            }
            other => {
                return Err(format!("unsupported subagent recovery version {other}"));
            }
        }
    }
    Ok(latest.into_values().flatten().collect())
}

fn validate_checkpoint_envelope(
    checkpoint_root: &str,
    snapshot_id: &str,
    checkpoint_agent_id: &str,
    inner_agent_id: Option<&str>,
) -> Result<(), String> {
    if checkpoint_root != snapshot_id {
        return Err(format!(
            "subagent recovery root {checkpoint_root:?} does not match session {snapshot_id:?}"
        ));
    }
    if inner_agent_id.is_some_and(|id| id != checkpoint_agent_id) {
        return Err("subagent recovery agent id does not match its checkpoint key".into());
    }
    Ok(())
}

fn apply_agent_patch(agent: &mut PersistedAgent, patch: PersistedAgentPatch) {
    if let Some(child_session_id) = patch.child_session_id {
        agent.child_session_id = Some(child_session_id);
    }
    if let Some(child_path) = patch.child_path {
        agent.child_path = Some(child_path);
    }
    if let Some(task) = patch.task {
        agent.task = Some(task);
    }
    agent.pending_request = patch.pending_request;
    agent.state = patch.state;
    agent.suspend_reason = patch.suspend_reason;
    agent.current_turn_id = patch.current_turn_id;
    agent.last_report = patch.last_report;
    agent.usage = patch.usage;
    agent.warnings = patch.warnings;
    agent.updated_at = patch.updated_at;
}

fn reconcile_recovered_agents(agents: &mut [PersistedAgent]) {
    for agent in agents {
        match agent.state {
            AgentState::Queued if valid_queued_request(agent) => {
                agent.current_turn_id = None;
            }
            AgentState::Queued => reconcile_persisted_as_interrupted(
                agent,
                "Queued agent could not be restored because its durable launch request was missing or invalid.",
            ),
            AgentState::Starting
            | AgentState::Running
            | AgentState::Suspending
            | AgentState::Interrupting => {
                reconcile_persisted_as_interrupted(
                    agent,
                    "Agent turn was interrupted by process restart. No tool call was replayed; use followup_task to continue in the same agent session.",
                );
            }
            AgentState::Suspended => {
                agent.current_turn_id = None;
                if !valid_queued_request(agent) {
                    agent.pending_request = None;
                }
            }
            AgentState::Idle
            | AgentState::Failed
            | AgentState::Interrupted
            | AgentState::TimedOut => {
                agent.current_turn_id = None;
                agent.pending_request = None;
                agent.suspend_reason = None;
            }
        }
    }
}

fn valid_queued_request(agent: &PersistedAgent) -> bool {
    let Some(request) = &agent.pending_request else {
        return false;
    };
    let CustomMessageContent::Text(text) = &request.input else {
        return false;
    };
    run_marker(text) == Some(agent.id.as_str())
        && agent.child_session_id.is_none()
        && agent.child_path.is_none()
}

fn reconcile_persisted_as_interrupted(agent: &mut PersistedAgent, summary: &str) {
    agent.state = AgentState::Interrupted;
    agent.last_report = Some(AgentTaskReport {
        turn_id: agent.current_turn_id.take(),
        outcome: TaskOutcome::Interrupted,
        summary: summary.to_string(),
        truncated: false,
        usage: Usage::default(),
    });
    agent.pending_request = None;
    agent.updated_at = now_ms();
}

fn reconcile_as_interrupted(agent: &mut AgentRecord, summary: &str) {
    let turn_id = agent
        .current_turn
        .take()
        .map(|turn| turn.id().as_str().to_string());
    agent.state = AgentState::Interrupted;
    agent.last_report = Some(AgentTaskReport {
        turn_id,
        outcome: TaskOutcome::Interrupted,
        summary: summary.to_string(),
        truncated: false,
        usage: Usage::default(),
    });
    agent.pending_request = None;
    agent.updated_at = now_ms();
}

fn validate_recovered_agents(root: &str, agents: &[PersistedAgent]) -> Result<(), String> {
    let by_id = agents
        .iter()
        .map(|agent| (agent.id.as_str(), agent))
        .collect::<HashMap<_, _>>();
    if by_id.len() != agents.len() {
        return Err("duplicate agent id in recovery state".into());
    }
    for agent in agents {
        if agent.id.is_empty() || agent.root_session_id != root {
            return Err("invalid agent identity in recovery state".into());
        }
        if agent.depth == 0 || agent.depth > agent.max_depth {
            return Err(format!("invalid recovered depth for agent {}", agent.id));
        }
        match agent.parent_agent_id.as_deref() {
            None if agent.depth == 1 && agent.parent_session_id == root => {}
            Some(parent_id) => {
                let parent = by_id
                    .get(parent_id)
                    .ok_or_else(|| format!("missing recovered parent agent {parent_id}"))?;
                if parent.depth + 1 != agent.depth
                    || parent.child_session_id.as_deref() != Some(agent.parent_session_id.as_str())
                {
                    return Err(format!("invalid recovered lineage for agent {}", agent.id));
                }
            }
            _ => {
                return Err(format!(
                    "invalid recovered root ownership for agent {}",
                    agent.id
                ));
            }
        }
    }
    Ok(())
}

pub(crate) fn run_marker(text: &str) -> Option<&str> {
    let first_line = text.lines().next()?;
    first_line
        .strip_prefix(MARKER_PREFIX)?
        .strip_suffix(MARKER_SUFFIX)
        .filter(|id| !id.is_empty())
}

fn marker(id: &str) -> String {
    format!("{MARKER_PREFIX}{id}{MARKER_SUFFIX}")
}

pub(crate) fn result_with_details(text: impl Into<String>, details: Value) -> ToolResult {
    let mut result = ToolResult::text(text.into());
    result.details = Some(raw_json(&details));
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::profiles::builtin_profile;
    use pi_core::CustomMessage;

    fn runtime(max_depth: usize, max_spawns: usize, max_active: usize) -> SubagentRuntime {
        SubagentRuntime::with_limits_and_checkpointing(
            RuntimeLimits {
                max_depth,
                max_spawns_per_root: max_spawns,
                max_active_agents: max_active,
            },
            false,
        )
    }

    #[tokio::test]
    async fn admission_enforces_depth_spawn_and_active_limits() {
        let runtime = runtime(2, 2, 1);
        let first = runtime
            .begin_launch("root", builtin_profile("delegate"), 2, false)
            .await
            .unwrap();
        let queued = runtime
            .begin_launch("root", builtin_profile("delegate"), 2, false)
            .await
            .unwrap();
        assert_eq!(first.state(), AgentState::Starting);
        assert_eq!(queued.state(), AgentState::Queued);
        assert!(matches!(
            runtime
                .begin_launch("root", builtin_profile("delegate"), 2, false)
                .await,
            Err(LaunchError::SpawnBudget { .. })
        ));
        runtime.cancel_launch(first.id()).await;
        runtime.cancel_launch(queued.id()).await;
    }

    #[tokio::test]
    async fn active_capacity_is_isolated_per_root() {
        let runtime = runtime(2, 4, 1);
        let root_a = runtime
            .begin_launch("root-a", builtin_profile("delegate"), 2, false)
            .await
            .unwrap();
        let root_b = runtime
            .begin_launch("root-b", builtin_profile("delegate"), 2, false)
            .await
            .unwrap();
        let queued_a = runtime
            .begin_launch("root-a", builtin_profile("delegate"), 2, false)
            .await
            .unwrap();
        assert_eq!(root_a.state(), AgentState::Starting);
        assert_eq!(root_b.state(), AgentState::Starting);
        assert_eq!(queued_a.state(), AgentState::Queued);
    }

    #[test]
    fn markers_are_exact_first_line_metadata() {
        let id = Uuid::now_v7().to_string();
        let prompt = format!("{}\nwork", marker(&id));
        assert_eq!(run_marker(&prompt), Some(id.as_str()));
        assert_eq!(run_marker("work"), None);
    }

    #[test]
    fn an_uncommitted_wait_claim_never_hides_the_semantic_message() {
        let runtime = runtime(2, 2, 1);
        runtime
            .lock()
            .observed_messages
            .insert("root".into(), HashSet::from(["event-1".into()]));
        let projection = Message::custom(CustomMessage {
            custom_type: "agent_message".into(),
            content: CustomMessageContent::Text("ready".into()),
            display: true,
            details: Some(raw_json(&json!({"sourceRecordId":"event-1"}))),
            timestamp_ms: 1,
        });

        let projected = runtime.project_collaboration_context("root", vec![projection.clone()]);

        assert_eq!(projected, vec![projection]);
        assert!(!runtime.lock().observed_messages.contains_key("root"));
    }

    #[tokio::test]
    async fn dropping_begin_launch_during_checkpoint_releases_budget_and_writes_tombstone() {
        use async_trait::async_trait;
        use pi_contract::{
            CustomEntryInput, ModelsContextAccess, PluginContextEpoch, PluginContextResult,
            SessionContextAccess, UiContextAccess,
        };
        use tokio::sync::Notify;

        #[derive(Default)]
        struct DelayedInitAccess {
            writer_gate: Arc<tokio::sync::Mutex<()>>,
            init_entered: Arc<Notify>,
            init_release: Arc<Notify>,
            tombstone_written: Arc<Notify>,
            recorded_kinds: Arc<Mutex<Vec<String>>>,
        }

        impl ModelsContextAccess for DelayedInitAccess {}
        impl UiContextAccess for DelayedInitAccess {}

        #[async_trait]
        impl SessionContextAccess for DelayedInitAccess {
            async fn append_entries(
                &self,
                entries: Vec<CustomEntryInput>,
            ) -> PluginContextResult<Vec<String>> {
                let data: Value =
                    serde_json::from_str(entries[0].data.as_ref().unwrap().get()).unwrap();
                let kind = data["kind"].as_str().unwrap_or_default().to_string();
                let writer_gate = Arc::clone(&self.writer_gate);
                let init_entered = Arc::clone(&self.init_entered);
                let init_release = Arc::clone(&self.init_release);
                let tombstone_written = Arc::clone(&self.tombstone_written);
                let recorded_kinds = Arc::clone(&self.recorded_kinds);
                // Match SessionStore::commit_with's cancel-safe spawned commit behavior.
                let task = tokio::spawn(async move {
                    let _writer = writer_gate.lock().await;
                    if kind == "init" {
                        init_entered.notify_one();
                        init_release.notified().await;
                    }
                    recorded_kinds.lock().unwrap().push(kind.clone());
                    if kind == "tombstone" {
                        tombstone_written.notify_one();
                    }
                    Ok(vec!["entry-1".to_string()])
                });
                task.await.unwrap()
            }
        }

        let access = Arc::new(DelayedInitAccess::default());
        let epoch = PluginContextEpoch::new(access.clone());
        let runtime = SubagentRuntime::with_limits(RuntimeLimits {
            max_depth: 2,
            max_spawns_per_root: 1,
            max_active_agents: 1,
        });
        runtime.bind_session("root".to_string(), epoch.context().session);

        {
            let mut launch =
                Box::pin(runtime.begin_launch("root", builtin_profile("delegate"), 2, false));
            tokio::select! {
                _ = &mut launch => panic!("begin_launch must pause while init checkpoint is blocked"),
                () = access.init_entered.notified() => {}
            }
            // Simulate ToolScheduler cancellation dropping `begin_launch` before `SpawnGuard` exists.
            drop(launch);
        }

        assert!(
            runtime.lock().agents.is_empty(),
            "cancelled begin_launch must remove leaked AgentRecord immediately on drop"
        );
        assert_eq!(
            runtime.lock().roots.get("root").map(|budget| budget.spawns),
            Some(0),
            "cancelled begin_launch must release spawn budget immediately on drop"
        );

        access.init_release.notify_one();
        tokio::time::timeout(Duration::from_secs(2), access.tombstone_written.notified())
            .await
            .expect(
                "cancelled begin_launch must write a tombstone after the in-flight init commits",
            );

        assert_eq!(
            *access.recorded_kinds.lock().unwrap(),
            vec!["init".to_string(), "tombstone".to_string()],
            "tombstone must follow the cancel-safe init checkpoint in journal order"
        );

        // Subsequent launch succeeds with full budget and active capacity restored.
        access.init_release.notify_one();
        let next = runtime
            .begin_launch("root", builtin_profile("delegate"), 2, false)
            .await
            .expect(
                "spawn budget and concurrency slot must be reusable after cancelled begin_launch",
            );
        assert_eq!(next.state(), AgentState::Starting);
    }

    #[tokio::test]
    async fn complete_turn_with_usage_does_not_wake_waiter_before_notify_check() {
        use std::sync::atomic::{AtomicBool, Ordering};

        use async_trait::async_trait;
        use pi_contract::{
            CustomEntryInput, IsolatedSessionId, ModelsContextAccess, PluginContextEpoch,
            PluginContextResult, PluginContextScope, SessionContextAccess, UiContextAccess,
        };
        use tokio::sync::Notify;

        #[derive(Default)]
        struct DelayedUsageAccess {
            usage_entered: Arc<Notify>,
            usage_release: Arc<Notify>,
            usage_recorded: Arc<Mutex<Vec<Usage>>>,
            sent_messages: Arc<Mutex<Vec<CustomMessageInput>>>,
        }

        impl ModelsContextAccess for DelayedUsageAccess {}
        impl UiContextAccess for DelayedUsageAccess {}

        #[async_trait]
        impl SessionContextAccess for DelayedUsageAccess {
            fn session_id(&self) -> PluginContextResult<String> {
                Ok("root".to_string())
            }

            fn session_snapshot(&self) -> PluginContextResult<SessionSnapshot> {
                Ok(SessionSnapshot::new(
                    "root".to_string(),
                    PathBuf::new(),
                    None,
                    None,
                    None,
                    Vec::new(),
                    Vec::new(),
                    std::collections::BTreeMap::new(),
                    raw_json(&json!({"id":"root","version":4})),
                ))
            }

            async fn append_entries(
                &self,
                _entries: Vec<CustomEntryInput>,
            ) -> PluginContextResult<Vec<String>> {
                Ok(vec!["checkpoint".to_string()])
            }

            async fn launch_isolated_session(
                &self,
                _scope: PluginContextScope,
                _request: IsolatedSessionRequest,
                _stops: Vec<pi_core::AbortSignal>,
            ) -> PluginContextResult<IsolatedSessionId> {
                Ok(IsolatedSessionId::new("isolated-child-1"))
            }

            async fn record_usage(
                &self,
                usage: Usage,
                _details: Option<Arc<serde_json::value::RawValue>>,
            ) -> PluginContextResult<()> {
                self.usage_entered.notify_one();
                self.usage_release.notified().await;
                self.usage_recorded.lock().unwrap().push(usage);
                Ok(())
            }

            async fn send_message(
                &self,
                message: CustomMessageInput,
                _options: SendMessageOptions,
                _stop: Option<pi_core::AbortSignal>,
            ) -> PluginContextResult<()> {
                self.sent_messages.lock().unwrap().push(message);
                Ok(())
            }
        }

        let access = Arc::new(DelayedUsageAccess::default());
        let epoch = PluginContextEpoch::new(access.clone());
        let session = epoch.context().session;
        let runtime = SubagentRuntime::default();
        runtime.bind_session("root".to_string(), session.clone());

        let ticket = runtime
            .begin_launch("root", builtin_profile("delegate"), 2, false)
            .await
            .unwrap();
        let agent_id = ticket.id().to_string();
        let handle = session
            .launch_isolated_session(IsolatedSessionRequest::new(CustomMessageContent::Text(
                "work".into(),
            )))
            .await
            .unwrap();
        let turn = runtime
            .attach_handle("root", &agent_id, handle)
            .await
            .unwrap();
        let turn_id = turn.id().as_str().to_string();

        // Simulate an active `wait_agent` caller holding `WaitRegistration`.
        let waiter_done = Arc::new(AtomicBool::new(false));
        let waiter_ready = Arc::new(Notify::new());
        let waiter_task = {
            let runtime = runtime.clone();
            let agent_id = agent_id.clone();
            let waiter_done = Arc::clone(&waiter_done);
            let waiter_ready = Arc::clone(&waiter_ready);
            tokio::spawn(async move {
                let _registration = runtime.register_wait("root").unwrap();
                let mut changed = runtime.subscribe();
                waiter_ready.notify_one();
                loop {
                    match runtime
                        .evaluate_wait("root", std::slice::from_ref(&agent_id), WaitMode::All)
                        .unwrap()
                    {
                        WaitEvaluation::Ready { .. } => {
                            waiter_done.store(true, Ordering::SeqCst);
                            return;
                        }
                        WaitEvaluation::Pending => {
                            changed.changed().await.unwrap();
                        }
                    }
                }
            })
        };
        waiter_ready.notified().await;

        let completion = TurnCompletion {
            outcome: Some(IsolatedSessionOutcome {
                session_id: "child-session".into(),
                messages: Vec::new(),
                stop: IsolatedSessionStop::Completed,
                usage: Usage {
                    input: 10,
                    output: 5,
                    total_tokens: 15,
                    ..Usage::default()
                },
            }),
            state: AgentState::Idle,
            suspend_reason: None,
            text: "finished".into(),
        };
        let complete_task = {
            let runtime = runtime.clone();
            let agent_id = agent_id.clone();
            tokio::spawn(async move {
                runtime
                    .complete_turn(&agent_id, &turn_id, Ok(completion))
                    .await;
            })
        };

        // Wait until `complete_turn` is suspended inside `record_usage(...).await`.
        access.usage_entered.notified().await;
        for _ in 0..16 {
            tokio::task::yield_now().await;
        }
        assert!(
            !waiter_done.load(Ordering::SeqCst),
            "wait_agent must not wake and drop WaitRegistration before record_usage and notify_parent_if_joined complete"
        );
        assert_eq!(runtime.lock().active_waits.get("root").copied(), Some(1));

        access.usage_release.notify_one();
        complete_task.await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), waiter_task)
            .await
            .expect("wait_agent must wake once complete_turn finishes")
            .unwrap();

        assert_eq!(access.usage_recorded.lock().unwrap().len(), 1);
        assert!(
            access.sent_messages.lock().unwrap().is_empty(),
            "complete_turn must not emit a duplicate agent_settled steering message when wait_agent was actively waiting"
        );
    }

    #[tokio::test]
    async fn dropping_follow_up_during_checkpoint_restores_state_and_frees_concurrency_slot() {
        use std::sync::atomic::{AtomicBool, Ordering};

        use async_trait::async_trait;
        use pi_contract::{
            CustomEntryInput, IsolatedSessionId, ModelsContextAccess, PluginContextEpoch,
            PluginContextResult, PluginContextScope, SessionContextAccess, UiContextAccess,
        };
        use tokio::sync::Notify;

        #[derive(Default)]
        struct DelayedFollowUpAccess {
            pause_next_checkpoint: Arc<AtomicBool>,
            checkpoint_entered: Arc<Notify>,
            checkpoint_release: Arc<Notify>,
        }

        impl ModelsContextAccess for DelayedFollowUpAccess {}
        impl UiContextAccess for DelayedFollowUpAccess {}

        #[async_trait]
        impl SessionContextAccess for DelayedFollowUpAccess {
            fn session_id(&self) -> PluginContextResult<String> {
                Ok("root".to_string())
            }

            fn session_snapshot(&self) -> PluginContextResult<SessionSnapshot> {
                Ok(SessionSnapshot::new(
                    "root".to_string(),
                    PathBuf::new(),
                    None,
                    None,
                    None,
                    Vec::new(),
                    Vec::new(),
                    std::collections::BTreeMap::new(),
                    raw_json(&json!({"id":"root","version":4})),
                ))
            }

            async fn append_entries(
                &self,
                _entries: Vec<CustomEntryInput>,
            ) -> PluginContextResult<Vec<String>> {
                if self.pause_next_checkpoint.swap(false, Ordering::AcqRel) {
                    self.checkpoint_entered.notify_one();
                    self.checkpoint_release.notified().await;
                }
                Ok(vec!["checkpoint".to_string()])
            }

            async fn launch_isolated_session(
                &self,
                _scope: PluginContextScope,
                _request: IsolatedSessionRequest,
                _stops: Vec<pi_core::AbortSignal>,
            ) -> PluginContextResult<IsolatedSessionId> {
                Ok(IsolatedSessionId::new("isolated-child-1"))
            }
        }

        let access = Arc::new(DelayedFollowUpAccess::default());
        let epoch = PluginContextEpoch::new(access.clone());
        let session = epoch.context().session;
        let runtime = SubagentRuntime::with_limits(RuntimeLimits {
            max_depth: 2,
            max_spawns_per_root: 2,
            max_active_agents: 1,
        });
        runtime.bind_session("root".to_string(), session.clone());

        let ticket = runtime
            .begin_launch("root", builtin_profile("delegate"), 2, false)
            .await
            .unwrap();
        let agent_id = ticket.id().to_string();
        let handle = session
            .launch_isolated_session(IsolatedSessionRequest::new(CustomMessageContent::Text(
                "initial work".into(),
            )))
            .await
            .unwrap();
        let turn = runtime
            .attach_handle("root", &agent_id, handle)
            .await
            .unwrap();
        runtime
            .complete_turn(
                &agent_id,
                turn.id().as_str(),
                Ok(TurnCompletion {
                    outcome: None,
                    state: AgentState::Idle,
                    suspend_reason: None,
                    text: "done".into(),
                }),
            )
            .await;
        assert_eq!(
            runtime.lock().agents.get(&agent_id).unwrap().state,
            AgentState::Idle
        );
        assert_eq!(active_agents_for_root(&runtime.lock(), "root"), 0);

        // Pause `follow_up`'s admission checkpoint after `AgentState::Starting` is reserved.
        access.pause_next_checkpoint.store(true, Ordering::Release);
        let mut changed = runtime.subscribe();
        {
            let mut follow_up = Box::pin(runtime.follow_up("root", &agent_id, "next task".into()));
            tokio::select! {
                _ = &mut follow_up => panic!("follow_up must pause while admission checkpoint is blocked"),
                () = access.checkpoint_entered.notified() => {}
            }
            assert_eq!(
                runtime.lock().agents.get(&agent_id).unwrap().state,
                AgentState::Starting
            );
            assert_eq!(active_agents_for_root(&runtime.lock(), "root"), 1);
            // Acknowledge any earlier change notifications before testing drop wake.
            let _ = changed.borrow_and_update();
            drop(follow_up);
        }

        assert_eq!(
            runtime.lock().agents.get(&agent_id).unwrap().state,
            AgentState::Idle,
            "dropping follow_up mid-checkpoint must restore previous settled state"
        );
        assert_eq!(
            active_agents_for_root(&runtime.lock(), "root"),
            0,
            "dropping follow_up mid-checkpoint must free the active concurrency slot"
        );
        assert!(
            changed.has_changed().unwrap(),
            "dropping follow_up mid-checkpoint must wake runtime waiters"
        );

        access.checkpoint_release.notify_one();

        // A new launch immediately takes the freed concurrency slot as Starting (not Queued).
        let next = runtime
            .begin_launch("root", builtin_profile("delegate"), 2, false)
            .await
            .unwrap();
        assert_eq!(next.state(), AgentState::Starting);
    }

    #[tokio::test]
    async fn close_owner_and_drain_monitors_allows_aborted_turn_to_record_usage() {
        use async_trait::async_trait;
        use pi_contract::{
            CustomEntryInput, IsolatedSessionId, IsolatedSessionTurnId, ModelsContextAccess,
            PluginContextEpoch, PluginContextResult, PluginContextScope, SessionContextAccess,
            UiContextAccess,
        };
        use tokio::sync::Notify;

        #[derive(Default)]
        struct ShutdownUsageAccess {
            aborted: Arc<Notify>,
            usage_recorded: Arc<Mutex<Vec<Usage>>>,
            sent_messages: Arc<Mutex<Vec<CustomMessageInput>>>,
        }

        impl ModelsContextAccess for ShutdownUsageAccess {}
        impl UiContextAccess for ShutdownUsageAccess {}

        #[async_trait]
        impl SessionContextAccess for ShutdownUsageAccess {
            fn session_id(&self) -> PluginContextResult<String> {
                Ok("root".to_string())
            }

            fn session_snapshot(&self) -> PluginContextResult<SessionSnapshot> {
                Ok(SessionSnapshot::new(
                    "root".to_string(),
                    PathBuf::new(),
                    None,
                    None,
                    None,
                    Vec::new(),
                    Vec::new(),
                    std::collections::BTreeMap::new(),
                    raw_json(&json!({"id":"root","version":4})),
                ))
            }

            async fn append_entries(
                &self,
                _entries: Vec<CustomEntryInput>,
            ) -> PluginContextResult<Vec<String>> {
                // Simulate disk write yield so close_owner races with complete_turn.
                tokio::task::yield_now().await;
                Ok(vec!["checkpoint".to_string()])
            }

            async fn launch_isolated_session(
                &self,
                _scope: PluginContextScope,
                _request: IsolatedSessionRequest,
                _stops: Vec<pi_core::AbortSignal>,
            ) -> PluginContextResult<IsolatedSessionId> {
                Ok(IsolatedSessionId::new("isolated-child-shutdown"))
            }

            async fn wait_for_isolated_session_turn(
                &self,
                _scope: PluginContextScope,
                _id: IsolatedSessionId,
                _turn_id: IsolatedSessionTurnId,
            ) -> PluginContextResult<IsolatedSessionOutcome> {
                self.aborted.notified().await;
                Ok(IsolatedSessionOutcome {
                    session_id: "child-session".into(),
                    messages: Vec::new(),
                    stop: IsolatedSessionStop::Aborted,
                    usage: Usage {
                        input: 3,
                        output: 200,
                        cache_read: 1_000,
                        cache_write: 4_000,
                        total_tokens: 5_203,
                        ..Usage::default()
                    },
                })
            }

            fn abort_isolated_session_turn(
                &self,
                _scope: PluginContextScope,
                _id: IsolatedSessionId,
                _turn_id: IsolatedSessionTurnId,
            ) -> PluginContextResult<()> {
                self.aborted.notify_one();
                Ok(())
            }

            async fn record_usage(
                &self,
                usage: Usage,
                _details: Option<Arc<serde_json::value::RawValue>>,
            ) -> PluginContextResult<()> {
                tokio::task::yield_now().await;
                self.usage_recorded.lock().unwrap().push(usage);
                Ok(())
            }

            async fn send_message(
                &self,
                message: CustomMessageInput,
                _options: SendMessageOptions,
                _stop: Option<pi_core::AbortSignal>,
            ) -> PluginContextResult<()> {
                self.sent_messages.lock().unwrap().push(message);
                Ok(())
            }
        }

        let access = Arc::new(ShutdownUsageAccess::default());
        let epoch = PluginContextEpoch::new(access.clone());
        let session = epoch.context().session;
        let runtime = SubagentRuntime::default();
        runtime.bind_session("root".to_string(), session.clone());

        let ticket = runtime
            .begin_launch("root", builtin_profile("delegate"), 2, false)
            .await
            .unwrap();
        let agent_id = ticket.id().to_string();
        let handle = session
            .launch_isolated_session(IsolatedSessionRequest::new(CustomMessageContent::Text(
                "work".into(),
            )))
            .await
            .unwrap();
        let turn = runtime
            .attach_handle("root", &agent_id, handle)
            .await
            .unwrap();
        let tracked = runtime.own_admission(
            "root".to_string(),
            agent_id.clone(),
            None,
            None,
            async move { Ok(((), Some(turn))) },
        );
        tracked.await.unwrap().unwrap();
        tokio::task::yield_now().await;

        runtime.close_owner("root");
        runtime.drain_monitors("root").await;
        runtime.forget_session("root");

        let recorded = access.usage_recorded.lock().unwrap();
        assert_eq!(
            recorded.len(),
            1,
            "graceful shutdown must allow aborted turn monitor to finish record_usage"
        );
        assert_eq!(recorded[0].total_tokens, 5_203);
        assert!(
            access.sent_messages.lock().unwrap().is_empty(),
            "shutdown must not emit a joined completion message to a closing parent"
        );
    }

    #[tokio::test]
    async fn parent_abort_suppresses_raced_completion_and_send_message_and_keeps_owner_reusable() {
        use std::sync::atomic::{AtomicBool, Ordering};

        use async_trait::async_trait;
        use pi_contract::{
            CustomEntryInput, CustomEntryReceipt, IsolatedSessionId, IsolatedSessionTurnId,
            ModelsContextAccess, PluginContextEpoch, PluginContextResult, PluginContextScope,
            SessionContextAccess, UiContextAccess,
        };
        use pi_core::AbortHandle;
        use tokio::sync::Notify;

        #[derive(Default)]
        struct AbortRaceAccess {
            usage_entered: Arc<Notify>,
            usage_release: Arc<Notify>,
            block_usage: Arc<AtomicBool>,
            usage_recorded: Arc<Mutex<Vec<Usage>>>,
            sent_messages: Arc<Mutex<Vec<CustomMessageInput>>>,
            stop: Mutex<Option<AbortSignal>>,
            aborted_turns: Arc<Mutex<Vec<String>>>,
        }

        impl ModelsContextAccess for AbortRaceAccess {}
        impl UiContextAccess for AbortRaceAccess {}

        #[async_trait]
        impl SessionContextAccess for AbortRaceAccess {
            fn stop_signal(&self) -> Option<AbortSignal> {
                self.stop.lock().unwrap().clone()
            }

            fn session_id(&self) -> PluginContextResult<String> {
                Ok("root".to_string())
            }

            fn session_snapshot(&self) -> PluginContextResult<SessionSnapshot> {
                Ok(SessionSnapshot::new(
                    "root".to_string(),
                    PathBuf::new(),
                    None,
                    None,
                    None,
                    Vec::new(),
                    Vec::new(),
                    std::collections::BTreeMap::new(),
                    raw_json(&json!({"id":"root","version":4})),
                ))
            }

            async fn append_entries(
                &self,
                _entries: Vec<CustomEntryInput>,
            ) -> PluginContextResult<Vec<String>> {
                Ok(vec!["checkpoint".to_string()])
            }

            async fn append_entry_with_receipt(
                &self,
                _entry: CustomEntryInput,
            ) -> PluginContextResult<CustomEntryReceipt> {
                Ok(CustomEntryReceipt {
                    id: "evt-1".to_string(),
                    sequence: 1,
                    timestamp_ms: 1,
                })
            }

            async fn launch_isolated_session(
                &self,
                _scope: PluginContextScope,
                _request: IsolatedSessionRequest,
                _stops: Vec<pi_core::AbortSignal>,
            ) -> PluginContextResult<IsolatedSessionId> {
                Ok(IsolatedSessionId::new(format!(
                    "isolated-{}",
                    Uuid::now_v7()
                )))
            }

            async fn wait_for_isolated_session_turn(
                &self,
                _scope: PluginContextScope,
                _id: IsolatedSessionId,
                _turn_id: IsolatedSessionTurnId,
            ) -> PluginContextResult<IsolatedSessionOutcome> {
                Ok(IsolatedSessionOutcome {
                    session_id: "child-session".into(),
                    messages: Vec::new(),
                    stop: IsolatedSessionStop::Completed,
                    usage: Usage {
                        input: 5,
                        output: 25,
                        total_tokens: 30,
                        ..Usage::default()
                    },
                })
            }

            fn abort_isolated_session_turn(
                &self,
                _scope: PluginContextScope,
                _id: IsolatedSessionId,
                turn_id: IsolatedSessionTurnId,
            ) -> PluginContextResult<()> {
                self.aborted_turns
                    .lock()
                    .unwrap()
                    .push(turn_id.as_str().to_string());
                Ok(())
            }

            async fn record_usage(
                &self,
                usage: Usage,
                _details: Option<Arc<serde_json::value::RawValue>>,
            ) -> PluginContextResult<()> {
                if self.block_usage.load(Ordering::SeqCst) {
                    self.usage_entered.notify_one();
                    self.usage_release.notified().await;
                }
                self.usage_recorded.lock().unwrap().push(usage);
                Ok(())
            }

            async fn send_message(
                &self,
                message: CustomMessageInput,
                _options: SendMessageOptions,
                _stop: Option<pi_core::AbortSignal>,
            ) -> PluginContextResult<()> {
                self.sent_messages.lock().unwrap().push(message);
                Ok(())
            }
        }

        let access = Arc::new(AbortRaceAccess {
            block_usage: Arc::new(AtomicBool::new(true)),
            ..AbortRaceAccess::default()
        });
        let epoch = PluginContextEpoch::new(access.clone());
        let session = epoch.context().session;
        let runtime = SubagentRuntime::default();
        runtime.bind_session("root".to_string(), session.clone());

        let (run_abort, run_signal) = AbortHandle::new();
        *access.stop.lock().unwrap() = Some(run_signal);

        let ticket = runtime
            .begin_launch("root", builtin_profile("delegate"), 2, false)
            .await
            .unwrap();
        let agent_id = ticket.id().to_string();
        let handle = session
            .launch_isolated_session(IsolatedSessionRequest::new(CustomMessageContent::Text(
                "work".into(),
            )))
            .await
            .unwrap();
        let turn = runtime
            .attach_handle("root", &agent_id, handle)
            .await
            .unwrap();
        runtime
            .bind_child(&agent_id, "child-session")
            .await
            .unwrap();
        let turn_id = turn.id().as_str().to_string();

        // Simulate a child that finished with `Completed` right before the parent aborted
        // while `complete_turn` is mid-way through `record_usage`.
        let complete_task = tokio::spawn({
            let runtime = runtime.clone();
            let agent_id = agent_id.clone();
            async move {
                runtime
                    .complete_turn(
                        &agent_id,
                        &turn_id,
                        Ok(TurnCompletion {
                            outcome: Some(IsolatedSessionOutcome {
                                session_id: "child-session".into(),
                                messages: Vec::new(),
                                stop: IsolatedSessionStop::Completed,
                                usage: Usage {
                                    input: 5,
                                    output: 25,
                                    total_tokens: 30,
                                    ..Usage::default()
                                },
                            }),
                            state: AgentState::Idle,
                            suspend_reason: None,
                            text: "raced answer".into(),
                        }),
                    )
                    .await;
            }
        });

        access.usage_entered.notified().await;
        // Parent aborts synchronously before `complete_turn` reaches `notify_parent_if_joined`.
        run_abort.abort();

        // Child attempting `send_message(target: "parent")` while parent is aborted must fail
        // without injecting an `agent_message`.
        let send_err = runtime
            .send_message("child-session", "parent", "late child update".into())
            .await
            .unwrap_err();
        assert!(send_err.contains("aborted"), "{send_err}");

        access.usage_release.notify_one();
        complete_task.await.unwrap();

        assert_eq!(access.usage_recorded.lock().unwrap().len(), 1);
        assert!(
            access.sent_messages.lock().unwrap().is_empty(),
            "raced child completion must not emit agent_settled after parent abort"
        );

        // Drain parent abort and start a fresh parent run: subsequent child completions work normally.
        access.block_usage.store(false, Ordering::SeqCst);
        let (_next_abort, next_signal) = AbortHandle::new();
        *access.stop.lock().unwrap() = Some(next_signal);

        let next_ticket = runtime
            .begin_launch("root", builtin_profile("delegate"), 2, false)
            .await
            .unwrap();
        let next_id = next_ticket.id().to_string();
        let next_handle = session
            .launch_isolated_session(IsolatedSessionRequest::new(CustomMessageContent::Text(
                "fresh work".into(),
            )))
            .await
            .unwrap();
        let next_turn = runtime
            .attach_handle("root", &next_id, next_handle)
            .await
            .unwrap();
        runtime
            .complete_turn(
                &next_id,
                next_turn.id().as_str(),
                Ok(TurnCompletion {
                    outcome: Some(IsolatedSessionOutcome {
                        session_id: "child-session-2".into(),
                        messages: Vec::new(),
                        stop: IsolatedSessionStop::Completed,
                        usage: Usage::default(),
                    }),
                    state: AgentState::Idle,
                    suspend_reason: None,
                    text: "fresh report".into(),
                }),
            )
            .await;

        let sent = access.sent_messages.lock().unwrap();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].custom_type, "agent_settled");
    }
}
