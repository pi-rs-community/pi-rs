use super::*;

pub(crate) struct RuntimeInner {
    pub(crate) limits: RuntimeLimits,
    pub(crate) checkpointing: bool,
    pub(crate) checkpoint_gate: tokio::sync::Mutex<()>,
    pub(crate) state: Mutex<RuntimeState>,
    pub(crate) changed: watch::Sender<u64>,
    pub(crate) monitors: Mutex<HashMap<String, (String, Arc<MonitorTask>)>>,
}

pub(crate) struct MonitorTask {
    pub(crate) task: tokio::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
    pub(crate) abort: tokio::task::AbortHandle,
    pub(crate) stop: Option<AbortSignal>,
    pub(crate) accounting: Arc<AtomicBool>,
}

impl Drop for MonitorTask {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

pub(crate) const SHUTDOWN_MONITOR_GRACE: Duration = Duration::from_secs(2);
pub(crate) const USAGE_COST_EPSILON: f64 = 1e-12;

impl MonitorTask {
    pub(crate) async fn drain_with_grace(&self, grace: Duration) {
        let mut task = self.task.lock().await;
        if let Some(handle) = task.as_mut()
            && tokio::time::timeout(grace, &mut *handle).await.is_err()
        {
            self.abort.abort();
            let _ = handle.await;
        }
        task.take();
    }

    pub(crate) async fn wait(&self) {
        let mut task = self.task.lock().await;
        if let Some(handle) = task.as_mut() {
            let _ = handle.await;
        }
        task.take();
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct RuntimeLimits {
    pub(crate) max_depth: usize,
    pub(crate) max_spawns_per_root: usize,
    pub(crate) max_active_agents: usize,
}

#[derive(Default)]
pub(crate) struct RuntimeState {
    pub(crate) sessions: HashMap<String, OwnerSession>,
    pub(crate) agents: HashMap<String, AgentRecord>,
    pub(crate) assignments: HashMap<String, String>,
    pub(crate) roots: HashMap<String, RootBudget>,
    pub(crate) observed_messages: HashMap<String, HashSet<String>>,
    pub(crate) active_waits: HashMap<String, usize>,
    pub(crate) recovering_roots: HashSet<String>,
    pub(crate) closing_owners: HashSet<String>,
    pub(crate) next_submission_seq: u64,
}

#[derive(Clone)]
pub(crate) struct OwnerSession {
    pub(crate) session: SessionContext,
    pub(crate) path: Option<PathBuf>,
}

#[derive(Default)]
pub(crate) struct RootBudget {
    pub(crate) spawns: usize,
}

pub(crate) struct AgentRecord {
    pub(crate) id: String,
    pub(crate) parent_session_id: String,
    pub(crate) parent_agent_id: Option<String>,
    pub(crate) root_session_id: String,
    pub(crate) child_session_id: Option<String>,
    pub(crate) child_path: Option<PathBuf>,
    pub(crate) depth: usize,
    pub(crate) max_depth: usize,
    pub(crate) profile: SubagentProfile,
    pub(crate) task: Option<String>,
    pub(crate) init_checkpointed: bool,
    pub(crate) task_checkpointed: bool,
    pub(crate) pending_request: Option<IsolatedSessionRequest>,
    pub(crate) detached: bool,
    pub(crate) handle: Option<IsolatedSessionHandle>,
    pub(crate) current_turn: Option<IsolatedSessionTurnHandle>,
    pub(crate) state: AgentState,
    pub(crate) suspend_reason: Option<SuspendReason>,
    pub(crate) last_report: Option<AgentTaskReport>,
    pub(crate) usage: Usage,
    pub(crate) warnings: Vec<String>,
    pub(crate) submission_seq: u64,
    pub(crate) owner_stop: Option<AbortSignal>,
    pub(crate) recovery_stop: Option<AbortSignal>,
    pub(crate) launch_abort: AbortHandle,
    pub(crate) submission_gate: Arc<tokio::sync::Mutex<()>>,
    pub(crate) created_at: u64,
    pub(crate) updated_at: u64,
    pub(crate) spawn_tool_call_id: Option<ToolCallId>,
    pub(crate) live: AgentLiveProgress,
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
    pub(crate) fn is_active(self) -> bool {
        matches!(
            self,
            Self::Starting | Self::Running | Self::Suspending | Self::Interrupting
        )
    }

    pub(crate) fn is_settled(self) -> bool {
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
    pub(crate) usage: Usage,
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
    pub(crate) id: String,
    pub(crate) depth: usize,
    pub(crate) state: AgentState,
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
    pub(crate) runtime: WeakSubagentRuntime,
    pub(crate) session_id: String,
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

impl SubagentRuntime {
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

    pub(crate) fn ensure_root_session_available(&self, owner: &str) -> Result<(), String> {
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
}

pub(crate) fn owner_stop_signal(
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

pub(crate) fn launch_stops(agent: &AgentRecord) -> Vec<AbortSignal> {
    agent
        .owner_stop
        .iter()
        .chain(agent.recovery_stop.iter())
        .cloned()
        .chain([agent.launch_abort.signal()])
        .collect()
}

pub(crate) async fn wait_for_stop(stops: &[AbortSignal]) {
    let _ = futures::future::select_all(stops.iter().map(|stop| Box::pin(stop.wait()))).await;
}

pub(crate) fn is_agent_owner_aborted(state: &RuntimeState, agent: &AgentRecord) -> bool {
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

pub(crate) fn mark_agent_interrupted(agent: &mut AgentRecord, summary: &str) {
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

pub(crate) fn owned_agent<'a>(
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

pub(crate) fn owned_agent_mut<'a>(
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

pub(crate) fn is_descendant(
    state: &RuntimeState,
    candidate: &AgentRecord,
    ancestor_id: &str,
) -> bool {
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

pub(crate) fn snapshot(agent: &AgentRecord) -> AgentSnapshot {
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

pub(crate) fn final_text(messages: &[pi_core::Message]) -> String {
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

pub(crate) fn task_outcome(state: AgentState) -> TaskOutcome {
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

pub(crate) fn task_outcome_name(outcome: TaskOutcome) -> &'static str {
    match outcome {
        TaskOutcome::Succeeded => "succeeded",
        TaskOutcome::Suspended => "suspended",
        TaskOutcome::Failed => "failed",
        TaskOutcome::Interrupted => "interrupted",
        TaskOutcome::TimedOut => "timed_out",
    }
}

pub(crate) fn active_agents_for_root(state: &RuntimeState, root: &str) -> usize {
    state
        .agents
        .values()
        .filter(|agent| agent.root_session_id == root && agent.state.is_active())
        .count()
}

pub(crate) fn bounded_task_summary(value: &str) -> (String, bool) {
    if value.len() <= MAX_TASK_REPORT_BYTES {
        return (value.to_string(), false);
    }
    let mut end = MAX_TASK_REPORT_BYTES.saturating_sub('…'.len_utf8());
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    (format!("{}…", &value[..end]), true)
}
