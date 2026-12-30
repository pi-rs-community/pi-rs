use super::*;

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

impl SubagentRuntime {
    pub(crate) fn publish_agent_activity(&self, id: &str) {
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

    pub(crate) fn abort_progress_monitor(&self, id: &str) {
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

    pub(crate) fn spawn_progress_observer(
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

    pub(crate) fn apply_progress_event(
        &self,
        agent_id: &str,
        event: IsolatedSessionProgressEvent,
    ) -> bool {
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
}

pub(crate) fn agent_activity_status(
    state: AgentState,
    report: Option<&AgentTaskReport>,
) -> ActivityStatus {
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

pub(crate) fn usage_total_tokens(usage: &Usage) -> u64 {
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

pub(crate) fn agent_view(agent: &AgentRecord) -> AgentView {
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

pub(crate) fn agent_activity_snapshot(agent: &AgentRecord) -> ActivitySnapshot {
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

pub(crate) fn live_step_from_progress(step: IsolatedToolProgressStep) -> LiveToolStep {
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

pub(crate) fn push_live_step(steps: &mut Vec<LiveToolStep>, step: LiveToolStep) {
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
