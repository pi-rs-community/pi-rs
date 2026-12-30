use super::*;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PersistedAgent {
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
    pub(crate) pending_request: Option<IsolatedSessionRequest>,
    pub(crate) detached: bool,
    pub(crate) state: AgentState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) suspend_reason: Option<SuspendReason>,
    pub(crate) current_turn_id: Option<String>,
    pub(crate) last_report: Option<AgentTaskReport>,
    pub(crate) usage: Usage,
    pub(crate) warnings: Vec<String>,
    pub(crate) submission_seq: u64,
    pub(crate) created_at: u64,
    pub(crate) updated_at: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PersistedAgentPatch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) child_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) child_path: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) task: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) pending_request: Option<IsolatedSessionRequest>,
    pub(crate) state: AgentState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) suspend_reason: Option<SuspendReason>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) current_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) last_report: Option<AgentTaskReport>,
    #[serde(default, skip_serializing_if = "is_default_usage")]
    pub(crate) usage: Usage,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) warnings: Vec<String>,
    pub(crate) updated_at: u64,
}

pub(crate) fn is_default_usage(usage: &Usage) -> bool {
    *usage == Usage::default()
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LegacyAgentCheckpoint {
    pub(crate) version: u64,
    pub(crate) root_session_id: String,
    pub(crate) agent_id: String,
    pub(crate) agent: Option<PersistedAgent>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AgentCheckpointV2 {
    pub(crate) version: u64,
    pub(crate) root_session_id: String,
    pub(crate) agent_id: String,
    #[serde(flatten)]
    pub(crate) payload: CheckpointPayloadV2,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum CheckpointPayloadV2 {
    Init { agent: Box<PersistedAgent> },
    Update { patch: Box<PersistedAgentPatch> },
    Tombstone,
}

impl SubagentRuntime {
    pub(crate) async fn checkpoint_agent(&self, id: &str) -> Result<(), String> {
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

    pub(crate) async fn checkpoint_tombstone(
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

    pub(crate) async fn install_recovery_state(
        &self,
        root_session_id: &str,
    ) -> Result<bool, String> {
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

    pub(crate) async fn restore_root(&self, root_session_id: &str) {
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

    pub(crate) async fn reconcile_recovered_agent_usage(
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
}

pub(crate) fn snapshot_records(
    snapshot: &SessionSnapshot,
) -> Result<Vec<SharedSessionRecord>, String> {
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

pub(crate) fn add_usage(total: &mut Usage, usage: &Usage) {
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

pub(crate) fn usage_delta(after: &Usage, before: &Usage) -> Usage {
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

pub(crate) fn has_meaningful_usage(usage: &Usage) -> bool {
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

pub(crate) fn adjustment_matches_agent(
    details: Option<&serde_json::value::RawValue>,
    agent_id: &str,
) -> bool {
    let Some(raw) = details else {
        return false;
    };
    let Ok(value) = serde_json::from_str::<Value>(raw.get()) else {
        return false;
    };
    value.get("source").and_then(Value::as_str) == Some("agent")
        && value.get("agentId").and_then(Value::as_str) == Some(agent_id)
}

pub(crate) fn add_optional(left: Option<u64>, right: Option<u64>) -> Option<u64> {
    match (left, right) {
        (None, None) => None,
        (left, right) => Some(
            left.unwrap_or_default()
                .saturating_add(right.unwrap_or_default()),
        ),
    }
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

pub(crate) fn recovery_agents(snapshot: &SessionSnapshot) -> Result<Vec<PersistedAgent>, String> {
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

pub(crate) fn validate_checkpoint_envelope(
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

pub(crate) fn apply_agent_patch(agent: &mut PersistedAgent, patch: PersistedAgentPatch) {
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

pub(crate) fn reconcile_recovered_agents(agents: &mut [PersistedAgent]) {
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

pub(crate) fn valid_queued_request(agent: &PersistedAgent) -> bool {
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

pub(crate) fn reconcile_persisted_as_interrupted(agent: &mut PersistedAgent, summary: &str) {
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

pub(crate) fn reconcile_as_interrupted(agent: &mut AgentRecord, summary: &str) {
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

pub(crate) fn validate_recovered_agents(
    root: &str,
    agents: &[PersistedAgent],
) -> Result<(), String> {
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
