use super::*;

impl SubagentRuntime {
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

    pub(crate) async fn follow_up_until_stop(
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

    pub(crate) async fn lock_turn_submission(
        &self,
        owner: &str,
        id: &str,
    ) -> Result<tokio::sync::OwnedMutexGuard<()>, String> {
        let gate = Arc::clone(&owned_agent(&self.lock(), owner, id)?.submission_gate);
        Ok(gate.lock_owned().await)
    }

    pub(crate) async fn wait_until_old_turn_settles(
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

    pub(crate) async fn wait_for_recovered_handle(
        &self,
        owner: &str,
        id: &str,
    ) -> Result<(), String> {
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

    pub(crate) async fn send_to_parent(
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

    pub(crate) async fn complete_turn(
        &self,
        id: &str,
        turn_id: &str,
        result: Result<TurnCompletion, String>,
    ) {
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

    pub(crate) async fn notify_parent_if_joined(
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

pub(crate) struct TurnNotification {
    pub(crate) report: AgentTaskReport,
    pub(crate) stop: Option<AbortSignal>,
}

impl TurnNotification {
    pub(crate) fn from_agent(agent: &AgentRecord) -> Option<Self> {
        Some(Self {
            report: agent.last_report.clone()?,
            stop: agent.owner_stop.clone(),
        })
    }
}

pub(crate) struct TurnReservation {
    pub(crate) runtime: SubagentRuntime,
    pub(crate) owner: String,
    pub(crate) id: String,
    pub(crate) previous: Option<AgentState>,
}

impl TurnReservation {
    pub(crate) fn disarm(&mut self) {
        self.previous = None;
    }

    pub(crate) fn restore(&mut self) -> bool {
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

pub(crate) struct TurnCompletion {
    pub(crate) outcome: Option<IsolatedSessionOutcome>,
    pub(crate) state: AgentState,
    pub(crate) suspend_reason: Option<SuspendReason>,
    pub(crate) text: String,
}

pub(crate) async fn wait_for_turn(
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

pub(crate) async fn persist_message_event(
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
