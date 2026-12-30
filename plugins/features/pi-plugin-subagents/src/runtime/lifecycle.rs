use super::*;

impl SubagentRuntime {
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

    pub(crate) fn cancel_launch_sync(&self, id: &str) -> Option<(SessionContext, String, String)> {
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

    pub(crate) async fn monitor_turn(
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

    pub(crate) async fn launch_agent(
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

    pub(crate) fn start_registered_monitor(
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

    pub(crate) fn register_monitor(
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

    pub(crate) async fn wait_for_admission(&self, id: &str, stops: &[AbortSignal]) -> bool {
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
    pub(crate) fn own_admission<T: Send + 'static>(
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

    pub(crate) fn is_agent_aborted(&self, id: &str) -> bool {
        let state = self.lock();
        state.agents.get(id).is_some_and(|agent| {
            is_agent_owner_aborted(&state, agent) || agent.state == AgentState::Interrupting
        })
    }

    pub(crate) async fn interrupt_launch(&self, id: &str, summary: &str) {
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

    pub(crate) async fn fail_launch(&self, id: &str, error: String) {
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
}
