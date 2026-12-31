use std::collections::HashMap;
use std::future::{Future, poll_fn};
use std::sync::{Arc, Mutex, Weak};
use std::time::Instant;

use pi_agent::{AgentLoopStop, AgentStateSnapshot};
use pi_core::{
    AbortHandle, AbortSignal, AgentEvent, ContentBlock, CustomMessageContent, CustomMessageInput,
    Message, StreamEvent, SuspendHandle, SuspendReason, SuspendSignal, ToolCallId, Usage,
    UsageCost, UserMessage,
};
use pi_plugin::{
    IsolatedFollowUpReceipt, IsolatedMessageDelivery, IsolatedMessageReceipt, IsolatedSessionId,
    IsolatedSessionOutcome, IsolatedSessionProgressEvent, IsolatedSessionProgressSnapshot,
    IsolatedSessionProgressSubscription, IsolatedSessionStop, IsolatedSessionTurnId,
    IsolatedToolProgressStatus, IsolatedToolProgressStep,
};
use tokio::sync::{broadcast::error::RecvError, mpsc, watch};

use super::WeakSession;
use crate::runtime::SessionSubmission;
use crate::{
    AgentSessionEvent, AgentSessionSnapshot, AgentSessionSubscription, QueueKind, Session,
    SessionError, aggregate_document_usage, current_session_context_tokens, now_ms,
};

type IsolatedResult = Result<IsolatedSessionOutcome, String>;
type TurnWaiter = watch::Receiver<Option<IsolatedResult>>;

struct TurnAdmission {
    abort_epoch: u64,
    stops: Vec<AbortSignal>,
}

/// A read-only view of one live isolated session.
///
/// Product frontends can use this to project a child agent's semantic event
/// stream without promoting the child to a frontend-owned [`Session`].
#[derive(Clone)]
pub struct IsolatedSessionObservation {
    id: IsolatedSessionId,
    session: Session,
}

/// Product-facing usage snapshot for one managed isolated session.
#[derive(Debug, Clone, PartialEq)]
pub struct IsolatedSessionUsageSnapshot {
    pub usage: Usage,
    pub context_tokens: Option<u64>,
    pub model_context_window: Option<u64>,
}

impl IsolatedSessionObservation {
    pub fn isolated_id(&self) -> &IsolatedSessionId {
        &self.id
    }

    pub fn session_id(&self) -> String {
        self.session.id()
    }

    pub fn env(&self) -> pi_core::Environment {
        self.session.current().runtime().env().clone()
    }

    pub fn snapshot(&self) -> AgentSessionSnapshot {
        self.session.current().snapshot()
    }

    /// Reads durable provenance and transcript data without granting child control.
    /// Unsaved children are read from their in-memory log.
    pub fn document(&self) -> Result<crate::SessionDocument, SessionError> {
        self.session.current().store().load().map_err(Into::into)
    }

    pub fn subscribe(&self) -> AgentSessionSubscription {
        self.session.current().subscribe()
    }

    /// Returns billed and current-context usage without exposing control over
    /// the managed child session.
    pub fn usage_snapshot(&self) -> Option<IsolatedSessionUsageSnapshot> {
        let session = self.session.current();
        let document = session.store().shared_document().ok()?;
        let context_tokens = session.store().context().ok().and_then(|context| {
            let branch = session.store().branch_entries().ok()?;
            current_session_context_tokens(&branch, &context.messages)
                .ok()
                .flatten()
                .map(|usage| usage.tokens)
        });
        Some(IsolatedSessionUsageSnapshot {
            usage: aggregate_document_usage(&document),
            context_tokens,
            model_context_window: session.active_context_window(),
        })
    }

    /// Observes an isolated child owned by this observed session.
    pub fn observe_isolated_session(&self, id: &IsolatedSessionId) -> Result<Self, String> {
        self.session
            .children()
            .observe(id)
            .map_err(|error| error.to_string())
    }
}

pub(crate) struct IsolatedSessionRegistry {
    sessions: Mutex<HashMap<IsolatedSessionId, Arc<IsolatedSessionRun>>>,
}

struct IsolatedSessionRun {
    owner_registration_id: String,
    session: Session,
    turns: Mutex<IsolatedTurnState>,
}

#[derive(Default)]
struct IsolatedTurnState {
    active: Option<IsolatedSessionTurnId>,
    turns: HashMap<IsolatedSessionTurnId, Arc<IsolatedTurnRun>>,
    mailbox: Vec<Message>,
}

struct IsolatedTurnRun {
    result: watch::Receiver<Option<IsolatedResult>>,
    abort: AbortHandle,
    suspend: SuspendHandle,
    task: tokio::sync::Mutex<Option<OwnedTask<()>>>,
}

enum IsolatedTurnInput {
    Messages(Vec<Message>),
    ContinueSuspended,
}

/// Dropping a Tokio JoinHandle detaches it. Managed turn tasks instead cancel
/// on drop; normal shutdown joins them before releasing ownership.
struct OwnedTask<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for OwnedTask<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct TerminalResult(watch::Sender<Option<IsolatedResult>>);

impl Drop for TerminalResult {
    fn drop(&mut self) {
        if self.0.borrow().is_none() {
            self.0.send_replace(Some(Err(
                "isolated session turn was cancelled before publishing its outcome".to_string(),
            )));
        }
    }
}

impl IsolatedSessionRun {
    fn suspend_active(&self, reason: SuspendReason) {
        let turn = {
            let state = self
                .turns
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state
                .active
                .as_ref()
                .and_then(|id| state.turns.get(id))
                .cloned()
        };
        if let Some(turn) = turn {
            turn.suspend.suspend(reason.clone());
            let _ = self.session.suspend(reason);
        }
    }

    fn abort_active_local(&self) -> Option<TurnWaiter> {
        let state = self
            .turns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Even an idle child owns pending descendant work.
        self.session.slot.abort();
        state
            .active
            .as_ref()
            .and_then(|id| state.turns.get(id))
            .map(|turn| {
                turn.abort.abort();
                turn.result.clone()
            })
    }

    fn turn(&self, id: &IsolatedSessionTurnId) -> Result<Arc<IsolatedTurnRun>, String> {
        self.turns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .turns
            .get(id)
            .cloned()
            .ok_or_else(|| format!("unknown isolated session turn: {}", id.as_str()))
    }

    async fn drain(&self) {
        let turns = self
            .turns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .turns
            .values()
            .cloned()
            .collect::<Vec<_>>();
        self.session.abort();
        for turn in &turns {
            turn.abort.abort();
        }
        for turn in turns {
            let mut task = turn.task.lock().await;
            if let Some(task) = task.as_mut() {
                let _ = (&mut task.0).await;
            }
            task.take();
        }
    }
}

/// Until launch returns its control handle, the launch future owns
/// cancellation. Dropping launch cannot leave an undiscoverable running child.
struct LaunchGuard(Option<AbortHandle>);

impl Drop for LaunchGuard {
    fn drop(&mut self) {
        if let Some(handle) = &self.0 {
            handle.abort();
        }
    }
}

pub(crate) struct PendingIsolatedLaunch {
    id: IsolatedSessionId,
    admitted: watch::Receiver<bool>,
    readiness: watch::Receiver<Option<IsolatedResult>>,
    launch_guard: LaunchGuard,
}

impl PendingIsolatedLaunch {
    pub(crate) async fn wait_until_live(mut self) -> IsolatedSessionId {
        wait_until_turn_admitted(&mut self.admitted, &mut self.readiness).await;
        self.launch_guard.0.take();
        self.id
    }
}

impl Default for IsolatedSessionRegistry {
    fn default() -> Self {
        Self {
            sessions: Mutex::new(HashMap::new()),
        }
    }
}

impl IsolatedSessionRegistry {
    pub(crate) fn begin_launch(
        &self,
        owner_registration_id: String,
        session: Session,
        input: CustomMessageContent,
        stops: Vec<AbortSignal>,
    ) -> Result<PendingIsolatedLaunch, Session> {
        let mut sessions = self
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if stops.iter().any(AbortSignal::is_aborted) {
            return Err(session);
        }
        let id = IsolatedSessionId::new(session.registration_id().to_owned());
        let initial_turn_id = IsolatedSessionTurnId::new(id.as_str());
        let run = Arc::new(IsolatedSessionRun {
            owner_registration_id,
            session,
            turns: Mutex::new(IsolatedTurnState::default()),
        });
        sessions.insert(id.clone(), Arc::clone(&run));

        let (launch_abort, launch_signal) = AbortHandle::new();
        let launch_guard = LaunchGuard(Some(launch_abort));
        let (admitted, readiness) = {
            let mut state = run
                .turns
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            start_turn_locked(
                &run,
                &mut state,
                initial_turn_id,
                IsolatedTurnInput::Messages(vec![user_message(input)]),
                Some(launch_signal),
                stops,
            )
        };
        Ok(PendingIsolatedLaunch {
            id,
            admitted,
            readiness,
            launch_guard,
        })
    }

    #[cfg(test)]
    pub(crate) async fn launch(
        &self,
        owner_registration_id: String,
        session: Session,
        input: CustomMessageContent,
    ) -> IsolatedSessionId {
        self.begin_launch(owner_registration_id, session, input, Vec::new())
            .ok()
            .expect("unguarded launch")
            .wait_until_live()
            .await
    }

    /// Attaches a persisted, idle child to the live owner without starting a
    /// model turn. The caller validates durable parentage before registration.
    pub(crate) fn restore(
        &self,
        owner_registration_id: String,
        session: Session,
    ) -> IsolatedSessionId {
        let id = IsolatedSessionId::new(session.registration_id().to_owned());
        let run = Arc::new(IsolatedSessionRun {
            owner_registration_id,
            session,
            turns: Mutex::new(IsolatedTurnState::default()),
        });
        self.sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(id.clone(), run);
        id
    }

    pub(crate) fn restored_id(
        &self,
        owner_registration_id: &str,
        session: &Session,
    ) -> Option<IsolatedSessionId> {
        let id = IsolatedSessionId::new(session.registration_id().to_owned());
        self.sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&id)
            .filter(|run| run.owner_registration_id == owner_registration_id)
            .map(|_| id)
    }

    pub(crate) fn wait(
        &self,
        owner_registration_id: &str,
        id: &IsolatedSessionId,
    ) -> impl Future<Output = Result<IsolatedSessionOutcome, String>> + Send + 'static + use<> {
        self.wait_turn(
            owner_registration_id,
            id,
            &IsolatedSessionTurnId::new(id.as_str()),
        )
    }

    pub(crate) fn wait_turn(
        &self,
        owner_registration_id: &str,
        id: &IsolatedSessionId,
        turn_id: &IsolatedSessionTurnId,
    ) -> impl Future<Output = Result<IsolatedSessionOutcome, String>> + Send + 'static + use<> {
        let result = self
            .owned_session(owner_registration_id, id)
            .and_then(|run| run.turn(turn_id))
            .map(|turn| turn.result.clone());
        let turn_id = turn_id.clone();
        async move {
            let mut result = result?;
            loop {
                if let Some(outcome) = result.borrow().clone() {
                    return outcome;
                }
                result.changed().await.map_err(|_| {
                    format!(
                        "isolated session turn {} ended without a terminal outcome",
                        turn_id.as_str()
                    )
                })?;
            }
        }
    }

    pub(crate) async fn send_message(
        &self,
        owner_registration_id: &str,
        id: &IsolatedSessionId,
        content: CustomMessageContent,
    ) -> Result<IsolatedMessageReceipt, String> {
        let run = self.owned_session(owner_registration_id, id)?;
        deliver_message(&run, user_message(content)).await
    }

    pub(crate) async fn send_custom_message(
        &self,
        owner_registration_id: &str,
        id: &IsolatedSessionId,
        message: CustomMessageInput,
    ) -> Result<IsolatedMessageReceipt, String> {
        let run = self.owned_session(owner_registration_id, id)?;
        deliver_message(&run, Message::custom(message.into_message(now_ms()))).await
    }

    pub(crate) async fn follow_up(
        &self,
        owner_registration_id: &str,
        id: &IsolatedSessionId,
        content: CustomMessageContent,
        stops: Vec<AbortSignal>,
    ) -> Result<IsolatedFollowUpReceipt, String> {
        let run = self.owned_session(owner_registration_id, id)?;
        let message = user_message(content);
        let (turn_id, mut admitted, mut readiness) = loop {
            if stops.iter().any(AbortSignal::is_aborted) {
                return Err(SessionError::Cancelled("isolated follow-up").to_string());
            }
            let active = run
                .turns
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .active
                .clone();
            if let Some(turn_id) = active {
                match run
                    .session
                    .current()
                    .enqueue_message_until_stop(
                        clone_message(&message)?,
                        QueueKind::FollowUp,
                        stops.clone(),
                    )
                    .await
                {
                    Ok(_) => {
                        return Ok(IsolatedFollowUpReceipt {
                            turn_id,
                            started: false,
                        });
                    }
                    Err(SessionError::Busy) => continue,
                    Err(error) => return Err(error.to_string()),
                }
            }

            let mut state = run
                .turns
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.active.is_some() {
                continue;
            }
            if stops.iter().any(AbortSignal::is_aborted) {
                return Err(SessionError::Cancelled("isolated follow-up").to_string());
            }
            let turn_id = IsolatedSessionTurnId::new(uuid::Uuid::now_v7().to_string());
            let mut messages = std::mem::take(&mut state.mailbox);
            messages.push(clone_message(&message)?);
            let (admitted, readiness) = start_turn_locked(
                &run,
                &mut state,
                turn_id.clone(),
                IsolatedTurnInput::Messages(messages),
                None,
                stops,
            );
            break (turn_id, admitted, readiness);
        };
        wait_until_turn_admitted(&mut admitted, &mut readiness).await;
        Ok(IsolatedFollowUpReceipt {
            turn_id,
            started: true,
        })
    }

    pub(crate) async fn continue_suspended(
        &self,
        owner_registration_id: &str,
        id: &IsolatedSessionId,
        stops: Vec<AbortSignal>,
    ) -> Result<IsolatedFollowUpReceipt, String> {
        let run = self.owned_session(owner_registration_id, id)?;
        let (turn_id, mut admitted, mut readiness) = {
            let mut state = run
                .turns
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if stops.iter().any(AbortSignal::is_aborted) {
                return Err(SessionError::Cancelled("isolated resume").to_string());
            }
            if state.active.is_some() {
                return Err(format!(
                    "isolated session {} already has an active turn",
                    id.as_str()
                ));
            }
            let turn_id = IsolatedSessionTurnId::new(uuid::Uuid::now_v7().to_string());
            let mailbox = std::mem::take(&mut state.mailbox);
            let input = if mailbox.is_empty() {
                IsolatedTurnInput::ContinueSuspended
            } else {
                IsolatedTurnInput::Messages(mailbox)
            };
            let (admitted, readiness) =
                start_turn_locked(&run, &mut state, turn_id.clone(), input, None, stops);
            (turn_id, admitted, readiness)
        };
        wait_until_turn_admitted(&mut admitted, &mut readiness).await;
        Ok(IsolatedFollowUpReceipt {
            turn_id,
            started: true,
        })
    }

    pub(crate) fn suspend_turn(
        &self,
        owner_registration_id: &str,
        id: &IsolatedSessionId,
        turn_id: &IsolatedSessionTurnId,
        reason: SuspendReason,
    ) -> Result<(), String> {
        let run = self.owned_session(owner_registration_id, id)?;
        let turn = run.turn(turn_id)?;
        turn.suspend.suspend(reason.clone());
        let is_active = run
            .turns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .active
            .as_ref()
            == Some(turn_id);
        if is_active {
            let _ = run.session.suspend(reason);
        }
        Ok(())
    }

    pub(crate) fn suspend(
        &self,
        owner_registration_id: &str,
        id: &IsolatedSessionId,
        reason: SuspendReason,
    ) -> Result<(), String> {
        self.owned_session(owner_registration_id, id)?
            .suspend_active(reason);
        Ok(())
    }

    pub(crate) fn abort_turn(
        &self,
        owner_registration_id: &str,
        id: &IsolatedSessionId,
        turn_id: &IsolatedSessionTurnId,
    ) -> Result<(), String> {
        let sessions = self
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let run = Self::owned_session_locked(&sessions, owner_registration_id, id)?;
        let state = run
            .turns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let turn = state
            .turns
            .get(turn_id)
            .ok_or_else(|| format!("unknown isolated session turn: {}", turn_id.as_str()))?;
        if state.active.as_ref() == Some(turn_id) {
            run.session.slot.abort();
            Self::abort_descendants_locked(
                &sessions,
                run.session.registration_id(),
                &mut Vec::new(),
            );
        }
        turn.abort.abort();
        Ok(())
    }

    pub(crate) fn abort(
        &self,
        owner_registration_id: &str,
        id: &IsolatedSessionId,
    ) -> Result<(), String> {
        let sessions = self
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let run = Self::owned_session_locked(&sessions, owner_registration_id, id)?;
        let _ = run.abort_active_local();
        Self::abort_descendants_locked(&sessions, run.session.registration_id(), &mut Vec::new());
        Ok(())
    }

    pub(crate) fn usage(
        &self,
        owner_registration_id: &str,
        id: &IsolatedSessionId,
    ) -> Result<Usage, String> {
        let run = self.owned_session(owner_registration_id, id)?;
        let document = run
            .session
            .current()
            .store()
            .shared_document()
            .map_err(|error| error.to_string())?;
        Ok(aggregate_document_usage(&document))
    }

    pub(crate) fn observe(
        &self,
        owner_registration_id: &str,
        id: &IsolatedSessionId,
    ) -> Result<IsolatedSessionObservation, String> {
        let run = self.owned_session(owner_registration_id, id)?;
        Ok(IsolatedSessionObservation {
            id: id.clone(),
            session: run.session.clone(),
        })
    }

    pub(crate) fn owned_sessions(&self, owner_registration_id: &str) -> Vec<Session> {
        self.sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .filter(|run| run.owner_registration_id == owner_registration_id)
            .map(|run| run.session.clone())
            .collect()
    }

    pub(super) fn abort_tree(&self, root: &Session) -> Vec<TurnWaiter> {
        let sessions = self
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut stopped = Vec::new();
        if let Some(run) = sessions.get(&IsolatedSessionId::new(root.registration_id())) {
            stopped.extend(run.abort_active_local());
        } else {
            root.slot.abort();
        }
        Self::abort_descendants_locked(&sessions, root.registration_id(), &mut stopped);
        stopped
    }

    fn abort_descendants_locked(
        sessions: &HashMap<IsolatedSessionId, Arc<IsolatedSessionRun>>,
        root: &str,
        stopped: &mut Vec<TurnWaiter>,
    ) {
        // Keep registration excluded until every registered owner has advanced its Stop.
        let mut pending = vec![root];
        while let Some(owner) = pending.pop() {
            for run in sessions
                .values()
                .filter(|run| run.owner_registration_id == owner)
            {
                stopped.extend(run.abort_active_local());
                pending.push(run.session.registration_id());
            }
        }
    }

    pub(super) async fn wait_stopped_turns(waiters: Vec<TurnWaiter>) {
        for mut result in waiters {
            while result.borrow().is_none() {
                if result.changed().await.is_err() {
                    break;
                }
            }
        }
    }

    pub(crate) async fn drain_all(&self) {
        let runs = self
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .cloned()
            .collect();
        drain_runs(runs).await;
    }

    pub(crate) async fn drain_sessions(&self, sessions: &[Session]) {
        let runs = {
            let runs = self
                .sessions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            sessions
                .iter()
                .filter_map(|session| {
                    runs.get(&IsolatedSessionId::new(
                        session.registration_id().to_owned(),
                    ))
                    .cloned()
                })
                .collect()
        };
        drain_runs(runs).await;
    }

    /// The caller drains the complete closing tree before removing any run.
    pub(crate) fn remove_session(&self, registration_id: &str) {
        self.sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&IsolatedSessionId::new(registration_id.to_owned()));
    }

    fn owned_session(
        &self,
        owner_registration_id: &str,
        id: &IsolatedSessionId,
    ) -> Result<Arc<IsolatedSessionRun>, String> {
        let sessions = self
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Self::owned_session_locked(&sessions, owner_registration_id, id).cloned()
    }

    fn owned_session_locked<'a>(
        sessions: &'a HashMap<IsolatedSessionId, Arc<IsolatedSessionRun>>,
        owner_registration_id: &str,
        id: &IsolatedSessionId,
    ) -> Result<&'a Arc<IsolatedSessionRun>, String> {
        let run = sessions
            .get(id)
            .ok_or_else(|| format!("unknown isolated session {}", id.as_str()))?;
        if run.owner_registration_id != owner_registration_id {
            return Err(format!(
                "isolated session {} is not owned by the current session",
                id.as_str()
            ));
        }
        Ok(run)
    }
}

fn clone_message(message: &Message) -> Result<Message, String> {
    match message {
        Message::Assistant(message) => Ok(Message::Assistant(Arc::clone(message))),
        Message::ToolResult(message) => Ok(Message::ToolResult(Arc::clone(message))),
        Message::Custom(message) => Ok(Message::Custom(Arc::clone(message))),
        Message::System(_) | Message::User(_) => Ok(message.clone()),
    }
}

async fn deliver_message(
    run: &Arc<IsolatedSessionRun>,
    message: Message,
) -> Result<IsolatedMessageReceipt, String> {
    loop {
        let active = run
            .turns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .active
            .clone();
        if let Some(ref turn_id) = active {
            match run
                .session
                .current()
                .enqueue_message(clone_message(&message)?, QueueKind::Steer)
                .await
            {
                Ok(_) => {
                    return Ok(IsolatedMessageReceipt {
                        accepted_as: IsolatedMessageDelivery::Steer,
                        turn_id: Some(turn_id.clone()),
                    });
                }
                Err(SessionError::Busy) => {}
                Err(error) => return Err(error.to_string()),
            }
        }
        let mut state = run
            .turns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.active.is_some() && state.active != active {
            continue;
        }
        state.mailbox.push(message);
        return Ok(IsolatedMessageReceipt {
            accepted_as: IsolatedMessageDelivery::Mailbox,
            turn_id: None,
        });
    }
}

fn start_turn_locked(
    run: &Arc<IsolatedSessionRun>,
    state: &mut IsolatedTurnState,
    turn_id: IsolatedSessionTurnId,
    input: IsolatedTurnInput,
    launch_signal: Option<AbortSignal>,
    stops: Vec<AbortSignal>,
) -> (
    watch::Receiver<bool>,
    watch::Receiver<Option<IsolatedResult>>,
) {
    debug_assert!(state.active.is_none());
    let (admitted_sender, admitted) = watch::channel(false);
    let (result_sender, result) = watch::channel(None);
    let (abort, abort_signal) = AbortHandle::new();
    let (suspend, suspend_signal) = SuspendHandle::new();
    let session = run.session.clone();
    let admission = TurnAdmission {
        abort_epoch: session.submission_abort_epoch_value(),
        stops,
    };
    let prompt = OwnedTask(tokio::spawn(async move {
        run_prompt(
            session,
            input,
            admitted_sender,
            launch_signal,
            abort_signal,
            suspend_signal,
            admission,
        )
        .await
    }));
    let weak = Arc::downgrade(run);
    let completed_turn = turn_id.clone();
    let terminal = TerminalResult(result_sender);
    let task = OwnedTask(tokio::spawn(async move {
        let mut prompt = prompt;
        let outcome = match (&mut prompt.0).await {
            Ok(outcome) => outcome,
            Err(error) if error.is_panic() => {
                Err(format!("isolated session turn panicked: {error}"))
            }
            Err(error) => Err(format!("isolated session turn was cancelled: {error}")),
        };
        clear_active_turn(&weak, &completed_turn);
        terminal.0.send_replace(Some(outcome));
    }));
    state.active = Some(turn_id.clone());
    state.turns.insert(
        turn_id,
        Arc::new(IsolatedTurnRun {
            result: result.clone(),
            abort,
            suspend,
            task: tokio::sync::Mutex::new(Some(task)),
        }),
    );
    (admitted, result)
}

fn clear_active_turn(run: &Weak<IsolatedSessionRun>, turn_id: &IsolatedSessionTurnId) {
    let Some(run) = run.upgrade() else {
        return;
    };
    let mut state = run
        .turns
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if state.active.as_ref() == Some(turn_id) {
        state.active = None;
    }
}

async fn drain_runs(runs: Vec<Arc<IsolatedSessionRun>>) {
    for run in &runs {
        run.session.abort();
    }
    for run in runs {
        run.drain().await;
    }
}

async fn wait_until_turn_admitted(
    admitted: &mut watch::Receiver<bool>,
    readiness: &mut watch::Receiver<Option<IsolatedResult>>,
) {
    while !*admitted.borrow_and_update() && readiness.borrow().is_none() {
        tokio::select! {
            biased;
            result = readiness.changed() => {
                if result.is_err() || readiness.borrow().is_some() {
                    return;
                }
            }
            result = admitted.changed() => {
                if result.is_err() || *admitted.borrow() {
                    return;
                }
            }
        }
    }
}

async fn run_prompt(
    session: Session,
    input: IsolatedTurnInput,
    admitted: watch::Sender<bool>,
    launch_signal: Option<AbortSignal>,
    abort_signal: AbortSignal,
    suspend_signal: SuspendSignal,
    admission: TurnAdmission,
) -> IsolatedResult {
    let TurnAdmission { abort_epoch, stops } = admission;
    if launch_signal.as_ref().is_some_and(AbortSignal::is_aborted) {
        return Err("isolated session launch was cancelled".to_string());
    }
    let before = session
        .current()
        .store()
        .shared_document()
        .map(|document| aggregate_document_usage(&document))
        .map_err(|error| error.to_string())?;
    let prompt_future = async {
        let input = match input {
            IsolatedTurnInput::Messages(messages) => SessionSubmission::Messages(messages),
            IsolatedTurnInput::ContinueSuspended => {
                let first_admitted = admitted.clone();
                if let Some(outcome) = session
                    .continue_suspended_with_receipt(
                        move || {
                            first_admitted.send_replace(true);
                        },
                        abort_epoch,
                        &stops,
                    )
                    .await?
                {
                    return Ok(Some(outcome));
                }
                SessionSubmission::Messages(vec![user_message(CustomMessageContent::Text(
                    "Continue and complete your task from where you paused.".to_owned(),
                ))])
            }
        };
        session
            .run_submission_at_epoch(
                input,
                move || {
                    admitted.send_replace(true);
                },
                abort_epoch,
                &stops,
            )
            .await
    };
    let mut prompt = std::pin::pin!(prompt_future);
    let (result, launch_cancelled) = if let Some(ref launch_signal) = launch_signal {
        tokio::select! {
            biased;
            () = launch_signal.wait() => {
                session.abort();
                (prompt.as_mut().await, true)
            }
            () = abort_signal.wait() => {
                (prompt.as_mut().await, false)
            }
            () = suspend_signal.wait() => {
                let reason = suspend_signal
                    .reason()
                    .unwrap_or_else(|| SuspendReason::user_paused("Session suspended"));
                finish_suspended_prompt(
                    &session,
                    reason,
                    Some(launch_signal),
                    &abort_signal,
                    prompt.as_mut(),
                )
                .await
            }
            result = &mut prompt => (result, false),
        }
    } else {
        tokio::select! {
            biased;
            () = abort_signal.wait() => {
                (prompt.as_mut().await, false)
            }
            () = suspend_signal.wait() => {
                let reason = suspend_signal
                    .reason()
                    .unwrap_or_else(|| SuspendReason::user_paused("Session suspended"));
                finish_suspended_prompt(
                    &session,
                    reason,
                    None,
                    &abort_signal,
                    prompt.as_mut(),
                )
                .await
            }
            result = &mut prompt => (result, false),
        }
    };
    if launch_cancelled {
        return Err("isolated session launch was cancelled".to_string());
    }
    let outcome = match result {
        Ok(outcome) => outcome,
        Err(SessionError::Cancelled(_)) => None,
        Err(error) => return Err(error.to_string()),
    };
    let after = session
        .current()
        .store()
        .shared_document()
        .map(|document| aggregate_document_usage(&document))
        .map_err(|error| error.to_string())?;
    let stop = match outcome.as_ref().map(|outcome| outcome.stop) {
        None | Some(AgentLoopStop::Aborted) => IsolatedSessionStop::Aborted,
        Some(AgentLoopStop::Suspended) => IsolatedSessionStop::Suspended {
            reason: outcome
                .as_ref()
                .and_then(|outcome| outcome.suspend_reason.clone())
                .or_else(|| suspend_signal.reason())
                .unwrap_or_else(|| SuspendReason::user_paused("Session suspended")),
        },
        _ => IsolatedSessionStop::Completed,
    };
    Ok(IsolatedSessionOutcome {
        session_id: session.id(),
        messages: outcome
            .map(|outcome| outcome.new_messages)
            .unwrap_or_default(),
        stop,
        usage: usage_delta(&after, &before),
    })
}

fn user_message(content: CustomMessageContent) -> Message {
    Message::user(UserMessage {
        content: content.into_blocks(),
        timestamp_ms: now_ms(),
        display_text: None,
    })
}

fn usage_delta(after: &Usage, before: &Usage) -> Usage {
    let optional_delta = |after: Option<u64>, before: Option<u64>| match (after, before) {
        (Some(after), Some(before)) => Some(after.saturating_sub(before)),
        (Some(after), None) => Some(after),
        (None, _) => None,
    };
    Usage {
        input: after.input.saturating_sub(before.input),
        output: after.output.saturating_sub(before.output),
        cache_read: after.cache_read.saturating_sub(before.cache_read),
        cache_write: after.cache_write.saturating_sub(before.cache_write),
        cache_write_1h: optional_delta(after.cache_write_1h, before.cache_write_1h),
        reasoning: optional_delta(after.reasoning, before.reasoning),
        image_output: optional_delta(after.image_output, before.image_output),
        total_tokens: after.total_tokens.saturating_sub(before.total_tokens),
        cost: UsageCost {
            total_from_provider: None,
            input: (after.cost.input - before.cost.input).max(0.0),
            output: (after.cost.output - before.cost.output).max(0.0),
            cache_read: (after.cost.cache_read - before.cost.cache_read).max(0.0),
            cache_write: (after.cost.cache_write - before.cost.cache_write).max(0.0),
            total: (after.cost.total - before.cost.total).max(0.0),
        },
    }
}

async fn finish_suspended_prompt<F: Future>(
    session: &Session,
    reason: SuspendReason,
    launch_signal: Option<&AbortSignal>,
    abort_signal: &AbortSignal,
    mut prompt: std::pin::Pin<&mut F>,
) -> (F::Output, bool) {
    enum SuspendWait<T> {
        LaunchAborted,
        TurnAborted,
        Finished(T),
    }

    let outcome = {
        let mut suspending = std::pin::pin!(poll_fn(|context| {
            let _ = session.suspend(reason.clone());
            let result = prompt.as_mut().poll(context);
            let _ = session.suspend(reason.clone());
            result
        }));
        if let Some(launch_signal) = launch_signal {
            tokio::select! {
                biased;
                () = launch_signal.wait() => SuspendWait::LaunchAborted,
                () = abort_signal.wait() => SuspendWait::TurnAborted,
                result = &mut suspending => SuspendWait::Finished(result),
            }
        } else {
            tokio::select! {
                biased;
                () = abort_signal.wait() => SuspendWait::TurnAborted,
                result = &mut suspending => SuspendWait::Finished(result),
            }
        }
    };
    match outcome {
        SuspendWait::LaunchAborted => {
            session.abort();
            (prompt.await, true)
        }
        SuspendWait::TurnAborted => (prompt.await, false),
        SuspendWait::Finished(result) => (result, false),
    }
}

const MAX_SNAPSHOT_PROGRESS_STEPS: usize = 32;

pub(crate) fn spawn_progress_subscription(
    parent: WeakSession,
    observation: IsolatedSessionObservation,
    isolated_id: IsolatedSessionId,
) -> IsolatedSessionProgressSubscription {
    // Capture initial snapshot & broadcast receiver BEFORE spawning so the
    // background bridge task holds zero strong references to either the parent
    // or child `Session` / `Generation` (preventing shutdown/drop cycles).
    let initial_sub = observation.subscribe();
    let mut initial_snapshot = progress_snapshot_from_agent(&initial_sub.snapshot.agent);
    if let Some(usage) = observation.usage_snapshot() {
        initial_snapshot.total_tokens = initial_snapshot
            .total_tokens
            .max(usage_total_tokens(&usage.usage));
    }
    let mut events = initial_sub.events;
    drop(observation);

    let (sender, receiver) = mpsc::channel(pi_plugin::ISOLATED_PROGRESS_CHANNEL_CAPACITY);
    tokio::spawn(async move {
        let mut tool_started_at: HashMap<ToolCallId, Instant> = HashMap::new();
        let mut cumulative_tokens = initial_snapshot.total_tokens;
        let mut next_snapshot = Some(initial_snapshot);
        let mut coalesced_delta = String::new();
        let mut coalesced_tokens: Option<u64> = None;

        async fn flush_coalesced(
            sender: &mpsc::Sender<IsolatedSessionProgressEvent>,
            coalesced_delta: &mut String,
            coalesced_tokens: &mut Option<u64>,
        ) -> bool {
            if !coalesced_delta.is_empty() {
                let delta = std::mem::take(coalesced_delta);
                if sender
                    .send(IsolatedSessionProgressEvent::TextDelta { delta })
                    .await
                    .is_err()
                {
                    return false;
                }
            }
            if let Some(total_tokens) = coalesced_tokens.take()
                && sender
                    .send(IsolatedSessionProgressEvent::TokensUpdated { total_tokens })
                    .await
                    .is_err()
            {
                return false;
            }
            true
        }

        loop {
            if let Some(mut snapshot) = next_snapshot.take() {
                coalesced_delta.clear();
                coalesced_tokens = None;
                cumulative_tokens = cumulative_tokens.max(snapshot.total_tokens);
                snapshot.total_tokens = cumulative_tokens;
                if sender
                    .send(IsolatedSessionProgressEvent::Snapshot(snapshot))
                    .await
                    .is_err()
                {
                    return;
                }
            }

            loop {
                tokio::select! {
                    biased;
                    () = sender.closed() => return,
                    received = events.recv() => match received {
                        Ok(revisioned) => match revisioned.event {
                            AgentSessionEvent::Agent(agent_event) => match *agent_event {
                                AgentEvent::AgentStart => {
                                    if !flush_coalesced(&sender, &mut coalesced_delta, &mut coalesced_tokens).await {
                                        return;
                                    }
                                    if sender
                                        .send(IsolatedSessionProgressEvent::AgentStarted)
                                        .await
                                        .is_err()
                                    {
                                        return;
                                    }
                                }
                                AgentEvent::ToolExecutionStart {
                                    tool_call_id,
                                    tool_name,
                                    args,
                                } => {
                                    tool_started_at.insert(tool_call_id.clone(), Instant::now());
                                    if !flush_coalesced(&sender, &mut coalesced_delta, &mut coalesced_tokens).await {
                                        return;
                                    }
                                    if sender
                                        .send(IsolatedSessionProgressEvent::ToolStarted {
                                            call_id: tool_call_id,
                                            tool_name,
                                            args,
                                        })
                                        .await
                                        .is_err()
                                    {
                                        return;
                                    }
                                }
                                AgentEvent::ToolExecutionEnd {
                                    tool_call_id,
                                    tool_name,
                                    is_error,
                                    ..
                                } => {
                                    let duration_ms = tool_started_at
                                        .remove(&tool_call_id)
                                        .map(|started| started.elapsed().as_secs_f64() * 1_000.0);
                                    if !flush_coalesced(&sender, &mut coalesced_delta, &mut coalesced_tokens).await {
                                        return;
                                    }
                                    if sender
                                        .send(IsolatedSessionProgressEvent::ToolFinished {
                                            call_id: tool_call_id,
                                            tool_name,
                                            is_error,
                                            duration_ms,
                                        })
                                        .await
                                        .is_err()
                                    {
                                        return;
                                    }
                                }
                                AgentEvent::MessageUpdate { update, .. } => {
                                    if let StreamEvent::TextDelta { delta, .. } = update.as_ref()
                                        && !delta.is_empty()
                                    {
                                        if coalesced_delta.is_empty() {
                                            match sender.try_send(IsolatedSessionProgressEvent::TextDelta {
                                                delta: delta.clone(),
                                            }) {
                                                Ok(()) => {}
                                                Err(mpsc::error::TrySendError::Full(
                                                    IsolatedSessionProgressEvent::TextDelta { delta },
                                                )) => {
                                                    coalesced_delta.push_str(&delta);
                                                }
                                                Err(mpsc::error::TrySendError::Full(_)) => {}
                                                Err(mpsc::error::TrySendError::Closed(_)) => return,
                                            }
                                        } else {
                                            const MAX_COALESCED_DELTA_BYTES: usize = 64 * 1024;
                                            let remaining = MAX_COALESCED_DELTA_BYTES
                                                .saturating_sub(coalesced_delta.len());
                                            if remaining > 0 {
                                                let take = delta.floor_char_boundary(
                                                    delta.len().min(remaining),
                                                );
                                                coalesced_delta.push_str(&delta[..take]);
                                            }
                                            let payload = std::mem::take(&mut coalesced_delta);
                                            match sender.try_send(
                                                IsolatedSessionProgressEvent::TextDelta {
                                                    delta: payload,
                                                },
                                            ) {
                                                Ok(()) => {}
                                                Err(mpsc::error::TrySendError::Full(
                                                    IsolatedSessionProgressEvent::TextDelta {
                                                        delta: returned,
                                                    },
                                                )) => {
                                                    coalesced_delta = returned;
                                                }
                                                Err(mpsc::error::TrySendError::Full(_)) => {}
                                                Err(mpsc::error::TrySendError::Closed(_)) => return,
                                            }
                                        }
                                    }
                                }
                                AgentEvent::MessageEnd {
                                    message: Message::Assistant(assistant),
                                } => {
                                    let delta = usage_total_tokens(&assistant.usage);
                                    if delta > 0 {
                                        cumulative_tokens = cumulative_tokens.saturating_add(delta);
                                        if !coalesced_delta.is_empty() {
                                            let payload = std::mem::take(&mut coalesced_delta);
                                            match sender.try_send(
                                                IsolatedSessionProgressEvent::TextDelta {
                                                    delta: payload,
                                                },
                                            ) {
                                                Ok(()) => {}
                                                Err(mpsc::error::TrySendError::Full(
                                                    IsolatedSessionProgressEvent::TextDelta {
                                                        delta: returned,
                                                    },
                                                )) => {
                                                    coalesced_delta = returned;
                                                    coalesced_tokens = Some(cumulative_tokens);
                                                    continue;
                                                }
                                                Err(mpsc::error::TrySendError::Full(_)) => {
                                                    coalesced_tokens = Some(cumulative_tokens);
                                                    continue;
                                                }
                                                Err(mpsc::error::TrySendError::Closed(_)) => return,
                                            }
                                        }
                                        match sender.try_send(
                                            IsolatedSessionProgressEvent::TokensUpdated {
                                                total_tokens: cumulative_tokens,
                                            },
                                        ) {
                                            Ok(()) => coalesced_tokens = None,
                                            Err(mpsc::error::TrySendError::Full(_)) => {
                                                coalesced_tokens = Some(cumulative_tokens);
                                            }
                                            Err(mpsc::error::TrySendError::Closed(_)) => return,
                                        }
                                    }
                                }
                                _ => {}
                            },
                            AgentSessionEvent::UsageRecorded { usage } => {
                                let delta = usage_total_tokens(&usage);
                                if delta > 0 {
                                    cumulative_tokens = cumulative_tokens.saturating_add(delta);
                                    if !coalesced_delta.is_empty() {
                                        let payload = std::mem::take(&mut coalesced_delta);
                                        match sender.try_send(
                                            IsolatedSessionProgressEvent::TextDelta {
                                                delta: payload,
                                            },
                                        ) {
                                            Ok(()) => {}
                                            Err(mpsc::error::TrySendError::Full(
                                                IsolatedSessionProgressEvent::TextDelta {
                                                    delta: returned,
                                                },
                                            )) => {
                                                coalesced_delta = returned;
                                                coalesced_tokens = Some(cumulative_tokens);
                                                continue;
                                            }
                                            Err(mpsc::error::TrySendError::Full(_)) => {
                                                coalesced_tokens = Some(cumulative_tokens);
                                                continue;
                                            }
                                            Err(mpsc::error::TrySendError::Closed(_)) => return,
                                        }
                                    }
                                    match sender.try_send(
                                        IsolatedSessionProgressEvent::TokensUpdated {
                                            total_tokens: cumulative_tokens,
                                        },
                                    ) {
                                        Ok(()) => coalesced_tokens = None,
                                        Err(mpsc::error::TrySendError::Full(_)) => {
                                            coalesced_tokens = Some(cumulative_tokens);
                                        }
                                        Err(mpsc::error::TrySendError::Closed(_)) => return,
                                    }
                                }
                            }
                            AgentSessionEvent::AgentSettled { .. } => {
                                if !flush_coalesced(&sender, &mut coalesced_delta, &mut coalesced_tokens).await {
                                    return;
                                }
                                if let Some(parent_session) = parent.upgrade()
                                    && let Ok(obs) =
                                        parent_session.children().observe(&isolated_id)
                                    && let Some(usage) = obs.usage_snapshot()
                                {
                                    cumulative_tokens =
                                        cumulative_tokens.max(usage_total_tokens(&usage.usage));
                                    let _ = sender
                                        .send(IsolatedSessionProgressEvent::TokensUpdated {
                                            total_tokens: cumulative_tokens,
                                        })
                                        .await;
                                }
                                if sender
                                    .send(IsolatedSessionProgressEvent::Settled)
                                    .await
                                    .is_err()
                                {
                                    return;
                                }
                            }
                            _ => {}
                        },
                        Err(RecvError::Lagged(_)) => {
                            let Some(parent_session) = parent.upgrade() else {
                                let _ = sender.send(IsolatedSessionProgressEvent::Closed).await;
                                return;
                            };
                            let Ok(obs) = parent_session.children().observe(&isolated_id)
                            else {
                                let _ = sender.send(IsolatedSessionProgressEvent::Closed).await;
                                return;
                            };
                            let sub = obs.subscribe();
                            let mut snap = progress_snapshot_from_agent(&sub.snapshot.agent);
                            if let Some(usage) = obs.usage_snapshot() {
                                snap.total_tokens =
                                    snap.total_tokens.max(usage_total_tokens(&usage.usage));
                            }
                            events = sub.events;
                            next_snapshot = Some(snap);
                            break;
                        }
                        Err(RecvError::Closed) => {
                            if let Some(parent_session) = parent.upgrade()
                                && let Ok(obs) =
                                    parent_session.children().observe(&isolated_id)
                            {
                                let sub = obs.subscribe();
                                if sub.snapshot.agent.is_running {
                                    let mut snap =
                                        progress_snapshot_from_agent(&sub.snapshot.agent);
                                    if let Some(usage) = obs.usage_snapshot() {
                                        snap.total_tokens = snap
                                            .total_tokens
                                            .max(usage_total_tokens(&usage.usage));
                                    }
                                    events = sub.events;
                                    next_snapshot = Some(snap);
                                    break;
                                }
                            }
                            let _ = flush_coalesced(&sender, &mut coalesced_delta, &mut coalesced_tokens).await;
                            let _ = sender.send(IsolatedSessionProgressEvent::Closed).await;
                            return;
                        }
                    }
                }
            }
        }
    });
    IsolatedSessionProgressSubscription::from_receiver(receiver)
}

fn progress_snapshot_from_agent(agent: &AgentStateSnapshot) -> IsolatedSessionProgressSnapshot {
    let mut call_meta: HashMap<ToolCallId, (String, Arc<serde_json::value::RawValue>)> =
        HashMap::new();
    let mut completed_steps: Vec<IsolatedToolProgressStep> = Vec::new();
    let mut total_tokens = 0u64;

    for message in agent.messages.iter() {
        match message {
            Message::Assistant(assistant) => {
                total_tokens = total_tokens.saturating_add(usage_total_tokens(&assistant.usage));
                for call in assistant.tool_calls() {
                    call_meta.insert(call.id, (call.name, call.arguments));
                }
            }
            Message::ToolResult(result) => {
                let args = call_meta
                    .get(&result.tool_call_id)
                    .map(|(_, args)| Arc::clone(args));
                if completed_steps.len() >= MAX_SNAPSHOT_PROGRESS_STEPS {
                    completed_steps.remove(0);
                }
                completed_steps.push(IsolatedToolProgressStep {
                    call_id: result.tool_call_id.clone(),
                    tool_name: result.tool_name.clone(),
                    args,
                    status: if result.is_error {
                        IsolatedToolProgressStatus::Failed
                    } else {
                        IsolatedToolProgressStatus::Succeeded
                    },
                    duration_ms: result.duration_ms.map(|ms| ms as f64),
                });
            }
            _ => {}
        }
    }

    let active_tool = agent.pending_tool_calls.iter().next().map(|id| {
        let (tool_name, args) = call_meta
            .get(id)
            .map(|(name, args)| (name.clone(), Some(Arc::clone(args))))
            .unwrap_or_else(|| ("tool".to_string(), None));
        IsolatedToolProgressStep {
            call_id: id.clone(),
            tool_name,
            args,
            status: IsolatedToolProgressStatus::Running,
            duration_ms: None,
        }
    });

    let streaming_preview = agent
        .streaming_message
        .as_ref()
        .and_then(|stream| stream.snapshot())
        .and_then(|msg| {
            let text = msg
                .content
                .iter()
                .filter_map(|block| match block {
                    ContentBlock::Text(text) => Some(text.text.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join(" ");
            let trimmed = text.trim();
            (!trimmed.is_empty()).then(|| trimmed.to_string())
        });

    IsolatedSessionProgressSnapshot {
        is_running: agent.is_running,
        completed_steps,
        active_tool,
        streaming_preview,
        total_tokens,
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
