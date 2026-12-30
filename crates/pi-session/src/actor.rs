//! Per-session single actor driving both live turns and recovery over unified `LaneState`
//! transitions (`mpsc::channel(256)`) and publishing lock-free `ArcSwap` read views.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arc_swap::ArcSwap;
use pi_agent::{Agent, AgentLoopOutcome, AgentLoopStop, QueuedTextOutcome};
use pi_core::{
    AbortHandle, AbortSignal, AgentEvent, ContentBlock, ImageContent, Message, ToolCall,
    ToolCallId, ToolReplay, UserMessage,
};
use tokio::sync::{mpsc, oneshot, watch};

use crate::history::{
    CommitDurability, HistoryError, LaneAction, LaneEffect, LaneOperationState, LaneRecordEntry,
    LaneState, LaneToolIntent, MAIN_LANE, NewLaneRecord, OperationError, OperationIntent,
    OperationOutcome, ProvisionedEntry, QueueKind, SessionEntry, SharedLaneRecord,
    SharedSessionEntry, SharedSessionRecord, StepKind,
};
use crate::runtime::events::AgentSessionEventHub;
use crate::runtime::selection_intent::ToolSelection;
use crate::runtime::state::RunFlags;
use crate::{
    AgentMessage, PromptOutcome, QueueSnapshot, SessionError, SessionStore, next_unique_id, now_ms,
};

pub(crate) const SESSION_ACTOR_MAILBOX_CAPACITY: usize = 256;

#[derive(Debug)]
struct PendingSessionMessage {
    kind: Option<QueueKind>,
    run_id: Option<String>,
    display_text: String,
    message: Message,
    target: ProvisionedEntry,
    deliver_on_prompt: bool,
    started: bool,
}

impl PendingSessionMessage {
    fn try_clone(&self) -> Result<Self, SessionError> {
        Ok(Self {
            kind: self.kind,
            run_id: self.run_id.clone(),
            display_text: self.display_text.clone(),
            message: clone_message(&self.message)?,
            target: self.target.clone(),
            deliver_on_prompt: self.deliver_on_prompt,
            started: self.started,
        })
    }
}

#[derive(Debug)]
struct ProvisionedToolResult {
    tool_call_id: String,
    entry_id: String,
    replay: ToolReplay,
}

#[derive(Debug)]
struct ActiveSessionRun {
    id: String,
    generation: u64,
    pending: Vec<PendingSessionMessage>,
    provisioned_assistant_entry_id: Option<String>,
    last_assistant_entry_id: Option<String>,
    last_turn_tool_result_ids: HashMap<ToolCallId, String>,
    provisioned_tool_results: Vec<ProvisionedToolResult>,
    pending_durable_tool_flush: bool,
}

/// Lock-free immutable projection published via `ArcSwap` after every actor transition.
#[derive(Debug, Default)]
struct ActorReadView {
    active_run_id: Option<String>,
    active_generation: Option<u64>,
    has_pending_messages: bool,
    next_queued: Option<(String, Message)>,
    started_user_displays: Vec<(Message, String)>,
    last_assistant_entry_id: Option<String>,
    last_turn_tool_result_ids: HashMap<ToolCallId, String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ActivityPhase {
    Idle,
    Preparing,
    Running,
    RetryWait,
    Compacting,
    Summarizing,
    BeforeSettle,
    Settling,
    Shell,
    Updating,
}

#[derive(Clone, Copy)]
pub(crate) enum CancellationStage {
    Agent,
    Retry,
    Compaction,
    Boundary,
}

#[derive(Default)]
struct Cancellation {
    agent: Option<AbortHandle>,
    retry: Option<AbortHandle>,
    compaction: Option<AbortHandle>,
    boundary: Option<AbortHandle>,
    shell: Option<(String, AbortHandle)>,
}

impl Cancellation {
    fn slot(&mut self, stage: CancellationStage) -> &mut Option<AbortHandle> {
        match stage {
            CancellationStage::Agent => &mut self.agent,
            CancellationStage::Retry => &mut self.retry,
            CancellationStage::Compaction => &mut self.compaction,
            CancellationStage::Boundary => &mut self.boundary,
        }
    }
}

struct QueuedInput {
    kind: QueueKind,
    display_text: String,
    message: Message,
    entry: SharedSessionEntry,
}

/// Opaque identity captured before async input preprocessing.
pub(crate) struct LiveDelivery {
    run_id: String,
    generation: u64,
}

pub(crate) struct MessageCommit {
    pub(crate) entry: SharedSessionRecord,
    pub(crate) queue: Option<QueueSnapshot>,
    pub(crate) configuration: Option<SharedSessionRecord>,
}

enum SessionCommand {
    BeginRun {
        generation: u64,
        input: Vec<(Message, AgentMessage, String)>,
        reply: oneshot::Sender<Result<String, SessionError>>,
    },
    BeginQueued {
        generation: u64,
        entry_id: String,
        reply: oneshot::Sender<Result<String, SessionError>>,
    },
    Enqueue {
        agent: Agent,
        expected: Option<LiveDelivery>,
        stops: Vec<AbortSignal>,
        input: QueuedInput,
        reply: oneshot::Sender<Result<PromptOutcome, SessionError>>,
    },
    ActivateIdleQueue {
        agent: Agent,
        reply: oneshot::Sender<Result<(), SessionError>>,
    },
    MessageStarted {
        message: Message,
        agent: pi_agent::WeakAgent,
        reply: oneshot::Sender<Option<QueueSnapshot>>,
    },
    MessageEnded {
        message: Message,
        active_tools: Option<Vec<String>>,
        reply: oneshot::Sender<Result<MessageCommit, SessionError>>,
    },
    ClearQueue {
        agent: Agent,
        reply: oneshot::Sender<Result<QueueSnapshot, SessionError>>,
    },
    EditQueue {
        agent: Agent,
        entry_id: String,
        before: Option<Option<String>>,
        reply: oneshot::Sender<Result<(), SessionError>>,
    },
    FinishRun {
        agent: Agent,
        run_id: String,
        stop: Result<(AgentLoopStop, Option<pi_core::SuspendReason>), String>,
        reply: oneshot::Sender<Result<(), SessionError>>,
    },
    AbsorbAbandonedQueues {
        missing_initial_messages: Vec<ProvisionedEntry>,
        reply: oneshot::Sender<Result<(), SessionError>>,
    },
    ResumeExistingRun {
        op: Box<LaneOperationState>,
        generation: u64,
        agent: Agent,
        reply: oneshot::Sender<Result<(), SessionError>>,
    },
    RecordStepAttemptForRun {
        run_id: String,
        step: StepKind,
        compaction_reason: Option<crate::CompactionReason>,
        reply: oneshot::Sender<Result<String, SessionError>>,
    },
    RecordAssistantStepAttempt {
        reply: oneshot::Sender<Result<Option<String>, String>>,
    },
    RecordToolBatchStarted {
        intents: Vec<pi_agent::ToolExecutionIntent>,
        reply: oneshot::Sender<Result<Vec<String>, String>>,
    },
    BeginStandaloneOperation {
        op_id: String,
        source_leaf_id: Option<String>,
        intent: OperationIntent,
        step: StepKind,
        result_entry_id: String,
        compaction_reason: Option<crate::CompactionReason>,
        reply: oneshot::Sender<Result<bool, SessionError>>,
    },
    FinishStandaloneOperation {
        op_id: String,
        outcome: OperationOutcome,
        error: Option<OperationError>,
        reply: oneshot::Sender<Result<(), SessionError>>,
    },
}

/// Single sequential per-session actor owning `LaneState`, active run, and durable queues.
pub(crate) struct SessionActor {
    log: SessionStore,
    events: Arc<AgentSessionEventHub>,
    tool_selection: Arc<ToolSelection>,
    phase: watch::Sender<ActivityPhase>,
    view: Arc<ArcSwap<ActorReadView>>,
    lane_state: LaneState,
    active_run: Option<ActiveSessionRun>,
    recovered_queue: Vec<PendingSessionMessage>,
}

impl SessionActor {
    fn queue_snapshot(&self) -> QueueSnapshot {
        let items = self
            .recovered_queue
            .iter()
            .chain(self.active_run.iter().flat_map(|run| run.pending.iter()));
        queue_snapshot(items)
    }

    fn publish_view(&self) {
        let (
            active_run_id,
            active_generation,
            started_user_displays,
            last_assistant_entry_id,
            last_turn_tool_result_ids,
            has_live_queued,
        ) = match &self.active_run {
            Some(run) => {
                let displays = run
                    .pending
                    .iter()
                    .filter(|p| p.started && matches!(p.message, Message::User(_)))
                    .filter_map(|p| {
                        clone_message(&p.message)
                            .ok()
                            .map(|msg| (msg, p.display_text.clone()))
                    })
                    .collect();
                let live_queued = run.pending.iter().any(|item| item.kind.is_some());
                (
                    Some(run.id.clone()),
                    Some(run.generation),
                    displays,
                    run.last_assistant_entry_id.clone(),
                    run.last_turn_tool_result_ids.clone(),
                    live_queued,
                )
            }
            None => (None, None, Vec::new(), None, HashMap::new(), false),
        };
        let next_queued = self.recovered_queue.first().and_then(|item| {
            clone_message(&item.message)
                .ok()
                .map(|msg| (item.target.id.clone(), msg))
        });
        let has_pending_messages = !self.recovered_queue.is_empty() || has_live_queued;
        self.view.store(Arc::new(ActorReadView {
            active_run_id,
            active_generation,
            has_pending_messages,
            next_queued,
            started_user_displays,
            last_assistant_entry_id,
            last_turn_tool_result_ids,
        }));
    }

    async fn apply_lane_action(
        &mut self,
        action: LaneAction,
        durability: CommitDurability,
    ) -> Result<smallvec::SmallVec<[LaneEffect; 2]>, SessionError> {
        let current_lane = self.lane_state.clone();
        let timestamp_ms = now_ms();
        let ((next_lane, effects), _) = self
            .log
            .commit_with_durability(durability, move |session_state| {
                let (next_lane, mutations, effects) = current_lane
                    .step_at_seq(session_state.sequence(), timestamp_ms, action)
                    .map_err(|err| HistoryError::InvalidPayload(err.to_string()))?;
                let batch = session_state.validate(mutations.into_vec())?;
                Ok(((next_lane, effects), batch))
            })
            .await?;
        self.lane_state = next_lane;
        Ok(effects)
    }

    async fn apply_lane_actions_batch(
        &mut self,
        actions: Vec<LaneAction>,
        durability: CommitDurability,
    ) -> Result<(), SessionError> {
        if actions.is_empty() {
            return Ok(());
        }
        let mut current_lane = self.lane_state.clone();
        let timestamp_ms = now_ms();
        let (next_lane, _) = self
            .log
            .commit_with_durability(durability, move |session_state| {
                let mut base_seq = session_state.sequence();
                let mut all_mutations = Vec::with_capacity(actions.len());
                for action in actions {
                    let (stepped, mutations, _) = current_lane
                        .step_at_seq(base_seq, timestamp_ms, action)
                        .map_err(|err| HistoryError::InvalidPayload(err.to_string()))?;
                    base_seq = base_seq.saturating_add(mutations.len() as u64);
                    all_mutations.extend(mutations);
                    current_lane = stepped;
                }
                let batch = session_state.validate(all_mutations)?;
                Ok((current_lane, batch))
            })
            .await?;
        self.lane_state = next_lane;
        Ok(())
    }

    async fn run(mut self, mut rx: mpsc::Receiver<SessionCommand>) {
        self.publish_view();
        while let Some(command) = rx.recv().await {
            match command {
                SessionCommand::BeginRun {
                    generation,
                    input,
                    reply,
                } => {
                    let res = self.handle_begin_run(generation, input).await;
                    self.publish_view();
                    let _ = reply.send(res);
                }
                SessionCommand::BeginQueued {
                    generation,
                    entry_id,
                    reply,
                } => {
                    let res = self.handle_begin_queued(generation, &entry_id).await;
                    self.publish_view();
                    let _ = reply.send(res);
                }
                SessionCommand::Enqueue {
                    agent,
                    expected,
                    stops,
                    input,
                    reply,
                } => {
                    let res = self.handle_enqueue(agent, expected, stops, input).await;
                    self.publish_view();
                    let _ = reply.send(res);
                }
                SessionCommand::ActivateIdleQueue { agent, reply } => {
                    let res = self.handle_activate_idle_queue(agent).await;
                    self.publish_view();
                    let _ = reply.send(res);
                }
                SessionCommand::MessageStarted {
                    message,
                    agent,
                    reply,
                } => {
                    let res = self.handle_message_started(&message, &agent);
                    self.publish_view();
                    let _ = reply.send(res);
                }
                SessionCommand::MessageEnded {
                    message,
                    active_tools,
                    reply,
                } => {
                    let res = self
                        .handle_message_ended(&message, active_tools.as_deref())
                        .await;
                    self.publish_view();
                    let _ = reply.send(res);
                }
                SessionCommand::ClearQueue { agent, reply } => {
                    let res = self.handle_clear_queue(agent).await;
                    self.publish_view();
                    let _ = reply.send(res);
                }
                SessionCommand::EditQueue {
                    agent,
                    entry_id,
                    before,
                    reply,
                } => {
                    let res = self.handle_edit_queue(agent, &entry_id, before).await;
                    self.publish_view();
                    let _ = reply.send(res);
                }
                SessionCommand::FinishRun {
                    agent,
                    run_id,
                    stop,
                    reply,
                } => {
                    let res = self.handle_finish_run(&agent, &run_id, stop).await;
                    self.publish_view();
                    let _ = reply.send(res);
                }
                SessionCommand::AbsorbAbandonedQueues {
                    missing_initial_messages,
                    reply,
                } => {
                    let res = self
                        .handle_absorb_abandoned_queues(missing_initial_messages)
                        .await;
                    self.publish_view();
                    let _ = reply.send(res);
                }
                SessionCommand::ResumeExistingRun {
                    op,
                    generation,
                    agent,
                    reply,
                } => {
                    let res = self.handle_resume_existing_run(*op, generation, &agent);
                    self.publish_view();
                    let _ = reply.send(res);
                }
                SessionCommand::RecordStepAttemptForRun {
                    run_id,
                    step,
                    compaction_reason,
                    reply,
                } => {
                    let res = self
                        .handle_record_step_attempt_for_run(&run_id, step, compaction_reason)
                        .await;
                    let _ = reply.send(res);
                }
                SessionCommand::RecordAssistantStepAttempt { reply } => {
                    let res = self.handle_record_assistant_step_attempt().await;
                    self.publish_view();
                    let _ = reply.send(res);
                }
                SessionCommand::RecordToolBatchStarted { intents, reply } => {
                    let res = self.handle_record_tool_batch_started(intents).await;
                    self.publish_view();
                    let _ = reply.send(res);
                }
                SessionCommand::BeginStandaloneOperation {
                    op_id,
                    source_leaf_id,
                    intent,
                    step,
                    result_entry_id,
                    compaction_reason,
                    reply,
                } => {
                    let res = self
                        .handle_begin_standalone_operation(
                            op_id,
                            source_leaf_id,
                            intent,
                            step,
                            result_entry_id,
                            compaction_reason,
                        )
                        .await;
                    self.publish_view();
                    let _ = reply.send(res);
                }
                SessionCommand::FinishStandaloneOperation {
                    op_id,
                    outcome,
                    error,
                    reply,
                } => {
                    let res = self
                        .handle_finish_standalone_operation(&op_id, outcome, error)
                        .await;
                    self.publish_view();
                    let _ = reply.send(res);
                }
            }
        }
    }

    async fn handle_begin_run(
        &mut self,
        generation: u64,
        input: Vec<(Message, AgentMessage, String)>,
    ) -> Result<String, SessionError> {
        if self.active_run.is_some() {
            return Err(SessionError::Busy);
        }
        let run_id = next_unique_id("run");
        let original_prompt = input.iter().map(|(_, wire, _)| wire.clone()).collect();
        let pending = input
            .into_iter()
            .map(|(message, wire, display_text)| PendingSessionMessage {
                kind: None,
                run_id: Some(run_id.clone()),
                display_text,
                message,
                target: ProvisionedEntry {
                    id: next_unique_id("entry"),
                    entry: Arc::new(SessionEntry::message(wire)),
                },
                deliver_on_prompt: false,
                started: false,
            })
            .collect::<Vec<_>>();
        self.lane_state.leaf_id = self.log.leaf_id();
        self.lane_state.operation = None;
        self.apply_lane_action(
            LaneAction::BeginOperation {
                run_id: run_id.clone(),
                source_leaf_id: self.log.leaf_id(),
                intent: OperationIntent::Run {
                    original_prompt,
                    initial_messages: pending.iter().map(|item| item.target.clone()).collect(),
                    system_prompt_override: None,
                    resume_data: None,
                },
            },
            CommitDurability::Buffered,
        )
        .await?;
        self.active_run = Some(ActiveSessionRun {
            id: run_id.clone(),
            generation,
            pending,
            provisioned_assistant_entry_id: None,
            last_assistant_entry_id: None,
            last_turn_tool_result_ids: HashMap::new(),
            provisioned_tool_results: Vec::new(),
            pending_durable_tool_flush: false,
        });
        self.phase.send_replace(ActivityPhase::Running);
        Ok(run_id)
    }

    async fn handle_begin_queued(
        &mut self,
        generation: u64,
        entry_id: &str,
    ) -> Result<String, SessionError> {
        if self.active_run.is_some() {
            return Err(SessionError::Busy);
        }
        let index = self
            .recovered_queue
            .iter()
            .position(|item| item.target.id == entry_id)
            .ok_or_else(|| {
                SessionError::invalid_payload("Queued input changed before it could start")
            })?;
        let mut item = self.recovered_queue[index].try_clone()?;
        let run_id = next_unique_id("run");
        let original_prompt = vec![agent_message(clone_message(&item.message)?)?];
        self.lane_state.leaf_id = self.log.leaf_id();
        self.lane_state.operation = None;
        self.apply_lane_action(
            LaneAction::BeginOperation {
                run_id: run_id.clone(),
                source_leaf_id: self.log.leaf_id(),
                intent: OperationIntent::Run {
                    original_prompt,
                    initial_messages: vec![item.target.clone()],
                    system_prompt_override: None,
                    resume_data: None,
                },
            },
            CommitDurability::Buffered,
        )
        .await?;
        self.recovered_queue.remove(index);
        item.kind = Some(QueueKind::NextRun);
        item.run_id = None;
        item.deliver_on_prompt = false;
        self.active_run = Some(ActiveSessionRun {
            id: run_id.clone(),
            generation,
            pending: vec![item],
            provisioned_assistant_entry_id: None,
            last_assistant_entry_id: None,
            last_turn_tool_result_ids: HashMap::new(),
            provisioned_tool_results: Vec::new(),
            pending_durable_tool_flush: false,
        });
        self.phase.send_replace(ActivityPhase::Running);
        self.events.publish_queue(self.queue_snapshot());
        Ok(run_id)
    }

    async fn handle_enqueue(
        &mut self,
        agent: Agent,
        expected: Option<LiveDelivery>,
        stops: Vec<AbortSignal>,
        input: QueuedInput,
    ) -> Result<PromptOutcome, SessionError> {
        if stops.iter().any(AbortSignal::is_aborted) {
            return Err(SessionError::Cancelled("session message"));
        }
        let idle_delivery =
            input.kind != QueueKind::NextRun && self.active_run.is_none() && expected.is_none();
        let run_id = if input.kind == QueueKind::NextRun || idle_delivery {
            None
        } else {
            let run = self.active_run.as_ref().ok_or(SessionError::Busy)?;
            if expected
                .as_ref()
                .is_some_and(|exp| exp.run_id != run.id || exp.generation != run.generation)
            {
                return Err(SessionError::Busy);
            }
            Some(run.id.clone())
        };
        let target = ProvisionedEntry {
            id: next_unique_id("entry"),
            entry: input.entry,
        };
        let cloned_message = clone_message(&input.message)?;
        let durable_queue = if idle_delivery {
            QueueKind::NextRun
        } else {
            input.kind
        };
        if self.active_run.is_some() && self.lane_state.operation.is_none() {
            // Tests calling `begin(Running)` without `begin_run` keep lane_state idle.
            append_queue_enqueued(&self.log, durable_queue, run_id.clone(), &target).await?;
        } else {
            self.apply_lane_action(
                LaneAction::Enqueue {
                    record_id: next_unique_id("queue"),
                    queue: durable_queue,
                    run_id: run_id.clone(),
                    target: target.clone(),
                },
                CommitDurability::Durable,
            )
            .await?;
        }
        let entry_id = target.id.clone();
        let is_user_queue = is_user_queue_message(&cloned_message);
        let new_pending = PendingSessionMessage {
            kind: Some(input.kind),
            run_id,
            display_text: input.display_text,
            message: cloned_message,
            target,
            deliver_on_prompt: input.kind != QueueKind::NextRun,
            started: false,
        };
        if input.kind == QueueKind::NextRun || idle_delivery {
            self.recovered_queue.push(new_pending);
        } else {
            self.active_run
                .as_mut()
                .expect("active run exists during live enqueue")
                .pending
                .push(new_pending);
        }
        if is_user_queue {
            self.events.publish_queue(self.queue_snapshot());
        }
        if !idle_delivery && let Some(destination) = queue_destination(input.kind, &input.message) {
            agent.enqueue_identified(entry_id.clone(), input.message, destination);
        }
        Ok(PromptOutcome::Queued {
            kind: input.kind,
            entry_id,
        })
    }

    async fn handle_activate_idle_queue(&mut self, agent: Agent) -> Result<(), SessionError> {
        let run_id = self
            .active_run
            .as_ref()
            .ok_or(SessionError::Busy)?
            .id
            .clone();
        let mut actions = Vec::new();
        let mut pending = Vec::new();
        for item in self
            .recovered_queue
            .iter()
            .filter(|item| item.deliver_on_prompt)
        {
            actions.push(LaneAction::CancelQueued {
                record_id: next_unique_id("queue-cancel"),
                run_id: None,
                entry_id: item.target.id.clone(),
            });
            let mut item = item.try_clone()?;
            item.target.id = next_unique_id("entry");
            item.run_id = Some(run_id.clone());
            actions.push(LaneAction::Enqueue {
                record_id: next_unique_id("queue"),
                queue: item.kind.expect("idle input has a queue"),
                run_id: Some(run_id.clone()),
                target: item.target.clone(),
            });
            pending.push(item);
        }
        if pending.is_empty() {
            return Ok(());
        }
        let retained = pending
            .iter()
            .map(PendingSessionMessage::try_clone)
            .collect::<Result<Vec<_>, _>>()?;
        self.apply_lane_actions_batch(actions, CommitDurability::Durable)
            .await?;
        let has_user_items = retained
            .iter()
            .any(|item| is_user_queue_message(&item.message));
        self.recovered_queue.retain(|item| !item.deliver_on_prompt);
        self.active_run
            .as_mut()
            .expect("admitted run")
            .pending
            .extend(retained);
        if has_user_items {
            self.events.publish_queue_with_origin(
                self.queue_snapshot(),
                crate::QueueUpdateOrigin::Retimed,
            );
        }
        for item in pending {
            let destination = queue_destination(
                item.kind.expect("idle live delivery has a queue"),
                &item.message,
            )
            .expect("idle live delivery is steer or follow-up");
            agent.enqueue_identified(item.target.id, item.message, destination);
        }
        Ok(())
    }

    fn handle_message_started(
        &mut self,
        message: &Message,
        agent: &pi_agent::WeakAgent,
    ) -> Option<QueueSnapshot> {
        let is_user = matches!(message, Message::User(_));
        if !is_user && !matches!(message, Message::Custom(_)) {
            return None;
        }
        let queued = agent.queued_message_ids()?;
        let pending = self
            .active_run
            .as_mut()?
            .pending
            .iter_mut()
            .find(|pending| {
                !pending.started
                    && !queued.contains(&pending.target.id)
                    && pending_message_matches(pending, message)
            })?;
        pending.started = true;
        let is_queued_user = is_user && pending.kind.is_some();
        let snapshot = is_queued_user.then(|| self.queue_snapshot());
        if let Some(ref queue) = snapshot {
            self.events.publish_queue(queue.clone());
        }
        snapshot
    }

    async fn handle_message_ended(
        &mut self,
        message: &Message,
        active_tools: Option<&[String]>,
    ) -> Result<MessageCommit, SessionError> {
        let selection = active_tools
            .map(|tools| {
                let previous = self.log.selected_active_tools()?;
                let desired = self.tool_selection.capture(previous.as_deref(), tools);
                let unchanged = previous.as_ref() == Some(&desired);
                Ok::<_, SessionError>((!unchanged).then_some(SessionEntry::ActiveToolsChange(
                    crate::ActiveToolsEntry {
                        active_tool_names: desired,
                    },
                )))
            })
            .transpose()?
            .flatten();
        let mut configuration = None;

        enum MessagePlan {
            Matched {
                run_id: String,
                target: ProvisionedEntry,
                replacement_needed: bool,
            },
            Unmatched {
                entry_id: String,
                durability: CommitDurability,
                defer_durable_tool_flush: bool,
                clear_pending_durable_tool_flush: bool,
            },
        }

        let plan = {
            let matched = self.active_run.as_ref().and_then(|run| {
                run.pending
                    .iter()
                    .position(|pending| {
                        pending.started && pending_message_matches(pending, message)
                    })
                    .or_else(|| {
                        run.pending
                            .iter()
                            .position(|pending| pending_message_matches(pending, message))
                    })
            });
            if let Some(index) = matched {
                let run = self
                    .active_run
                    .as_ref()
                    .expect("matched input has an active run");
                let pending = &run.pending[index];
                let mut target = pending.target.clone();
                let replacement_needed = !pending_message_equivalent(pending, message);
                if replacement_needed {
                    target.entry = shared_entry_for_message(message)?;
                }
                MessagePlan::Matched {
                    run_id: run.id.clone(),
                    target,
                    replacement_needed,
                }
            } else {
                let (
                    entry_id,
                    durability,
                    defer_durable_tool_flush,
                    clear_pending_durable_tool_flush,
                ) = match message {
                    Message::Assistant(_) => (
                        self.active_run
                            .as_ref()
                            .and_then(|run| run.provisioned_assistant_entry_id.clone())
                            .unwrap_or_else(|| next_unique_id("entry")),
                        CommitDurability::Durable,
                        false,
                        false,
                    ),
                    Message::ToolResult(tool_result) => {
                        let matched = self.active_run.as_ref().and_then(|run| {
                            run.provisioned_tool_results
                                .iter()
                                .find(|entry| {
                                    entry.tool_call_id == tool_result.tool_call_id.as_str()
                                })
                                .map(|entry| {
                                    (
                                        entry,
                                        run.provisioned_tool_results.len().saturating_sub(1),
                                        run.pending_durable_tool_flush,
                                    )
                                })
                        });
                        match matched {
                            Some((entry, remaining_after, had_pending_durable)) => {
                                let needs_durable =
                                    entry.replay != ToolReplay::Safe || had_pending_durable;
                                if !needs_durable {
                                    (
                                        entry.entry_id.clone(),
                                        CommitDurability::Buffered,
                                        false,
                                        false,
                                    )
                                } else if remaining_after > 0 && selection.is_none() {
                                    (
                                        entry.entry_id.clone(),
                                        CommitDurability::Buffered,
                                        true,
                                        false,
                                    )
                                } else {
                                    (
                                        entry.entry_id.clone(),
                                        CommitDurability::Durable,
                                        false,
                                        true,
                                    )
                                }
                            }
                            None => (
                                next_unique_id("entry"),
                                CommitDurability::Durable,
                                false,
                                true,
                            ),
                        }
                    }
                    Message::System(_) => (
                        next_unique_id("entry"),
                        CommitDurability::Buffered,
                        false,
                        false,
                    ),
                    _ => (
                        next_unique_id("entry"),
                        CommitDurability::Durable,
                        false,
                        false,
                    ),
                };
                MessagePlan::Unmatched {
                    entry_id,
                    durability,
                    defer_durable_tool_flush,
                    clear_pending_durable_tool_flush,
                }
            }
        };

        let (entry, queue) = match plan {
            MessagePlan::Matched {
                run_id,
                target,
                replacement_needed,
            } => {
                if replacement_needed {
                    if self.lane_state.operation.is_some() {
                        self.apply_lane_action(
                            LaneAction::DeferWrite {
                                record_id: next_unique_id("message-replacement"),
                                run_id,
                                target: target.clone(),
                            },
                            CommitDurability::Buffered,
                        )
                        .await?;
                    } else {
                        self.log
                            .append_record_with_durability(
                                NewLaneRecord {
                                    id: next_unique_id("message-replacement"),
                                    lane: MAIN_LANE.to_string(),
                                    record: Arc::new(LaneRecordEntry::WriteDeferred {
                                        run_id,
                                        target: target.clone(),
                                    }),
                                },
                                CommitDurability::Buffered,
                            )
                            .await?;
                    }
                }
                let target_id = target.id.clone();
                let record = self
                    .log
                    .append_entry_with_durability(
                        target.clone(),
                        MAIN_LANE,
                        CommitDurability::Buffered,
                    )
                    .await?;
                if let Ok((next_lane, _, _)) = self.lane_state.clone().step_at_seq(
                    record.seq.saturating_sub(1),
                    record.timestamp_ms,
                    LaneAction::CommitEntry { target },
                ) {
                    self.lane_state = next_lane;
                }
                let run = self
                    .active_run
                    .as_mut()
                    .expect("matched input has an active run");
                let pos = run
                    .pending
                    .iter()
                    .position(|item| item.target.id == target_id)
                    .expect("actor preserves matched pending item");
                let pending = run.pending.remove(pos);
                let queue = (pending.kind.is_some()
                    && !pending.started
                    && is_user_queue_message(&pending.message))
                .then(|| self.queue_snapshot());
                (record, queue)
            }
            MessagePlan::Unmatched {
                entry_id,
                durability,
                defer_durable_tool_flush,
                clear_pending_durable_tool_flush,
            } => {
                let entry = shared_entry_for_message(message)?;
                let provisioned = ProvisionedEntry {
                    id: entry_id.clone(),
                    entry: Arc::clone(&entry),
                };
                let record = if let Some(selection) = selection {
                    let selection_prov = ProvisionedEntry {
                        id: next_unique_id("entry"),
                        entry: Arc::new(selection),
                    };
                    let mut records = self
                        .log
                        .append_provisioned_batch_records_with_durability(
                            [provisioned.clone(), selection_prov.clone()],
                            durability,
                        )
                        .await?;
                    configuration = records.pop();
                    let main_record = records.pop().expect("message batch has a result");
                    if let Ok((stepped, _, _)) = self.lane_state.clone().step_at_seq(
                        main_record.seq.saturating_sub(1),
                        main_record.timestamp_ms,
                        LaneAction::CommitEntry {
                            target: provisioned,
                        },
                    ) {
                        self.lane_state = stepped;
                        if let Some(cfg_rec) = &configuration {
                            self.lane_state.leaf_id = Some(cfg_rec.id.clone());
                        }
                    }
                    main_record
                } else {
                    let main_record = self
                        .log
                        .append_entry_with_durability(provisioned.clone(), MAIN_LANE, durability)
                        .await?;
                    if let Ok((stepped, _, _)) = self.lane_state.clone().step_at_seq(
                        main_record.seq.saturating_sub(1),
                        main_record.timestamp_ms,
                        LaneAction::CommitEntry {
                            target: provisioned,
                        },
                    ) {
                        self.lane_state = stepped;
                    }
                    main_record
                };
                if let Some(run) = self.active_run.as_mut() {
                    match message {
                        Message::Assistant(_) => {
                            if run.provisioned_assistant_entry_id.as_deref()
                                == Some(entry_id.as_str())
                            {
                                run.provisioned_assistant_entry_id = None;
                            }
                            run.last_assistant_entry_id = Some(record.id.clone());
                            run.last_turn_tool_result_ids.clear();
                        }
                        Message::ToolResult(tool_result) => {
                            run.last_turn_tool_result_ids
                                .insert(tool_result.tool_call_id.clone(), record.id.clone());
                            if let Some(pos) = run
                                .provisioned_tool_results
                                .iter()
                                .position(|e| e.tool_call_id == tool_result.tool_call_id.as_str())
                            {
                                run.provisioned_tool_results.remove(pos);
                            }
                            if defer_durable_tool_flush {
                                run.pending_durable_tool_flush = true;
                            } else if clear_pending_durable_tool_flush {
                                run.pending_durable_tool_flush = false;
                            }
                        }
                        _ => {}
                    }
                }
                (record, None)
            }
        };
        if matches!(message, Message::User(_) | Message::Assistant(_))
            && !self.log.is_materialized()
        {
            self.log.materialize().await?;
        }
        Ok(MessageCommit {
            entry,
            queue,
            configuration,
        })
    }

    async fn handle_clear_queue(&mut self, agent: Agent) -> Result<QueueSnapshot, SessionError> {
        if self.active_run.as_ref().is_some_and(|run| {
            run.pending.iter().any(|item| {
                !item.started
                    && item.kind == Some(QueueKind::NextRun)
                    && is_user_queue_message(&item.message)
            })
        }) {
            return Err(SessionError::Busy);
        }
        let cleared = self.queue_snapshot();
        let cancel_items: Vec<(Option<String>, String)> = self
            .recovered_queue
            .iter()
            .chain(self.active_run.iter().flat_map(|run| run.pending.iter()))
            .filter(|item| {
                !item.started && item.kind.is_some() && is_user_queue_message(&item.message)
            })
            .map(|item| (item.run_id.clone(), item.target.id.clone()))
            .collect();
        let cancellations: Vec<NewLaneRecord> = cancel_items
            .iter()
            .map(|(run_id, entry_id)| NewLaneRecord {
                id: next_unique_id("queue-cancel"),
                lane: MAIN_LANE.to_string(),
                record: Arc::new(LaneRecordEntry::QueueCancelled {
                    run_id: run_id.clone(),
                    entry_id: entry_id.clone(),
                }),
            })
            .collect();
        let live_ids = |kind| -> Vec<String> {
            self.active_run
                .iter()
                .flat_map(|run| &run.pending)
                .filter(|item| {
                    !item.started && item.kind == Some(kind) && is_user_queue_message(&item.message)
                })
                .map(|item| item.target.id.clone())
                .collect()
        };
        let steering_ids = live_ids(QueueKind::Steer);
        let follow_up_ids = live_ids(QueueKind::FollowUp);

        if self.active_run.is_some() {
            let log = self.log.clone();
            let claimed = agent
                .clear_identified_queues(&steering_ids, &follow_up_ids, || async move {
                    log.append_records_batch(cancellations)
                        .await
                        .map(|_| ())
                        .map_err(SessionError::from)
                })
                .await?;
            if !claimed {
                return Err(SessionError::Busy);
            }
            for (run_id, entry_id) in cancel_items {
                if let Ok((next_lane, _, _)) =
                    self.lane_state.clone().step(LaneAction::CancelQueued {
                        record_id: String::new(),
                        run_id,
                        entry_id,
                    })
                {
                    self.lane_state = next_lane;
                }
            }
        } else {
            let actions = cancel_items
                .into_iter()
                .map(|(run_id, entry_id)| LaneAction::CancelQueued {
                    record_id: next_unique_id("queue-cancel"),
                    run_id,
                    entry_id,
                })
                .collect();
            self.apply_lane_actions_batch(actions, CommitDurability::Durable)
                .await?;
        }

        self.recovered_queue
            .retain(|item| !is_user_queue_message(&item.message));
        if let Some(run) = &mut self.active_run {
            run.pending.retain(|item| {
                item.started || item.kind.is_none() || !is_user_queue_message(&item.message)
            });
        }
        self.events.publish_queue(self.queue_snapshot());
        Ok(cleared)
    }

    async fn handle_edit_queue(
        &mut self,
        agent: Agent,
        entry_id: &str,
        before: Option<Option<String>>,
    ) -> Result<(), SessionError> {
        let recovered = self
            .recovered_queue
            .iter()
            .any(|item| is_user_queue_message(&item.message) && item.target.id == entry_id);
        let kind = if recovered {
            QueueKind::NextRun
        } else {
            self.active_run
                .as_ref()
                .and_then(|run| {
                    run.pending
                        .iter()
                        .find(|item| {
                            !item.started
                                && is_user_queue_message(&item.message)
                                && item.target.id == entry_id
                                && item.run_id.is_some()
                        })
                        .and_then(|item| item.kind)
                })
                .ok_or_else(|| {
                    SessionError::invalid_payload(
                        "Queued input has already been consumed or changed",
                    )
                })?
        };
        let pending = if recovered {
            &self.recovered_queue
        } else {
            &self.active_run.as_ref().expect("live queued input").pending
        };
        let original = pending
            .iter()
            .filter(|item| {
                !item.started
                    && is_user_queue_message(&item.message)
                    && (recovered || item.kind == Some(kind))
            })
            .map(PendingSessionMessage::try_clone)
            .collect::<Result<Vec<_>, _>>()?;
        let mut replacement = original
            .iter()
            .map(PendingSessionMessage::try_clone)
            .collect::<Result<Vec<_>, _>>()?;
        let index = replacement
            .iter()
            .position(|item| item.target.id == entry_id)
            .expect("selected queued input");
        let item = replacement.remove(index);
        let mut records = Vec::new();
        let mut lane_actions = Vec::new();
        match before.as_ref() {
            None => {
                records.push(cancel_record(&item));
                lane_actions.push(LaneAction::CancelQueued {
                    record_id: next_unique_id("queue-cancel"),
                    run_id: item.run_id.clone(),
                    entry_id: item.target.id.clone(),
                });
            }
            Some(before) => {
                if before.as_deref() == Some(entry_id) {
                    return Ok(());
                }
                let index = match before.as_deref() {
                    Some(id) => replacement
                        .iter()
                        .position(|candidate| candidate.target.id == id)
                        .ok_or_else(|| {
                            SessionError::invalid_payload(
                                "Queue destination has changed or belongs to another delivery mode",
                            )
                        })?,
                    None => replacement.len(),
                };
                replacement.insert(index, item);
                if original
                    .iter()
                    .map(|item| &item.target.id)
                    .eq(replacement.iter().map(|item| &item.target.id))
                {
                    return Ok(());
                }
                records.extend(original.iter().map(cancel_record));
                lane_actions.extend(original.iter().map(|orig| LaneAction::CancelQueued {
                    record_id: next_unique_id("queue-cancel"),
                    run_id: orig.run_id.clone(),
                    entry_id: orig.target.id.clone(),
                }));
                for item in &mut replacement {
                    item.target.id = next_unique_id("entry");
                    if recovered {
                        if !item.deliver_on_prompt {
                            item.kind = Some(QueueKind::NextRun);
                        }
                        item.run_id = None;
                    }
                    records.push(NewLaneRecord {
                        id: next_unique_id("queue"),
                        lane: MAIN_LANE.into(),
                        record: Arc::new(LaneRecordEntry::QueueEnqueued {
                            queue: kind,
                            run_id: item.run_id.clone(),
                            target: item.target.clone(),
                        }),
                    });
                    lane_actions.push(LaneAction::Enqueue {
                        record_id: next_unique_id("queue"),
                        queue: kind,
                        run_id: item.run_id.clone(),
                        target: item.target.clone(),
                    });
                }
            }
        }

        if recovered {
            self.apply_lane_actions_batch(lane_actions, CommitDurability::Durable)
                .await?;
            self.recovered_queue
                .retain(|item| !is_user_queue_message(&item.message));
            self.recovered_queue.extend(replacement);
            self.events.publish_queue(self.queue_snapshot());
        } else {
            let destination = match kind {
                QueueKind::Steer => pi_agent::QueueDestination::Steering,
                QueueKind::FollowUp => pi_agent::QueueDestination::FollowUp,
                QueueKind::NextRun => return Err(SessionError::Busy),
            };
            let expected = original
                .iter()
                .map(|item| item.target.id.clone())
                .collect::<Vec<_>>();
            let messages = replacement
                .iter()
                .map(|item| Ok((item.target.id.clone(), clone_message(&item.message)?)))
                .collect::<Result<Vec<_>, SessionError>>()?;
            let log = self.log.clone();
            let claimed = agent
                .replace_identified_queue(destination, &expected, messages, || async move {
                    log.append_records_batch(records)
                        .await
                        .map(|_| ())
                        .map_err(SessionError::from)
                })
                .await?;
            if !claimed {
                return Err(SessionError::Busy);
            }
            for action in lane_actions {
                if let Ok((next_lane, _, _)) = self.lane_state.clone().step(action) {
                    self.lane_state = next_lane;
                }
            }
            let pending = &mut self.active_run.as_mut().expect("live queued input").pending;
            pending.retain(|item| {
                item.started || item.kind != Some(kind) || !is_user_queue_message(&item.message)
            });
            pending.extend(replacement);
            self.events.publish_queue(self.queue_snapshot());
        }
        Ok(())
    }

    async fn handle_finish_run(
        &mut self,
        agent: &Agent,
        run_id: &str,
        stop: Result<(AgentLoopStop, Option<pi_core::SuspendReason>), String>,
    ) -> Result<(), SessionError> {
        let before = self.queue_snapshot();
        let Some(run) = self.active_run.as_ref() else {
            return Err(SessionError::Runtime(
                "active session operation disappeared before completion".to_string(),
            ));
        };
        if run.id != run_id {
            return Err(SessionError::Runtime(
                "active session operation id changed before completion".to_string(),
            ));
        }
        let mut restored_uncommitted_delivery = false;
        let mut requeued_items = Vec::new();
        let mut requeue_actions = Vec::new();
        for item in run.pending.iter().filter(|item| item.kind.is_some()) {
            restored_uncommitted_delivery |= item.started;
            requeue_actions.push(LaneAction::CancelQueued {
                record_id: next_unique_id("queue-cancel"),
                run_id: item.run_id.clone(),
                entry_id: item.target.id.clone(),
            });
            let mut requeued = item.try_clone()?;
            requeued.target.id = next_unique_id("entry");
            requeued.run_id = None;
            requeued.started = false;
            requeue_actions.push(LaneAction::Enqueue {
                record_id: next_unique_id("queue"),
                queue: QueueKind::NextRun,
                run_id: None,
                target: requeued.target.clone(),
            });
            requeued_items.push(requeued);
        }

        let requeue_result = self
            .apply_lane_actions_batch(requeue_actions, CommitDurability::Durable)
            .await;

        {
            let run = self
                .active_run
                .take()
                .expect("actor preserves active run during finish_run");
            debug_assert_eq!(run.id, run_id);
            agent.clear_all_queues();
            if requeue_result.is_ok() {
                self.recovered_queue.extend(requeued_items);
            }
            let after = self.queue_snapshot();
            if after != before {
                let origin = if requeue_result.is_ok() && !restored_uncommitted_delivery {
                    crate::QueueUpdateOrigin::Retimed
                } else {
                    crate::QueueUpdateOrigin::Mutation
                };
                self.events.publish_queue_with_origin(after, origin);
            }
        }
        requeue_result?;

        let (outcome, error, suspend_reason) = match stop {
            Ok((loop_stop, suspended_outcome)) => match loop_stop {
                AgentLoopStop::Aborted => (OperationOutcome::Aborted, None, None),
                AgentLoopStop::ProviderError | AgentLoopStop::MaxToolIterations => (
                    OperationOutcome::Failed,
                    Some(OperationError {
                        code: "agent_run_failed".to_string(),
                        message: format!("agent run stopped with {loop_stop:?}"),
                    }),
                    None,
                ),
                AgentLoopStop::Suspended => {
                    if let Some(reason) = suspended_outcome {
                        (OperationOutcome::Suspended, None, Some(reason))
                    } else {
                        (OperationOutcome::Completed, None, None)
                    }
                }
                AgentLoopStop::Completed | AgentLoopStop::TerminatedByTools => {
                    (OperationOutcome::Completed, None, None)
                }
            },
            Err(error_message) => (
                OperationOutcome::Failed,
                Some(OperationError {
                    code: "session_run_failed".to_string(),
                    message: error_message,
                }),
                None,
            ),
        };
        if self
            .lane_state
            .operation
            .as_ref()
            .is_some_and(|op| op.id == run_id)
        {
            self.apply_lane_action(
                LaneAction::FinishOperation {
                    record_id: next_unique_id("run-finish"),
                    run_id: run_id.to_string(),
                    outcome,
                    error,
                    suspend_reason,
                },
                CommitDurability::Durable,
            )
            .await?;
        } else {
            self.log
                .append_record(NewLaneRecord {
                    id: next_unique_id("run-finish"),
                    lane: MAIN_LANE.to_string(),
                    record: Arc::new(LaneRecordEntry::OperationFinished {
                        run_id: run_id.to_string(),
                        outcome,
                        error,
                        suspend_reason,
                    }),
                })
                .await?;
            self.lane_state.operation = None;
        }
        Ok(())
    }

    async fn handle_begin_standalone_operation(
        &mut self,
        op_id: String,
        source_leaf_id: Option<String>,
        intent: OperationIntent,
        step: StepKind,
        result_entry_id: String,
        compaction_reason: Option<crate::CompactionReason>,
    ) -> Result<bool, SessionError> {
        if self.active_run.is_some()
            || self.lane_state.operation.is_some()
            || !self
                .log
                .find_open_operations(MAIN_LANE, Some(1))?
                .is_empty()
        {
            return Ok(false);
        }
        self.lane_state.leaf_id = self.log.leaf_id();
        self.apply_lane_actions_batch(
            vec![
                LaneAction::BeginOperation {
                    run_id: op_id.clone(),
                    source_leaf_id,
                    intent,
                },
                LaneAction::StepAttempt {
                    record_id: next_unique_id("step"),
                    run_id: op_id,
                    step,
                    attempt: 1,
                    result_entry_id,
                    compaction_reason,
                },
            ],
            CommitDurability::Durable,
        )
        .await?;
        Ok(true)
    }

    async fn handle_finish_standalone_operation(
        &mut self,
        op_id: &str,
        outcome: OperationOutcome,
        error: Option<OperationError>,
    ) -> Result<(), SessionError> {
        self.lane_state.leaf_id = self.log.leaf_id();
        if self
            .lane_state
            .operation
            .as_ref()
            .is_some_and(|op| op.id == op_id)
        {
            self.apply_lane_action(
                LaneAction::FinishOperation {
                    record_id: next_unique_id("op-finish"),
                    run_id: op_id.to_string(),
                    outcome,
                    error,
                    suspend_reason: None,
                },
                CommitDurability::Durable,
            )
            .await?;
        } else {
            self.log
                .append_record(NewLaneRecord {
                    id: next_unique_id("op-finish"),
                    lane: MAIN_LANE.to_string(),
                    record: Arc::new(LaneRecordEntry::OperationFinished {
                        run_id: op_id.to_string(),
                        outcome,
                        error,
                        suspend_reason: None,
                    }),
                })
                .await?;
            self.lane_state.operation = None;
        }
        Ok(())
    }

    async fn handle_absorb_abandoned_queues(
        &mut self,
        missing_initial_messages: Vec<ProvisionedEntry>,
    ) -> Result<(), SessionError> {
        let records = self.log.find_records(&crate::RecordQuery {
            order: crate::EntryOrder::OldestFirst,
            ..Default::default()
        })?;
        let recovered =
            RecoveredQueue::recover(&self.log, &records, missing_initial_messages).await?;
        let before = self.queue_snapshot();
        self.recovered_queue = recovered.0;
        self.lane_state.operation = None;
        self.lane_state.pending_next_run = self
            .recovered_queue
            .iter()
            .map(|item| item.target.clone())
            .collect();
        let after = self.queue_snapshot();
        if after != before {
            self.events
                .publish_queue_with_origin(after, crate::QueueUpdateOrigin::Mutation);
        }
        Ok(())
    }

    fn handle_resume_existing_run(
        &mut self,
        op: LaneOperationState,
        generation: u64,
        agent: &Agent,
    ) -> Result<(), SessionError> {
        if self.active_run.is_some() {
            return Err(SessionError::Busy);
        }
        let mut pending = Vec::new();
        for target in &op.pending_steer {
            if let Some(mut item) = pending_session_message(
                QueueKind::Steer,
                Some(op.id.clone()),
                target.clone(),
                None,
            )? {
                item.deliver_on_prompt = true;
                let destination = queue_destination(QueueKind::Steer, &item.message)
                    .expect("steer has a live queue destination");
                agent.enqueue_identified(
                    item.target.id.clone(),
                    clone_message(&item.message)?,
                    destination,
                );
                pending.push(item);
            }
        }
        for target in &op.pending_follow_up {
            if let Some(mut item) = pending_session_message(
                QueueKind::FollowUp,
                Some(op.id.clone()),
                target.clone(),
                None,
            )? {
                item.deliver_on_prompt = true;
                let destination = queue_destination(QueueKind::FollowUp, &item.message)
                    .expect("follow-up has a live queue destination");
                agent.enqueue_identified(
                    item.target.id.clone(),
                    clone_message(&item.message)?,
                    destination,
                );
                pending.push(item);
            }
        }

        let mut provisioned_tool_results = Vec::new();
        let last_assistant_entry_id = op.tool_batch.as_ref().map(|batch| {
            for call in &batch.calls {
                if !call.result_exists
                    && let Some(started) = &call.started
                    && let LaneRecordEntry::ToolStarted {
                        result_entry_id,
                        replay,
                        ..
                    } = started.record.as_ref()
                {
                    provisioned_tool_results.push(ProvisionedToolResult {
                        tool_call_id: call.tool_call.id.as_str().to_owned(),
                        entry_id: result_entry_id.clone(),
                        replay: *replay,
                    });
                }
            }
            batch.assistant_entry_id.clone()
        });

        let run_id = op.id.clone();
        self.lane_state.leaf_id = self.log.leaf_id();
        self.lane_state.operation = Some(op);
        self.active_run = Some(ActiveSessionRun {
            id: run_id,
            generation,
            pending,
            provisioned_assistant_entry_id: None,
            last_assistant_entry_id,
            last_turn_tool_result_ids: HashMap::new(),
            provisioned_tool_results,
            pending_durable_tool_flush: false,
        });
        self.phase.send_replace(ActivityPhase::Running);
        self.events.publish_queue(self.queue_snapshot());
        Ok(())
    }

    async fn handle_record_step_attempt_for_run(
        &mut self,
        run_id: &str,
        step: StepKind,
        compaction_reason: Option<crate::CompactionReason>,
    ) -> Result<String, SessionError> {
        let records = self.log.find_records(&crate::RecordQuery {
            lane: Some(MAIN_LANE.to_string()),
            run_id: Some(run_id.to_string()),
            record_type: Some(crate::LaneRecordType::StepAttempt),
            order: crate::EntryOrder::OldestFirst,
            ..Default::default()
        })?;
        let (attempt, result_entry_id) = match records.last().and_then(|record| {
            let LaneRecordEntry::StepAttempt {
                step: prev_step,
                attempt: prev_attempt,
                result_entry_id: prev_result_id,
                ..
            } = record.record.as_ref()
            else {
                return None;
            };
            Some((*prev_step, *prev_attempt, prev_result_id.clone()))
        }) {
            Some((prev_step, prev_attempt, prev_result_id))
                if prev_step == step && self.log.get_entry(&prev_result_id).is_none() =>
            {
                (prev_attempt.saturating_add(1), prev_result_id)
            }
            _ => (1, next_unique_id("entry")),
        };
        if self
            .lane_state
            .operation
            .as_ref()
            .is_some_and(|op| op.id == run_id)
        {
            self.apply_lane_action(
                LaneAction::StepAttempt {
                    record_id: next_unique_id("step"),
                    run_id: run_id.to_string(),
                    step,
                    attempt,
                    result_entry_id: result_entry_id.clone(),
                    compaction_reason,
                },
                CommitDurability::Buffered,
            )
            .await?;
        } else {
            self.log
                .append_record_with_durability(
                    NewLaneRecord {
                        id: next_unique_id("step"),
                        lane: MAIN_LANE.to_string(),
                        record: Arc::new(LaneRecordEntry::StepAttempt {
                            run_id: run_id.to_string(),
                            step,
                            attempt,
                            result_entry_id: result_entry_id.clone(),
                            compaction_reason,
                        }),
                    },
                    CommitDurability::Buffered,
                )
                .await?;
        }
        Ok(result_entry_id)
    }

    async fn handle_record_assistant_step_attempt(&mut self) -> Result<Option<String>, String> {
        let Some(run_id) = self.active_run.as_ref().map(|run| run.id.clone()) else {
            return Ok(None);
        };
        let needs_tool_flush = self
            .active_run
            .as_ref()
            .is_some_and(|run| run.id == run_id && run.pending_durable_tool_flush);
        if needs_tool_flush {
            self.log.sync().await.map_err(|err| err.to_string())?;
        }
        let result_entry_id = self
            .handle_record_step_attempt_for_run(&run_id, StepKind::Assistant, None)
            .await
            .map_err(|err| err.to_string())?;
        if let Some(run) = self.active_run.as_mut()
            && run.id == run_id
        {
            run.provisioned_assistant_entry_id = Some(result_entry_id.clone());
            run.provisioned_tool_results.clear();
            run.pending_durable_tool_flush = false;
        }
        Ok(Some(result_entry_id))
    }

    async fn handle_record_tool_batch_started(
        &mut self,
        intents: Vec<pi_agent::ToolExecutionIntent>,
    ) -> Result<Vec<String>, String> {
        if intents.is_empty() {
            return Ok(Vec::new());
        }
        let active_info = self.active_run.as_ref().and_then(|run| {
            let assistant_entry_id = run.last_assistant_entry_id.clone()?;
            Some((run.id.clone(), assistant_entry_id))
        });
        let Some((run_id, assistant_entry_id)) = active_info else {
            return Ok(intents.iter().map(|_| next_unique_id("entry")).collect());
        };
        let existing_records = self
            .log
            .find_records(&crate::RecordQuery {
                lane: Some(MAIN_LANE.to_string()),
                run_id: Some(run_id.clone()),
                record_type: Some(crate::LaneRecordType::ToolStarted),
                order: crate::EntryOrder::OldestFirst,
                ..Default::default()
            })
            .map_err(|err| err.to_string())?;

        let mut result_ids = Vec::with_capacity(intents.len());
        let mut lane_tools = Vec::new();
        let mut batch_durability = CommitDurability::Buffered;
        let mut registrations = Vec::with_capacity(intents.len());

        for intent in intents {
            let existing =
                existing_records
                    .iter()
                    .find_map(|record| match record.record.as_ref() {
                        LaneRecordEntry::ToolStarted {
                            assistant_entry_id: existing_assistant,
                            tool_index,
                            result_entry_id,
                            ..
                        } if existing_assistant == &assistant_entry_id
                            && *tool_index == intent.tool_index =>
                        {
                            Some(result_entry_id.clone())
                        }
                        _ => None,
                    });
            let result_entry_id = if let Some(existing_id) = existing {
                existing_id
            } else {
                let id = next_unique_id("entry");
                if intent.replay != ToolReplay::Safe {
                    batch_durability = CommitDurability::Durable;
                }
                let effective_args = if pi_core::json::raw_value_kind(&intent.effective_args)
                    == pi_core::json::JsonKind::Object
                {
                    intent.effective_args
                } else {
                    pi_core::json::parse_raw_value(b"{}").expect("static JSON is valid")
                };
                lane_tools.push(LaneToolIntent {
                    record_id: next_unique_id("tool-start"),
                    tool_index: intent.tool_index,
                    tool_call: ToolCall::new(
                        intent.tool_call_id.clone(),
                        intent.tool_name.clone(),
                        Arc::clone(&effective_args),
                    ),
                    effective_args,
                    result_entry_id: id.clone(),
                    replay: intent.replay,
                });
                id
            };
            registrations.push(ProvisionedToolResult {
                tool_call_id: intent.tool_call_id.as_str().to_owned(),
                entry_id: result_entry_id.clone(),
                replay: intent.replay,
            });
            result_ids.push(result_entry_id);
        }

        if !lane_tools.is_empty() {
            if self
                .lane_state
                .operation
                .as_ref()
                .is_some_and(|op| op.id == run_id)
            {
                self.apply_lane_action(
                    LaneAction::ToolBatchStarted {
                        run_id: run_id.clone(),
                        assistant_entry_id,
                        tools: lane_tools,
                    },
                    batch_durability,
                )
                .await
                .map_err(|err| err.to_string())?;
            } else {
                let new_records: Vec<NewLaneRecord> = lane_tools
                    .into_iter()
                    .map(|tool| NewLaneRecord {
                        id: tool.record_id,
                        lane: MAIN_LANE.to_string(),
                        record: Arc::new(LaneRecordEntry::ToolStarted {
                            run_id: run_id.clone(),
                            assistant_entry_id: assistant_entry_id.clone(),
                            tool_index: tool.tool_index,
                            tool_call_id: tool.tool_call.id.as_str().to_owned(),
                            tool_name: tool.tool_call.name,
                            effective_args: tool.effective_args,
                            result_entry_id: tool.result_entry_id,
                            replay: tool.replay,
                        }),
                    })
                    .collect();
                self.log
                    .append_records_batch_with_durability(new_records, batch_durability)
                    .await
                    .map_err(|err| err.to_string())?;
            }
        }

        if let Some(active_run) = self.active_run.as_mut()
            && active_run.id == run_id
        {
            for reg in registrations {
                if !active_run.provisioned_tool_results.iter().any(|existing| {
                    existing.tool_call_id == reg.tool_call_id && existing.entry_id == reg.entry_id
                }) {
                    active_run.provisioned_tool_results.push(reg);
                }
            }
        }
        Ok(result_ids)
    }
}

/// Handle to one session generation's [`SessionActor`] (`mpsc::channel(256)` + lock-free `ArcSwap` view).
pub(crate) struct SessionActorHandle {
    pub(crate) tool_selection: Arc<ToolSelection>,
    tx: mpsc::Sender<SessionCommand>,
    view: Arc<ArcSwap<ActorReadView>>,
    gate: Arc<tokio::sync::Mutex<()>>,
    phase: watch::Sender<ActivityPhase>,
    cancellation: parking_lot::Mutex<Cancellation>,
    run_flags: RunFlags,
}

impl SessionActorHandle {
    pub(crate) fn spawn(
        log: SessionStore,
        events: Arc<AgentSessionEventHub>,
        recovered_queue: RecoveredQueue,
        initial_lane_state: Option<LaneState>,
        tool_selection: Arc<ToolSelection>,
    ) -> Arc<Self> {
        let (phase, _) = watch::channel(ActivityPhase::Idle);
        let (tx, rx) = mpsc::channel(SESSION_ACTOR_MAILBOX_CAPACITY);
        let view = Arc::new(ArcSwap::from_pointee(ActorReadView::default()));
        let mut lane_state =
            initial_lane_state.unwrap_or_else(|| LaneState::new_idle(MAIN_LANE, log.leaf_id()));
        if lane_state.pending_next_run.is_empty() && !recovered_queue.0.is_empty() {
            lane_state.pending_next_run = recovered_queue
                .0
                .iter()
                .map(|item| item.target.clone())
                .collect();
        }
        let executor = log.executor().clone();
        let actor = SessionActor {
            log,
            events,
            tool_selection: Arc::clone(&tool_selection),
            phase: phase.clone(),
            view: Arc::clone(&view),
            lane_state,
            active_run: None,
            recovered_queue: recovered_queue.0,
        };
        actor.publish_view();
        drop(executor.spawn(actor.run(rx)));
        Arc::new(Self {
            tool_selection,
            tx,
            view,
            gate: Arc::new(tokio::sync::Mutex::new(())),
            phase,
            cancellation: parking_lot::Mutex::new(Cancellation::default()),
            run_flags: RunFlags::default(),
        })
    }

    async fn call<T>(
        &self,
        make_cmd: impl FnOnce(oneshot::Sender<Result<T, SessionError>>) -> SessionCommand,
    ) -> Result<T, SessionError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(make_cmd(reply_tx))
            .await
            .map_err(|_| SessionError::Closed)?;
        reply_rx.await.map_err(|_| SessionError::Closed)?
    }

    pub(crate) fn run_id(&self) -> Option<String> {
        self.view.load().active_run_id.clone()
    }

    pub(crate) fn delivery_target(&self) -> Result<LiveDelivery, SessionError> {
        if *self.phase.borrow() == ActivityPhase::Settling {
            return Err(SessionError::Busy);
        }
        let view = self.view.load();
        let run_id = view.active_run_id.clone().ok_or(SessionError::Busy)?;
        let generation = view.active_generation.ok_or(SessionError::Busy)?;
        Ok(LiveDelivery { run_id, generation })
    }

    pub(crate) async fn begin_text(
        &self,
        generation: u64,
        display: &str,
        text: &str,
        user_message: UserMessage,
    ) -> Result<String, SessionError> {
        let message = Message::user(user_message);
        let wire = if display == text {
            agent_message(clone_message(&message)?)?
        } else {
            AgentMessage::with_display_text(clone_message(&message)?, display)?
        };
        self.begin_run(generation, vec![(message, wire, display.to_owned())])
            .await
    }

    pub(crate) async fn begin_messages(
        &self,
        generation: u64,
        messages: &[Message],
    ) -> Result<String, SessionError> {
        if messages.is_empty() {
            return Err(SessionError::invalid_payload(
                "structured session prompt must contain at least one message",
            ));
        }
        let input = messages
            .iter()
            .map(|message| {
                Ok((
                    clone_message(message)?,
                    agent_message(clone_message(message)?)?,
                    message_display_text(message),
                ))
            })
            .collect::<Result<Vec<_>, SessionError>>()?;
        self.begin_run(generation, input).await
    }

    pub(crate) async fn begin_continuation(&self, generation: u64) -> Result<String, SessionError> {
        self.begin_run(generation, Vec::new()).await
    }

    async fn begin_run(
        &self,
        generation: u64,
        input: Vec<(Message, AgentMessage, String)>,
    ) -> Result<String, SessionError> {
        self.call(|reply| SessionCommand::BeginRun {
            generation,
            input,
            reply,
        })
        .await
    }

    pub(crate) fn next_queued(&self) -> Option<(String, Message)> {
        self.view.load().next_queued.as_ref().map(|(id, msg)| {
            (
                id.clone(),
                clone_message(msg).expect("queued messages pass bounded admission"),
            )
        })
    }

    pub(crate) async fn begin_queued(
        &self,
        generation: u64,
        entry_id: &str,
    ) -> Result<String, SessionError> {
        let entry_id = entry_id.to_owned();
        self.call(|reply| SessionCommand::BeginQueued {
            generation,
            entry_id,
            reply,
        })
        .await
    }

    #[cfg(test)]
    pub(crate) async fn enqueue_message(
        &self,
        agent: &Agent,
        message: Message,
        kind: QueueKind,
    ) -> Result<PromptOutcome, SessionError> {
        self.enqueue_message_until_stop(agent, message, kind, Vec::new())
            .await
    }

    pub(crate) async fn enqueue_message_until_stop(
        &self,
        agent: &Agent,
        message: Message,
        kind: QueueKind,
        stops: Vec<AbortSignal>,
    ) -> Result<PromptOutcome, SessionError> {
        let display_text = message_display_text(&message);
        let entry = shared_entry_for_message(&message)?;
        let agent = agent.clone();
        self.call(|reply| SessionCommand::Enqueue {
            agent,
            expected: None,
            stops,
            input: QueuedInput {
                kind,
                display_text,
                message,
                entry,
            },
            reply,
        })
        .await
    }

    pub(crate) async fn enqueue_text(
        &self,
        agent: &Agent,
        target: Option<LiveDelivery>,
        kind: QueueKind,
        input: QueuedTextOutcome,
    ) -> Result<PromptOutcome, SessionError> {
        let QueuedTextOutcome::Message {
            generation,
            display_text,
            text,
            images,
        } = input
        else {
            return Ok(PromptOutcome::Handled);
        };
        if target
            .as_ref()
            .is_some_and(|target| generation != target.generation)
        {
            return Err(SessionError::Busy);
        }
        let message = Message::user(input_user_message(&text, &images, now_ms()));
        let wire = if display_text == text {
            agent_message(clone_message(&message)?)?
        } else {
            AgentMessage::with_display_text(clone_message(&message)?, &display_text)?
        };
        let agent = agent.clone();
        self.call(|reply| SessionCommand::Enqueue {
            agent,
            expected: target,
            stops: Vec::new(),
            input: QueuedInput {
                kind,
                display_text,
                message,
                entry: Arc::new(SessionEntry::message(wire)),
            },
            reply,
        })
        .await
    }

    pub(crate) async fn activate_idle_queue(&self, agent: &Agent) -> Result<(), SessionError> {
        let agent = agent.clone();
        self.call(|reply| SessionCommand::ActivateIdleQueue { agent, reply })
            .await
    }

    pub(crate) fn display_text(&self, event: &AgentEvent) -> Option<String> {
        let message = match event {
            AgentEvent::MessageStart {
                message: message @ Message::User(_),
            }
            | AgentEvent::MessageEnd {
                message: message @ Message::User(_),
            } => message,
            _ => return None,
        };
        let view = self.view.load();
        view.started_user_displays
            .iter()
            .find(|(expected, _)| match (expected, message) {
                (Message::User(exp), Message::User(act)) => exp.content == act.content,
                _ => false,
            })
            .map(|(_, display)| display.clone())
    }

    pub(crate) async fn message_started(
        &self,
        message: &Message,
        agent: &pi_agent::WeakAgent,
    ) -> Option<QueueSnapshot> {
        let is_user = matches!(message, Message::User(_));
        if !is_user && !matches!(message, Message::Custom(_)) {
            return None;
        }
        if is_user {
            self.run_flags.set_overflow_recovery_attempted(false);
        }
        let Ok(cloned) = clone_message(message) else {
            return None;
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(SessionCommand::MessageStarted {
                message: cloned,
                agent: agent.clone(),
                reply: reply_tx,
            })
            .await
            .ok()?;
        reply_rx.await.ok().flatten()
    }

    pub(crate) async fn message_ended(
        &self,
        message: &Message,
        active_tools: Option<&[String]>,
    ) -> Result<MessageCommit, SessionError> {
        let cloned = clone_message(message)?;
        let tools = active_tools.map(<[String]>::to_vec);
        let commit = self
            .call(|reply| SessionCommand::MessageEnded {
                message: cloned,
                active_tools: tools,
                reply,
            })
            .await?;
        if let Message::Assistant(assistant) = message
            && !matches!(
                assistant.stop_reason,
                pi_core::StopReason::Error | pi_core::StopReason::Length
            )
        {
            self.run_flags.set_overflow_recovery_attempted(false);
        }
        Ok(commit)
    }

    pub(crate) async fn clear_queue(&self, agent: &Agent) -> Result<QueueSnapshot, SessionError> {
        let agent = agent.clone();
        self.call(|reply| SessionCommand::ClearQueue { agent, reply })
            .await
    }

    pub(crate) async fn edit_queue(
        &self,
        agent: &Agent,
        entry_id: &str,
        before: Option<Option<&str>>,
    ) -> Result<(), SessionError> {
        let agent = agent.clone();
        let entry_id = entry_id.to_owned();
        let before = before.map(|opt| opt.map(str::to_owned));
        self.call(|reply| SessionCommand::EditQueue {
            agent,
            entry_id,
            before,
            reply,
        })
        .await
    }

    pub(crate) async fn finish_run(
        &self,
        agent: &Agent,
        run_id: &str,
        result: &Result<AgentLoopOutcome, SessionError>,
        suspended_outcome: Option<&pi_core::SuspendReason>,
    ) -> Result<(), SessionError> {
        self.phase.send_replace(ActivityPhase::Settling);
        let stop = match result {
            Ok(outcome) => Ok((outcome.stop, suspended_outcome.cloned())),
            Err(err) => Err(err.to_string()),
        };
        let agent = agent.clone();
        let run_id = run_id.to_owned();
        self.call(|reply| SessionCommand::FinishRun {
            agent,
            run_id,
            stop,
            reply,
        })
        .await
    }

    pub(crate) async fn absorb_abandoned_operation_queues(
        &self,
        missing_initial_messages: Vec<ProvisionedEntry>,
    ) -> Result<(), SessionError> {
        self.call(|reply| SessionCommand::AbsorbAbandonedQueues {
            missing_initial_messages,
            reply,
        })
        .await
    }

    pub(crate) async fn resume_existing_run(
        &self,
        op: &LaneOperationState,
        generation: u64,
        agent: &Agent,
    ) -> Result<(), SessionError> {
        self.run_flags
            .set_overflow_recovery_attempted(op.overflow_recovery_used);
        let op = Box::new(op.clone());
        let agent = agent.clone();
        self.call(|reply| SessionCommand::ResumeExistingRun {
            op,
            generation,
            agent,
            reply,
        })
        .await
    }

    pub(crate) async fn record_step_attempt_for_run(
        &self,
        run_id: &str,
        step: StepKind,
        compaction_reason: Option<crate::CompactionReason>,
    ) -> Result<String, SessionError> {
        let run_id = run_id.to_owned();
        self.call(|reply| SessionCommand::RecordStepAttemptForRun {
            run_id,
            step,
            compaction_reason,
            reply,
        })
        .await
    }

    pub(crate) async fn begin_standalone_operation(
        &self,
        op_id: String,
        source_leaf_id: Option<String>,
        intent: OperationIntent,
        step: StepKind,
        result_entry_id: String,
        compaction_reason: Option<crate::CompactionReason>,
    ) -> Result<bool, SessionError> {
        self.call(|reply| SessionCommand::BeginStandaloneOperation {
            op_id,
            source_leaf_id,
            intent,
            step,
            result_entry_id,
            compaction_reason,
            reply,
        })
        .await
    }

    pub(crate) async fn finish_standalone_operation(
        &self,
        op_id: &str,
        outcome: OperationOutcome,
        error: Option<OperationError>,
    ) -> Result<(), SessionError> {
        let op_id = op_id.to_owned();
        self.call(|reply| SessionCommand::FinishStandaloneOperation {
            op_id,
            outcome,
            error,
            reply,
        })
        .await
    }

    pub(crate) fn resolve_persisted_turn_entry_ids(
        &self,
        tool_results: &[pi_core::ToolResultMessage],
    ) -> Option<(String, Vec<String>)> {
        let view = self.view.load();
        let assistant_id = view.last_assistant_entry_id.clone()?;
        let mut resolved_tools = Vec::with_capacity(tool_results.len());
        for result in tool_results {
            let id = view
                .last_turn_tool_result_ids
                .get(&result.tool_call_id)?
                .clone();
            resolved_tools.push(id);
        }
        Some((assistant_id, resolved_tools))
    }

    pub(crate) async fn begin(&self, phase: ActivityPhase) -> ActivityGuard<'_> {
        let gate = self.gate.lock().await;
        self.run_flags.reset_for_new_run();
        self.phase.send_replace(phase);
        ActivityGuard {
            actor: self,
            _gate: gate,
        }
    }

    pub(crate) async fn begin_owned(self: &Arc<Self>, phase: ActivityPhase) -> OwnedActivityGuard {
        let gate = Arc::clone(&self.gate).lock_owned().await;
        self.run_flags.reset_for_new_run();
        self.phase.send_replace(phase);
        OwnedActivityGuard {
            actor: Arc::clone(self),
            _gate: gate,
        }
    }

    pub(crate) fn try_begin(&self) -> Result<ActivityGuard<'_>, SessionError> {
        let gate = self.gate.try_lock().map_err(|_| SessionError::Busy)?;
        self.phase.send_replace(ActivityPhase::Updating);
        Ok(ActivityGuard {
            actor: self,
            _gate: gate,
        })
    }

    pub(crate) fn try_begin_owned(self: &Arc<Self>) -> Result<OwnedActivityGuard, SessionError> {
        let gate = Arc::clone(&self.gate)
            .try_lock_owned()
            .map_err(|_| SessionError::Busy)?;
        self.phase.send_replace(ActivityPhase::Updating);
        Ok(OwnedActivityGuard {
            actor: Arc::clone(self),
            _gate: gate,
        })
    }

    pub(crate) fn is_idle(&self) -> bool {
        *self.phase.borrow() == ActivityPhase::Idle
    }

    pub(crate) fn is_summarizing(&self) -> bool {
        matches!(
            *self.phase.borrow(),
            ActivityPhase::Compacting | ActivityPhase::Summarizing
        )
    }

    pub(crate) async fn wait_for_idle(&self) {
        let mut phase = self.phase.subscribe();
        while *phase.borrow_and_update() != ActivityPhase::Idle {
            if phase.changed().await.is_err() {
                break;
            }
        }
    }

    pub(crate) fn phase(&self, phase: ActivityPhase) -> PhaseGuard<'_> {
        let previous = self.phase.send_replace(phase);
        PhaseGuard {
            actor: self,
            previous,
        }
    }

    pub(crate) fn accepts_live_messages(&self) -> bool {
        *self.phase.borrow() != ActivityPhase::Settling && self.view.load().active_run_id.is_some()
    }

    pub(crate) fn has_pending_messages(&self) -> bool {
        self.view.load().has_pending_messages
    }

    pub(crate) fn abort(&self) {
        self.run_flags.set_aborted();
        let cancellation = self.cancellation.lock();
        for handle in [
            &cancellation.agent,
            &cancellation.retry,
            &cancellation.compaction,
            &cancellation.boundary,
        ]
        .into_iter()
        .flatten()
        {
            handle.abort();
        }
    }

    pub(crate) fn is_aborted(&self) -> bool {
        self.run_flags.is_aborted()
    }

    pub(crate) fn stop(&self) {
        self.run_flags.set_stopped();
    }

    pub(crate) fn is_stopped(&self) -> bool {
        self.run_flags.is_stopped()
    }

    pub(crate) fn request_continuation(&self, requested: bool) {
        self.run_flags.request_continuation(requested);
    }

    pub(crate) fn take_continuation(&self) -> bool {
        self.run_flags.take_continuation()
    }

    pub(crate) fn start_overflow_recovery(&self) -> bool {
        self.run_flags.start_overflow_recovery()
    }

    pub(crate) fn retry_attempt(&self) -> u32 {
        self.run_flags.retry_attempt()
    }

    pub(crate) fn set_retry_attempt(&self, attempt: u32) {
        self.run_flags.set_retry_attempt(attempt);
    }

    pub(crate) fn register_cancellation(&self, stage: CancellationStage, handle: AbortHandle) {
        let mut cancellation = self.cancellation.lock();
        if self.is_aborted() {
            handle.abort();
        }
        *cancellation.slot(stage) = Some(handle);
    }

    pub(crate) fn cancellation(
        &self,
        stage: CancellationStage,
        handle: AbortHandle,
    ) -> CancellationGuard<'_> {
        self.register_cancellation(stage, handle);
        CancellationGuard { actor: self, stage }
    }

    pub(crate) fn begin_agent_cancellation(&self) -> (AbortHandle, CancellationGuard<'_>) {
        let (handle, _) = AbortHandle::new();
        let guard = self.cancellation(CancellationStage::Agent, handle.clone());
        (handle, guard)
    }

    pub(crate) fn clear_cancellation(&self, stage: CancellationStage) {
        self.cancellation.lock().slot(stage).take();
    }

    pub(crate) fn abort_stage(&self, stage: CancellationStage) {
        if let Some(handle) = self.cancellation.lock().slot(stage) {
            handle.abort();
        }
    }

    pub(crate) fn register_shell(
        &self,
        id: String,
        handle: AbortHandle,
    ) -> Result<(), SessionError> {
        let mut cancellation = self.cancellation.lock();
        if cancellation.shell.is_some() {
            return Err(SessionError::Busy);
        }
        cancellation.shell = Some((id, handle));
        Ok(())
    }

    pub(crate) fn abort_shell(&self) {
        if let Some((_, handle)) = &self.cancellation.lock().shell {
            handle.abort();
        }
    }

    pub(crate) fn clear_shell(&self, id: &str) {
        let mut cancellation = self.cancellation.lock();
        if cancellation
            .shell
            .as_ref()
            .is_some_and(|(current, _)| current == id)
        {
            cancellation.shell.take();
        }
    }
}

#[async_trait::async_trait]
impl pi_agent::ToolIntentSink for SessionActorHandle {
    async fn record_assistant_step_attempt(&self) -> Result<Option<String>, String> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(SessionCommand::RecordAssistantStepAttempt { reply: reply_tx })
            .await
            .map_err(|_| "session actor closed".to_string())?;
        reply_rx
            .await
            .map_err(|_| "session actor closed".to_string())?
    }

    async fn record_tool_started(
        &self,
        intent: pi_agent::ToolExecutionIntent,
    ) -> Result<String, String> {
        let mut ids = self.record_tool_batch_started(vec![intent]).await?;
        Ok(ids.pop().unwrap_or_else(|| next_unique_id("entry")))
    }

    async fn record_tool_batch_started(
        &self,
        intents: Vec<pi_agent::ToolExecutionIntent>,
    ) -> Result<Vec<String>, String> {
        if intents.is_empty() {
            return Ok(Vec::new());
        }
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(SessionCommand::RecordToolBatchStarted {
                intents,
                reply: reply_tx,
            })
            .await
            .map_err(|_| "session actor closed".to_string())?;
        reply_rx
            .await
            .map_err(|_| "session actor closed".to_string())?
    }
}

pub(crate) struct ActivityGuard<'a> {
    actor: &'a SessionActorHandle,
    _gate: tokio::sync::MutexGuard<'a, ()>,
}

impl Drop for ActivityGuard<'_> {
    fn drop(&mut self) {
        self.actor.set_retry_attempt(0);
        self.actor.phase.send_replace(ActivityPhase::Idle);
    }
}

pub(crate) struct OwnedActivityGuard {
    actor: Arc<SessionActorHandle>,
    _gate: tokio::sync::OwnedMutexGuard<()>,
}

impl Drop for OwnedActivityGuard {
    fn drop(&mut self) {
        self.actor.set_retry_attempt(0);
        self.actor.phase.send_replace(ActivityPhase::Idle);
    }
}

pub(crate) struct CancellationGuard<'a> {
    actor: &'a SessionActorHandle,
    stage: CancellationStage,
}

impl Drop for CancellationGuard<'_> {
    fn drop(&mut self) {
        self.actor.clear_cancellation(self.stage);
    }
}

pub(crate) struct PhaseGuard<'a> {
    actor: &'a SessionActorHandle,
    previous: ActivityPhase,
}

impl Drop for PhaseGuard<'_> {
    fn drop(&mut self) {
        self.actor.phase.send_replace(self.previous);
    }
}

/// Recovery can transfer pending input without exposing the live queue representation.
#[derive(Default)]
pub(crate) struct RecoveredQueue(Vec<PendingSessionMessage>);

impl RecoveredQueue {
    pub(crate) fn snapshot(&self) -> QueueSnapshot {
        queue_snapshot(self.0.iter())
    }

    pub(crate) async fn recover(
        log: &SessionStore,
        records: &[SharedLaneRecord],
        missing: Vec<ProvisionedEntry>,
    ) -> Result<Self, SessionError> {
        let mut recovered = recover_pending_queue(log, records)?;
        for item in &mut recovered {
            if item.run_id.is_some() {
                requeue_for_next_run(log, item).await?;
            }
        }
        for target in missing {
            if recovered.iter().any(|item| item.target.id == target.id) {
                continue;
            }
            append_queue_enqueued(log, QueueKind::NextRun, None, &target).await?;
            if let Some(item) = pending_session_message(QueueKind::NextRun, None, target, None)? {
                recovered.push(item);
            }
        }
        Ok(Self(recovered))
    }

    pub(crate) fn recover_idle_next_run(
        log: &SessionStore,
        records: &[SharedLaneRecord],
        open_operation: &LaneOperationState,
    ) -> Result<Self, SessionError> {
        let initial_ids: HashSet<&str> = match &open_operation.intent {
            OperationIntent::Run {
                initial_messages, ..
            } => initial_messages.iter().map(|t| t.id.as_str()).collect(),
            _ => HashSet::new(),
        };
        let recovered = recover_pending_queue(log, records)?
            .into_iter()
            .filter(|item| item.run_id.is_none() && !initial_ids.contains(item.target.id.as_str()))
            .collect();
        Ok(Self(recovered))
    }
}

fn clone_message(message: &Message) -> Result<Message, SessionError> {
    match message {
        Message::Assistant(message) => Ok(Message::Assistant(Arc::clone(message))),
        Message::ToolResult(message) => Ok(Message::ToolResult(Arc::clone(message))),
        Message::Custom(message) => Ok(Message::Custom(Arc::clone(message))),
        Message::System(_) | Message::User(_) => Ok(message.clone()),
    }
}

fn agent_message(message: Message) -> Result<AgentMessage, SessionError> {
    AgentMessage::from_message(message).map_err(Into::into)
}

fn shared_entry_for_message(message: &Message) -> Result<SharedSessionEntry, SessionError> {
    let entry = match message {
        Message::Custom(custom) => SessionEntry::clone_custom_message(custom.as_ref()),
        message => SessionEntry::message(agent_message(clone_message(message)?)?),
    };
    Ok(Arc::new(entry))
}

fn input_user_message(text: &str, images: &[ImageContent], timestamp_ms: i64) -> UserMessage {
    let mut content = vec![ContentBlock::Text(pi_core::TextContent::new(text))];
    content.extend(images.iter().cloned().map(ContentBlock::Image));
    UserMessage {
        content,
        timestamp_ms,
        display_text: None,
    }
}

fn message_display_text(message: &Message) -> String {
    let blocks = match message {
        Message::User(message) => message.content.as_slice(),
        Message::Custom(message) => match &message.content {
            pi_core::CustomMessageContent::Text(text) => return text.clone(),
            pi_core::CustomMessageContent::Blocks(blocks) => blocks.as_slice(),
        },
        Message::System(_) | Message::Assistant(_) | Message::ToolResult(_) => {
            return String::new();
        }
    };
    blocks
        .iter()
        .filter_map(|block| match block {
            ContentBlock::Text(text) => Some(text.text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn pending_message_matches(pending: &PendingSessionMessage, message: &Message) -> bool {
    match (&pending.message, message) {
        (Message::User(_), Message::User(_)) => true,
        (Message::System(expected), Message::System(actual)) => {
            expected.content == actual.content
                && expected.sections == actual.sections
                && expected.timestamp_ms == actual.timestamp_ms
        }
        (Message::Assistant(expected), Message::Assistant(actual)) => Arc::ptr_eq(expected, actual),
        (Message::ToolResult(expected), Message::ToolResult(actual)) => {
            Arc::ptr_eq(expected, actual)
        }
        (Message::Custom(expected), Message::Custom(actual)) => Arc::ptr_eq(expected, actual),
        _ => false,
    }
}

fn pending_message_equivalent(pending: &PendingSessionMessage, message: &Message) -> bool {
    match (&pending.message, message) {
        (Message::User(expected), Message::User(actual)) => expected.content == actual.content,
        (Message::System(expected), Message::System(actual)) => expected == actual,
        (Message::Assistant(expected), Message::Assistant(actual)) => Arc::ptr_eq(expected, actual),
        (Message::ToolResult(expected), Message::ToolResult(actual)) => {
            Arc::ptr_eq(expected, actual)
        }
        (Message::Custom(expected), Message::Custom(actual)) => Arc::ptr_eq(expected, actual),
        _ => false,
    }
}

async fn append_queue_enqueued(
    log: &SessionStore,
    kind: QueueKind,
    run_id: Option<String>,
    target: &ProvisionedEntry,
) -> Result<(), SessionError> {
    log.append_record(NewLaneRecord {
        id: next_unique_id("queue"),
        lane: MAIN_LANE.to_string(),
        record: Arc::new(LaneRecordEntry::QueueEnqueued {
            queue: kind,
            run_id,
            target: target.clone(),
        }),
    })
    .await?;
    Ok(())
}

async fn requeue_for_next_run(
    log: &SessionStore,
    item: &mut PendingSessionMessage,
) -> Result<(), SessionError> {
    let cancel = NewLaneRecord {
        id: next_unique_id("queue-cancel"),
        lane: MAIN_LANE.to_string(),
        record: Arc::new(LaneRecordEntry::QueueCancelled {
            run_id: item.run_id.clone(),
            entry_id: item.target.id.clone(),
        }),
    };
    let next_id = next_unique_id("entry");
    let mut next_target = item.target.clone();
    next_target.id = next_id.clone();
    let enqueue = NewLaneRecord {
        id: next_unique_id("queue"),
        lane: MAIN_LANE.to_string(),
        record: Arc::new(LaneRecordEntry::QueueEnqueued {
            queue: QueueKind::NextRun,
            run_id: None,
            target: next_target,
        }),
    };
    log.append_records_batch([cancel, enqueue]).await?;
    item.target.id = next_id;
    item.run_id = None;
    Ok(())
}

fn pending_session_message(
    kind: QueueKind,
    run_id: Option<String>,
    target: ProvisionedEntry,
    timestamp_ms: Option<i64>,
) -> Result<Option<PendingSessionMessage>, SessionError> {
    let (message, display_text) = match target.entry.as_ref() {
        SessionEntry::Message(message_entry) => {
            let Some(message) = message_entry.message.as_standard().cloned() else {
                return Ok(None);
            };
            if !matches!(message, Message::User(_)) {
                return Ok(None);
            }
            let display_text = message_entry
                .message
                .display_text()
                .map(str::to_string)
                .unwrap_or_else(|| message_display_text(&message));
            (message, display_text)
        }
        SessionEntry::CustomMessage(custom) => {
            let message = custom.to_message(timestamp_ms.unwrap_or_else(now_ms));
            let display_text = message_display_text(&message);
            (message, display_text)
        }
        _ => return Ok(None),
    };
    Ok(Some(PendingSessionMessage {
        kind: Some(kind),
        run_id,
        display_text,
        message,
        target,
        deliver_on_prompt: false,
        started: false,
    }))
}

fn recover_pending_queue(
    log: &SessionStore,
    records: &[SharedLaneRecord],
) -> Result<Vec<PendingSessionMessage>, SessionError> {
    let cancelled = records
        .iter()
        .filter_map(|record| match record.record.as_ref() {
            LaneRecordEntry::QueueCancelled { entry_id, .. } => Some(entry_id.as_str()),
            _ => None,
        })
        .collect::<HashSet<_>>();
    records
        .iter()
        .filter_map(|record| {
            let LaneRecordEntry::QueueEnqueued {
                queue,
                run_id,
                target,
            } = record.record.as_ref()
            else {
                return None;
            };
            if log.get_entry(&target.id).is_some() || cancelled.contains(target.id.as_str()) {
                return None;
            }
            pending_session_message(
                *queue,
                run_id.clone(),
                target.clone(),
                Some(record.timestamp_ms),
            )
            .transpose()
        })
        .collect()
}

fn is_user_queue_message(message: &Message) -> bool {
    matches!(message, Message::User(_))
}

fn queue_destination(kind: QueueKind, message: &Message) -> Option<pi_agent::QueueDestination> {
    match (kind, is_user_queue_message(message)) {
        (QueueKind::Steer, true) => Some(pi_agent::QueueDestination::Steering),
        (QueueKind::FollowUp, true) => Some(pi_agent::QueueDestination::FollowUp),
        (QueueKind::Steer, false) => Some(pi_agent::QueueDestination::SystemSteering),
        (QueueKind::FollowUp, false) => Some(pi_agent::QueueDestination::SystemFollowUp),
        (QueueKind::NextRun, _) => None,
    }
}

fn queue_snapshot<'a>(items: impl IntoIterator<Item = &'a PendingSessionMessage>) -> QueueSnapshot {
    let mut snapshot = QueueSnapshot::default();
    for item in items
        .into_iter()
        .filter(|item| !item.started && is_user_queue_message(&item.message))
    {
        if let Some(kind) = item.kind {
            snapshot.items.push(crate::QueuedMessageSnapshot {
                entry_id: item.target.id.clone(),
                kind: if item.run_id.is_none() && !item.deliver_on_prompt {
                    QueueKind::NextRun
                } else {
                    kind
                },
                text: item.display_text.clone(),
            });
        }
        match item.kind {
            Some(QueueKind::Steer) => snapshot.steering.push(item.display_text.clone()),
            Some(QueueKind::FollowUp | QueueKind::NextRun) => {
                snapshot.follow_up.push(item.display_text.clone());
            }
            None => {}
        }
    }
    snapshot
}

fn cancel_record(item: &PendingSessionMessage) -> NewLaneRecord {
    NewLaneRecord {
        id: next_unique_id("queue-cancel"),
        lane: MAIN_LANE.into(),
        record: Arc::new(LaneRecordEntry::QueueCancelled {
            run_id: item.run_id.clone(),
            entry_id: item.target.id.clone(),
        }),
    }
}
