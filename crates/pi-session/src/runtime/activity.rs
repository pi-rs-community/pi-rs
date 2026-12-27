use std::sync::{Arc, Mutex, MutexGuard};

use pi_agent::{Agent, AgentLoopOutcome, AgentLoopStop};
use pi_core::{
    AbortHandle, AbortSignal, AgentEvent, ContentBlock, ImageContent, Message, UserMessage,
};

use super::PromptOutcome;
use super::selection_intent::ToolSelection;
use super::state::RunFlags;
use crate::runtime::events::AgentSessionEventHub;
use crate::{
    AgentMessage, LaneRecordEntry, MAIN_LANE, NewLaneRecord, OperationError, OperationIntent,
    OperationOutcome, SessionEntry, SessionStore, SharedLaneRecord, SharedSessionEntry,
    SharedSessionRecord, next_unique_id, now_ms,
};
use pi_runtime::QueuedTextOutcome;
use tokio::sync::watch;

mod queue;

use crate::{ProvisionedEntry, QueueKind, QueueSnapshot, SessionError};

#[derive(Debug)]
struct PendingSessionMessage {
    kind: Option<QueueKind>,
    run_id: Option<String>,
    display_text: String,
    message: Message,
    target: ProvisionedEntry,
    /// Live steer/follow-up submissions may attach to the next explicit prompt
    /// when parked. Retiming preserves this intent; replay and explicit NextRun
    /// items keep their separate admission policy.
    deliver_on_prompt: bool,
    /// Delivery has started, so hide it from the editable queue. Keep its
    /// provisioned identity pending until the final hook-patched message commits.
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
    replay: pi_core::ToolReplay,
}

#[derive(Debug)]
struct ActiveSessionRun {
    id: String,
    generation: u64,
    pending: Vec<PendingSessionMessage>,
    provisioned_assistant_entry_id: Option<String>,
    last_assistant_entry_id: Option<String>,
    last_turn_tool_result_ids: std::collections::HashMap<pi_core::ToolCallId, String>,
    provisioned_tool_results: Vec<ProvisionedToolResult>,
    /// Tracks whether an intermediate non-safe tool result in the current parallel
    /// wave was buffered so the final result in the wave (or next turn boundary)
    /// commits with a single durable sync.
    pending_durable_tool_flush: bool,
}

#[derive(Debug, Default)]
struct ActivityState {
    active_run: Option<ActiveSessionRun>,
    recovered_queue: Vec<PendingSessionMessage>,
}

impl ActivityState {
    fn queue_snapshot(&self) -> QueueSnapshot {
        let items = self
            .recovered_queue
            .iter()
            .chain(self.active_run.iter().flat_map(|run| run.pending.iter()));
        queue_snapshot(items)
    }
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
pub(super) enum CancellationStage {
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

/// Owns operation admission and the complete product activity, including work
/// performed after the low-level Agent has finished. Durable delivery remains a
/// separate fact: a settling activity is busy but no longer accepts run input.
pub(super) struct SessionActivity {
    pub(super) tool_selection: Arc<ToolSelection>,
    log: SessionStore,
    events: Arc<AgentSessionEventHub>,
    gate: Arc<tokio::sync::Mutex<()>>,
    queue_gate: tokio::sync::Mutex<()>,
    phase: watch::Sender<ActivityPhase>,
    state: Mutex<ActivityState>,
    cancellation: Mutex<Cancellation>,
    run_flags: RunFlags,
}

impl SessionActivity {
    pub(super) fn new(
        log: SessionStore,
        events: Arc<AgentSessionEventHub>,
        recovered_queue: RecoveredQueue,
        tool_selection: Arc<ToolSelection>,
    ) -> Self {
        let (phase, _) = watch::channel(ActivityPhase::Idle);
        Self {
            tool_selection,
            log,
            events,
            gate: Arc::new(tokio::sync::Mutex::new(())),
            queue_gate: tokio::sync::Mutex::new(()),
            phase,
            state: Mutex::new(ActivityState {
                active_run: None,
                recovered_queue: recovered_queue.0,
            }),
            cancellation: Mutex::new(Cancellation::default()),
            run_flags: RunFlags::default(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, ActivityState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(super) fn run_id(&self) -> Option<String> {
        self.lock().active_run.as_ref().map(|run| run.id.clone())
    }

    pub(super) fn delivery_target(&self) -> Result<LiveDelivery, SessionError> {
        if *self.phase.borrow() == ActivityPhase::Settling {
            return Err(SessionError::Busy);
        }
        let state = self.lock();
        let run = state.active_run.as_ref().ok_or(SessionError::Busy)?;
        Ok(LiveDelivery {
            run_id: run.id.clone(),
            generation: run.generation,
        })
    }

    pub(super) async fn begin_text(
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

    pub(super) async fn begin_messages(
        &self,
        generation: u64,
        messages: &[Message],
    ) -> Result<String, SessionError> {
        if messages.is_empty() {
            return Err(SessionError::InvalidPayload(
                "structured session prompt must contain at least one message".into(),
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

    pub(super) async fn begin_continuation(&self, generation: u64) -> Result<String, SessionError> {
        self.begin_run(generation, Vec::new()).await
    }

    async fn begin_run(
        &self,
        generation: u64,
        input: Vec<(Message, AgentMessage, String)>,
    ) -> Result<String, SessionError> {
        let _queue = self.queue_gate.lock().await;
        if self.lock().active_run.is_some() {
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
        self.log
            .append_record_with_durability(
                NewLaneRecord {
                    id: run_id.clone(),
                    lane: MAIN_LANE.to_string(),
                    record: Arc::new(LaneRecordEntry::OperationStarted {
                        source_leaf_id: self.log.leaf_id(),
                        intent: OperationIntent::Run {
                            original_prompt,
                            initial_messages: pending
                                .iter()
                                .map(|item| item.target.clone())
                                .collect(),
                            system_prompt_override: None,
                            resume_data: None,
                        },
                    }),
                },
                crate::CommitDurability::Buffered,
            )
            .await?;
        {
            let mut state = self.lock();
            state.active_run = Some(ActiveSessionRun {
                id: run_id.clone(),
                generation,
                pending,
                provisioned_assistant_entry_id: None,
                last_assistant_entry_id: None,
                last_turn_tool_result_ids: std::collections::HashMap::new(),
                provisioned_tool_results: Vec::new(),
                pending_durable_tool_flush: false,
            });
            self.phase.send_replace(ActivityPhase::Running);
        }
        Ok(run_id)
    }

    #[cfg(test)]
    pub(super) async fn enqueue_message(
        self: &Arc<Self>,
        agent: &Agent,
        message: Message,
        kind: QueueKind,
    ) -> Result<PromptOutcome, SessionError> {
        self.enqueue_message_until_stop(agent, message, kind, Vec::new())
            .await
    }

    pub(super) async fn enqueue_message_until_stop(
        self: &Arc<Self>,
        agent: &Agent,
        message: Message,
        kind: QueueKind,
        stops: Vec<AbortSignal>,
    ) -> Result<PromptOutcome, SessionError> {
        let display_text = message_display_text(&message);
        let entry = shared_entry_for_message(&message)?;
        self.enqueue(
            agent,
            None,
            stops,
            QueuedInput {
                kind,
                display_text,
                message,
                entry,
            },
        )
        .await
    }

    pub(super) async fn enqueue_text(
        self: &Arc<Self>,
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
        self.enqueue(
            agent,
            target,
            Vec::new(),
            QueuedInput {
                kind,
                display_text,
                message,
                entry: Arc::new(SessionEntry::message(wire)),
            },
        )
        .await
    }

    async fn enqueue(
        self: &Arc<Self>,
        agent: &Agent,
        expected: Option<LiveDelivery>,
        stops: Vec<AbortSignal>,
        input: QueuedInput,
    ) -> Result<PromptOutcome, SessionError> {
        let activity = Arc::clone(self);
        let agent = agent.clone();
        let handle = self.log.executor().spawn(async move {
            let _queue = activity.queue_gate.lock().await;
            if stops.iter().any(AbortSignal::is_aborted) {
                return Err(SessionError::Cancelled("session message"));
            }
            let (idle_delivery, run_id) = {
                let state = activity.lock();
                let idle_delivery = input.kind != QueueKind::NextRun
                    && state.active_run.is_none()
                    && expected.is_none();
                let run_id = if input.kind == QueueKind::NextRun || idle_delivery {
                    None
                } else {
                    let run = state.active_run.as_ref().ok_or(SessionError::Busy)?;
                    if expected.as_ref().is_some_and(|expected| {
                        expected.run_id != run.id || expected.generation != run.generation
                    }) {
                        return Err(SessionError::Busy);
                    }
                    Some(run.id.clone())
                };
                (idle_delivery, run_id)
            };
            let target = ProvisionedEntry {
                id: next_unique_id("entry"),
                entry: input.entry,
            };
            let cloned_message = clone_message(&input.message)?;
            append_queue_enqueued(
                &activity.log,
                if idle_delivery {
                    QueueKind::NextRun
                } else {
                    input.kind
                },
                run_id.clone(),
                &target,
            )
            .await?;
            let entry_id = target.id.clone();
            {
                let _dispatch = activity.events.defer_observers();
                let mut state = activity.lock();
                let pending = if input.kind == QueueKind::NextRun || idle_delivery {
                    &mut state.recovered_queue
                } else {
                    &mut state
                        .active_run
                        .as_mut()
                        .expect("queue_gate preserves active run during enqueue")
                        .pending
                };
                let is_user_queue = is_user_queue_message(&cloned_message);
                pending.push(PendingSessionMessage {
                    kind: Some(input.kind),
                    run_id,
                    display_text: input.display_text,
                    message: cloned_message,
                    target,
                    deliver_on_prompt: input.kind != QueueKind::NextRun,
                    started: false,
                });
                // Keep closing/clearing delivery excluded until the Agent has received
                // this already-durable item. Product queue state precedes consumption.
                if is_user_queue {
                    activity.events.publish_queue(state.queue_snapshot());
                }
                if !idle_delivery
                    && let Some(destination) = queue_destination(input.kind, &input.message)
                {
                    agent.enqueue_identified(entry_id.clone(), input.message, destination);
                }
            }
            Ok(PromptOutcome::Queued {
                kind: input.kind,
                entry_id,
            })
        });
        handle
            .await
            .map_err(|err| SessionError::Runtime(format!("session queue task failed: {err}")))?
    }

    /// Binds idle queued input to the newly admitted run before the Agent can consume it.
    pub(super) async fn activate_idle_queue(
        self: &Arc<Self>,
        agent: &Agent,
    ) -> Result<(), SessionError> {
        let activity = Arc::clone(self);
        let agent = agent.clone();
        let handle = self.log.executor().spawn(async move {
            let _queue = activity.queue_gate.lock().await;
            let (entries, pending) = {
                let state = activity.lock();
                let run_id = state
                    .active_run
                    .as_ref()
                    .ok_or(SessionError::Busy)?
                    .id
                    .clone();
                let mut entries = Vec::new();
                let mut pending = Vec::new();
                for item in state
                    .recovered_queue
                    .iter()
                    .filter(|item| item.deliver_on_prompt)
                {
                    entries.push(NewLaneRecord {
                        id: next_unique_id("queue-cancel"),
                        lane: MAIN_LANE.into(),
                        record: Arc::new(LaneRecordEntry::QueueCancelled {
                            run_id: None,
                            entry_id: item.target.id.clone(),
                        }),
                    });
                    let mut item = item.try_clone()?;
                    item.target.id = next_unique_id("entry");
                    item.run_id = Some(run_id.clone());
                    entries.push(NewLaneRecord {
                        id: next_unique_id("queue"),
                        lane: MAIN_LANE.into(),
                        record: Arc::new(LaneRecordEntry::QueueEnqueued {
                            queue: item.kind.expect("idle input has a queue"),
                            run_id: Some(run_id.clone()),
                            target: item.target.clone(),
                        }),
                    });
                    pending.push(item);
                }
                (entries, pending)
            };
            if pending.is_empty() {
                return Ok(());
            }
            let retained = pending
                .iter()
                .map(PendingSessionMessage::try_clone)
                .collect::<Result<Vec<_>, _>>()?;
            activity.log.append_records_batch(entries).await?;
            {
                let _dispatch = activity.events.defer_observers();
                let mut state = activity.lock();
                let has_user_items = retained
                    .iter()
                    .any(|item| is_user_queue_message(&item.message));
                state.recovered_queue.retain(|item| !item.deliver_on_prompt);
                state
                    .active_run
                    .as_mut()
                    .expect("admitted run")
                    .pending
                    .extend(retained);
                // Only the journal identities/run association changed; the ordered
                // steering/follow-up lists are still the same pending input.
                if has_user_items {
                    activity.events.publish_queue_with_origin(
                        state.queue_snapshot(),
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
            }
            Ok(())
        });
        handle
            .await
            .map_err(|err| SessionError::Runtime(format!("session queue task failed: {err}")))?
    }

    pub(super) fn display_text(&self, event: &AgentEvent) -> Option<String> {
        let message = match event {
            AgentEvent::MessageStart {
                message: message @ Message::User(_),
            }
            | AgentEvent::MessageEnd {
                message: message @ Message::User(_),
            } => message,
            _ => return None,
        };
        self.lock()
            .active_run
            .as_ref()?
            .pending
            .iter()
            .find(|pending| pending.started && pending_message_matches(pending, message))
            .and_then(|pending| {
                pending_message_equivalent(pending, message).then(|| pending.display_text.clone())
            })
    }

    /// Publish live consumption before the user start event, without committing
    /// the provisional message or changing its durable recovery identity.
    pub(super) async fn message_started(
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
        let _queue = self.queue_gate.lock().await;
        let _dispatch = self.events.defer_observers();
        let mut state = self.lock();
        // Enqueue/edit/clear hold `queue_gate` across journal commits and Agent
        // queue updates. While this listener runs, the drained batch cannot
        // advance to another message.
        let queued = agent.queued_message_ids()?;
        let pending = state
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
        let snapshot = (is_user && pending.kind.is_some()).then(|| state.queue_snapshot());
        if let Some(ref queue) = snapshot {
            self.events.publish_queue(queue.clone());
        }
        snapshot
    }

    /// A pending item is acknowledged only after its final hook-patched message
    /// has committed. Provisioned identities and lazy materialization stay here.
    pub(super) async fn message_ended(
        &self,
        message: &Message,
        active_tools: Option<&[String]>,
    ) -> Result<MessageCommit, SessionError> {
        let _queue = self.queue_gate.lock().await;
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
                durability: crate::CommitDurability,
                defer_durable_tool_flush: bool,
                clear_pending_durable_tool_flush: bool,
            },
        }

        let plan = {
            let state = self.lock();
            let matched = state.active_run.as_ref().and_then(|run| {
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
                let run = state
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
                        state
                            .active_run
                            .as_ref()
                            .and_then(|run| run.provisioned_assistant_entry_id.clone())
                            .unwrap_or_else(|| next_unique_id("entry")),
                        crate::CommitDurability::Durable,
                        false,
                        false,
                    ),
                    Message::ToolResult(tool_result) => {
                        let matched = state.active_run.as_ref().and_then(|run| {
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
                                let needs_durable = entry.replay != pi_core::ToolReplay::Safe
                                    || had_pending_durable;
                                if !needs_durable {
                                    (
                                        entry.entry_id.clone(),
                                        crate::CommitDurability::Buffered,
                                        false,
                                        false,
                                    )
                                } else if remaining_after > 0 && selection.is_none() {
                                    (
                                        entry.entry_id.clone(),
                                        crate::CommitDurability::Buffered,
                                        true,
                                        false,
                                    )
                                } else {
                                    (
                                        entry.entry_id.clone(),
                                        crate::CommitDurability::Durable,
                                        false,
                                        true,
                                    )
                                }
                            }
                            None => (
                                next_unique_id("entry"),
                                crate::CommitDurability::Durable,
                                false,
                                true,
                            ),
                        }
                    }
                    Message::System(_) => (
                        next_unique_id("entry"),
                        crate::CommitDurability::Buffered,
                        false,
                        false,
                    ),
                    _ => (
                        next_unique_id("entry"),
                        crate::CommitDurability::Durable,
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
                            crate::CommitDurability::Buffered,
                        )
                        .await?;
                }
                let target_id = target.id.clone();
                let record = self
                    .log
                    .append_entry_with_durability(
                        target,
                        MAIN_LANE,
                        crate::CommitDurability::Buffered,
                    )
                    .await?;
                let queue = {
                    let mut state = self.lock();
                    let run = state
                        .active_run
                        .as_mut()
                        .expect("matched input has an active run");
                    let pos = run
                        .pending
                        .iter()
                        .position(|item| item.target.id == target_id)
                        .expect("queue_gate preserves matched pending item");
                    let pending = run.pending.remove(pos);
                    (pending.kind.is_some()
                        && !pending.started
                        && is_user_queue_message(&pending.message))
                    .then(|| state.queue_snapshot())
                };
                (record, queue)
            }
            MessagePlan::Unmatched {
                entry_id,
                durability,
                defer_durable_tool_flush,
                clear_pending_durable_tool_flush,
            } => {
                let entry = shared_entry_for_message(message)?;
                let record = if let Some(selection) = selection {
                    // The tool result and loadout share the normal journal batch.
                    // A resumed or branched session restores the selection record,
                    // never an inferred union of historical tool-result metadata.
                    let mut records = self
                        .log
                        .append_provisioned_batch_records_with_durability(
                            [
                                ProvisionedEntry {
                                    id: entry_id.clone(),
                                    entry,
                                },
                                ProvisionedEntry {
                                    id: next_unique_id("entry"),
                                    entry: Arc::new(selection),
                                },
                            ],
                            durability,
                        )
                        .await?;
                    configuration = records.pop();
                    records.pop().expect("message batch has a result")
                } else {
                    self.log
                        .append_entry_with_durability(
                            ProvisionedEntry {
                                id: entry_id.clone(),
                                entry,
                            },
                            MAIN_LANE,
                            durability,
                        )
                        .await?
                };
                {
                    let mut state = self.lock();
                    if let Some(run) = state.active_run.as_mut() {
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
                                if let Some(pos) =
                                    run.provisioned_tool_results.iter().position(|entry| {
                                        entry.tool_call_id == tool_result.tool_call_id.as_str()
                                    })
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
                }
                (record, None)
            }
        };
        if matches!(message, Message::User(_) | Message::Assistant(_))
            && !self.log.is_materialized()
        {
            self.log.materialize().await?;
        }
        if let Message::Assistant(message) = message
            && !matches!(
                message.stop_reason,
                pi_core::StopReason::Error | pi_core::StopReason::Length
            )
        {
            self.run_flags.set_overflow_recovery_attempted(false);
        }
        Ok(MessageCommit {
            entry,
            queue,
            configuration,
        })
    }

    /// Clears queued messages and returns their editor-ready text. The
    /// cancellation records make the same result survive process recovery.
    pub(super) async fn clear_queue(
        self: &Arc<Self>,
        agent: &Agent,
    ) -> Result<QueueSnapshot, SessionError> {
        let activity = Arc::clone(self);
        let agent = agent.clone();
        let handle = self.log.executor().spawn(async move {
            let _queue = activity.queue_gate.lock().await;
            let (has_active_run, cleared, cancellations, steering_ids, follow_up_ids) = {
                let state = activity.lock();
                if state.active_run.as_ref().is_some_and(|run| {
                    run.pending.iter().any(|item| {
                        !item.started
                            && item.kind == Some(QueueKind::NextRun)
                            && is_user_queue_message(&item.message)
                    })
                }) {
                    return Err(SessionError::Busy);
                }
                let cleared = state.queue_snapshot();
                let cancellations = state
                    .recovered_queue
                    .iter()
                    .chain(state.active_run.iter().flat_map(|run| run.pending.iter()))
                    .filter(|item| {
                        !item.started && item.kind.is_some() && is_user_queue_message(&item.message)
                    })
                    .map(|item| NewLaneRecord {
                        id: next_unique_id("queue-cancel"),
                        lane: MAIN_LANE.to_string(),
                        record: Arc::new(LaneRecordEntry::QueueCancelled {
                            run_id: item.run_id.clone(),
                            entry_id: item.target.id.clone(),
                        }),
                    })
                    .collect::<Vec<_>>();
                let live_ids = |kind| -> Vec<String> {
                    state
                        .active_run
                        .iter()
                        .flat_map(|run| &run.pending)
                        .filter(|item| {
                            !item.started
                                && item.kind == Some(kind)
                                && is_user_queue_message(&item.message)
                        })
                        .map(|item| item.target.id.clone())
                        .collect()
                };
                (
                    state.active_run.is_some(),
                    cleared,
                    cancellations,
                    live_ids(QueueKind::Steer),
                    live_ids(QueueKind::FollowUp),
                )
            };

            if has_active_run {
                let claimed = agent
                    .clear_identified_queues(&steering_ids, &follow_up_ids, || {
                        let log = activity.log.clone();
                        async move {
                            log.append_records_batch(cancellations)
                                .await
                                .map(|_| ())
                                .map_err(SessionError::from)
                        }
                    })
                    .await?;
                if !claimed {
                    return Err(SessionError::Busy);
                }
            } else {
                activity.log.append_records_batch(cancellations).await?;
            }

            {
                let _dispatch = activity.events.defer_observers();
                let mut state = activity.lock();
                state
                    .recovered_queue
                    .retain(|item| !is_user_queue_message(&item.message));
                if let Some(run) = &mut state.active_run {
                    run.pending.retain(|item| {
                        item.started || item.kind.is_none() || !is_user_queue_message(&item.message)
                    });
                }
                let snapshot = state.queue_snapshot();
                activity.events.publish_queue(snapshot);
            }
            Ok(cleared)
        });
        handle
            .await
            .map_err(|err| SessionError::Runtime(format!("session queue task failed: {err}")))?
    }

    pub(super) async fn finish_run(
        &self,
        agent: &Agent,
        run_id: &str,
        result: &Result<AgentLoopOutcome, SessionError>,
        suspended_outcome: Option<&pi_core::SuspendReason>,
    ) -> Result<(), SessionError> {
        self.phase.send_replace(ActivityPhase::Settling);
        let _queue = self.queue_gate.lock().await;
        let (before, restored_uncommitted_delivery, requeued_items, requeue_records) = {
            let activity = self.lock();
            let before = activity.queue_snapshot();
            let Some(run) = activity.active_run.as_ref() else {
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
            let mut requeue_records = Vec::new();
            for item in run.pending.iter().filter(|item| item.kind.is_some()) {
                restored_uncommitted_delivery |= item.started;
                requeue_records.push(NewLaneRecord {
                    id: next_unique_id("queue-cancel"),
                    lane: MAIN_LANE.to_string(),
                    record: Arc::new(LaneRecordEntry::QueueCancelled {
                        run_id: item.run_id.clone(),
                        entry_id: item.target.id.clone(),
                    }),
                });
                let mut requeued = item.try_clone()?;
                requeued.target.id = next_unique_id("entry");
                requeued.run_id = None;
                requeued.started = false;
                requeue_records.push(NewLaneRecord {
                    id: next_unique_id("queue"),
                    lane: MAIN_LANE.to_string(),
                    record: Arc::new(LaneRecordEntry::QueueEnqueued {
                        queue: QueueKind::NextRun,
                        run_id: None,
                        target: requeued.target.clone(),
                    }),
                });
                requeued_items.push(requeued);
            }
            (
                before,
                restored_uncommitted_delivery,
                requeued_items,
                requeue_records,
            )
        };

        let requeue_result = if !requeue_records.is_empty() {
            self.log.append_records_batch(requeue_records).await
        } else {
            Ok(Vec::new())
        };

        {
            let _dispatch = self.events.defer_observers();
            let mut activity = self.lock();
            let run = activity
                .active_run
                .take()
                .expect("queue_gate preserves active run during finish_run");
            debug_assert_eq!(run.id, run_id);
            agent.clear_all_queues();
            if requeue_result.is_ok() {
                activity.recovered_queue.extend(requeued_items);
            }
            let after = activity.queue_snapshot();
            if after != before {
                let origin = if requeue_result.is_ok() && !restored_uncommitted_delivery {
                    crate::QueueUpdateOrigin::Retimed
                } else {
                    // A failed delivery becomes visible again, or a failed requeue
                    // drops active-run items; either mutates the visible queue.
                    crate::QueueUpdateOrigin::Mutation
                };
                // Classify the operation, never equality of user payloads.
                self.events.publish_queue_with_origin(after, origin);
            }
        }
        requeue_result?;

        let (outcome, error, suspend_reason) = match result {
            Ok(outcome) => match outcome.stop {
                AgentLoopStop::Aborted => (OperationOutcome::Aborted, None, None),
                AgentLoopStop::ProviderError | AgentLoopStop::MaxToolIterations => (
                    OperationOutcome::Failed,
                    Some(OperationError {
                        code: "agent_run_failed".to_string(),
                        message: format!("agent run stopped with {:?}", outcome.stop),
                    }),
                    None,
                ),
                AgentLoopStop::Suspended => {
                    if let Some(reason) = suspended_outcome {
                        (OperationOutcome::Suspended, None, Some(reason.clone()))
                    } else {
                        (OperationOutcome::Completed, None, None)
                    }
                }
                AgentLoopStop::Completed | AgentLoopStop::TerminatedByTools => {
                    (OperationOutcome::Completed, None, None)
                }
            },
            Err(error) => (
                OperationOutcome::Failed,
                Some(OperationError {
                    code: "session_run_failed".to_string(),
                    message: error.to_string(),
                }),
                None,
            ),
        };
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
        Ok(())
    }

    pub(super) async fn absorb_abandoned_operation_queues(
        &self,
        missing_initial_messages: Vec<ProvisionedEntry>,
    ) -> Result<(), SessionError> {
        let _queue = self.queue_gate.lock().await;
        let records = self.log.find_records(&crate::RecordQuery {
            order: crate::EntryOrder::OldestFirst,
            ..Default::default()
        })?;
        let recovered =
            RecoveredQueue::recover(&self.log, &records, missing_initial_messages).await?;
        {
            let _dispatch = self.events.defer_observers();
            let mut activity = self.lock();
            let before = activity.queue_snapshot();
            activity.recovered_queue = recovered.0;
            let after = activity.queue_snapshot();
            if after != before {
                self.events
                    .publish_queue_with_origin(after, crate::QueueUpdateOrigin::Mutation);
            }
        }
        Ok(())
    }

    pub(super) async fn resume_existing_run(
        &self,
        op: &crate::LaneOperationState,
        generation: u64,
        agent: &Agent,
    ) -> Result<(), SessionError> {
        let _queue = self.queue_gate.lock().await;
        let _dispatch = self.events.defer_observers();
        let mut state = self.lock();
        if state.active_run.is_some() {
            return Err(SessionError::Busy);
        }
        self.run_flags
            .set_overflow_recovery_attempted(op.overflow_recovery_used);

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

        state.active_run = Some(ActiveSessionRun {
            id: op.id.clone(),
            generation,
            pending,
            provisioned_assistant_entry_id: None,
            last_assistant_entry_id,
            last_turn_tool_result_ids: std::collections::HashMap::new(),
            provisioned_tool_results,
            pending_durable_tool_flush: false,
        });
        self.phase.send_replace(ActivityPhase::Running);
        self.events.publish_queue(state.queue_snapshot());
        Ok(())
    }

    pub(super) async fn record_step_attempt_for_run(
        &self,
        run_id: &str,
        step: crate::StepKind,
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
                crate::CommitDurability::Buffered,
            )
            .await?;
        Ok(result_entry_id)
    }

    pub(super) async fn begin(&self, phase: ActivityPhase) -> ActivityGuard<'_> {
        let gate = self.gate.lock().await;
        self.run_flags.reset_for_new_run();
        self.phase.send_replace(phase);
        ActivityGuard {
            activity: self,
            _gate: gate,
        }
    }

    pub(super) async fn begin_owned(self: &Arc<Self>, phase: ActivityPhase) -> OwnedActivityGuard {
        let gate = Arc::clone(&self.gate).lock_owned().await;
        self.run_flags.reset_for_new_run();
        self.phase.send_replace(phase);
        OwnedActivityGuard {
            activity: Arc::clone(self),
            _gate: gate,
        }
    }

    pub(super) fn try_begin(&self) -> Result<ActivityGuard<'_>, SessionError> {
        let gate = self.gate.try_lock().map_err(|_| SessionError::Busy)?;
        self.phase.send_replace(ActivityPhase::Updating);
        Ok(ActivityGuard {
            activity: self,
            _gate: gate,
        })
    }

    pub(super) fn try_begin_owned(self: &Arc<Self>) -> Result<OwnedActivityGuard, SessionError> {
        let gate = Arc::clone(&self.gate)
            .try_lock_owned()
            .map_err(|_| SessionError::Busy)?;
        self.phase.send_replace(ActivityPhase::Updating);
        Ok(OwnedActivityGuard {
            activity: Arc::clone(self),
            _gate: gate,
        })
    }

    pub(super) fn is_idle(&self) -> bool {
        *self.phase.borrow() == ActivityPhase::Idle
    }

    pub(super) fn is_summarizing(&self) -> bool {
        matches!(
            *self.phase.borrow(),
            ActivityPhase::Compacting | ActivityPhase::Summarizing
        )
    }

    pub(super) async fn wait_for_idle(&self) {
        let mut phase = self.phase.subscribe();
        while *phase.borrow_and_update() != ActivityPhase::Idle {
            if phase.changed().await.is_err() {
                break;
            }
        }
    }

    pub(super) fn phase(&self, phase: ActivityPhase) -> PhaseGuard<'_> {
        let previous = self.phase.send_replace(phase);
        PhaseGuard {
            activity: self,
            previous,
        }
    }

    pub(super) fn accepts_live_messages(&self) -> bool {
        *self.phase.borrow() != ActivityPhase::Settling && self.lock().active_run.is_some()
    }

    pub(super) fn has_pending_messages(&self) -> bool {
        let state = self.lock();
        !state.recovered_queue.is_empty()
            || state
                .active_run
                .as_ref()
                .is_some_and(|run| run.pending.iter().any(|item| item.kind.is_some()))
    }

    pub(super) fn abort(&self) {
        self.run_flags.set_aborted();
        let cancellation = self
            .cancellation
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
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

    pub(super) fn is_aborted(&self) -> bool {
        self.run_flags.is_aborted()
    }

    pub(super) fn stop(&self) {
        self.run_flags.set_stopped();
    }
    pub(super) fn is_stopped(&self) -> bool {
        self.run_flags.is_stopped()
    }
    pub(super) fn request_continuation(&self, requested: bool) {
        self.run_flags.request_continuation(requested);
    }
    pub(super) fn take_continuation(&self) -> bool {
        self.run_flags.take_continuation()
    }
    /// Recovery is bounded per user/assistant attempt, not per outer activity.
    /// A delivered user message or successful assistant response resets it; merely
    /// preparing another prompt must not restart recovery of the old failure.
    pub(super) fn start_overflow_recovery(&self) -> bool {
        self.run_flags.start_overflow_recovery()
    }

    pub(super) fn retry_attempt(&self) -> u32 {
        self.run_flags.retry_attempt()
    }
    pub(super) fn set_retry_attempt(&self, attempt: u32) {
        self.run_flags.set_retry_attempt(attempt);
    }

    pub(super) fn register_cancellation(&self, stage: CancellationStage, handle: AbortHandle) {
        let mut cancellation = self
            .cancellation
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.is_aborted() {
            handle.abort();
        }
        *cancellation.slot(stage) = Some(handle);
    }

    pub(super) fn cancellation(
        &self,
        stage: CancellationStage,
        handle: AbortHandle,
    ) -> CancellationGuard<'_> {
        self.register_cancellation(stage, handle);
        CancellationGuard {
            activity: self,
            stage,
        }
    }

    /// Allocates and registers an `AbortHandle` for an `Agent` run under the
    /// cancellation lock, immediately aborting it if the session activity was
    /// already aborted during async run admission or pre-run settlement.
    pub(super) fn begin_agent_cancellation(&self) -> (AbortHandle, CancellationGuard<'_>) {
        let (handle, _) = AbortHandle::new();
        let guard = self.cancellation(CancellationStage::Agent, handle.clone());
        (handle, guard)
    }

    pub(super) fn clear_cancellation(&self, stage: CancellationStage) {
        self.cancellation
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .slot(stage)
            .take();
    }

    pub(super) fn abort_stage(&self, stage: CancellationStage) {
        if let Some(handle) = self
            .cancellation
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .slot(stage)
        {
            handle.abort();
        }
    }

    pub(super) fn register_shell(
        &self,
        id: String,
        handle: AbortHandle,
    ) -> Result<(), SessionError> {
        let mut cancellation = self
            .cancellation
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if cancellation.shell.is_some() {
            return Err(SessionError::Busy);
        }
        cancellation.shell = Some((id, handle));
        Ok(())
    }

    pub(super) fn abort_shell(&self) {
        if let Some((_, handle)) = &self
            .cancellation
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .shell
        {
            handle.abort();
        }
    }

    pub(super) fn clear_shell(&self, id: &str) {
        let mut cancellation = self
            .cancellation
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if cancellation
            .shell
            .as_ref()
            .is_some_and(|(current, _)| current == id)
        {
            cancellation.shell.take();
        }
    }
}

pub(crate) struct ActivityGuard<'a> {
    activity: &'a SessionActivity,
    _gate: tokio::sync::MutexGuard<'a, ()>,
}

impl Drop for ActivityGuard<'_> {
    fn drop(&mut self) {
        self.activity.set_retry_attempt(0);
        self.activity.phase.send_replace(ActivityPhase::Idle);
    }
}

pub(crate) struct OwnedActivityGuard {
    activity: Arc<SessionActivity>,
    _gate: tokio::sync::OwnedMutexGuard<()>,
}

impl Drop for OwnedActivityGuard {
    fn drop(&mut self) {
        self.activity.set_retry_attempt(0);
        self.activity.phase.send_replace(ActivityPhase::Idle);
    }
}

pub(super) struct CancellationGuard<'a> {
    activity: &'a SessionActivity,
    stage: CancellationStage,
}

impl Drop for CancellationGuard<'_> {
    fn drop(&mut self) {
        self.activity.clear_cancellation(self.stage);
    }
}

pub(super) struct PhaseGuard<'a> {
    activity: &'a SessionActivity,
    previous: ActivityPhase,
}

impl Drop for PhaseGuard<'_> {
    fn drop(&mut self) {
        self.activity.phase.send_replace(self.previous);
    }
}

struct QueuedInput {
    kind: QueueKind,
    display_text: String,
    message: Message,
    entry: SharedSessionEntry,
}

/// Opaque identity captured before async input preprocessing.
pub(super) struct LiveDelivery {
    run_id: String,
    generation: u64,
}

/// Recovery can transfer pending input without exposing the live queue representation.
#[derive(Default)]
pub(super) struct RecoveredQueue(Vec<PendingSessionMessage>);

impl RecoveredQueue {
    pub(super) fn snapshot(&self) -> QueueSnapshot {
        queue_snapshot(self.0.iter())
    }

    pub(super) async fn recover(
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

    /// Loads only `QueueKind::NextRun` items (`run_id.is_none()`) while leaving
    /// an open operation's live `Steer`/`FollowUp` and `missing_initial_messages`
    /// untouched on disk for Phase 2 (`resume_interrupted` or `abandon_interrupted`).
    pub(super) fn recover_idle_next_run(
        log: &SessionStore,
        records: &[SharedLaneRecord],
        open_operation: &crate::LaneOperationState,
    ) -> Result<Self, SessionError> {
        let initial_ids: std::collections::HashSet<&str> = match &open_operation.intent {
            OperationIntent::Run {
                initial_messages, ..
            } => initial_messages.iter().map(|t| t.id.as_str()).collect(),
            _ => std::collections::HashSet::new(),
        };
        let recovered = recover_pending_queue(log, records)?
            .into_iter()
            .filter(|item| item.run_id.is_none() && !initial_ids.contains(item.target.id.as_str()))
            .collect();
        Ok(Self(recovered))
    }
}

pub(super) struct MessageCommit {
    pub(super) entry: SharedSessionRecord,
    pub(super) queue: Option<QueueSnapshot>,
    pub(super) configuration: Option<SharedSessionRecord>,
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

impl SessionActivity {
    pub(super) fn resolve_persisted_turn_entry_ids(
        &self,
        tool_results: &[pi_core::ToolResultMessage],
    ) -> Option<(String, Vec<String>)> {
        let state = self.lock();
        let run = state.active_run.as_ref()?;
        let assistant_id = run.last_assistant_entry_id.clone()?;
        let mut resolved_tools = Vec::with_capacity(tool_results.len());
        for result in tool_results {
            let id = run
                .last_turn_tool_result_ids
                .get(&result.tool_call_id)?
                .clone();
            resolved_tools.push(id);
        }
        Some((assistant_id, resolved_tools))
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

fn admitted_semantic_eq<T: PartialEq>(left: &T, right: &T) -> bool {
    left == right
}

fn pending_message_matches(pending: &PendingSessionMessage, message: &Message) -> bool {
    match (&pending.message, message) {
        (Message::User(_), Message::User(_)) => true,
        // Tool fields on a caller-supplied pending system message are normalized
        // by the Agent. Retain its identity while committing the normalized value.
        (Message::System(expected), Message::System(actual)) => {
            admitted_semantic_eq(&expected.content, &actual.content)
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
        (Message::User(expected), Message::User(actual)) => {
            admitted_semantic_eq(&expected.content, &actual.content)
        }
        (Message::System(expected), Message::System(actual)) => {
            admitted_semantic_eq(expected, actual)
        }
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
        .collect::<std::collections::HashSet<_>>();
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

#[async_trait::async_trait]
impl pi_agent::ToolIntentSink for SessionActivity {
    async fn record_assistant_step_attempt(&self) -> Result<Option<String>, String> {
        let _queue = self.queue_gate.lock().await;
        let run_id = {
            let state = self.lock();
            state.active_run.as_ref().map(|run| run.id.clone())
        };
        let Some(run_id) = run_id else {
            return Ok(None);
        };
        let needs_tool_flush = {
            let state = self.lock();
            state
                .active_run
                .as_ref()
                .is_some_and(|run| run.id == run_id && run.pending_durable_tool_flush)
        };
        if needs_tool_flush {
            self.log.sync().await.map_err(|err| err.to_string())?;
        }
        let result_entry_id = self
            .record_step_attempt_for_run(&run_id, crate::StepKind::Assistant, None)
            .await
            .map_err(|err| err.to_string())?;
        {
            let mut state = self.lock();
            if let Some(run) = state.active_run.as_mut()
                && run.id == run_id
            {
                run.provisioned_assistant_entry_id = Some(result_entry_id.clone());
                run.provisioned_tool_results.clear();
                run.pending_durable_tool_flush = false;
            }
        }
        Ok(Some(result_entry_id))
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
        let _queue = self.queue_gate.lock().await;
        let active_info = {
            let state = self.lock();
            state.active_run.as_ref().and_then(|run| {
                let assistant_entry_id = run.last_assistant_entry_id.clone()?;
                Some((run.id.clone(), assistant_entry_id))
            })
        };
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
        let mut new_records = Vec::new();
        let mut batch_durability = crate::CommitDurability::Buffered;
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
                if intent.replay != pi_core::ToolReplay::Safe {
                    batch_durability = crate::CommitDurability::Durable;
                }
                let effective_args = if pi_core::json::raw_value_kind(&intent.effective_args)
                    == pi_core::json::JsonKind::Object
                {
                    intent.effective_args
                } else {
                    pi_core::json::parse_raw_value(b"{}").expect("static JSON is valid")
                };
                new_records.push(NewLaneRecord {
                    id: next_unique_id("tool-start"),
                    lane: MAIN_LANE.to_string(),
                    record: Arc::new(LaneRecordEntry::ToolStarted {
                        run_id: run_id.clone(),
                        assistant_entry_id: assistant_entry_id.clone(),
                        tool_index: intent.tool_index,
                        tool_call_id: intent.tool_call_id.as_str().to_owned(),
                        tool_name: intent.tool_name,
                        effective_args,
                        result_entry_id: id.clone(),
                        replay: intent.replay,
                    }),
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

        if !new_records.is_empty() {
            self.log
                .append_records_batch_with_durability(new_records, batch_durability)
                .await
                .map_err(|err| err.to_string())?;
        }

        {
            let mut state = self.lock();
            if let Some(active_run) = state.active_run.as_mut()
                && active_run.id == run_id
            {
                for reg in registrations {
                    if !active_run.provisioned_tool_results.iter().any(|existing| {
                        existing.tool_call_id == reg.tool_call_id
                            && existing.entry_id == reg.entry_id
                    }) {
                        active_run.provisioned_tool_results.push(reg);
                    }
                }
            }
        }
        Ok(result_ids)
    }
}
