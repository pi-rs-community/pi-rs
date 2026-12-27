use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arc_swap::{ArcSwap, ArcSwapOption};
use pi_agent::AgentStateSnapshot;
use pi_contract::NoticeLevel;
use pi_core::{AbortSignal, AgentEvent, Message, ThinkingLevel, Usage};
use pi_shell::{ShellResult, ShellStream};
use tokio::sync::broadcast::error::{RecvError, TryRecvError};

use crate::ring_buffer::{
    CursorDeliveryMode, EventRingBuffer, SessionEventCursor, SessionStreamPayload,
    SessionStreamUpdate,
};
use crate::{CompactionReason, GenerationHandle, SharedSessionRecord, WeakGenerationHandle};

/// Why a history entry was appended. This is transient publication provenance,
/// not a journal flag or a frontend-specific visibility policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum EntryAppendOrigin {
    /// An explicit custom/context mutation (including extension boundary drafts).
    Explicit,
    /// Persistence of an already-published agent message lifecycle.
    Agent,
    /// Model, thinking, tool selection, name or label configuration.
    Configuration,
    /// A manual/automatic summarization checkpoint with its own lifecycle events.
    Compaction,
    /// A history navigation/branch update, rather than an explicit entry append.
    Navigation,
    /// A delivered custom message with its own message lifecycle.
    MessageDelivery,
    /// Persistence of user shell output with its own shell lifecycle.
    Shell,
}

/// Transient cause of a queue notification, never a persisted frontend flag.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueUpdateOrigin {
    /// An explicit enqueue/edit/clear, including idempotent clear requests.
    Mutation,
    /// Rebinding queue identities to/from a run without changing either message list.
    Retimed,
}

/// Product events emitted by one running session generation.
///
/// This is the Rust counterpart of Pi's `AgentSessionEvent`: core agent
/// lifecycle events are combined with session-owned queue, compaction,
/// persistence, and configuration events. Runtime replacement remains a
/// separate concern of the managed session handle.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum AgentSessionEvent {
    Agent(Box<AgentEvent>),
    /// Session-authoritative agent end. The low-level agent cannot know
    /// whether the session retry policy will continue the run.
    AgentEnd {
        messages: Vec<Message>,
        will_retry: bool,
    },
    AgentSettled {
        aborted: bool,
    },
    /// Cooperative safepoint pause was requested for the active run.
    SuspendRequested {
        reason: pi_core::SuspendReason,
    },
    /// The active run settled cleanly at a resumable safepoint.
    SessionSuspended {
        reason: pi_core::SuspendReason,
    },
    QueueUpdate {
        origin: QueueUpdateOrigin,
        steering: Vec<String>,
        follow_up: Vec<String>,
        items: Vec<QueuedMessageSnapshot>,
    },
    CompactionStart {
        reason: CompactionReason,
    },
    CompactionEnd {
        reason: CompactionReason,
        /// The committed compaction record. Keeping its tree identity lets
        /// Pi JSON/RPC consumers recover `firstKeptEntryId` exactly.
        result: Option<SharedSessionRecord>,
        estimated_tokens_after: Option<u64>,
        aborted: bool,
        will_retry: bool,
        error_message: Option<String>,
    },
    AutoRetryStart {
        attempt: u32,
        max_attempts: u32,
        delay_ms: u64,
        error_message: String,
    },
    AutoRetryEnd {
        success: bool,
        attempt: u32,
        final_error: Option<String>,
    },
    SummarizationRetryScheduled {
        attempt: u32,
        max_attempts: u32,
        delay_ms: u64,
        error_message: String,
    },
    SummarizationRetryAttemptStart {
        source: SummarizationSource,
    },
    SummarizationRetryFinished,
    EntryAppended {
        entry: SharedSessionRecord,
        origin: EntryAppendOrigin,
    },
    /// Detached provider usage was added to the session ledger without a
    /// corresponding conversation entry.
    /// An explicit tree checkout/branch installed this immutable history.
    TreeChanged {
        document: Arc<crate::SessionDocument>,
    },
    UsageRecorded {
        usage: Usage,
    },
    /// A background prompt-cache warming refresh completed and recorded its cost.
    CacheWarmed {
        usage: Usage,
        note: Option<String>,
    },
    SessionInfoChanged {
        name: Option<String>,
    },
    PluginNotice {
        message: String,
        level: NoticeLevel,
    },
    PluginError {
        diagnostic: pi_contract::PluginDiagnostic,
    },
    ActivityUpdated {
        activity: pi_contract::ActivitySnapshot,
    },
    ActivityRemoved {
        id: pi_contract::ActivityId,
    },
    ThinkingLevelChanged {
        level: ThinkingLevel,
    },
    BashExecutionStart {
        id: String,
        command: String,
        exclude_from_context: bool,
    },
    BashExecutionUpdate {
        id: String,
        request_id: Option<String>,
        stream: ShellStream,
        delta: String,
    },
    BashExecutionEnd {
        id: String,
        result: Option<ShellResult>,
        error_message: Option<String>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SummarizationSource {
    Compaction { reason: CompactionReason },
    BranchSummary,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueueSnapshot {
    pub steering: Vec<String>,
    pub follow_up: Vec<String>,
    pub items: Vec<QueuedMessageSnapshot>,
}

/// Stable native identity and actual delivery for a not-yet-consumed message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuedMessageSnapshot {
    pub entry_id: String,
    pub kind: crate::QueueKind,
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionSnapshot {
    pub reason: CompactionReason,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BashExecutionSnapshot {
    pub id: String,
    pub command: String,
    pub exclude_from_context: bool,
    pub output: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AutoRetrySnapshot {
    pub attempt: u32,
    pub max_attempts: u32,
    pub delay_ms: u64,
    pub error_message: String,
}

/// Authoritative state used to initialize a frontend or recover after a
/// lagged broadcast receiver.
#[derive(Debug, Clone)]
pub struct AgentSessionSnapshot {
    pub revision: u64,
    pub agent: AgentStateSnapshot,
    pub queue: QueueSnapshot,
    pub compaction: Option<CompactionSnapshot>,
    pub auto_retry: Option<AutoRetrySnapshot>,
    pub bash: Option<BashExecutionSnapshot>,
    pub name: Option<String>,
    pub activities: Vec<pi_contract::ActivitySnapshot>,
    pub pending_recovery: Option<crate::PendingRecoverySummary>,
    pub is_suspending: bool,
    pub suspended: Option<pi_core::SuspendReason>,
}

#[derive(Debug, Clone)]
pub struct RevisionedAgentSessionEvent {
    pub revision: u64,
    /// Durable operation ID captured at publication, when this is a run event.
    /// High-frequency message/tool deltas are correlated by their stream/call.
    pub run_id: Option<Arc<str>>,
    pub event: AgentSessionEvent,
}

/// Generation-pinned lossless cursor adapter over [`EventRingBuffer`].
pub struct GenerationEventReceiver {
    cursor: SessionEventCursor,
    pinned_epoch: u64,
    ended: bool,
}

impl GenerationEventReceiver {
    pub fn try_recv(&mut self) -> Result<RevisionedAgentSessionEvent, TryRecvError> {
        if self.ended {
            return Err(TryRecvError::Closed);
        }
        loop {
            match self.cursor.try_recv() {
                Some(SessionStreamUpdate::Event(ev)) => {
                    if ev.epoch != self.pinned_epoch {
                        self.ended = true;
                        return Err(TryRecvError::Closed);
                    }
                    if let SessionStreamPayload::Event(ref payload) = ev.payload {
                        return Ok(RevisionedAgentSessionEvent {
                            revision: ev.revision,
                            run_id: ev.run_id.clone(),
                            event: payload.clone(),
                        });
                    }
                }
                Some(SessionStreamUpdate::Reset { reason, .. }) => match reason {
                    crate::SessionResetReason::Lagged { missed_events } => {
                        return Err(TryRecvError::Lagged(missed_events));
                    }
                    crate::SessionResetReason::Replacement => {
                        self.ended = true;
                        return Err(TryRecvError::Closed);
                    }
                },
                None => {
                    if self.cursor.ring().is_closed() {
                        self.ended = true;
                        return Err(TryRecvError::Closed);
                    }
                    return Err(TryRecvError::Empty);
                }
            }
        }
    }

    pub async fn recv(&mut self) -> Result<RevisionedAgentSessionEvent, RecvError> {
        if self.ended {
            return Err(RecvError::Closed);
        }
        loop {
            match self.cursor.recv().await {
                Some(SessionStreamUpdate::Event(ev)) => {
                    if ev.epoch != self.pinned_epoch {
                        self.ended = true;
                        return Err(RecvError::Closed);
                    }
                    if let SessionStreamPayload::Event(ref payload) = ev.payload {
                        return Ok(RevisionedAgentSessionEvent {
                            revision: ev.revision,
                            run_id: ev.run_id.clone(),
                            event: payload.clone(),
                        });
                    }
                }
                Some(SessionStreamUpdate::Reset { reason, .. }) => match reason {
                    crate::SessionResetReason::Lagged { missed_events } => {
                        return Err(RecvError::Lagged(missed_events));
                    }
                    crate::SessionResetReason::Replacement => {
                        self.ended = true;
                        return Err(RecvError::Closed);
                    }
                },
                None => {
                    self.ended = true;
                    return Err(RecvError::Closed);
                }
            }
        }
    }
}

/// A race-free initial snapshot plus the subsequent ordered event stream.
pub struct AgentSessionSubscription {
    pub snapshot: AgentSessionSnapshot,
    pub events: GenerationEventReceiver,
}

pub(crate) struct AgentSessionEventHub {
    initial_snapshot: Arc<AgentSessionSnapshot>,
    snapshot: ArcSwap<AgentSessionSnapshot>,
    ring: ArcSwap<EventRingBuffer>,
    generation: ArcSwapOption<WeakGenerationHandle>,
    owns_standalone_ring: AtomicBool,
    publish_lock: parking_lot::Mutex<()>,
}

impl AgentSessionEventHub {
    pub(crate) fn new(
        agent: AgentStateSnapshot,
        name: Option<String>,
        queue: QueueSnapshot,
        pending_recovery: Option<crate::PendingRecoverySummary>,
        suspended: Option<pi_core::SuspendReason>,
    ) -> Arc<Self> {
        let initial = Arc::new(AgentSessionSnapshot {
            revision: 0,
            agent,
            queue,
            compaction: None,
            auto_retry: None,
            bash: None,
            name,
            activities: Vec::new(),
            pending_recovery,
            is_suspending: false,
            suspended,
        });
        let ring = EventRingBuffer::new(Arc::clone(&initial));
        Arc::new(Self {
            initial_snapshot: Arc::clone(&initial),
            snapshot: ArcSwap::new(initial),
            ring: ArcSwap::new(ring),
            generation: ArcSwapOption::empty(),
            owns_standalone_ring: AtomicBool::new(true),
            publish_lock: parking_lot::Mutex::new(()),
        })
    }

    pub(crate) fn bind_generation(&self, generation: WeakGenerationHandle) {
        self.ring.load().set_generation(generation.clone());
        self.generation.store(Some(Arc::new(generation)));
    }

    pub(crate) fn ring(&self) -> Arc<EventRingBuffer> {
        self.ring.load_full()
    }

    pub(crate) fn mark_slot_managed(&self) {
        self.owns_standalone_ring.store(false, Ordering::Release);
        self.ring.load().clear_startup_overflow_retention();
    }

    pub(crate) fn adopt_shared_ring(
        &self,
        shared_ring: &Arc<EventRingBuffer>,
        new_epoch: u64,
        generation: GenerationHandle,
    ) {
        let _guard = self.publish_lock.lock();
        self.owns_standalone_ring.store(false, Ordering::Release);
        let startup_ring = self.ring.load_full();
        let startup_events = startup_ring.drain_startup_events();
        startup_ring.clear_startup_overflow_retention();
        let latest_snapshot = self.snapshot.load_full();
        shared_ring.clear_startup_overflow_retention();
        shared_ring.adopt_generation_transition(
            new_epoch,
            Arc::clone(&self.initial_snapshot),
            latest_snapshot,
            generation.downgrade(),
            startup_events,
        );
        self.ring.store(Arc::clone(shared_ring));
    }

    pub(crate) fn close_if_standalone(&self) {
        if self.owns_standalone_ring.load(Ordering::Acquire) {
            self.ring.load().close();
        }
    }

    pub(crate) async fn wait_for_ring_capacity(&self, signal: &AbortSignal) -> Result<(), String> {
        let ring = self.ring.load_full();
        ring.wait_for_capacity(signal).await
    }

    pub(crate) fn clear_suspended(&self) {
        let _guard = self.publish_lock.lock();
        let current = self.snapshot.load_full();
        if current.is_suspending || current.suspended.is_some() {
            let mut next = current.as_ref().clone();
            next.is_suspending = false;
            next.suspended = None;
            next.revision = next.revision.saturating_add(1);
            let arc = Arc::new(next);
            self.snapshot.store(Arc::clone(&arc));
            self.ring.load().update_latest_snapshot(arc);
        }
    }

    pub(crate) fn set_pending_recovery(
        &self,
        pending_recovery: Option<crate::PendingRecoverySummary>,
    ) {
        let _guard = self.publish_lock.lock();
        let mut next = self.snapshot.load().as_ref().clone();
        next.pending_recovery = pending_recovery;
        next.revision = next.revision.saturating_add(1);
        let arc = Arc::new(next);
        self.snapshot.store(Arc::clone(&arc));
        self.ring.load().update_latest_snapshot(arc);
    }

    /// Wait-free `O(1)` atomic load of the shared session snapshot.
    pub(crate) fn snapshot_arc(&self) -> Arc<AgentSessionSnapshot> {
        self.snapshot.load_full()
    }

    pub(crate) fn snapshot(&self) -> AgentSessionSnapshot {
        self.snapshot.load().as_ref().clone()
    }

    /// Navigation has a direct result and lifecycle hook, rather than a wire
    /// event. Advance the snapshot cursor so previously queued events cannot
    /// restore a context from before that navigation.
    pub(crate) fn refresh_agent(&self, agent: AgentStateSnapshot) {
        let _guard = self.publish_lock.lock();
        let mut next = self.snapshot.load().as_ref().clone();
        next.agent = agent;
        next.revision = next.revision.saturating_add(1);
        let arc = Arc::new(next);
        self.snapshot.store(Arc::clone(&arc));
        self.ring.load().update_latest_snapshot(arc);
    }

    pub(crate) fn subscribe_cursor(&self, mode: CursorDeliveryMode) -> SessionEventCursor {
        let ring = self.ring.load_full();
        ring.subscribe(mode)
    }

    pub(crate) fn subscribe(&self) -> AgentSessionSubscription {
        let cursor = self.subscribe_cursor(CursorDeliveryMode::LossyUiReset);
        let snapshot = (**cursor.snapshot()).clone();
        let pinned_epoch = cursor.epoch();
        AgentSessionSubscription {
            snapshot,
            events: GenerationEventReceiver {
                cursor,
                pinned_epoch,
                ended: false,
            },
        }
    }

    pub(crate) fn publish_plugin_error(&self, diagnostic: pi_contract::PluginDiagnostic) {
        self.publish(AgentSessionEvent::PluginError { diagnostic }, |_| {});
    }

    pub(crate) fn seed_activities(&self, activities: Vec<pi_contract::ActivitySnapshot>) {
        if activities.is_empty() {
            return;
        }
        let _guard = self.publish_lock.lock();
        let mut next = self.snapshot.load().as_ref().clone();
        for activity in activities {
            if let Some(existing) = next
                .activities
                .iter_mut()
                .find(|entry| entry.id == activity.id)
            {
                *existing = activity;
            } else {
                next.activities.push(activity);
            }
        }
        let arc = Arc::new(next);
        self.snapshot.store(Arc::clone(&arc));
        self.ring.load().update_latest_snapshot(arc);
    }

    pub(crate) fn publish_activity(&self, activity: pi_contract::ActivitySnapshot) {
        self.publish(
            AgentSessionEvent::ActivityUpdated {
                activity: activity.clone(),
            },
            |snapshot| {
                if let Some(existing) = snapshot
                    .activities
                    .iter_mut()
                    .find(|entry| entry.id == activity.id)
                {
                    *existing = activity;
                } else {
                    snapshot.activities.push(activity);
                }
            },
        );
    }

    pub(crate) fn clear_activity(&self, id: pi_contract::ActivityId) {
        self.publish(
            AgentSessionEvent::ActivityRemoved { id: id.clone() },
            |snapshot| {
                snapshot.activities.retain(|entry| entry.id != id);
            },
        );
    }

    pub(crate) fn publish_agent(
        &self,
        event: AgentEvent,
        agent: AgentStateSnapshot,
        run_id: Option<String>,
    ) {
        let is_start = matches!(event, AgentEvent::AgentStart);
        self.publish_with_run(
            AgentSessionEvent::Agent(Box::new(event)),
            run_id,
            |snapshot| {
                snapshot.agent = agent;
                if is_start {
                    snapshot.is_suspending = false;
                    snapshot.suspended = None;
                }
            },
        );
    }

    /// Publishes a streaming delta without cloning `AgentStateSnapshot` when the
    /// live `AssistantStream` is already installed on the session snapshot.
    /// Returns `false` if the owning agent was already dropped before the stream
    /// was installed.
    pub(crate) fn publish_agent_message_update(
        &self,
        event: AgentEvent,
        load_agent: impl FnOnce() -> Option<AgentStateSnapshot>,
    ) -> bool {
        let same_stream = match &event {
            AgentEvent::MessageUpdate { stream, .. } => {
                self.snapshot.load().agent.streaming_message.as_ref() == Some(stream)
            }
            _ => false,
        };
        if same_stream {
            self.publish(AgentSessionEvent::Agent(Box::new(event)), |_| {});
            return true;
        }
        let Some(agent) = load_agent() else {
            return false;
        };
        self.publish_agent(event, agent, None);
        true
    }

    /// Publishes a streaming tool execution delta without cloning `AgentStateSnapshot`
    /// (since `ToolExecutionUpdate` does not mutate `AgentStateSnapshot`).
    pub(crate) fn publish_tool_execution_update(&self, event: AgentEvent) {
        self.publish(AgentSessionEvent::Agent(Box::new(event)), |_| {});
    }

    pub(crate) fn publish_agent_end(
        &self,
        messages: Vec<Message>,
        will_retry: bool,
        agent: AgentStateSnapshot,
        run_id: Option<String>,
    ) {
        self.publish_with_run(
            AgentSessionEvent::AgentEnd {
                messages,
                will_retry,
            },
            run_id,
            |snapshot| snapshot.agent = agent,
        );
    }

    pub(crate) fn publish_suspend_requested(
        &self,
        reason: pi_core::SuspendReason,
        run_id: Option<String>,
    ) {
        self.publish_with_run(
            AgentSessionEvent::SuspendRequested { reason },
            run_id,
            |snapshot| {
                snapshot.is_suspending = true;
            },
        );
    }

    pub(crate) fn publish_session_suspended(
        &self,
        reason: pi_core::SuspendReason,
        run_id: Option<String>,
    ) {
        self.publish_with_run(
            AgentSessionEvent::SessionSuspended {
                reason: reason.clone(),
            },
            run_id,
            |snapshot| {
                snapshot.is_suspending = false;
                snapshot.suspended = Some(reason);
            },
        );
    }

    pub(crate) fn publish_agent_settled(
        &self,
        agent: AgentStateSnapshot,
        aborted: bool,
        suspended: Option<pi_core::SuspendReason>,
        run_id: String,
    ) {
        self.publish_with_run(
            AgentSessionEvent::AgentSettled { aborted },
            Some(run_id),
            |snapshot| {
                snapshot.agent = agent;
                snapshot.is_suspending = false;
                snapshot.suspended = suspended;
            },
        );
    }

    pub(crate) fn publish_entry(&self, entry: SharedSessionRecord, origin: EntryAppendOrigin) {
        self.publish(
            AgentSessionEvent::EntryAppended {
                entry: entry.clone(),
                origin,
            },
            |_| {},
        );
    }

    pub(crate) fn publish_initialized_context(
        &self,
        entry: SharedSessionRecord,
        agent: AgentStateSnapshot,
        origin: EntryAppendOrigin,
    ) {
        self.publish(
            AgentSessionEvent::EntryAppended { entry, origin },
            |snapshot| snapshot.agent = agent,
        );
    }

    pub(crate) fn publish_tree(
        &self,
        document: Arc<crate::SessionDocument>,
        agent: AgentStateSnapshot,
    ) {
        self.publish(AgentSessionEvent::TreeChanged { document }, |snapshot| {
            snapshot.agent = agent;
            snapshot.is_suspending = false;
            snapshot.suspended = None;
        });
    }

    pub(crate) fn publish_usage(&self, usage: Usage) {
        self.publish(AgentSessionEvent::UsageRecorded { usage }, |_| {});
    }

    pub(crate) fn publish_cache_warmed(&self, usage: Usage, note: Option<String>) {
        self.publish(AgentSessionEvent::CacheWarmed { usage, note }, |_| {});
    }

    pub(crate) fn publish_configuration(
        &self,
        entries: Vec<SharedSessionRecord>,
        agent: AgentStateSnapshot,
        thinking_level: Option<ThinkingLevel>,
    ) {
        for entry in entries {
            self.publish_initialized_context(
                entry,
                agent.clone(),
                EntryAppendOrigin::Configuration,
            );
        }
        if let Some(thinking_level) = thinking_level {
            self.publish_thinking(thinking_level, agent);
        }
    }

    pub(crate) fn publish_queue(&self, queue: QueueSnapshot) {
        self.publish_queue_with_origin(queue, QueueUpdateOrigin::Mutation);
    }

    pub(crate) fn publish_queue_with_origin(
        &self,
        queue: QueueSnapshot,
        origin: QueueUpdateOrigin,
    ) {
        self.publish(
            AgentSessionEvent::QueueUpdate {
                origin,
                steering: queue.steering.clone(),
                follow_up: queue.follow_up.clone(),
                items: queue.items.clone(),
            },
            |snapshot| snapshot.queue = queue,
        );
    }

    pub(crate) fn publish_compaction_start(&self, reason: CompactionReason) {
        self.publish(AgentSessionEvent::CompactionStart { reason }, |snapshot| {
            snapshot.compaction = Some(CompactionSnapshot { reason });
        });
    }

    pub(crate) fn publish_compaction_end(
        &self,
        reason: CompactionReason,
        result: Option<SharedSessionRecord>,
        aborted: bool,
        will_retry: bool,
        error_message: Option<String>,
        estimated_tokens_after: Option<u64>,
    ) {
        self.publish(
            AgentSessionEvent::CompactionEnd {
                reason,
                result,
                estimated_tokens_after,
                aborted,
                will_retry,
                error_message,
            },
            |snapshot| snapshot.compaction = None,
        );
    }

    pub(crate) fn publish_auto_retry_start(
        &self,
        attempt: u32,
        max_attempts: u32,
        delay_ms: u64,
        error_message: String,
    ) {
        self.publish(
            AgentSessionEvent::AutoRetryStart {
                attempt,
                max_attempts,
                delay_ms,
                error_message: error_message.clone(),
            },
            |snapshot| {
                snapshot.auto_retry = Some(AutoRetrySnapshot {
                    attempt,
                    max_attempts,
                    delay_ms,
                    error_message,
                });
            },
        );
    }

    pub(crate) fn publish_auto_retry_end(
        &self,
        success: bool,
        attempt: u32,
        final_error: Option<String>,
    ) {
        self.publish(
            AgentSessionEvent::AutoRetryEnd {
                success,
                attempt,
                final_error,
            },
            |snapshot| snapshot.auto_retry = None,
        );
    }

    pub(crate) fn publish_summarization_retry(
        &self,
        source: SummarizationSource,
        event: pi_agent::CompletionRetryEvent,
    ) {
        let event = match event {
            pi_agent::CompletionRetryEvent::Scheduled {
                attempt,
                max_attempts,
                delay_ms,
                error_message,
            } => AgentSessionEvent::SummarizationRetryScheduled {
                attempt,
                max_attempts,
                delay_ms,
                error_message,
            },
            pi_agent::CompletionRetryEvent::AttemptStart => {
                AgentSessionEvent::SummarizationRetryAttemptStart { source }
            }
            pi_agent::CompletionRetryEvent::Finished => {
                AgentSessionEvent::SummarizationRetryFinished
            }
        };
        self.publish(event, |_| {});
    }

    pub(crate) fn publish_session_info(&self, name: Option<String>) {
        self.publish(
            AgentSessionEvent::SessionInfoChanged { name: name.clone() },
            |snapshot| snapshot.name = name,
        );
    }

    pub(crate) fn publish_extension_notice(
        &self,
        message: String,
        level: NoticeLevel,
    ) -> RevisionedAgentSessionEvent {
        let event = AgentSessionEvent::PluginNotice { message, level };
        let revision = self.publish(event.clone(), |_| {});
        RevisionedAgentSessionEvent {
            revision,
            run_id: None,
            event,
        }
    }

    pub(crate) fn publish_thinking(&self, level: ThinkingLevel, agent: AgentStateSnapshot) {
        self.publish(
            AgentSessionEvent::ThinkingLevelChanged { level },
            |snapshot| snapshot.agent = agent,
        );
    }

    pub(crate) fn publish_bash_start(
        &self,
        id: String,
        command: String,
        exclude_from_context: bool,
    ) {
        self.publish(
            AgentSessionEvent::BashExecutionStart {
                id: id.clone(),
                command: command.clone(),
                exclude_from_context,
            },
            |snapshot| {
                snapshot.bash = Some(BashExecutionSnapshot {
                    id,
                    command,
                    exclude_from_context,
                    output: String::new(),
                });
            },
        );
    }

    pub(crate) fn publish_bash_update(
        &self,
        id: String,
        request_id: Option<String>,
        stream: ShellStream,
        delta: String,
    ) {
        self.publish(
            AgentSessionEvent::BashExecutionUpdate {
                id: id.clone(),
                request_id,
                stream,
                delta: delta.clone(),
            },
            |snapshot| {
                if let Some(active) = &mut snapshot.bash
                    && active.id == id
                {
                    active.output.push_str(&delta);
                    if active.output.len() > pi_shell::MAX_OUTPUT_BYTES {
                        let mut boundary = active.output.len() - pi_shell::MAX_OUTPUT_BYTES;
                        while !active.output.is_char_boundary(boundary) {
                            boundary += 1;
                        }
                        active.output.drain(..boundary);
                    }
                }
            },
        );
    }

    pub(crate) fn publish_bash_end(
        &self,
        id: String,
        result: Option<ShellResult>,
        error_message: Option<String>,
    ) {
        self.publish(
            AgentSessionEvent::BashExecutionEnd {
                id,
                result,
                error_message,
            },
            |snapshot| snapshot.bash = None,
        );
    }

    fn publish(
        &self,
        event: AgentSessionEvent,
        update: impl FnOnce(&mut AgentSessionSnapshot),
    ) -> u64 {
        self.publish_with_run(event, None, update)
    }

    fn publish_with_run(
        &self,
        event: AgentSessionEvent,
        run_id: Option<String>,
        update: impl FnOnce(&mut AgentSessionSnapshot),
    ) -> u64 {
        let _guard = self.publish_lock.lock();
        let mut next = self.snapshot.load().as_ref().clone();
        update(&mut next);
        next.revision = next.revision.saturating_add(1);
        let revision = next.revision;
        let snapshot_arc = Arc::new(next);
        self.snapshot.store(Arc::clone(&snapshot_arc));
        let generation = self.generation.load().as_deref().cloned();
        self.ring.load().publish_event(
            snapshot_arc,
            revision,
            run_id.map(Arc::from),
            generation,
            event,
        );
        revision
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi_core::{ModelId, ProviderId};
    use std::collections::HashSet;

    fn agent_state() -> AgentStateSnapshot {
        AgentStateSnapshot {
            system_prompt: String::new(),
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            thinking_level: ThinkingLevel::Off,
            active_tools: Vec::new(),
            messages: Arc::default(),
            is_running: false,
            streaming_message: None,
            pending_tool_calls: HashSet::new(),
            error_message: None,
        }
    }

    #[tokio::test]
    async fn subscription_starts_with_an_authoritative_snapshot_then_live_revisions() {
        let hub = AgentSessionEventHub::new(
            agent_state(),
            Some("before".to_string()),
            QueueSnapshot::default(),
            None,
            None,
        );
        hub.publish_queue(QueueSnapshot {
            steering: vec!["queued".to_string()],
            follow_up: Vec::new(),
            items: Vec::new(),
        });

        let mut subscription = hub.subscribe();
        assert_eq!(subscription.snapshot.revision, 1);
        assert_eq!(subscription.snapshot.queue.steering, vec!["queued"]);

        hub.publish_session_info(Some("after".to_string()));
        let event = subscription.events.recv().await.unwrap();
        assert_eq!(event.revision, 2);
        assert!(matches!(
            event.event,
            AgentSessionEvent::SessionInfoChanged { name } if name.as_deref() == Some("after")
        ));
        let current = hub.snapshot();
        assert_eq!(current.revision, 2);
        assert_eq!(current.name.as_deref(), Some("after"));
    }

    #[tokio::test]
    async fn unsubscribed_receivers_do_not_affect_snapshot_publication() {
        let hub =
            AgentSessionEventHub::new(agent_state(), None, QueueSnapshot::default(), None, None);
        let subscription = hub.subscribe();
        drop(subscription);

        hub.publish_thinking(
            ThinkingLevel::High,
            AgentStateSnapshot {
                thinking_level: ThinkingLevel::High,
                ..agent_state()
            },
        );

        let snapshot = hub.snapshot();
        assert_eq!(snapshot.revision, 1);
        assert_eq!(snapshot.agent.thinking_level, ThinkingLevel::High);
    }

    #[test]
    fn activity_projection_tracks_published_queue_and_compaction() {
        let hub =
            AgentSessionEventHub::new(agent_state(), None, QueueSnapshot::default(), None, None);
        assert!(hub.snapshot().compaction.is_none());
        assert!(hub.snapshot().queue.steering.is_empty());

        hub.publish_queue(QueueSnapshot {
            steering: vec!["queued".to_string()],
            follow_up: Vec::new(),
            items: Vec::new(),
        });
        assert_eq!(hub.snapshot().queue.steering, ["queued"]);

        hub.publish_compaction_start(CompactionReason::Manual);
        assert!(hub.snapshot().compaction.is_some());
        hub.publish_compaction_end(CompactionReason::Manual, None, false, false, None, None);
        assert!(hub.snapshot().compaction.is_none());
    }

    #[test]
    fn concurrent_publishers_preserve_revision_and_snapshot_order() {
        const WORKERS: usize = 8;
        const PER_WORKER: usize = 512;
        let hub =
            AgentSessionEventHub::new(agent_state(), None, QueueSnapshot::default(), None, None);
        let mut subscription = hub.subscribe();
        let barrier = std::sync::Barrier::new(WORKERS);
        std::thread::scope(|scope| {
            for worker in 0..WORKERS {
                let hub = &hub;
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    for index in 0..PER_WORKER {
                        hub.publish_session_info(Some(format!("{worker}:{index}")));
                    }
                });
            }
        });
        let mut last_name = None;
        for revision in 1..=(WORKERS * PER_WORKER) as u64 {
            let event = subscription.events.try_recv().unwrap();
            assert_eq!(event.revision, revision);
            let AgentSessionEvent::SessionInfoChanged { name } = event.event else {
                panic!("unexpected event");
            };
            last_name = name;
        }
        assert!(subscription.events.try_recv().is_err());
        let snapshot = hub.snapshot();
        assert_eq!(snapshot.revision, (WORKERS * PER_WORKER) as u64);
        assert_eq!(snapshot.name, last_name);
    }
}
