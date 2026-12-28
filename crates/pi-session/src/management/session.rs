//! Operations on a stable session handle.
use std::sync::Arc;
use std::sync::atomic::Ordering;

use pi_agent::AgentLoopOutcome;
use pi_agent::PiRuntime;
use pi_contract::{InputStreamingBehavior, IsolatedMessageReceipt, PluginContextError};
use pi_core::{AbortSignal, CustomMessageInput, Message};
#[cfg(test)]
use tokio::sync::watch;

use super::handles::{
    IsolatedSessions, SessionCompaction, SessionConfig, SessionNavigation, SessionQueue,
};
use super::latch::wait_for_stop;
use super::options::IntoSessionLocator;
use super::replacement::SessionSlot;
use super::{
    CreateSessionOptions, ManagedSessionReplacement, Session, SessionManagerError,
    SessionManagerInner, SessionObservation, SessionPersistenceConfig, SessionReplacement,
    SessionReplacementRequest, WeakSession, WeakSessionInner,
};
use crate::runtime::{ActivityPhase, DeliveryPlan, Generation, SessionDelivery, SessionSubmission};
use crate::{
    AgentMessage, AgentSessionSnapshot, AgentSessionSubscription, CursorDeliveryMode, ForkPosition,
    GenerationHandle, NoticeLevel, OpenedJournal, PendingRecoverySummary, PromptDisposition,
    PromptOutcome, ReplayOptions, ResumeOutcome, SessionCatalog, SessionError, SessionEventCursor,
    SessionHistory, SessionInput, SessionLocation, SessionOptions, SessionRuntimeInventory,
    SessionStore, ShellExecutionOptions,
};

impl Session {
    /// Creates and activates a pure ephemeral standalone session with no disk persistence.
    pub async fn ephemeral(
        runtime: PiRuntime,
        options: SessionOptions,
    ) -> Result<Self, SessionError> {
        Self::create_standalone(runtime, SessionPersistenceConfig::Ephemeral, options).await
    }

    /// Creates and activates a standalone session with explicit persistence configuration.
    pub async fn create_standalone(
        runtime: PiRuntime,
        persistence: SessionPersistenceConfig,
        options: SessionOptions,
    ) -> Result<Self, SessionError> {
        let slot = SessionSlot::create_standalone(runtime, persistence, options).await?;
        Ok(Self::from_standalone_slot(slot))
    }

    /// Opens a standalone session from an already-opened [`OpenedJournal`].
    pub async fn open_standalone(
        runtime: PiRuntime,
        opened: OpenedJournal,
        options: SessionOptions,
    ) -> Result<Self, SessionError> {
        let slot = SessionSlot::open_standalone(runtime, opened, options).await?;
        Ok(Self::from_standalone_slot(slot))
    }

    /// Opens a standalone session from a preconstructed [`SessionStore`].
    pub async fn open_store(
        runtime: PiRuntime,
        log: SessionStore,
        options: SessionOptions,
    ) -> Result<Self, SessionError> {
        let slot = SessionSlot::open_store(runtime, log, options).await?;
        Ok(Self::from_standalone_slot(slot))
    }

    fn from_standalone_slot(slot: SessionSlot) -> Self {
        Self {
            registration_id: Arc::from(uuid::Uuid::now_v7().to_string()),
            slot,
            tree_gate: Arc::new(tokio::sync::RwLock::new(())),
            manager: None,
        }
    }

    pub fn downgrade(&self) -> WeakSession {
        let inner = match &self.manager {
            Some(manager) => WeakSessionInner::Managed(manager.clone()),
            None => WeakSessionInner::Standalone(self.slot.downgrade()),
        };
        WeakSession {
            registration_id: Arc::clone(&self.registration_id),
            inner,
        }
    }

    /// Returns the current generation of the underlying session runtime.
    pub(crate) fn current(&self) -> Arc<Generation> {
        self.slot.session()
    }

    /// Returns a read-only, observation-only handle to the current generation.
    pub fn current_generation(&self) -> GenerationHandle {
        GenerationHandle::new(self.current())
    }

    /// Watches replacements and final closure of the handle.
    #[cfg(test)]
    pub(crate) fn subscribe_generations(&self) -> watch::Receiver<Arc<Generation>> {
        self.slot.subscribe()
    }

    /// Subscribes an [`EventRingBuffer`] cursor across all generations of this session.
    pub fn subscribe(&self, mode: CursorDeliveryMode) -> SessionEventCursor {
        self.slot.subscribe_ring(mode)
    }

    /// Observes product events across new, resume, fork and reload using [`CursorDeliveryMode::LossyUiReset`].
    pub fn observe(&self) -> SessionObservation {
        self.slot.observe()
    }

    /// Observes product events across new, resume, fork and reload using [`CursorDeliveryMode::LosslessBackpressured`].
    pub fn observe_lossless(&self) -> SessionObservation {
        self.slot.observe_lossless()
    }

    /// Captures the current snapshot and subscribes to subsequent product events
    /// pinned to the current generation.
    pub fn subscribe_run(&self) -> AgentSessionSubscription {
        self.current().subscribe()
    }

    pub fn id(&self) -> String {
        self.current().store().id().to_owned()
    }

    /// Typed storage location of the current generation's journal.
    pub fn location(&self) -> SessionLocation {
        self.current().store().location()
    }

    pub fn is_closed(&self) -> bool {
        self.slot.is_closed()
    }

    /// Returns product-level idleness without cloning the frontend snapshot.
    pub fn is_idle(&self) -> bool {
        self.current().is_idle()
    }

    /// Returns whether an admitted run is actively in flight (including pre-`agent_start`
    /// hooks such as `before_agent_start`).
    pub fn has_active_run(&self) -> bool {
        self.current().accepts_live_messages()
    }

    /// Returns whether any product message queue contains pending input.
    pub fn has_pending_messages(&self) -> bool {
        self.current().has_pending_messages()
    }

    /// Returns whether this settled session ended on a manually aborted (`Esc`),
    /// provider-errored, or unresponded turn that can be continued without
    /// submitting a new user message.
    pub fn can_continue_stopped(&self) -> bool {
        self.current().can_continue_stopped()
    }

    /// Returns the read-only summary of an interrupted operation awaiting explicit
    /// [`Self::resume_interrupted`] or [`Self::abandon_interrupted`], if any.
    pub fn pending_recovery(&self) -> Option<PendingRecoverySummary> {
        self.current().pending_recovery()
    }

    /// Returns the context window used by compaction for the active model.
    pub fn active_context_window(&self) -> Option<u64> {
        self.current().active_context_window()
    }

    /// Budget for the latest effective request. A fresh/restored or invalidated
    /// session has no snapshot until its next model request.
    pub fn context_budget(&self) -> Option<pi_core::ContextBudget> {
        self.current().context_budget()
    }

    /// Recorded budget for the latest effective request, falling back to a live
    /// estimate from the current prompt, active tools, and context messages.
    pub fn estimated_context_budget(&self) -> Option<pi_core::ContextBudget> {
        self.current().estimated_context_budget()
    }

    /// Read-only inspection snapshot of the effective system prompt and tool selection.
    pub fn inspect_system_prompt(&self) -> pi_agent::SystemPromptInspection {
        self.current().inspect_system_prompt()
    }

    /// Canonical session context before provider conversion, including opaque message extensions.
    pub fn context_messages(&self) -> Result<Vec<AgentMessage>, SessionError> {
        self.current().context_messages()
    }

    /// Startup resource and plugin inventory for the current generation.
    pub fn runtime_inventory(&self) -> SessionRuntimeInventory {
        self.current().runtime_inventory().clone()
    }

    /// Configured prompt-cache warming mode for the current generation.
    pub fn cache_warming_mode(&self) -> crate::CacheWarmingMode {
        self.current().cache_warming_mode()
    }

    /// Current live prompt-cache warmer status for `/session` and diagnostics.
    pub fn cache_warming_status(&self) -> crate::CacheWarmingStatus {
        self.current().cache_warming_status()
    }

    /// Persistence repository backing this session's manager, when managed.
    pub fn session_repository(&self) -> Option<Arc<dyn crate::SessionRepository>> {
        self.manager
            .as_ref()?
            .upgrade()?
            .factory
            .session_repository()
    }

    /// Updates the prompt-cache warming mode for the current generation.
    pub fn set_cache_warming_mode(&self, mode: crate::CacheWarmingMode) {
        self.current().set_cache_warming_mode(mode);
    }

    #[cfg(test)]
    pub(crate) fn set_cache_warming_delay_override_for_test(&self, delay_ms: Option<u64>) {
        self.current()
            .set_cache_warming_delay_override_for_test(delay_ms);
    }

    /// Returns the authoritative frontend state at its current revision (`O(1)` lock-free load).
    pub fn snapshot(&self) -> AgentSessionSnapshot {
        self.current().snapshot()
    }

    /// Returns a shared `Arc` to the authoritative frontend state without cloning.
    pub fn snapshot_arc(&self) -> Arc<AgentSessionSnapshot> {
        self.current().snapshot_arc()
    }

    /// Returns the durable `run_id` of the currently running operation, if any.
    pub fn active_run_id(&self) -> Option<String> {
        self.current().active_run_id()
    }

    /// Read-only queries over the current generation's journal.
    pub fn history(&self) -> SessionHistory {
        self.current().history()
    }

    /// Read-only generation, model, tool and resource queries.
    pub fn catalog(&self) -> SessionCatalog {
        self.current().catalog()
    }

    /// Generation-bound capabilities for host and plugin adapters.
    pub fn plugin_context(
        &self,
        scope: pi_contract::PluginContextScope,
    ) -> pi_contract::PluginContextHandle {
        self.current().plugin_context(scope)
    }

    /// Borrowed handle for session configuration reads and mutations.
    pub fn config(&self) -> SessionConfig<'_> {
        SessionConfig::new(self)
    }

    /// Borrowed handle for queue manipulation.
    pub fn queue(&self) -> SessionQueue<'_> {
        SessionQueue::new(self)
    }

    /// Borrowed handle for tree navigation, context editing, labels, and journal appends.
    pub fn navigation(&self) -> SessionNavigation<'_> {
        SessionNavigation::new(self)
    }

    /// Borrowed handle for manual compaction operations.
    pub fn compaction(&self) -> SessionCompaction<'_> {
        SessionCompaction::new(self)
    }

    /// Borrowed handle for launching, restoring, messaging, observing, and aborting isolated children.
    pub fn children(&self) -> IsolatedSessions<'_> {
        IsolatedSessions::new(self)
    }

    pub(crate) fn registration_id(&self) -> &str {
        &self.registration_id
    }

    /// Invokes an exact registered command from a product control.
    ///
    /// Unknown names are errors, never model input. Handled commands run
    /// immediately; transformed input passes through input hooks and the
    /// submission pipeline (including idle freshness refresh) once.
    pub async fn invoke_command(
        &self,
        name: &str,
        arguments: &str,
    ) -> Result<PromptOutcome, SessionError> {
        self.current().validate_registered_command(name)?;
        let text = if arguments.is_empty() {
            format!("/{name}")
        } else {
            format!("/{name} {arguments}")
        };
        self.prompt(text).await
    }

    /// Processes user text and images through commands and input hooks, refreshing
    /// a stale idle generation before admitting the run.
    pub async fn prompt(
        &self,
        input: impl Into<SessionInput>,
    ) -> Result<PromptOutcome, SessionError> {
        self.prompt_with_receipt(input, |_| {}).await
    }

    /// Reports successful input preparation exactly once.
    pub async fn prompt_with_receipt(
        &self,
        input: impl Into<SessionInput>,
        receipt: impl FnOnce(PromptDisposition) + Send,
    ) -> Result<PromptOutcome, SessionError> {
        self.prompt_with_streaming_behavior_and_receipt(
            input,
            Some(InputStreamingBehavior::Steer),
            receipt,
        )
        .await
    }

    /// Processes commands and input hooks before applying the caller's concurrent-input policy,
    /// refreshing a stale idle generation before admitting a new run.
    pub async fn prompt_with_streaming_behavior_and_receipt(
        &self,
        input: impl Into<SessionInput>,
        streaming_behavior: Option<InputStreamingBehavior>,
        receipt: impl FnOnce(PromptDisposition) + Send,
    ) -> Result<PromptOutcome, SessionError> {
        self.prompt_at_epoch(input.into(), streaming_behavior, receipt, None)
            .await
    }

    async fn prompt_at_epoch(
        &self,
        input: SessionInput,
        streaming_behavior: Option<InputStreamingBehavior>,
        receipt: impl FnOnce(PromptDisposition) + Send,
        expected_epoch: Option<u64>,
    ) -> Result<PromptOutcome, SessionError> {
        if let Some(expected_epoch) = expected_epoch {
            self.check_submission_epoch(expected_epoch)?;
        }
        let generation = self.current();
        let Some(submission) = generation.prepare_text_command(input).await? else {
            receipt(PromptDisposition::Handled);
            return Ok(PromptOutcome::Handled);
        };
        if let Some(expected_epoch) = expected_epoch {
            self.check_submission_epoch(expected_epoch)?;
        }
        let generation = self.current();
        if generation.is_summarizing() {
            return Err(SessionError::Runtime(
                "Cannot submit a prompt while compaction is in progress. Wait for compaction to finish and retry.".into(),
            ));
        }
        if generation.accepts_live_messages() {
            let outcome = generation
                .enqueue_live_text_submission(submission, streaming_behavior)
                .await?;
            receipt(outcome.disposition());
            return Ok(outcome);
        }
        let abort_epoch = expected_epoch.unwrap_or_else(|| self.submission_abort_epoch_value());
        let mut receipt = Some(receipt);
        let result = self
            .run_submission_at_epoch(
                submission,
                || {
                    if let Some(receipt) = receipt.take() {
                        receipt(PromptDisposition::Started);
                    }
                },
                abort_epoch,
                &[],
            )
            .await?;
        if let Some(receipt) = receipt {
            receipt(PromptDisposition::Handled);
        }
        Ok(match result {
            Some(outcome) => PromptOutcome::Agent(outcome),
            None => PromptOutcome::Handled,
        })
    }

    /// Queues a steering message for the active run after command/input-hook preprocessing.
    pub async fn steer(
        &self,
        input: impl Into<SessionInput>,
    ) -> Result<PromptOutcome, SessionError> {
        self.current().steer(input).await
    }

    /// Queues a follow-up message for the active run.
    pub async fn follow_up(
        &self,
        input: impl Into<SessionInput>,
    ) -> Result<PromptOutcome, SessionError> {
        self.current().follow_up(input).await
    }

    /// Queues explicit user input, including while idle, without executing extension commands.
    pub async fn queue_user_input(
        &self,
        input: impl Into<SessionInput>,
        behavior: InputStreamingBehavior,
    ) -> Result<PromptOutcome, SessionError> {
        self.current().queue_user_input(input, behavior).await
    }

    /// Stores preprocessed input for the next explicitly requested run without
    /// injecting it into the current agent loop or starting provider work.
    pub async fn queue_next_run(
        &self,
        input: impl Into<SessionInput>,
    ) -> Result<PromptOutcome, SessionError> {
        self.current().queue_next_run(input).await
    }

    /// Executes a user shell command through the session shell lifecycle.
    pub async fn execute_shell(
        &self,
        command: impl Into<String>,
        options: ShellExecutionOptions,
    ) -> Result<pi_shell::ShellResult, SessionError> {
        self.current().execute_shell(command, options).await
    }

    /// Aborts an in-flight user shell command.
    pub fn abort_shell(&self) {
        self.current().abort_shell();
    }

    /// Explicitly closes a pending interrupted operation without re-executing
    /// tools or provider requests.
    pub async fn abandon_interrupted(&self) -> Result<bool, SessionError> {
        self.current().abandon_interrupted().await
    }

    /// Cancels the current activity (including active isolated children) and waits
    /// for settlement callbacks and aborted child turns to finish.
    pub async fn abort_and_wait(&self) {
        let stopped =
            if let Some(manager) = self.manager.as_ref().and_then(std::sync::Weak::upgrade) {
                manager.isolated_sessions.abort_tree(self)
            } else {
                self.slot.abort();
                Vec::new()
            };
        self.wait_for_idle().await;
        super::isolated::IsolatedSessionRegistry::wait_stopped_turns(stopped).await;
    }

    /// Cancels an active auto-retry backoff wait.
    pub fn abort_retry(&self) {
        self.current().abort_retry();
    }

    /// Waits for the entire product operation, including retry, compaction, and
    /// settled callbacks.
    pub async fn wait_for_idle(&self) {
        self.current().wait_for_idle().await;
    }

    /// Publishes a transient, presentation-neutral notice from an extension.
    pub fn notify_plugin(&self, message: String, level: NoticeLevel) {
        self.current().notify_plugin(message, level);
    }

    /// Publishes a transient notice and awaits [`EventRingBuffer`] batch backpressure if any
    /// lossless subscriber has reached its `high_watermark`.
    pub async fn notify_plugin_async(&self, message: String, level: NoticeLevel) {
        self.current().notify_plugin_async(message, level).await;
    }

    pub(crate) async fn dispatch_message(
        &self,
        generation: Arc<Generation>,
        delivery: SessionDelivery,
        executor: &tokio::runtime::Handle,
        stop: Option<AbortSignal>,
    ) -> Result<(), SessionError> {
        let abort_epoch = self.submission_abort_epoch_value();
        let quiet_cancel = stop.is_some();
        let stops: Vec<_> = stop.into_iter().chain([self.stop_signal()]).collect();
        self.check_submission_stop(abort_epoch, &stops)?;
        generation.ensure_open()?;
        match generation.plan_delivery(delivery)? {
            DeliveryPlan::Enqueue { message, kind } => generation
                .enqueue_message_until_stop(message, kind, stops)
                .await
                .map(|_| ()),
            DeliveryPlan::Append {
                message,
                wait: false,
            } => generation.append_custom_message(message).await.map(|_| ()),
            plan => {
                let session = self.clone();
                executor.spawn(async move {
                    if let Err(error) = session
                        .execute_delivery(generation, plan, abort_epoch, &stops)
                        .await
                        && !(quiet_cancel && matches!(error, SessionError::Cancelled(_)))
                    {
                        session
                            .current()
                            .notify_plugin(error.to_string(), crate::NoticeLevel::Error);
                    }
                });
                Ok(())
            }
        }
    }

    pub(crate) async fn deliver_message(
        &self,
        generation: Arc<Generation>,
        delivery: SessionDelivery,
    ) -> Result<(), SessionError> {
        generation.ensure_open()?;
        let plan = generation.plan_delivery(delivery)?;
        self.execute_delivery(generation, plan, self.submission_abort_epoch_value(), &[])
            .await
    }

    async fn execute_delivery(
        &self,
        generation: Arc<Generation>,
        plan: DeliveryPlan,
        abort_epoch: u64,
        stops: &[AbortSignal],
    ) -> Result<(), SessionError> {
        self.check_submission_stop(abort_epoch, stops)?;
        match plan {
            DeliveryPlan::Run(message) => self
                .run_submission_at_epoch(
                    SessionSubmission::Messages(vec![message]),
                    || {},
                    abort_epoch,
                    stops,
                )
                .await
                .map(|_| ()),
            DeliveryPlan::Submit(input) => self
                .prompt_at_epoch(
                    input,
                    Some(InputStreamingBehavior::Steer),
                    |_| {},
                    Some(abort_epoch),
                )
                .await
                .map(|_| ()),
            plan => generation.execute_delivery(plan).await,
        }
    }

    /// Runs a protocol-neutral, already-structured message batch, refreshing a stale
    /// idle generation before admitting the run.
    pub async fn run_messages(
        &self,
        messages: Vec<Message>,
    ) -> Result<AgentLoopOutcome, SessionError> {
        self.run_submission_at_epoch(
            SessionSubmission::Messages(messages),
            || {},
            self.submission_abort_epoch_value(),
            &[],
        )
        .await?
        .ok_or(SessionError::Cancelled("session input"))
    }

    /// Explicitly run one durable next-run item, refreshing a stale idle generation first.
    pub async fn run_next_queued(&self) -> Result<PromptOutcome, SessionError> {
        let abort_epoch = self.submission_abort_epoch_value();
        Ok(
            match self
                .run_submission_at_epoch(SessionSubmission::Queued, || {}, abort_epoch, &[])
                .await?
            {
                Some(outcome) => PromptOutcome::Agent(outcome),
                None => PromptOutcome::Handled,
            },
        )
    }

    /// Continues a settled session whose last turn stopped via manual abort or error,
    /// refreshing a stale idle generation first.
    pub async fn continue_stopped(&self) -> Result<PromptOutcome, SessionError> {
        self.continue_stopped_on_admission(|| {}).await
    }

    /// Continues a settled stopped session, invoking `admitted` before the run
    /// starts streaming so callers (e.g. RPC) can acknowledge admission immediately.
    pub async fn continue_stopped_on_admission(
        &self,
        admitted: impl FnOnce() + Send,
    ) -> Result<PromptOutcome, SessionError> {
        let abort_epoch = self.submission_abort_epoch_value();
        let generation = self.current();
        generation.ensure_open()?;
        if generation.is_summarizing() {
            return Err(SessionError::Runtime(
                "Cannot continue while compaction is in progress. Wait for compaction to finish and retry.".into(),
            ));
        }
        if generation.accepts_live_messages() {
            return Err(SessionError::Busy);
        }
        Ok(
            match self
                .run_submission_at_epoch(
                    SessionSubmission::ContinueStopped,
                    admitted,
                    abort_epoch,
                    &[],
                )
                .await?
            {
                Some(outcome) => PromptOutcome::Agent(outcome),
                None => PromptOutcome::Handled,
            },
        )
    }

    /// Continues a cooperatively suspended session in place without inserting a new user message.
    pub async fn continue_suspended(&self) -> Result<PromptOutcome, SessionError> {
        self.continue_suspended_on_admission(|| {}).await
    }

    /// Continues a cooperatively suspended session, invoking `admitted` before the
    /// resumed run starts streaming so callers (e.g. RPC) can acknowledge immediately.
    pub async fn continue_suspended_on_admission(
        &self,
        admitted: impl FnOnce() + Send,
    ) -> Result<PromptOutcome, SessionError> {
        Ok(
            match self
                .continue_suspended_with_receipt(admitted, self.submission_abort_epoch_value(), &[])
                .await?
            {
                Some(outcome) => PromptOutcome::Agent(outcome),
                None => PromptOutcome::Handled,
            },
        )
    }

    pub(crate) async fn continue_suspended_with_receipt(
        &self,
        admitted: impl FnOnce() + Send,
        abort_epoch: u64,
        stops: &[AbortSignal],
    ) -> Result<Option<AgentLoopOutcome>, SessionError> {
        self.check_submission_stop(abort_epoch, stops)?;
        let generation = self.current();
        generation.ensure_open()?;
        if generation.is_summarizing() {
            return Err(SessionError::Runtime(
                "Cannot continue while compaction is in progress. Wait for compaction to finish and retry.".into(),
            ));
        }
        if generation.accepts_live_messages() {
            return Err(SessionError::Busy);
        }
        self.run_submission_at_epoch(
            SessionSubmission::ContinueSuspended,
            admitted,
            abort_epoch,
            stops,
        )
        .await
    }

    /// Explicitly resumes an interrupted operation, refreshing a stale idle generation first.
    pub async fn resume_interrupted(
        &self,
        options: ReplayOptions,
    ) -> Result<ResumeOutcome, SessionError> {
        let abort_epoch = self.submission_abort_epoch_value();
        loop {
            self.check_submission_epoch(abort_epoch)?;
            let generation = self.current();
            if generation.is_idle()
                && !generation.is_closed()
                && generation.generation_is_stale()?
                && self.refresh_for_submission(&generation).await?.is_some()
            {
                continue;
            }
            let operation = generation
                .begin_submission_gate(ActivityPhase::Running)
                .await;
            self.check_submission_epoch(abort_epoch)?;
            if !Arc::ptr_eq(&self.current(), &generation) {
                drop(operation);
                continue;
            }
            if !generation.is_closed() && generation.generation_is_stale()? {
                drop(operation);
                continue;
            }
            return generation
                .resume_interrupted_locked(operation, options)
                .await;
        }
    }

    pub(super) async fn run_submission_at_epoch(
        &self,
        submission: SessionSubmission,
        admitted: impl FnOnce() + Send,
        abort_epoch: u64,
        stops: &[AbortSignal],
    ) -> Result<Option<AgentLoopOutcome>, SessionError> {
        loop {
            self.check_submission_stop(abort_epoch, stops)?;
            let generation = self.current();
            if generation.is_idle()
                && !generation.is_closed()
                && generation.generation_is_stale()?
            {
                let refreshed = tokio::select! {
                    biased;
                    () = wait_for_stop(stops) => return Err(SessionError::Cancelled("session input")),
                    refreshed = self.refresh_for_submission(&generation) => refreshed?,
                };
                if refreshed.is_some() {
                    continue;
                }
            }
            let operation = generation
                .begin_submission_gate(ActivityPhase::Preparing)
                .await;
            self.check_submission_stop(abort_epoch, stops)?;
            if !Arc::ptr_eq(&self.current(), &generation) {
                drop(operation);
                continue;
            }
            // A previous activity or another submitter may have won admission
            // while we waited. Recheck at the actual boundary; never hold the
            // activity gate while asking the manager to replace this generation.
            if !generation.is_closed() && generation.generation_is_stale()? {
                drop(operation);
                continue;
            }
            self.check_submission_stop(abort_epoch, stops)?;
            return generation
                .execute_submission_locked(operation, submission, admitted, stops)
                .await;
        }
    }

    async fn refresh_for_submission(
        &self,
        expected: &Generation,
    ) -> Result<Option<Arc<Generation>>, SessionError> {
        if self.manager.is_none() {
            return if expected.generation_is_stale()? {
                Err(SessionError::Runtime(
                    "generation refresh requires a managed session".into(),
                ))
            } else {
                Ok(None)
            };
        }
        self.refresh_generation_if_stale(expected)
            .await
            .map_err(|error| SessionError::Runtime(error.to_string()))
    }

    pub(super) fn submission_abort_epoch_value(&self) -> u64 {
        self.slot.submission_abort_epoch().load(Ordering::Acquire)
    }

    fn check_submission_epoch(&self, expected: u64) -> Result<(), SessionError> {
        self.check_submission_stop(expected, &[])
    }

    fn check_submission_stop(
        &self,
        expected: u64,
        stops: &[AbortSignal],
    ) -> Result<(), SessionError> {
        if self.submission_abort_epoch_value() != expected
            || stops.iter().any(AbortSignal::is_aborted)
        {
            Err(SessionError::Cancelled("session input"))
        } else {
            Ok(())
        }
    }

    /// Delivers a typed custom message to this session's active run, or starts
    /// a new run when it is idle.
    #[doc(hidden)]
    pub async fn send_custom_message(
        &self,
        message: CustomMessageInput,
    ) -> Result<IsolatedMessageReceipt, PluginContextError> {
        let abort_epoch = self.submission_abort_epoch_value();
        let stop = self.stop_signal();
        let session = self.current();
        let message = Message::custom(message.into_message(crate::now_ms()));
        if session.accepts_live_messages() {
            match session
                .enqueue_message_until_stop(
                    message.clone(),
                    crate::QueueKind::Steer,
                    vec![stop.clone()],
                )
                .await
            {
                Ok(crate::PromptOutcome::Queued { .. }) => {
                    return Ok(IsolatedMessageReceipt {
                        accepted_as: pi_contract::IsolatedMessageDelivery::Steer,
                        turn_id: None,
                    });
                }
                Ok(_) | Err(SessionError::Busy) => {}
                Err(error) => return Err(PluginContextError::Failed(error.to_string())),
            }
        }
        let session_handle = self.clone();
        tokio::spawn(async move {
            let _ = session_handle
                .run_submission_at_epoch(
                    SessionSubmission::Messages(vec![message]),
                    || {},
                    abort_epoch,
                    std::slice::from_ref(&stop),
                )
                .await;
        });
        Ok(IsolatedMessageReceipt {
            accepted_as: pi_contract::IsolatedMessageDelivery::Mailbox,
            turn_id: None,
        })
    }

    /// Replaces this managed session with a fresh session allocated through the
    /// factory's [`crate::SessionGenerationFactory::allocate_new_session`] port.
    pub async fn new_session(
        &self,
        options: pi_contract::NewSessionOptions,
    ) -> Result<SessionReplacement, SessionManagerError> {
        self.replace(SessionReplacementRequest::New { options })
            .await
    }

    /// Replaces this managed session with an explicitly configured session target
    /// (persistence, metadata, top-level wire fields, or parent linkage).
    pub async fn replace_session(
        &self,
        options: CreateSessionOptions,
    ) -> Result<SessionReplacement, SessionManagerError> {
        self.replace(SessionReplacementRequest::Replace {
            options: Box::new(options),
        })
        .await
    }

    pub async fn resume_session(
        &self,
        locator: impl IntoSessionLocator,
    ) -> Result<SessionReplacement, SessionManagerError> {
        self.replace(SessionReplacementRequest::Resume {
            locator: locator.into_session_locator(),
            log: None,
            publication: None,
        })
        .await
    }

    pub(crate) async fn resume_prepared_session(
        &self,
        publication: Box<dyn pi_contract::PreparedSessionSwitch>,
    ) -> Result<SessionReplacement, SessionManagerError> {
        let path = publication.path().to_path_buf();
        let log = publication
            .prepared_session_resource()
            .downcast_ref::<SessionStore>()
            .ok_or_else(|| {
                SessionError::Runtime(
                    "prepared session switch did not provide a SessionStore".to_string(),
                )
            })?
            .clone();
        if log.session_file() != Some(path.as_path()) {
            return Err(SessionError::Runtime(
                "prepared session switch path does not match its SessionStore".to_string(),
            )
            .into());
        }
        self.replace(SessionReplacementRequest::Resume {
            locator: path.to_string_lossy().into_owned(),
            log: Some(log),
            publication: Some(publication),
        })
        .await
    }

    pub async fn fork_session(
        &self,
        entry_id: impl Into<String>,
        position: ForkPosition,
    ) -> Result<SessionReplacement, SessionManagerError> {
        self.replace(SessionReplacementRequest::Fork {
            entry_id: entry_id.into(),
            position,
        })
        .await
    }

    /// Refresh only the generation observed by this idle submission. The manager's
    /// existing operation gate serializes checks with replacement and publication;
    /// concurrent submitters hand their already-prepared input to the winner.
    pub(crate) async fn refresh_generation_if_stale(
        &self,
        expected: &Generation,
    ) -> Result<Option<Arc<Generation>>, SessionManagerError> {
        let current = self.current();
        if !std::ptr::eq(current.as_ref(), expected) {
            return Ok(Some(current));
        }
        if !current.is_idle() || !current.generation_is_stale()? {
            return Ok(None);
        }
        let replacement = ManagedSessionReplacement::begin(self.clone()).await?;
        let current = self.current();
        if !std::ptr::eq(current.as_ref(), expected) {
            return Ok(Some(current));
        }
        if !current.is_idle() || !current.generation_is_stale()? {
            return Ok(None);
        }
        match replacement.run(SessionReplacementRequest::Refresh).await {
            Ok(SessionReplacement::Replaced) => Ok(Some(self.current())),
            Ok(SessionReplacement::Cancelled) => {
                Err(SessionError::Cancelled("generation refresh").into())
            }
            Err(SessionManagerError::Session(SessionError::Busy)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub async fn reload(&self) -> Result<(), SessionManagerError> {
        self.replace(SessionReplacementRequest::Reload).await?;
        Ok(())
    }

    /// Closes this session and shuts down its active generation.
    ///
    /// Standalone sessions shut down their generation directly. Managed sessions
    /// delegate to their [`crate::SessionManager`] to drain and close the entire
    /// owned session tree (including isolated children). Closing an already closed
    /// session is a no-op.
    pub async fn close(&self) -> Result<(), SessionError> {
        let Some(manager) = self.manager.as_ref().and_then(std::sync::Weak::upgrade) else {
            return self.slot.shutdown().await;
        };
        manager.request_close_session_tree(self);
        let session = self.clone();
        super::complete_on_drop(async move {
            let _shutdown = manager.shutdown_gate.read().await;
            let _tree = session.tree_gate.write().await;
            if manager.ensure_open().is_err() {
                return session.slot.shutdown().await;
            }
            match manager.close_session_tree_locked(&session).await {
                Ok(()) => Ok(()),
                Err(SessionManagerError::UnknownSession | SessionManagerError::Closed) => {
                    session.slot.shutdown().await
                }
                Err(SessionManagerError::Session(error)) => Err(error),
                Err(error) => Err(SessionError::Runtime(error.to_string())),
            }
        })
        .await
    }

    pub fn abort(&self) {
        if let Some(manager) = self.manager.as_ref().and_then(std::sync::Weak::upgrade) {
            let _ = manager.isolated_sessions.abort_tree(self);
        } else {
            self.slot.abort();
        }
    }

    pub(crate) fn stop_signal(&self) -> AbortSignal {
        self.slot.stop_signal()
    }

    /// Requests cooperative safepoint suspension of the active run without aborting in-flight tools.
    pub fn suspend(&self, reason: pi_core::SuspendReason) -> bool {
        self.current().suspend(reason)
    }

    /// Returns the structured reason if this session is currently paused at a resumable safepoint.
    pub fn suspended_reason(&self) -> Option<pi_core::SuspendReason> {
        self.current().suspended_reason()
    }

    /// Returns whether a cooperative safepoint pause has been requested for the active run.
    pub fn is_suspending(&self) -> bool {
        self.current().is_suspending()
    }

    /// Returns whether this session is paused at a safepoint and can resume via [`Self::continue_suspended`].
    pub fn can_continue_suspended(&self) -> bool {
        self.current().can_continue_suspended()
    }

    /// Clears the paused banner state without mutating conversation history.
    pub fn clear_suspended(&self) {
        self.current().clear_suspended();
    }

    /// Requests cooperative background detachment of active tools in the current batch without
    /// aborting them or freezing queued messages.
    pub fn detach_active_tools(&self) -> bool {
        self.current().detach_active_tools()
    }

    pub(crate) fn bump_submission_abort_epoch(&self) {
        self.slot.bump_submission_abort_epoch();
    }

    pub(super) fn manager(&self) -> Result<Arc<SessionManagerInner>, SessionManagerError> {
        match &self.manager {
            None => Err(SessionManagerError::Standalone),
            Some(manager) => manager.upgrade().ok_or(SessionManagerError::Closed),
        }
    }

    async fn replace(
        &self,
        request: SessionReplacementRequest,
    ) -> Result<SessionReplacement, SessionManagerError> {
        ManagedSessionReplacement::begin(self.clone())
            .await?
            .run(request)
            .await
    }
}

impl WeakSession {
    pub fn upgrade(&self) -> Option<Session> {
        match &self.inner {
            WeakSessionInner::Managed(manager) => manager
                .upgrade()?
                .sessions
                .lock()
                .get(self.registration_id.as_ref())
                .cloned(),
            WeakSessionInner::Standalone(slot) => {
                let slot = SessionSlot::from_inner(slot.upgrade()?);
                if slot.is_closed() {
                    return None;
                }
                Some(Session {
                    registration_id: Arc::clone(&self.registration_id),
                    slot,
                    tree_gate: Arc::new(tokio::sync::RwLock::new(())),
                    manager: None,
                })
            }
        }
    }

    pub(crate) fn registration_id(&self) -> &str {
        &self.registration_id
    }
}
