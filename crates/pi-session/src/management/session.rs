//! Operations on a stable session handle and its owned children.
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use pi_agent::AgentLoopOutcome;
use pi_core::{CustomMessageContent, CustomMessageInput, Message, ModelSelection};
use pi_plugin::{
    InputStreamingBehavior, IsolatedFollowUpReceipt, IsolatedMessageReceipt, IsolatedSessionId,
    IsolatedSessionOptions, IsolatedSessionOutcome, IsolatedSessionRequest, IsolatedSessionTurnId,
    PluginContextError,
};
#[cfg(test)]
use tokio::sync::watch;

use super::IsolatedSessionObservation;
use super::options::IntoSessionLocator;
use super::replacement::{SessionSlot, SessionTarget};
use super::{
    CreateSessionOptions, ExistingSessionPolicy, ManagedSessionReplacement, Session,
    SessionAcquisition, SessionGenerationOverlay, SessionManagerError, SessionManagerInner,
    SessionObservation, SessionPersistenceConfig, SessionReplacement, SessionReplacementRequest,
    UnclaimedSessionPolicy, WeakSession, WeakSessionInner,
};
use crate::runtime::{ActivityPhase, DeliveryPlan, Generation, SessionDelivery, SessionSubmission};
use crate::{
    ForkPosition, GenerationHandle, PromptDisposition, PromptOutcome, ReplayOptions, ResumeOutcome,
    SessionError, SessionInitialModelSource, SessionInitialState, SessionInput, SessionLocation,
    SessionStore,
};

impl Session {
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
    pub(crate) fn subscribe(&self) -> watch::Receiver<Arc<Generation>> {
        self.slot.subscribe()
    }

    /// Observes product events across new, resume, fork and reload, with state
    /// resets on replacement or lag and termination after final closure.
    pub fn observe(&self) -> SessionObservation {
        self.slot.observe()
    }

    pub fn id(&self) -> String {
        self.current().store().id().to_owned()
    }

    /// Typed storage location of the current generation's journal.
    pub fn location(&self) -> SessionLocation {
        self.current().store().location()
    }

    pub(crate) fn registration_id(&self) -> &str {
        &self.registration_id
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
        let generation = self.current();
        let Some(submission) = generation.prepare_text_command(input.into()).await? else {
            receipt(PromptDisposition::Handled);
            return Ok(PromptOutcome::Handled);
        };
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
        let abort_epoch = self.submission_abort_epoch_value();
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

    pub(crate) fn dispatch_message(
        &self,
        generation: Arc<Generation>,
        delivery: SessionDelivery,
        executor: &tokio::runtime::Handle,
    ) -> Result<(), SessionError> {
        generation.ensure_open()?;
        match generation.plan_delivery(delivery)? {
            DeliveryPlan::Enqueue { message, kind } => {
                generation.enqueue_message(message, kind).map(|_| ())
            }
            DeliveryPlan::Append {
                message,
                wait: false,
            } => generation.append_custom_message(message).map(|_| ()),
            plan => {
                let session = self.clone();
                executor.spawn(async move {
                    if let Err(error) = session.execute_delivery(generation, plan).await {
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
        self.execute_delivery(generation, plan).await
    }

    async fn execute_delivery(
        &self,
        generation: Arc<Generation>,
        plan: DeliveryPlan,
    ) -> Result<(), SessionError> {
        match plan {
            DeliveryPlan::Run(message) => self.run_messages(vec![message]).await.map(|_| ()),
            DeliveryPlan::Submit(input) => self.prompt(input).await.map(|_| ()),
            plan => generation.execute_delivery(plan).await,
        }
    }

    /// Runs a protocol-neutral, already-structured message batch, refreshing a stale
    /// idle generation before admitting the run.
    pub async fn run_messages(
        &self,
        messages: Vec<Message>,
    ) -> Result<AgentLoopOutcome, SessionError> {
        self.run_messages_with_receipt(messages, || {}).await
    }

    pub(crate) async fn run_messages_with_receipt(
        &self,
        messages: Vec<Message>,
        admitted: impl FnOnce() + Send,
    ) -> Result<AgentLoopOutcome, SessionError> {
        let abort_epoch = self.submission_abort_epoch_value();
        Ok(self
            .run_submission_at_epoch(SessionSubmission::Messages(messages), admitted, abort_epoch)
            .await?
            .expect("structured input cannot be handled by text preprocessing"))
    }

    /// Explicitly run one durable next-run item, refreshing a stale idle generation first.
    pub async fn run_next_queued(&self) -> Result<PromptOutcome, SessionError> {
        let abort_epoch = self.submission_abort_epoch_value();
        Ok(
            match self
                .run_submission_at_epoch(SessionSubmission::Queued, || {}, abort_epoch)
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
                .run_submission_at_epoch(SessionSubmission::ContinueStopped, || {}, abort_epoch)
                .await?
            {
                Some(outcome) => PromptOutcome::Agent(outcome),
                None => PromptOutcome::Handled,
            },
        )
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

    async fn run_submission_at_epoch(
        &self,
        submission: SessionSubmission,
        admitted: impl FnOnce() + Send,
        abort_epoch: u64,
    ) -> Result<Option<AgentLoopOutcome>, SessionError> {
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
                .begin_submission_gate(ActivityPhase::Preparing)
                .await;
            self.check_submission_epoch(abort_epoch)?;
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
            return generation
                .execute_submission_locked(operation, submission, admitted)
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

    fn submission_abort_epoch_value(&self) -> u64 {
        self.slot.submission_abort_epoch().load(Ordering::Acquire)
    }

    fn check_submission_epoch(&self, expected: u64) -> Result<(), SessionError> {
        if self.submission_abort_epoch_value() != expected {
            Err(SessionError::Cancelled("session input"))
        } else {
            Ok(())
        }
    }

    pub async fn launch_isolated_session(
        &self,
        request: IsolatedSessionRequest,
    ) -> Result<IsolatedSessionId, SessionManagerError> {
        let manager = self.manager()?;
        // Isolated paths are UUID-derived, so child preparations may run in
        // parallel while session replacement, close, and shutdown remain
        // excluded by the write side of this gate.
        let operation = Arc::clone(&manager.operation_gate).read_owned().await;
        manager.ensure_open()?;
        if !manager
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(self.registration_id())
        {
            return Err(SessionManagerError::UnknownSession);
        }
        let parent = self.current();
        let initial_context = match request.options.context {
            pi_plugin::IsolatedContextMode::Fresh => {
                if request.options.fork_point.is_some() || request.options.fork_turns.is_some() {
                    return Err(SessionManagerError::InvalidIsolatedRequest(
                        "fresh context cannot use an isolated fork point or fork turn limit".into(),
                    ));
                }
                None
            }
            pi_plugin::IsolatedContextMode::Fork => {
                if request.options.fork_turns == Some(0) {
                    return Err(SessionManagerError::InvalidIsolatedRequest(
                        "fork turn limit must be positive".into(),
                    ));
                }
                if !parent.store().is_materialized() {
                    return Err(SessionManagerError::InvalidIsolatedRequest(
                        "cannot fork an unsaved session; wait for the first assistant response or use fresh context".to_string(),
                    ));
                }
                let seed = match &request.options.fork_point {
                    Some(fork_point) => {
                        parent.isolated_context_seed_at(fork_point, request.options.fork_turns)
                    }
                    None => parent.isolated_context_seed(request.options.fork_turns),
                };
                Some(seed.map_err(|error| {
                    SessionManagerError::InvalidIsolatedRequest(error.to_string())
                })?)
            }
        };
        let fresh_context = initial_context.is_none();
        let initial_state = resolve_isolated_initial_state(&parent, request.options)?;
        let allowed_tools = isolated_tool_scope(&parent, &initial_state.active_tools);
        let parent_header = parent.store().header();
        let parent_session_id = parent.store().id().to_owned();
        let child_session_id = uuid::Uuid::now_v7().to_string();
        let persistence = match parent
            .store()
            .spawn_isolated_backend_spec(&child_session_id)
            .map_err(SessionError::from)?
        {
            Some(spec) => SessionPersistenceConfig::Backend(spec),
            None => SessionPersistenceConfig::Ephemeral,
        };
        let target = SessionTarget::Create {
            persistence,
            metadata: parent_header.metadata,
            wire_fields: parent_header.extra,
            parent_session_id: None,
            session_id: Some(child_session_id),
        };
        let acquired = Arc::clone(&manager)
            .acquire_with_guard(
                operation,
                SessionAcquisition {
                    target,
                    existing: ExistingSessionPolicy::Reject,
                    generation_overlay: SessionGenerationOverlay::default()
                        .with_execution_origin(pi_plugin::SessionExecutionOrigin::Subagent)
                        .with_allowed_tools(allowed_tools),
                    initial_state: Some(initial_state),
                    initial_context,
                    unclaimed: UnclaimedSessionPolicy::Close,
                },
            )
            .await?;
        let (child, operation) = acquired.claim();
        if fresh_context {
            let origin = crate::SessionEntry::Custom(crate::CustomEntry {
                custom_type: crate::history::ISOLATED_ORIGIN_TYPE.into(),
                data: Some(
                    crate::raw_json::document(&serde_json::json!({
                        "parentSessionId": parent_session_id,
                    }))
                    .map_err(SessionManagerError::InvalidIsolatedRequest)?,
                ),
            });
            if let Err(error) = child.current().store().append_session_record(origin) {
                manager.close_session_tree_locked(&child).await?;
                return Err(SessionManagerError::InvalidIsolatedRequest(
                    error.to_string(),
                ));
            }
        }
        let pending = manager.isolated_sessions.begin_launch(
            self.registration_id().to_owned(),
            child,
            request.input,
        );
        // Once the child and its initial turn are registered under this owner,
        // close/shutdown will drain them. Release the shared lifecycle gate
        // before waiting for turn admission so an idle freshness refresh on the
        // child can acquire the exclusive gate without deadlocking.
        drop(operation);
        Ok(pending.wait_until_live().await)
    }

    /// Reattaches one persisted direct child as an idle isolated session.
    ///
    /// This never starts or replays a model turn. The target must live in this
    /// owner's isolated-session namespace and carry durable provenance naming
    /// the current owner session.
    pub async fn restore_isolated_session(
        &self,
        locator: impl IntoSessionLocator,
    ) -> Result<IsolatedSessionId, SessionManagerError> {
        self.restore_isolated_session_with_id(locator, None).await
    }

    pub(crate) async fn restore_isolated_session_with_id(
        &self,
        locator: impl IntoSessionLocator,
        expected_session_id: Option<&str>,
    ) -> Result<IsolatedSessionId, SessionManagerError> {
        let locator = locator.into_session_locator();
        let parent_generation = self.current();
        let storage_key = parent_generation
            .store()
            .validate_isolated_child_locator(&locator)
            .map_err(|error| SessionManagerError::InvalidIsolatedRequest(error.to_string()))?;

        let manager = self.manager()?;
        let operation = Arc::clone(&manager.operation_gate).read_owned().await;
        manager.ensure_open()?;
        manager.ensure_managed(self)?;
        let parent_session_id = self.id();

        if let Some(active) = manager.session_by_storage_key(&storage_key) {
            if let Some(expected) = expected_session_id
                && active.id() != expected
            {
                return Err(SessionManagerError::InvalidIsolatedRequest(format!(
                    "restored child id {:?} does not match checkpoint {:?}",
                    active.id(),
                    expected
                )));
            }
            validate_isolated_parent(&active, &parent_session_id)?;
            return manager
                .isolated_sessions
                .restored_id(self.registration_id(), &active)
                .ok_or(SessionManagerError::SessionAlreadyActive(storage_key));
        }

        let store = parent_generation
            .store()
            .open_isolated_child(&locator)
            .map_err(SessionError::from)?;
        if let Some(expected) = expected_session_id
            && store.id() != expected
        {
            return Err(SessionManagerError::InvalidIsolatedRequest(format!(
                "restored child id {:?} does not match checkpoint {:?}",
                store.id(),
                expected
            )));
        }
        let document = store.shared_document().map_err(SessionError::from)?;
        let actual_parent = document
            .isolated_parent_session_id()
            .map_err(SessionError::from)?;
        if actual_parent.as_deref() != Some(parent_session_id.as_str()) {
            return Err(SessionManagerError::InvalidIsolatedRequest(format!(
                "restored child belongs to parent {:?}, not {:?}",
                actual_parent, parent_session_id,
            )));
        }
        // The initial selection records the launch grant. Older journals keep
        // it in their first tree selection; later changes cannot erase it.
        let header_tools = document
            .header
            .initial_active_tools()
            .map_err(SessionError::from)?;
        let initial_tools = header_tools
            .as_deref()
            .or_else(|| {
                document
                    .entries
                    .iter()
                    .find_map(|record| match record.entry.as_ref() {
                        crate::SessionEntry::ActiveToolsChange(entry) => {
                            Some(entry.active_tool_names.as_slice())
                        }
                        _ => None,
                    })
            })
            .unwrap_or_default();
        let allowed_tools = isolated_tool_scope(&self.current(), initial_tools);
        drop(document);
        let acquired = Arc::clone(&manager)
            .acquire_with_guard(
                operation,
                SessionAcquisition {
                    target: SessionTarget::Reuse { store },
                    existing: ExistingSessionPolicy::Reject,
                    generation_overlay: SessionGenerationOverlay::default()
                        .with_execution_origin(pi_plugin::SessionExecutionOrigin::Subagent)
                        .with_allowed_tools(allowed_tools),
                    initial_state: None,
                    initial_context: None,
                    unclaimed: UnclaimedSessionPolicy::Close,
                },
            )
            .await?;
        let (child, _operation) = acquired.claim();
        if let Err(error) = validate_isolated_parent(&child, &parent_session_id) {
            manager.close_session_tree_locked(&child).await?;
            return Err(error);
        }
        Ok(manager
            .isolated_sessions
            .restore(self.registration_id().to_owned(), child))
    }

    pub async fn wait_for_isolated_session(
        &self,
        id: &IsolatedSessionId,
    ) -> Result<IsolatedSessionOutcome, PluginContextError> {
        self.isolated_session_waiter(id)?.await
    }

    pub(crate) fn isolated_session_waiter(
        &self,
        id: &IsolatedSessionId,
    ) -> Result<
        impl Future<Output = Result<IsolatedSessionOutcome, PluginContextError>>
        + Send
        + 'static
        + use<>,
        PluginContextError,
    > {
        let waiting = self
            .manager()
            .map_err(|error| PluginContextError::Failed(error.to_string()))?
            .isolated_sessions
            .wait(self.registration_id(), id);
        Ok(async move { waiting.await.map_err(PluginContextError::Failed) })
    }

    pub(crate) fn isolated_session_turn_waiter(
        &self,
        id: &IsolatedSessionId,
        turn_id: &IsolatedSessionTurnId,
    ) -> Result<
        impl Future<Output = Result<IsolatedSessionOutcome, PluginContextError>>
        + Send
        + 'static
        + use<>,
        PluginContextError,
    > {
        let waiting = self
            .manager()
            .map_err(|error| PluginContextError::Failed(error.to_string()))?
            .isolated_sessions
            .wait_turn(self.registration_id(), id, turn_id);
        Ok(async move { waiting.await.map_err(PluginContextError::Failed) })
    }

    pub fn send_to_isolated_session(
        &self,
        id: &IsolatedSessionId,
        content: CustomMessageContent,
    ) -> Result<IsolatedMessageReceipt, PluginContextError> {
        self.manager()
            .map_err(|error| PluginContextError::Failed(error.to_string()))?
            .isolated_sessions
            .send_message(self.registration_id(), id, content)
            .map_err(PluginContextError::Failed)
    }

    /// Delivers a typed custom message to an owned isolated session without
    /// starting a new turn. This is used by first-party session features that
    /// need durable projection metadata in addition to visible content.
    #[doc(hidden)]
    pub fn send_custom_to_isolated_session(
        &self,
        id: &IsolatedSessionId,
        message: CustomMessageInput,
    ) -> Result<IsolatedMessageReceipt, PluginContextError> {
        self.manager()
            .map_err(|error| PluginContextError::Failed(error.to_string()))?
            .isolated_sessions
            .send_custom_message(self.registration_id(), id, message)
            .map_err(PluginContextError::Failed)
    }

    /// Delivers a typed custom message to this session's active run, or starts
    /// a new run when it is idle.
    #[doc(hidden)]
    pub fn send_custom_message(
        &self,
        message: CustomMessageInput,
    ) -> Result<IsolatedMessageReceipt, PluginContextError> {
        let session = self.current();
        let message = Message::custom(message.into_message(crate::now_ms()));
        if session.accepts_live_messages() {
            match session.enqueue_message(message.clone(), crate::QueueKind::Steer) {
                Ok(crate::PromptOutcome::Queued { .. }) => {
                    return Ok(IsolatedMessageReceipt {
                        accepted_as: pi_plugin::IsolatedMessageDelivery::Steer,
                        turn_id: None,
                    });
                }
                Ok(_) | Err(SessionError::Busy) => {}
                Err(error) => return Err(PluginContextError::Failed(error.to_string())),
            }
        }
        let session_handle = self.clone();
        tokio::spawn(async move {
            let _ = session_handle.run_messages(vec![message]).await;
        });
        Ok(IsolatedMessageReceipt {
            accepted_as: pi_plugin::IsolatedMessageDelivery::Mailbox,
            turn_id: None,
        })
    }

    pub async fn follow_up_isolated_session(
        &self,
        id: &IsolatedSessionId,
        content: CustomMessageContent,
    ) -> Result<IsolatedFollowUpReceipt, PluginContextError> {
        self.manager()
            .map_err(|error| PluginContextError::Failed(error.to_string()))?
            .isolated_sessions
            .follow_up(self.registration_id(), id, content)
            .await
            .map_err(PluginContextError::Failed)
    }

    pub fn abort_isolated_session_turn(
        &self,
        id: &IsolatedSessionId,
        turn_id: &IsolatedSessionTurnId,
    ) -> Result<(), PluginContextError> {
        self.manager()
            .map_err(|error| PluginContextError::Failed(error.to_string()))?
            .isolated_sessions
            .abort_turn(self.registration_id(), id, turn_id)
            .map_err(PluginContextError::Failed)
    }

    pub fn abort_isolated_session(&self, id: &IsolatedSessionId) -> Result<(), PluginContextError> {
        self.manager()
            .map_err(|error| PluginContextError::Failed(error.to_string()))?
            .isolated_sessions
            .abort(self.registration_id(), id)
            .map_err(PluginContextError::Failed)
    }

    /// Returns a read-only observation handle for a live isolated child.
    ///
    /// Ownership is checked against this session just like wait and abort.
    /// The child remains lifecycle-owned by the multi-session manager.
    pub fn observe_isolated_session(
        &self,
        id: &IsolatedSessionId,
    ) -> Result<IsolatedSessionObservation, PluginContextError> {
        self.manager()
            .map_err(|error| PluginContextError::Failed(error.to_string()))?
            .isolated_sessions
            .observe(self.registration_id(), id)
            .map_err(PluginContextError::Failed)
    }

    pub(crate) fn subscribe_isolated_session_progress(
        &self,
        id: &IsolatedSessionId,
    ) -> Result<pi_plugin::IsolatedSessionProgressSubscription, PluginContextError> {
        let observation = self.observe_isolated_session(id)?;
        Ok(super::isolated::spawn_progress_subscription(
            self.downgrade(),
            observation,
            id.clone(),
        ))
    }

    /// Replaces this managed session with a fresh session allocated through the
    /// factory's [`crate::SessionGenerationFactory::allocate_new_session`] port.
    pub async fn new_session(
        &self,
        options: pi_plugin::NewSessionOptions,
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
            store: None,
            publication: None,
        })
        .await
    }

    pub(crate) async fn resume_prepared_session(
        &self,
        publication: Box<dyn pi_plugin::PreparedSessionSwitch>,
    ) -> Result<SessionReplacement, SessionManagerError> {
        let path = publication.path().to_path_buf();
        let store = publication
            .prepared_session_resource()
            .downcast_ref::<SessionStore>()
            .ok_or_else(|| {
                SessionError::Runtime(
                    "prepared session switch did not provide a SessionStore".to_string(),
                )
            })?
            .clone();
        if store.session_file() != Some(path.as_path()) {
            return Err(SessionError::Runtime(
                "prepared session switch path does not match its SessionStore".to_string(),
            )
            .into());
        }
        self.replace(SessionReplacementRequest::Resume {
            locator: path.to_string_lossy().into_owned(),
            store: Some(store),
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

    pub fn abort(&self) {
        self.slot.abort();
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

/// Keep selected tools and the parent's visible deferred catalog within a nonempty grant.
/// Deferred tools need not be active to be called through a permitted discovery entry point.
fn isolated_tool_scope(parent: &Generation, selected: &[String]) -> Vec<String> {
    if selected.is_empty() {
        return Vec::new();
    }
    parent
        .runtime()
        .agent()
        .runtime()
        .registries()
        .tool_infos()
        .into_iter()
        .filter(|tool| {
            selected.contains(&tool.spec.name)
                || tool.discovery.exposure == pi_plugin::ToolExposure::Deferred
        })
        .map(|tool| tool.spec.name)
        .collect()
}

fn resolve_isolated_initial_state(
    parent: &Generation,
    options: IsolatedSessionOptions,
) -> Result<SessionInitialState, SessionManagerError> {
    let parent_state = parent.runtime().agent().state();
    let active_tools = match options.active_tools {
        None => parent_state.active_tools.clone(),
        Some(requested) => {
            let ceiling = parent_state
                .active_tools
                .iter()
                .map(String::as_str)
                .collect::<HashSet<_>>();
            let mut seen = HashSet::new();
            let mut selected = Vec::new();
            let mut unavailable = Vec::new();
            for raw in requested {
                let tool = raw.trim();
                if tool.is_empty() {
                    return Err(SessionManagerError::InvalidIsolatedRequest(
                        "active tool names must not be empty".to_string(),
                    ));
                }
                if !ceiling.contains(tool) {
                    unavailable.push(tool.to_string());
                } else if seen.insert(tool.to_string()) {
                    selected.push(tool.to_string());
                }
            }
            if !unavailable.is_empty() {
                unavailable.sort();
                unavailable.dedup();
                return Err(SessionManagerError::InvalidIsolatedRequest(format!(
                    "tools are not active in the calling session: {}",
                    unavailable.join(", ")
                )));
            }
            selected
        }
    };
    let (model, model_source) = options.model.map_or_else(
        || {
            (
                ModelSelection {
                    provider: parent_state.provider_id.clone(),
                    model_id: parent_state.model_id.clone(),
                },
                SessionInitialModelSource::Inherited,
            )
        },
        |model| (model, SessionInitialModelSource::Requested),
    );
    if model.provider.as_str().trim().is_empty() || model.model_id.as_str().trim().is_empty() {
        return Err(SessionManagerError::InvalidIsolatedRequest(
            "model provider and id must not be empty".to_string(),
        ));
    }
    Ok(SessionInitialState {
        model,
        model_source,
        thinking_level: options
            .thinking_level
            .unwrap_or(parent_state.thinking_level),
        active_tools,
    })
}

fn validate_isolated_parent(
    child: &Session,
    expected_parent_session_id: &str,
) -> Result<(), SessionManagerError> {
    let actual = child
        .current()
        .store()
        .shared_document()
        .map_err(SessionError::from)?
        .isolated_parent_session_id()
        .map_err(SessionError::from)?;
    if actual.as_deref() == Some(expected_parent_session_id) {
        Ok(())
    } else {
        Err(SessionManagerError::InvalidIsolatedRequest(format!(
            "restored child belongs to parent {:?}, not {:?}",
            actual.as_deref(),
            expected_parent_session_id
        )))
    }
}

impl WeakSession {
    pub fn upgrade(&self) -> Option<Session> {
        match &self.inner {
            WeakSessionInner::Managed(manager) => manager
                .upgrade()?
                .sessions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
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
                    manager: None,
                })
            }
        }
    }

    pub(crate) fn registration_id(&self) -> &str {
        &self.registration_id
    }
}
