//! Grouped borrow handles for session configuration, queues, navigation, compaction, and children.

use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;

use pi_agent::QueueMode;
use pi_contract::{
    IsolatedFollowUpReceipt, IsolatedMessageReceipt, IsolatedSessionId, IsolatedSessionOptions,
    IsolatedSessionOutcome, IsolatedSessionRequest, IsolatedSessionTurnId, PluginContextError,
};
use pi_core::{
    AbortSignal, CustomMessage, CustomMessageContent, CustomMessageInput, Message, ModelId,
    ModelSelection, ProviderId, ThinkingLevel, Usage,
};
use serde_json::value::RawValue;

use super::latch::wait_for_stop;
use super::options::IntoSessionLocator;
use super::replacement::SessionTarget;
use super::{
    ExistingSessionPolicy, IsolatedSessionObservation, Session, SessionAcquisition,
    SessionGenerationOverlay, SessionManagerError, SessionPersistenceConfig,
    UnclaimedSessionPolicy,
};
use crate::runtime::Generation;
use crate::{
    BranchSummaryEntry, CompactionEntry, ContextEditReplacement, ModelCycleResult, PromptOutcome,
    QueueKind, QueueSnapshot, SessionCompactionResult, SessionContext, SessionError, SessionHeader,
    SessionInitialModelSource, SessionInitialState, SessionSetting, SessionStore,
    SharedSessionRecord,
};

/// Borrowed handle for reading and mutating session configuration on the current generation.
///
/// All mutating methods are `async fn` so future serialization or persistence work can
/// evolve behind this handle without breaking callers.
#[derive(Clone, Copy)]
pub struct SessionConfig<'a> {
    session: &'a Session,
}

impl<'a> SessionConfig<'a> {
    pub(super) fn new(session: &'a Session) -> Self {
        Self { session }
    }

    pub fn steering_mode(&self) -> QueueMode {
        self.session.current().steering_mode()
    }

    pub fn follow_up_mode(&self) -> QueueMode {
        self.session.current().follow_up_mode()
    }

    pub fn auto_compaction_enabled(&self) -> bool {
        self.session.current().auto_compaction_enabled()
    }

    pub fn auto_retry_enabled(&self) -> bool {
        self.session.current().auto_retry_enabled()
    }

    pub fn scoped_models(&self) -> Vec<pi_contract::ScopedModel> {
        self.session.current().scoped_models()
    }

    /// The current branch's durable desired tool selection, including exact names
    /// retained while temporarily absent.
    pub fn desired_active_tools(&self) -> Result<Vec<String>, SessionError> {
        self.session.current().desired_active_tools()
    }

    pub async fn set_model(
        &self,
        provider: ProviderId,
        model_id: ModelId,
    ) -> Result<(), SessionError> {
        self.session.current().set_model(provider, model_id).await
    }

    pub async fn set_model_with_hooks(
        &self,
        provider: ProviderId,
        model_id: ModelId,
    ) -> Result<(), SessionError> {
        self.session
            .current()
            .set_model_with_hooks(provider, model_id)
            .await
    }

    /// Cycles the product's scoped catalog, or all available models when no scope is configured.
    pub async fn cycle_model(&self) -> Result<Option<ModelCycleResult>, SessionError> {
        self.session.current().cycle_model().await
    }

    pub async fn cycle_model_with_hooks(&self) -> Result<Option<ModelCycleResult>, SessionError> {
        self.session.current().cycle_model_with_hooks().await
    }

    pub async fn set_thinking_level(
        &self,
        thinking_level: ThinkingLevel,
    ) -> Result<(), SessionError> {
        self.session
            .current()
            .set_thinking_level(thinking_level)
            .await
    }

    pub async fn set_active_tools(
        &self,
        tools: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<(), SessionError> {
        self.session.current().set_active_tools(tools).await
    }

    pub async fn set_auto_compaction_enabled(&self, enabled: bool) {
        self.session.current().set_auto_compaction_enabled(enabled);
    }

    pub async fn set_auto_retry_enabled(&self, enabled: bool) {
        self.session.current().set_auto_retry_enabled(enabled);
    }

    pub async fn set_steering_mode(&self, mode: QueueMode) {
        self.session.current().set_steering_mode(mode);
    }

    pub async fn set_follow_up_mode(&self, mode: QueueMode) {
        self.session.current().set_follow_up_mode(mode);
    }

    pub async fn set_name(&self, name: Option<String>) -> Result<(), SessionError> {
        self.session.current().set_name(name).await
    }

    /// Commits the session name and publishes the updated snapshot immediately
    /// without waiting for an active run or for `session_info_changed` plugin
    /// observers, matching Pi's RPC and extension non-blocking rename semantics.
    pub async fn set_name_detached(&self, name: Option<String>) -> Result<(), SessionError> {
        self.session.current().set_session_name(name).await
    }

    pub async fn update_setting(&self, setting: SessionSetting) -> Result<(), SessionError> {
        self.session.current().update_setting(setting)
    }
}

/// Borrowed handle for manipulating queued inputs on the current generation.
#[derive(Clone, Copy)]
pub struct SessionQueue<'a> {
    session: &'a Session,
}

impl<'a> SessionQueue<'a> {
    pub(super) fn new(session: &'a Session) -> Self {
        Self { session }
    }

    /// Clears durable and live queues together and returns their editor-ready text.
    pub async fn clear(&self) -> Result<QueueSnapshot, SessionError> {
        self.session.current().clear_queue().await
    }

    /// Moves a queued item inside one delivery queue; `None` moves it to the end.
    pub async fn move_item(
        &self,
        entry_id: &str,
        before: Option<&str>,
    ) -> Result<(), SessionError> {
        self.session.current().move_queued(entry_id, before).await
    }

    /// Cancels a pending queued item by entry ID.
    pub async fn cancel(&self, entry_id: &str) -> Result<(), SessionError> {
        self.session.current().cancel_queued(entry_id).await
    }

    /// Enqueues an extension-created user or custom message without running text preprocessing.
    pub async fn enqueue_message(
        &self,
        message: Message,
        kind: QueueKind,
    ) -> Result<PromptOutcome, SessionError> {
        self.session.current().enqueue_message(message, kind).await
    }
}

/// Borrowed handle for tree navigation, context editing, labels, and journal mutations.
#[derive(Clone, Copy)]
pub struct SessionNavigation<'a> {
    session: &'a Session,
}

impl<'a> SessionNavigation<'a> {
    pub(super) fn new(session: &'a Session) -> Self {
        Self { session }
    }

    pub async fn checkout(&self, leaf_id: Option<&str>) -> Result<SessionContext, SessionError> {
        self.session.current().checkout(leaf_id).await
    }

    pub async fn branch_with_summary(
        &self,
        leaf_id: Option<&str>,
        summary: BranchSummaryEntry,
    ) -> Result<String, SessionError> {
        self.session
            .current()
            .branch_with_summary(leaf_id, summary)
            .await
    }

    /// Generates a tool-free abandoned-branch summary under the same operation gate as checkout.
    pub async fn summarize_branch_and_checkout(
        &self,
        leaf_id: &str,
        custom_instructions: Option<String>,
        replace_instructions: bool,
        label: Option<String>,
    ) -> Result<String, SessionError> {
        self.session
            .current()
            .summarize_branch_and_checkout(
                leaf_id,
                custom_instructions,
                replace_instructions,
                label,
            )
            .await
    }

    /// Appends a branch-local content edit without changing the stored original message.
    pub async fn edit_context(
        &self,
        target_id: impl Into<String>,
        replacement: Option<ContextEditReplacement>,
    ) -> Result<String, SessionError> {
        self.session
            .current()
            .edit_context(target_id, replacement)
            .await
    }

    pub async fn set_label(
        &self,
        entry_id: &str,
        label: Option<String>,
    ) -> Result<(), SessionError> {
        self.session.current().set_label(entry_id, label).await
    }

    /// Persists extension state excluded from model context and returns its entry ID.
    pub async fn append_custom_entry(
        &self,
        custom_type: impl Into<String>,
        data: Option<Arc<RawValue>>,
    ) -> Result<String, SessionError> {
        self.session
            .current()
            .append_custom_entry(custom_type, data)
            .await
    }

    /// Persists extension state and returns its authoritative v4 record.
    pub async fn append_custom_record(
        &self,
        custom_type: impl Into<String>,
        data: Option<Arc<RawValue>>,
    ) -> Result<SharedSessionRecord, SessionError> {
        self.session
            .current()
            .append_custom_record(custom_type, data)
            .await
    }

    /// Persists a custom agent message without triggering a provider turn.
    pub async fn append_custom_message(
        &self,
        message: CustomMessage,
    ) -> Result<String, SessionError> {
        self.session.current().append_custom_message(message).await
    }

    /// Records usage from an auxiliary provider call without modifying the message tree.
    pub async fn record_usage(
        &self,
        usage: Usage,
        details: Option<Arc<RawValue>>,
    ) -> Result<String, SessionError> {
        self.session.current().record_usage(usage, details).await
    }
}

/// Borrowed handle for manual compaction operations on the current generation.
#[derive(Clone, Copy)]
pub struct SessionCompaction<'a> {
    session: &'a Session,
}

impl<'a> SessionCompaction<'a> {
    pub(super) fn new(session: &'a Session) -> Self {
        Self { session }
    }

    /// Generates, persists, and activates a structured compaction checkpoint.
    pub async fn compact(
        &self,
        custom_instructions: Option<String>,
    ) -> Result<CompactionEntry, SessionError> {
        self.session.bump_submission_abort_epoch();
        self.session.current().compact(custom_instructions).await
    }

    pub async fn compact_with_result(
        &self,
        custom_instructions: Option<String>,
    ) -> Result<SessionCompactionResult, SessionError> {
        self.session.bump_submission_abort_epoch();
        self.session
            .current()
            .compact_with_result(custom_instructions)
            .await
    }

    /// Appends a caller-constructed compaction entry through compaction hooks.
    pub async fn append(&self, compaction: CompactionEntry) -> Result<String, SessionError> {
        self.session.current().append_compaction(compaction).await
    }

    /// Aborts an in-flight summary request without waiting for the session operation gate.
    pub fn abort(&self) {
        self.session.current().abort_compaction();
    }
}

/// Borrowed handle for launching, restoring, messaging, observing, and aborting isolated child sessions.
#[derive(Clone, Copy)]
pub struct IsolatedSessions<'a> {
    session: &'a Session,
}

impl<'a> IsolatedSessions<'a> {
    pub(super) fn new(session: &'a Session) -> Self {
        Self { session }
    }

    pub async fn launch(
        &self,
        request: IsolatedSessionRequest,
    ) -> Result<IsolatedSessionId, SessionManagerError> {
        self.launch_until_stop(request, vec![self.session.stop_signal()])
            .await
    }

    pub(crate) async fn launch_until_stop(
        &self,
        request: IsolatedSessionRequest,
        stops: Vec<AbortSignal>,
    ) -> Result<IsolatedSessionId, SessionManagerError> {
        if stops.iter().any(AbortSignal::is_aborted) {
            return Err(SessionError::Cancelled("isolated session launch").into());
        }
        let manager = self.session.manager()?;
        // Isolated paths are UUID-derived, so child preparations may run in
        // parallel while session replacement, close, and shutdown remain
        // excluded by the write side of this gate.
        let shutdown_read = tokio::select! {
            biased;
            () = wait_for_stop(&stops) => return Err(SessionError::Cancelled("isolated session launch").into()),
            guard = Arc::clone(&manager.shutdown_gate).read_owned() => guard,
        };
        let tree_read = tokio::select! {
            biased;
            () = wait_for_stop(&stops) => return Err(SessionError::Cancelled("isolated session launch").into()),
            guard = Arc::clone(&self.session.tree_gate).read_owned() => guard,
        };
        let operation = (shutdown_read, tree_read);
        manager.ensure_open()?;
        if stops.iter().any(AbortSignal::is_aborted) {
            return Err(SessionError::Cancelled("isolated session launch").into());
        }
        if !manager
            .sessions
            .lock()
            .contains_key(self.session.registration_id())
        {
            return Err(SessionManagerError::UnknownSession);
        }
        let parent = self.session.current();
        let initial_context = match request.options.context {
            pi_contract::IsolatedContextMode::Fresh => {
                if request.options.fork_point.is_some() || request.options.fork_turns.is_some() {
                    return Err(SessionManagerError::InvalidIsolatedRequest(
                        "fresh context cannot use an isolated fork point or fork turn limit".into(),
                    ));
                }
                None
            }
            pi_contract::IsolatedContextMode::Fork => {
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
        let parent_location = parent.store().location();
        let child_session_id = uuid::Uuid::now_v7().to_string();
        let (persistence, created_at, child_metadata) = if parent_location.is_persistent()
            && let Some(repo) = manager.factory.session_repository()
        {
            let mut child_header = SessionHeader::new(child_session_id.clone());
            child_header.metadata = parent_header.metadata.clone();
            let _ = child_header.set_metadata_value("pi-rs.session-kind", Some(&"subagent"));
            child_header.extra = parent_header.extra.clone();
            let created_at = child_header.created_at;
            let journal = repo
                .create_child(&parent_location, &child_header)
                .await
                .map_err(SessionError::from)?;
            (
                SessionPersistenceConfig::Journal(journal),
                Some(created_at),
                child_header.metadata,
            )
        } else {
            let mut child_header = SessionHeader::new(child_session_id.clone());
            child_header.metadata = parent_header.metadata.clone();
            let _ = child_header.set_metadata_value("pi-rs.session-kind", Some(&"subagent"));
            (
                SessionPersistenceConfig::Ephemeral,
                None,
                child_header.metadata,
            )
        };
        let target = SessionTarget::Create {
            persistence,
            metadata: child_metadata,
            wire_fields: parent_header.extra,
            parent_session_id: None,
            session_id: Some(child_session_id),
            created_at,
        };
        let preparation = Arc::clone(&manager).acquire_with_guard(
            operation,
            SessionAcquisition {
                target,
                existing: ExistingSessionPolicy::Reject,
                generation_overlay: SessionGenerationOverlay::default()
                    .with_execution_origin(pi_contract::SessionExecutionOrigin::Subagent)
                    .with_allowed_tools(allowed_tools),
                initial_state: Some(initial_state),
                initial_context,
                tree_gate: Arc::clone(&self.session.tree_gate),
                unclaimed: UnclaimedSessionPolicy::Close,
            },
        );
        let acquired = tokio::select! {
            biased;
            () = wait_for_stop(&stops) => return Err(SessionError::Cancelled("isolated session launch").into()),
            acquired = preparation => acquired?,
        };
        if stops.iter().any(AbortSignal::is_aborted) {
            return Err(SessionError::Cancelled("isolated session launch").into());
        }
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
            if let Err(error) = child.current().store().append_session_record(origin).await {
                manager.close_session_tree_locked(&child).await?;
                return Err(SessionManagerError::InvalidIsolatedRequest(
                    error.to_string(),
                ));
            }
        }
        let pending = match manager.isolated_sessions.begin_launch(
            self.session.registration_id().to_owned(),
            child,
            request.input,
            stops,
        ) {
            Ok(pending) => pending,
            Err(child) => {
                manager.close_session_tree_locked(&child).await?;
                return Err(SessionError::Cancelled("isolated session launch").into());
            }
        };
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
    pub async fn restore(
        &self,
        locator: impl IntoSessionLocator,
    ) -> Result<IsolatedSessionId, SessionManagerError> {
        self.restore_with_id(locator, None).await
    }

    pub(crate) async fn restore_with_id(
        &self,
        locator: impl IntoSessionLocator,
        expected_session_id: Option<&str>,
    ) -> Result<IsolatedSessionId, SessionManagerError> {
        let locator = locator.into_session_locator();
        let manager = self.session.manager()?;
        let shutdown_read = Arc::clone(&manager.shutdown_gate).read_owned().await;
        let tree_read = Arc::clone(&self.session.tree_gate).read_owned().await;
        manager.ensure_open()?;
        manager.ensure_managed(self.session)?;
        let parent_generation = self.session.current();
        let parent_location = parent_generation.store().location();
        let Some(repo) = manager.factory.session_repository() else {
            return Err(SessionManagerError::InvalidIsolatedRequest(
                "isolated child restore requires a configured session repository".to_string(),
            ));
        };
        let storage_key = repo
            .validate_child_locator(&parent_location, &locator)
            .await
            .map_err(|error| SessionManagerError::InvalidIsolatedRequest(error.to_string()))?;
        let parent_session_id = parent_generation.store().id().to_owned();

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
                .restored_id(self.session.registration_id(), &active)
                .ok_or(SessionManagerError::SessionAlreadyActive(storage_key));
        }

        let opened = repo
            .open_child(&parent_location, &locator)
            .await
            .map_err(SessionError::from)?;
        let log = SessionStore::from_opened(opened, tokio::runtime::Handle::current())
            .map_err(SessionError::from)?;
        if let Some(expected) = expected_session_id
            && log.id() != expected
        {
            return Err(SessionManagerError::InvalidIsolatedRequest(format!(
                "restored child id {:?} does not match checkpoint {:?}",
                log.id(),
                expected
            )));
        }
        let document = log.shared_document().map_err(SessionError::from)?;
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
        let allowed_tools = isolated_tool_scope(&self.session.current(), initial_tools);
        drop(document);
        let key_guard = manager.lock_storage_key(&storage_key).await;
        let acquired = Arc::clone(&manager)
            .acquire_with_guard(
                (shutdown_read, tree_read, key_guard),
                SessionAcquisition {
                    target: SessionTarget::Reuse { log },
                    existing: ExistingSessionPolicy::Reject,
                    generation_overlay: SessionGenerationOverlay::default()
                        .with_execution_origin(pi_contract::SessionExecutionOrigin::Subagent)
                        .with_allowed_tools(allowed_tools),
                    initial_state: None,
                    initial_context: None,
                    tree_gate: Arc::clone(&self.session.tree_gate),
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
            .restore(self.session.registration_id().to_owned(), child))
    }

    pub async fn wait(
        &self,
        id: &IsolatedSessionId,
    ) -> Result<IsolatedSessionOutcome, PluginContextError> {
        self.waiter(id)?.await
    }

    pub async fn wait_turn(
        &self,
        id: &IsolatedSessionId,
        turn_id: &IsolatedSessionTurnId,
    ) -> Result<IsolatedSessionOutcome, PluginContextError> {
        self.turn_waiter(id, turn_id)?.await
    }

    pub(crate) fn waiter(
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
            .session
            .manager()
            .map_err(|error| PluginContextError::Failed(error.to_string()))?
            .isolated_sessions
            .wait(self.session.registration_id(), id);
        Ok(async move { waiting.await.map_err(PluginContextError::Failed) })
    }

    pub(crate) fn turn_waiter(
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
            .session
            .manager()
            .map_err(|error| PluginContextError::Failed(error.to_string()))?
            .isolated_sessions
            .wait_turn(self.session.registration_id(), id, turn_id);
        Ok(async move { waiting.await.map_err(PluginContextError::Failed) })
    }

    pub async fn send(
        &self,
        id: &IsolatedSessionId,
        content: CustomMessageContent,
    ) -> Result<IsolatedMessageReceipt, PluginContextError> {
        self.session
            .manager()
            .map_err(|error| PluginContextError::Failed(error.to_string()))?
            .isolated_sessions
            .send_message(self.session.registration_id(), id, content)
            .await
            .map_err(PluginContextError::Failed)
    }

    /// Delivers a typed custom message to an owned isolated session without
    /// starting a new turn. This is used by first-party session features that
    /// need durable projection metadata in addition to visible content.
    #[doc(hidden)]
    pub async fn send_custom(
        &self,
        id: &IsolatedSessionId,
        message: CustomMessageInput,
    ) -> Result<IsolatedMessageReceipt, PluginContextError> {
        self.session
            .manager()
            .map_err(|error| PluginContextError::Failed(error.to_string()))?
            .isolated_sessions
            .send_custom_message(self.session.registration_id(), id, message)
            .await
            .map_err(PluginContextError::Failed)
    }

    pub async fn follow_up(
        &self,
        id: &IsolatedSessionId,
        content: CustomMessageContent,
    ) -> Result<IsolatedFollowUpReceipt, PluginContextError> {
        self.follow_up_until_stop(id, content, vec![self.session.stop_signal()])
            .await
    }

    pub(crate) async fn follow_up_until_stop(
        &self,
        id: &IsolatedSessionId,
        content: CustomMessageContent,
        stops: Vec<AbortSignal>,
    ) -> Result<IsolatedFollowUpReceipt, PluginContextError> {
        self.session
            .manager()
            .map_err(|error| PluginContextError::Failed(error.to_string()))?
            .isolated_sessions
            .follow_up(self.session.registration_id(), id, content, stops)
            .await
            .map_err(PluginContextError::Failed)
    }

    pub async fn continue_suspended(
        &self,
        id: &IsolatedSessionId,
    ) -> Result<IsolatedFollowUpReceipt, PluginContextError> {
        self.continue_suspended_until_stop(id, vec![self.session.stop_signal()])
            .await
    }

    pub(crate) async fn continue_suspended_until_stop(
        &self,
        id: &IsolatedSessionId,
        stops: Vec<AbortSignal>,
    ) -> Result<IsolatedFollowUpReceipt, PluginContextError> {
        self.session
            .manager()
            .map_err(|error| PluginContextError::Failed(error.to_string()))?
            .isolated_sessions
            .continue_suspended(self.session.registration_id(), id, stops)
            .await
            .map_err(PluginContextError::Failed)
    }

    pub fn suspend_turn(
        &self,
        id: &IsolatedSessionId,
        turn_id: &IsolatedSessionTurnId,
        reason: pi_core::SuspendReason,
    ) -> Result<(), PluginContextError> {
        self.session
            .manager()
            .map_err(|error| PluginContextError::Failed(error.to_string()))?
            .isolated_sessions
            .suspend_turn(self.session.registration_id(), id, turn_id, reason)
            .map_err(PluginContextError::Failed)
    }

    pub fn suspend(
        &self,
        id: &IsolatedSessionId,
        reason: pi_core::SuspendReason,
    ) -> Result<(), PluginContextError> {
        self.session
            .manager()
            .map_err(|error| PluginContextError::Failed(error.to_string()))?
            .isolated_sessions
            .suspend(self.session.registration_id(), id, reason)
            .map_err(PluginContextError::Failed)
    }

    pub fn abort_turn(
        &self,
        id: &IsolatedSessionId,
        turn_id: &IsolatedSessionTurnId,
    ) -> Result<(), PluginContextError> {
        self.session
            .manager()
            .map_err(|error| PluginContextError::Failed(error.to_string()))?
            .isolated_sessions
            .abort_turn(self.session.registration_id(), id, turn_id)
            .map_err(PluginContextError::Failed)
    }

    pub fn abort(&self, id: &IsolatedSessionId) -> Result<(), PluginContextError> {
        self.session
            .manager()
            .map_err(|error| PluginContextError::Failed(error.to_string()))?
            .isolated_sessions
            .abort(self.session.registration_id(), id)
            .map_err(PluginContextError::Failed)
    }

    pub fn usage(&self, id: &IsolatedSessionId) -> Result<pi_core::Usage, PluginContextError> {
        self.session
            .manager()
            .map_err(|error| PluginContextError::Failed(error.to_string()))?
            .isolated_sessions
            .usage(self.session.registration_id(), id)
            .map_err(PluginContextError::Failed)
    }

    /// Returns a read-only observation handle for a live isolated child.
    ///
    /// Ownership is checked against this session just like wait and abort.
    /// The child remains lifecycle-owned by the session manager.
    pub fn observe(
        &self,
        id: &IsolatedSessionId,
    ) -> Result<IsolatedSessionObservation, PluginContextError> {
        self.session
            .manager()
            .map_err(|error| PluginContextError::Failed(error.to_string()))?
            .isolated_sessions
            .observe(self.session.registration_id(), id)
            .map_err(PluginContextError::Failed)
    }

    pub(crate) fn subscribe_progress(
        &self,
        id: &IsolatedSessionId,
    ) -> Result<pi_contract::IsolatedSessionProgressSubscription, PluginContextError> {
        let observation = self.observe(id)?;
        Ok(super::isolated::spawn_progress_subscription(
            self.session.downgrade(),
            observation,
            id.clone(),
        ))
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
                || tool.discovery.exposure == pi_contract::ToolExposure::Deferred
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
