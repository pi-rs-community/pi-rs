//! Generation binding and activation of new or recovered sessions.
use super::activity::{ActivityGuard, ActivityPhase};
use super::state::{LifecyclePhase, SessionConfigState, SessionLifecycle};
use crate::{SessionShutdownEvent, SessionShutdownReason};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::{Arc, RwLock};

use pi_agent::PiRuntime;
use pi_plugin::SessionDispatchContext;

use super::configuration::clamp_thinking_for_model;
use super::context::{ContextUpdates, restore_runtime_context_with_request};
use super::options::SessionPersistenceConfig;
use super::recovery::{SessionRecoveryPlan, prepare_phase_one_recovery};
use super::selection_intent::ToolSelection;
use super::{Generation, bridge};
use crate::actor::{RecoveredQueue, SessionActorHandle};
use crate::runtime::events::AgentSessionEventHub;
use crate::{
    ActiveToolsEntry, GenericCompactionPolicy, ModelChangeEntry, SessionEntry, SessionError,
    SessionHeader, SessionIdentity, SessionModel, SessionOptions, SessionStartEvent, SessionStore,
    ThinkingLevelEntry, next_unique_id,
};
#[cfg(test)]
use crate::{SessionJournal, SessionStartReason};

/// A fully constructed generation whose `session_start` lifecycle event has not
/// been emitted yet.
///
/// Multi-session hosts use this two-phase form to prepare a replacement while
/// the current generation is still valid, then order the lifecycle transition as
/// old `session_shutdown` followed by new `session_start`.
pub(crate) struct PreparedGeneration {
    session: Arc<Generation>,
    activation_commit: Option<Box<dyn FnOnce() + Send>>,
}

impl PreparedGeneration {
    /// Returns a clone of the prepared generation before lifecycle activation.
    ///
    /// Hosts use this to bind generation-scoped capabilities that must already
    /// be available to the subsequent `session_start` callbacks.
    pub(crate) fn session(&self) -> Arc<Generation> {
        Arc::clone(&self.session)
    }

    /// Attaches generation-external state that must become visible with this
    /// prepared generation, immediately before its `session_start` hooks run.
    ///
    /// Dropping the preparation without activating it drops the callback and
    /// its captures instead. Product adapters use RAII captures to roll back
    /// staged package and provider state on failed or cancelled preparation.
    pub(crate) fn with_activation_commit(
        mut self,
        commit: impl FnOnce() + Send + 'static,
    ) -> PreparedGeneration {
        self.activation_commit = Some(match self.activation_commit.take() {
            Some(previous) => Box::new(move || {
                previous();
                commit();
            }),
            None => Box::new(commit),
        });
        self
    }

    pub(crate) async fn activate(mut self, event: SessionStartEvent) -> Arc<Generation> {
        if let Some(commit) = self.activation_commit.take() {
            commit();
        }
        self.session
            .plugin_driver()
            .session_start(self.session.session_dispatch_context(), &event)
            .await;
        self.session
    }
}

impl Generation {
    /// Creates and activates a pure ephemeral generation with no filesystem path or disk I/O.
    #[cfg(test)]
    pub(crate) async fn create_ephemeral(
        runtime: PiRuntime,
        options: SessionOptions,
    ) -> Result<Arc<Self>, SessionError> {
        let session = Self::prepare_create_with_persistence(
            runtime,
            SessionPersistenceConfig::Ephemeral,
            options,
        )
        .await?
        .activate(SessionStartEvent {
            reason: SessionStartReason::Startup,
            previous_session_file: None,
        })
        .await;
        Ok(session)
    }

    /// Creates and activates a generation backed by a caller-provided [`SessionJournal`].
    #[cfg(test)]
    pub(crate) async fn create_with_journal(
        runtime: PiRuntime,
        journal: Box<dyn SessionJournal>,
        options: SessionOptions,
    ) -> Result<Arc<Self>, SessionError> {
        let session = Self::prepare_create_with_persistence(
            runtime,
            SessionPersistenceConfig::Journal(journal),
            options,
        )
        .await?
        .activate(SessionStartEvent {
            reason: SessionStartReason::Startup,
            previous_session_file: None,
        })
        .await;
        Ok(session)
    }

    pub(crate) async fn prepare_create_with_persistence(
        runtime: PiRuntime,
        persistence: SessionPersistenceConfig,
        options: SessionOptions,
    ) -> Result<PreparedGeneration, SessionError> {
        Self::prepare_create_with_header(runtime, persistence, options, None).await
    }

    pub(crate) async fn prepare_create_with_header(
        runtime: PiRuntime,
        persistence: SessionPersistenceConfig,
        mut options: SessionOptions,
        created_at: Option<i64>,
    ) -> Result<PreparedGeneration, SessionError> {
        default_configure_session_message_conversion(&runtime)?;
        let tool_selection = Arc::new(ToolSelection::new(&runtime, &options));
        let desired_tools = tool_selection.reconcile(runtime.active_tools());
        let effective_tools = tool_selection.effective(desired_tools.clone());
        if effective_tools != runtime.active_tools() {
            runtime.set_active_tools(effective_tools)?;
        }
        let state = runtime.agent().state();
        let effective_thinking = clamp_thinking_for_model(
            &runtime,
            &state.provider_id,
            &state.model_id,
            state.thinking_level,
        );
        if effective_thinking != state.thinking_level {
            runtime.set_thinking_level(effective_thinking)?;
        }
        let state = runtime.agent().state();
        let initial_model = crate::InitialModelRequest::default()
            .requested(state.provider_id.clone(), state.model_id.as_str());
        if let Some(session_id) = &options.session_id {
            crate::history::validate_session_id(session_id)?;
        }
        let mut header = SessionHeader::new(
            options
                .session_id
                .clone()
                .unwrap_or_else(|| next_unique_id("session")),
        );
        if let Some(created_at) = created_at {
            header.created_at = created_at;
        }
        header.metadata = options.header_metadata.take();
        for (key, value) in std::mem::take(&mut options.header_wire_fields) {
            header.set_wire_field(key, Some(value))?;
        }
        header.set_initial_active_tools(desired_tools)?;
        header.parent_session_id = options.parent_session_id.clone();
        runtime.agent().set_session_id(Some(header.id.clone()));
        let executor = tokio::runtime::Handle::current();
        let log = match persistence {
            SessionPersistenceConfig::Ephemeral => SessionStore::ephemeral(header, executor)?,
            SessionPersistenceConfig::Journal(journal) => {
                SessionStore::deferred(header, journal, executor)?
            }
            SessionPersistenceConfig::Repository => {
                return Err(SessionError::storage(
                    "SessionPersistenceConfig::Repository requires a session repository to allocate a journal",
                ));
            }
        };

        let initial_entries = vec![
            SessionEntry::ModelChange(ModelChangeEntry {
                provider: state.provider_id,
                model_id: state.model_id,
            }),
            SessionEntry::ThinkingLevelChange(ThinkingLevelEntry {
                thinking_level: state.thinking_level.as_str().to_string(),
            }),
        ];
        log.append_batch(initial_entries).await?;
        let context = log.context_with_options(&options.context)?;
        // A new session records the runtime's already-validated selection.
        // Preserve it even when the model is intentionally absent from the
        // catalog; catalog fallback applies only while restoring old state.
        let _ = restore_runtime_context_with_request(
            &runtime,
            &context,
            initial_model,
            &tool_selection,
        )?;
        let session = Self::assemble(
            runtime,
            log,
            options,
            RecoveredQueue::default(),
            None,
            None,
            tool_selection,
        )?;
        Ok(PreparedGeneration {
            session,
            activation_commit: None,
        })
    }

    /// Restores only data state from an already-opened [`SessionStore`].
    /// Plugin code, registries and resources always come from the supplied runtime.
    #[cfg(test)]
    pub(crate) async fn open_store(
        runtime: PiRuntime,
        log: SessionStore,
        options: SessionOptions,
    ) -> Result<Arc<Self>, SessionError> {
        let recovery = SessionRecoveryPlan::prepare(&log)?;
        let session = Self::prepare_loaded(runtime, log, options, recovery)
            .await?
            .activate(SessionStartEvent {
                reason: SessionStartReason::Startup,
                previous_session_file: None,
            })
            .await;
        Ok(session)
    }

    /// Reuses the in-memory log with recovery already prepared by the Manager,
    /// keeping an unmaterialized session lazy across reload.
    pub(crate) async fn prepare_reuse_with_recovery(
        runtime: PiRuntime,
        log: SessionStore,
        options: SessionOptions,
        recovery: SessionRecoveryPlan,
    ) -> Result<PreparedGeneration, SessionError> {
        Self::prepare_loaded(runtime, log, options, recovery).await
    }

    pub(super) async fn prepare_loaded(
        runtime: PiRuntime,
        log: SessionStore,
        mut options: SessionOptions,
        recovery: SessionRecoveryPlan,
    ) -> Result<PreparedGeneration, SessionError> {
        let header = log.header();
        default_configure_session_message_conversion(&runtime)?;
        let (recovered_queue, pending_recovery, initial_lane_state) =
            prepare_phase_one_recovery(&log, &runtime, recovery).await?;
        let has_pending_recovery = pending_recovery.is_some();
        let tool_selection = Arc::new(ToolSelection::new(&runtime, &options));
        runtime.agent().set_session_id(Some(header.id.clone()));
        let mut context = log.context_with_options(&options.context)?;
        let stored_model = context.model.clone();
        let stored_thinking_level = context.thinking_level.clone();
        let stored_active_tools = context.active_tool_names.clone();
        let active_names = context
            .active_tool_names
            .get_or_insert_with(|| runtime.active_tools());
        let removed_active_tools = std::mem::take(&mut options.removed_active_tools);
        if !removed_active_tools.is_empty() {
            active_names.retain(|name| !removed_active_tools.contains(name));
        }
        active_names.extend(std::mem::take(&mut options.additional_active_tools));
        options.initial_model_fallback_message = restore_runtime_context_with_request(
            &runtime,
            &context,
            options.initial_model.clone().session(context.model.clone()),
            &tool_selection,
        )?;
        let session = Self::assemble(
            runtime,
            log,
            options,
            recovered_queue,
            pending_recovery,
            initial_lane_state,
            tool_selection,
        )?;
        // Commit resolved configuration together after all initialization checks.
        // While an open operation awaits Phase 2 recovery, preserve its `own_entries`
        // tail on disk untouched so `DeferredHandle` and `anchor_seq` remain exact.
        if !has_pending_recovery {
            let state = session.runtime.agent().state();
            let mut configuration = Vec::new();
            let model = SessionModel {
                provider: state.provider_id.clone(),
                model_id: state.model_id.clone(),
            };
            if stored_model.as_ref() != Some(&model) {
                configuration.push(SessionEntry::ModelChange(ModelChangeEntry {
                    provider: state.provider_id,
                    model_id: state.model_id,
                }));
            }
            if stored_thinking_level != state.thinking_level.as_str() {
                configuration.push(SessionEntry::ThinkingLevelChange(ThinkingLevelEntry {
                    thinking_level: state.thinking_level.as_str().to_string(),
                }));
            }
            let desired_tools = session
                .activity
                .tool_selection
                .reconcile(context.active_tool_names.unwrap_or(state.active_tools));
            if stored_active_tools.as_ref() != Some(&desired_tools) {
                configuration.push(SessionEntry::ActiveToolsChange(ActiveToolsEntry {
                    active_tool_names: desired_tools,
                }));
            }
            session.log.append_batch(configuration).await?;
        }
        Ok(PreparedGeneration {
            session,
            activation_commit: None,
        })
    }

    pub(super) fn assemble(
        runtime: PiRuntime,
        log: SessionStore,
        options: SessionOptions,
        recovered_queue: RecoveredQueue,
        pending_recovery: Option<crate::PendingRecoverySummary>,
        initial_lane_state: Option<crate::LaneState>,
        tool_selection: Arc<ToolSelection>,
    ) -> Result<Arc<Self>, SessionError> {
        let queue_snapshot = recovered_queue.snapshot();
        let has_pending_queue =
            !queue_snapshot.steering.is_empty() || !queue_snapshot.follow_up.is_empty();
        let initial_suspended = detect_initial_suspended(
            &log,
            &runtime.agent().state().messages,
            has_pending_queue,
            pending_recovery.is_some(),
        );
        let events = AgentSessionEventHub::new(
            runtime.agent().state(),
            log.name(),
            queue_snapshot,
            pending_recovery,
            initial_suspended,
        );
        let diagnostic_events = Arc::downgrade(&events);
        let diagnostic_subscriptions =
            runtime.observe_plugin_diagnostics(Arc::new(move |diagnostic| {
                if let Some(events) = diagnostic_events.upgrade() {
                    events.publish_plugin_error(diagnostic.clone());
                }
            }));
        let activity = SessionActorHandle::spawn(
            log.clone(),
            Arc::clone(&events),
            recovered_queue,
            initial_lane_state,
            Arc::clone(&tool_selection),
        );
        let plugin_driver = runtime.plugin_driver();
        let header = log.header();
        let session_dispatch_context = SessionDispatchContext {
            identity: session_identity(
                &header,
                log.session_file()
                    .map(Path::to_path_buf)
                    .or_else(|| log.storage_key().map(PathBuf::from))
                    .unwrap_or_default(),
            ),
            generation: runtime.generation(),
        };
        let config = SessionConfigState {
            scoped_models: if options.model_switch.scope_patterns.is_empty() {
                Vec::new()
            } else {
                crate::resolve_model_scope(
                    &options.model_switch.scope_patterns,
                    &runtime.available_models(),
                )
            },
            model_switch: options.model_switch,
            settings_writer: options.settings_writer,
            compaction_settings: Arc::new(RwLock::new(options.compaction)),
            compaction_settings_resolver: options.compaction_settings_resolver,
            compaction_policy: options
                .compaction_policy
                .unwrap_or_else(|| Arc::new(GenericCompactionPolicy)),
            context_window: options.context_window,
            branch_summary_reserve_tokens: options.branch_summary_reserve_tokens.unwrap_or(16_384),
            retry_settings: Arc::new(RwLock::new(options.retry)),
            shell_executor: options.shell_executor,
            model_config_gate: tokio::sync::Mutex::new(()),
        };
        let session = Arc::new(Self {
            config,
            context_updates: ContextUpdates::new(
                runtime.clone(),
                log.clone(),
                options.context,
                Arc::clone(&events),
                tool_selection,
            ),
            runtime,
            log,
            runtime_inventory: options.runtime_inventory,
            generation_freshness: options.generation_freshness,
            plugin_driver,
            diagnostic_subscriptions,
            executor: tokio::runtime::Handle::current(),
            session_dispatch_context,
            lifecycle: SessionLifecycle::new(),
            usage_recording_open: Arc::new(AtomicBool::new(true)),
            events,
            scope_activities: arc_swap::ArcSwapOption::empty(),
            scope_context: arc_swap::ArcSwapOption::empty(),
            activity,
            initial_model_fallback_message: arc_swap::ArcSwapOption::new(
                options.initial_model_fallback_message.map(Arc::new),
            ),
            cached_context_tokens: arc_swap::ArcSwapOption::empty(),
            cache_warmer: Arc::new(super::cache_warmer::CacheWarmer::new(options.cache_warming)),
        });
        session
            .events
            .bind_generation(crate::WeakGenerationHandle::from_weak(Arc::downgrade(
                &session,
            )));
        Self::install_session_turn_control(&session)?;
        bridge::attach(&session);
        Ok(session)
    }
}

pub(super) fn session_identity(header: &SessionHeader, path: PathBuf) -> SessionIdentity {
    SessionIdentity {
        id: header.id.clone(),
        path,
        parent_session_id: header.parent_session_id.clone(),
    }
}

pub(super) fn default_configure_session_message_conversion(
    runtime: &PiRuntime,
) -> Result<(), SessionError> {
    if runtime.agent().convert_to_llm().is_default() {
        runtime
            .agent()
            .configure(pi_agent::AgentConfigurationPatch {
                convert_to_llm: Some(runtime_message_converter()),
                ..pi_agent::AgentConfigurationPatch::default()
            })
            .map_err(|error| SessionError::Runtime(error.to_string()))?;
    }
    Ok(())
}

pub(crate) struct GenerationTransitionGuard {
    lifecycle: SessionLifecycle,
    operation: Option<super::activity::OwnedActivityGuard>,
}

struct GenerationShutdownGuard<'a>(&'a Generation);

impl Drop for GenerationShutdownGuard<'_> {
    fn drop(&mut self) {
        self.0.cache_warmer.cancel();
        self.0.usage_recording_open.store(false, Ordering::Release);
        self.0.lifecycle.force(LifecyclePhase::Closed);
        for subscription in &self.0.diagnostic_subscriptions {
            subscription.close();
        }
        self.0.events.close_if_standalone();
        self.0.runtime.retire_plugin_context();
        self.0.runtime.agent().set_live_target_resolver(None);
        self.0.scope_context.store(None);
        self.0.scope_activities.store(None);
    }
}

impl GenerationTransitionGuard {
    pub(crate) async fn commit_shutdown(self, generation: &Generation) {
        self.commit_shutdown_with(
            generation,
            SessionShutdownEvent {
                reason: SessionShutdownReason::Quit,
                target_session_file: None,
            },
        )
        .await;
    }

    pub(crate) async fn commit_shutdown_with(
        mut self,
        generation: &Generation,
        event: SessionShutdownEvent,
    ) {
        let operation = self.operation.take();
        generation
            .shutdown_holding_operation(operation, event)
            .await;
    }
}

impl Drop for GenerationTransitionGuard {
    fn drop(&mut self) {
        drop(self.operation.take());
        let _ = self
            .lifecycle
            .transition(LifecyclePhase::Transitioning, LifecyclePhase::Open);
    }
}

impl Generation {
    #[cfg(test)]
    pub(crate) async fn shutdown(&self) {
        self.shutdown_with(SessionShutdownEvent {
            reason: SessionShutdownReason::Quit,
            target_session_file: None,
        })
        .await;
    }

    #[cfg(test)]
    pub(crate) async fn shutdown_with(&self, event: SessionShutdownEvent) {
        let operation = self.activity.begin_owned(ActivityPhase::Updating).await;
        self.shutdown_holding_operation(Some(operation), event)
            .await;
    }

    async fn shutdown_holding_operation(
        &self,
        _operation: Option<super::activity::OwnedActivityGuard>,
        event: SessionShutdownEvent,
    ) {
        if self.is_closed() {
            return;
        }
        self.lifecycle.force(LifecyclePhase::ShuttingDown);
        self.cache_warmer.cancel();
        // Hooks may persist their final checkpoint while their context is still
        // valid. Retire it even if shutdown is cancelled while awaiting a hook.
        let _shutdown = GenerationShutdownGuard(self);
        self.plugin_driver()
            .session_shutdown(self.session_dispatch_context(), &event)
            .await;
        // Flush any buffered journal writes before retiring capabilities and closing.
        if let Err(error) = self.log.sync().await {
            self.record_session_diagnostic(
                pi_plugin::SessionHook::Shutdown,
                format!("failed syncing session journal during shutdown: {error}"),
            );
        }
        // Hooks have finished their authorized checkpoint writes. Retire their
        // capabilities, freeze further observer publications, and project the
        // accepted tail before the Drop guard closes leases. This is not an I/O
        // flush and holds no activity-state, journal or observer registry lock.
        // Cancellation still takes the nonblocking Drop cleanup path.
        self.runtime.retire_plugin_context();
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.lifecycle.phase() == LifecyclePhase::Closed
    }

    pub(crate) fn record_session_diagnostic(
        &self,
        hook: impl Into<pi_plugin::PluginHook>,
        message: String,
    ) {
        self.events
            .publish_plugin_error(pi_plugin::PluginDiagnostic {
                plugin_id: pi_plugin::PluginId::new("pi-session"),
                hook: hook.into(),
                generation: Some(self.runtime.generation()),
                source_path: None,
                raw_message: None,
                message,
            });
    }

    /// Automatic freshness replacement must never interrupt another admitted
    /// activity. Reserve lifecycle and admission together, without aborting runs.
    pub(crate) fn begin_idle_replacement(&self) -> Result<GenerationTransitionGuard, SessionError> {
        let operation = self.activity.try_begin_owned()?;
        self.lifecycle
            .transition(LifecyclePhase::Open, LifecyclePhase::Transitioning)
            .map_err(|phase| {
                if phase == LifecyclePhase::Closed {
                    SessionError::Closed
                } else {
                    SessionError::Busy
                }
            })?;
        Ok(GenerationTransitionGuard {
            lifecycle: self.lifecycle.clone(),
            operation: Some(operation),
        })
    }

    pub(crate) async fn begin_replacement(
        &self,
    ) -> Result<GenerationTransitionGuard, SessionError> {
        match self
            .lifecycle
            .transition(LifecyclePhase::Open, LifecyclePhase::Transitioning)
        {
            Ok(()) => {}
            Err(LifecyclePhase::Closed) => return Err(SessionError::Closed),
            Err(_) => return Err(SessionError::Busy),
        }

        let mut transition = GenerationTransitionGuard {
            lifecycle: self.lifecycle.clone(),
            operation: None,
        };

        self.abort();
        self.abort_shell();
        self.wait_for_idle().await;
        transition.operation = Some(self.activity.begin_owned(ActivityPhase::Updating).await);
        Ok(transition)
    }

    pub(crate) fn ensure_open(&self) -> Result<(), SessionError> {
        match self.lifecycle.phase() {
            LifecyclePhase::Open => Ok(()),
            LifecyclePhase::Closed => Err(SessionError::Closed),
            LifecyclePhase::Transitioning | LifecyclePhase::ShuttingDown => Err(SessionError::Busy),
        }
    }

    pub(super) fn try_begin_operation(&self) -> Result<ActivityGuard<'_>, SessionError> {
        let operation = self.activity.try_begin()?;
        self.ensure_open()?;
        Ok(operation)
    }
}

/// Session runtime messages already contain projected summaries and bash output.
/// Keep typed custom messages in agent state until the provider request boundary,
/// and omit interrupted (`error`/`aborted`) assistant turns from provider replay.
pub(crate) fn runtime_message_converter() -> pi_agent::ConvertToLlm {
    pi_agent::ConvertToLlm::new(|messages| async move {
        messages
            .into_iter()
            .filter(|message| !crate::history::is_interrupted_assistant(message))
            .map(|message| message.into_provider_message())
            .collect()
    })
}

fn detect_initial_suspended(
    log: &SessionStore,
    messages: &[pi_core::Message],
    has_pending_queue: bool,
    has_pending_recovery: bool,
) -> Option<pi_core::SuspendReason> {
    if has_pending_recovery {
        return None;
    }
    let can_continue_directly = super::run::has_resumable_suspended_tail(messages);
    if !can_continue_directly && !has_pending_queue {
        return None;
    }
    let latest_finished = log
        .find_records(&crate::RecordQuery {
            lane: Some(crate::MAIN_LANE.to_string()),
            record_type: Some(crate::LaneRecordType::OperationFinished),
            order: crate::EntryOrder::NewestFirst,
            limit: Some(1),
            ..Default::default()
        })
        .ok()?
        .into_iter()
        .next()?;
    let crate::LaneRecordEntry::OperationFinished {
        run_id,
        outcome: crate::OperationOutcome::Suspended,
        suspend_reason,
        ..
    } = latest_finished.record.as_ref()
    else {
        return None;
    };
    let newer_started = log
        .find_records(&crate::RecordQuery {
            lane: Some(crate::MAIN_LANE.to_string()),
            record_type: Some(crate::LaneRecordType::OperationStarted),
            after_seq: Some(latest_finished.seq),
            order: crate::EntryOrder::NewestFirst,
            limit: Some(1),
            ..Default::default()
        })
        .ok()?;
    if !newer_started.is_empty() {
        return None;
    }
    if let Some(leaf_id) = log.leaf_id()
        && let Some(leaf_entry) = log.get_entry(&leaf_id)
    {
        if leaf_entry.seq > latest_finished.seq {
            return None;
        }
        if let Some(started) = log
            .find_records(&crate::RecordQuery {
                lane: Some(crate::MAIN_LANE.to_string()),
                record_type: Some(crate::LaneRecordType::OperationStarted),
                order: crate::EntryOrder::NewestFirst,
                limit: Some(1),
                ..Default::default()
            })
            .ok()
            .and_then(|records| records.into_iter().next())
            && started.id == *run_id
            && let crate::LaneRecordEntry::OperationStarted {
                source_leaf_id: Some(source_leaf_id),
                ..
            } = started.record.as_ref()
            && let Some(source_entry) = log.get_entry(source_leaf_id)
            && leaf_entry.seq < source_entry.seq
        {
            return None;
        }
    }
    Some(
        suspend_reason
            .clone()
            .unwrap_or_else(|| pi_core::SuspendReason::user_paused("Paused")),
    )
}
