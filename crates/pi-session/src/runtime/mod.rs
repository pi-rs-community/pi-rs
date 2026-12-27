//! One generation of a running session. Activity admission and context commits have one owner.
mod activity;
mod boundary;
mod bridge;
mod cache_warmer;
mod configuration;
mod configuration_hooks;
mod context;
mod delivery;
mod error_class;
pub(crate) use delivery::{DeliveryPlan, SessionDelivery};
pub(crate) mod compaction;
mod control;
pub(crate) mod events;
mod freshness;
mod handle;
mod lifecycle;
mod navigation;
mod observers;
mod options;
mod recovery;
mod run;
mod selection_intent;
mod shell;
mod state;
mod views;
pub use cache_warmer::{
    CACHE_WARMING_IDLE_CONTINUATION_PROBABILITY, CACHE_WARMING_MAX_AGE_MS,
    CACHE_WARMING_MAX_IDLE_AGE_MS, CACHE_WARMING_MINIMUM_EXPECTED_SAVINGS, CacheWarmingAction,
    CacheWarmingDecision, CacheWarmingMode, CacheWarmingPhase, CacheWarmingState,
    CacheWarmingStatus, evaluate_cache_warming, format_cache_warming_status,
    format_cache_warming_usage, get_cache_warming_delay_ms, get_prompt_cache_ttl_ms,
    is_cache_warming_replayable,
};
pub use handle::{GenerationHandle, WeakGenerationHandle};
pub use observers::{SessionEventObserver, SessionEventObserverGuard};
pub use options::*;
pub use shell::SessionShellExecutor;
pub use views::{SessionCatalog, SessionHistory};

pub(crate) use activity::ActivityPhase;
use activity::SessionActivity;
use context::ContextUpdates;
pub(crate) use lifecycle::PreparedGeneration;
pub use recovery::{
    PendingRecoveryPhase, PendingRecoverySummary, PendingToolSummary, ReplayOptions, ResumeOutcome,
};
pub(crate) use recovery::{PendingSessionRecovery, SessionRecoveryPlan};
use state::{SessionConfigState, SessionLifecycle};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use pi_agent::AgentLoopOutcome;
use pi_contract::{PluginDriver, SessionDispatchContext};
use pi_core::{ImageContent, Message};
use pi_runtime::{
    PiRuntime, PreparedRuntimeContinuation, PreparedRuntimeMessages, PreparedRuntimePrompt,
};
use pi_shell::DEFAULT_TIMEOUT;

use crate::runtime::events::AgentSessionEventHub;
use crate::{QueueKind, SessionContext, SessionStore};

#[derive(Debug, Clone)]
pub struct ShellExecutionOptions {
    /// Optional caller correlation ID (used by Pi RPC bash events).
    pub id: Option<String>,
    pub exclude_from_context: bool,
    pub cwd: Option<PathBuf>,
    pub timeout: Option<std::time::Duration>,
    pub shell_path: Option<PathBuf>,
}

impl Default for ShellExecutionOptions {
    fn default() -> Self {
        Self {
            id: None,
            exclude_from_context: false,
            cwd: None,
            timeout: Some(DEFAULT_TIMEOUT),
            shell_path: None,
        }
    }
}

/// The result of input preparation, available before an admitted run completes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PromptDisposition {
    Started,
    Handled,
    Queued,
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum PromptOutcome {
    /// The run and its settled callbacks have completed.
    Agent(AgentLoopOutcome),
    /// A command or input hook consumed the input without starting a run.
    Handled,
    /// The input was accepted into the active run's durable queue.
    Queued { kind: QueueKind, entry_id: String },
}

impl PromptOutcome {
    pub fn disposition(&self) -> PromptDisposition {
        match self {
            Self::Agent(_) => PromptDisposition::Started,
            Self::Handled => PromptDisposition::Handled,
            Self::Queued { .. } => PromptDisposition::Queued,
        }
    }
}

/// Text and optional image attachments submitted through the session input
/// pipeline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionInput {
    text: String,
    images: Option<Vec<ImageContent>>,
    source: pi_contract::InputSource,
}

impl SessionInput {
    pub fn text(&self) -> &str {
        &self.text
    }

    pub fn images(&self) -> &[ImageContent] {
        self.images.as_deref().unwrap_or_default()
    }

    pub fn new(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            images: None,
            source: pi_contract::InputSource::Interactive,
        }
    }

    pub fn with_images(mut self, images: impl IntoIterator<Item = ImageContent>) -> Self {
        self.images = Some(images.into_iter().collect());
        self
    }

    /// Identifies the submitting frontend for extension input hooks.
    pub fn with_source(mut self, source: pi_contract::InputSource) -> Self {
        self.source = source;
        self
    }
}

impl From<String> for SessionInput {
    fn from(text: String) -> Self {
        Self::new(text)
    }
}

impl From<&str> for SessionInput {
    fn from(text: &str) -> Self {
        Self::new(text)
    }
}

/// Scope-owned activity mirror injected when a generation joins a live runtime
/// scope so active background tasks survive `/reload` without flickering.
pub(crate) trait ScopeActivityMirror: Send + Sync {
    fn publish(&self, activity: pi_contract::ActivitySnapshot);
    fn clear(&self, id: &pi_contract::ActivityId);
    fn snapshot(&self) -> Vec<pi_contract::ActivitySnapshot>;
}

pub(crate) struct Generation {
    runtime: PiRuntime,
    log: SessionStore,
    runtime_inventory: SessionRuntimeInventory,
    config: SessionConfigState,
    generation_freshness: Option<Arc<dyn GenerationFreshness>>,
    context_updates: ContextUpdates,
    plugin_driver: Arc<PluginDriver>,
    diagnostic_subscriptions: Vec<pi_contract::PluginDiagnosticSubscription>,
    executor: tokio::runtime::Handle,
    session_dispatch_context: SessionDispatchContext,
    lifecycle: SessionLifecycle,
    usage_recording_open: Arc<AtomicBool>,
    events: Arc<AgentSessionEventHub>,
    scope_activities: std::sync::RwLock<Option<Arc<dyn ScopeActivityMirror>>>,
    scope_context: std::sync::RwLock<Option<pi_contract::ScopeContext>>,
    activity: Arc<SessionActivity>,
    initial_model_fallback_message: std::sync::Mutex<Option<String>>,
    pending_recovery: std::sync::Mutex<Option<PendingSessionRecovery>>,
    /// Memoized `(store_sequence, context_tokens)` for `Generation::context_usage()`.
    cached_context_tokens: std::sync::Mutex<Option<(u64, Option<u64>)>>,
    cache_warmer: Arc<cache_warmer::CacheWarmer>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CompactionActivation {
    Immediate,
    AfterRun,
}

pub(crate) enum SessionSubmission {
    Text {
        display_text: String,
        input: SessionInput,
    },
    Messages(Vec<Message>),
    Queued,
    ContinueStopped,
    ContinueSuspended,
}

enum PreparedSessionPrompt {
    Text(PreparedRuntimePrompt),
    Messages(PreparedRuntimeMessages),
    Continue(PreparedRuntimeContinuation),
}

/// A committed manual compaction and its estimate at the context cut point.
/// Later hook/context changes cannot replace this result with another checkpoint.
#[derive(Debug, Clone)]
pub struct SessionCompactionResult {
    record: crate::SharedSessionRecord,
    estimated_tokens_after: u64,
}

impl SessionCompactionResult {
    pub fn record(&self) -> &crate::SessionRecord {
        &self.record
    }
    pub fn estimated_tokens_after(&self) -> u64 {
        self.estimated_tokens_after
    }
}

struct CompletedCompaction {
    context: SessionContext,
    record: crate::SharedSessionRecord,
    estimated_tokens_after: u64,
}

impl Generation {
    pub(crate) fn runtime(&self) -> &PiRuntime {
        &self.runtime
    }

    /// Read-only generation, model, tool and resource queries.
    pub(crate) fn catalog(&self) -> crate::SessionCatalog {
        crate::SessionCatalog {
            runtime: self.runtime.clone(),
        }
    }

    /// Read-only queries over this session's journal.
    pub(crate) fn history(&self) -> crate::SessionHistory {
        crate::SessionHistory {
            log: self.log.clone(),
        }
    }

    pub(crate) fn active_run_id(&self) -> Option<String> {
        self.activity.run_id()
    }

    /// Generation-bound capabilities for host and plugin adapters.
    pub(crate) fn plugin_context(
        &self,
        scope: pi_contract::PluginContextScope,
    ) -> pi_contract::PluginContextHandle {
        self.runtime.plugin_context_handle(scope)
    }

    pub(crate) fn runtime_inventory(&self) -> &SessionRuntimeInventory {
        &self.runtime_inventory
    }

    /// Returns the context window used by compaction for the active model.
    pub fn active_context_window(&self) -> Option<u64> {
        let (provider_id, model_id) = self.runtime.agent().model_selection();
        self.config.context_window.or_else(|| {
            self.runtime
                .model(&provider_id, &model_id)
                .map(|model| model.context_window)
        })
    }

    /// Budget for the latest effective request. A fresh/restored or invalidated
    /// session has no snapshot until its next model request. This is not billed usage.
    pub fn context_budget(&self) -> Option<pi_core::ContextBudget> {
        let request = self.runtime.agent().context_request_usage()?;
        self.build_context_budget((*request).clone())
    }

    /// Recorded budget for the latest effective request, falling back to a live
    /// estimate from the current prompt, active tools, and context messages.
    pub fn estimated_context_budget(&self) -> Option<pi_core::ContextBudget> {
        if let Some(budget) = self.context_budget() {
            return Some(budget);
        }
        let messages: Vec<pi_core::Message> = self
            .context_updates
            .current()
            .ok()?
            .runtime_messages()
            .into_iter()
            .filter(|message| !crate::history::is_interrupted_assistant(message))
            .map(pi_core::Message::into_provider_message)
            .collect();
        let request = self.runtime.agent().estimate_context_request(&messages);
        self.build_context_budget(request)
    }

    /// Read-only inspection snapshot of the effective system prompt and tool selection.
    pub fn inspect_system_prompt(&self) -> pi_agent::SystemPromptInspection {
        self.runtime.agent().inspect_system_prompt()
    }

    fn build_context_budget(
        &self,
        request: pi_core::ContextRequestUsage,
    ) -> Option<pi_core::ContextBudget> {
        let (provider, model) = self.runtime.agent().model_selection();
        let settings = self
            .resolved_compaction_settings_for(&provider, &model)
            .ok()?;
        let reserve_tokens = if settings.enabled {
            settings.reserve_tokens
        } else {
            0
        };
        let context_window = self.active_context_window().filter(|window| *window > 0);
        Some(pi_core::ContextBudget {
            free_tokens: context_window.map(|window| {
                window
                    .saturating_sub(request.estimated_tokens)
                    .saturating_sub(reserve_tokens)
            }),
            request,
            context_window,
            reserve_tokens,
        })
    }

    pub(crate) fn store(&self) -> &SessionStore {
        &self.log
    }

    /// Returns the authoritative frontend state at its current revision.
    pub fn snapshot(&self) -> crate::AgentSessionSnapshot {
        self.events.snapshot()
    }

    pub(crate) fn attach_runtime_scope(
        &self,
        scope_context: pi_contract::ScopeContext,
        activities: Arc<dyn ScopeActivityMirror>,
        live_target_resolver: Arc<dyn pi_agent::LiveTargetResolver>,
    ) {
        self.events.seed_activities(activities.snapshot());
        *self
            .scope_activities
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(activities);
        *self
            .scope_context
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(scope_context);
        self.runtime
            .agent()
            .set_live_target_resolver(Some(live_target_resolver));
    }

    pub(crate) fn scope_context(&self) -> Option<pi_contract::ScopeContext> {
        self.scope_context
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn publish_activity(&self, activity: pi_contract::ActivitySnapshot) {
        if let Some(mirror) = self
            .scope_activities
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
        {
            mirror.publish(activity.clone());
        }
        self.events.publish_activity(activity);
    }

    pub(crate) fn clear_activity(&self, id: pi_contract::ActivityId) {
        if let Some(mirror) = self
            .scope_activities
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
        {
            mirror.clear(&id);
        }
        self.events.clear_activity(id);
    }

    /// Returns product-level idleness without cloning the frontend snapshot.
    pub fn is_idle(&self) -> bool {
        self.activity.is_idle()
    }

    /// Returns whether a model turn has installed the durable run record that
    /// live steer and follow-up messages must target.
    pub(crate) fn accepts_live_messages(&self) -> bool {
        self.activity.accepts_live_messages()
    }

    /// Waits for the entire product operation, including retry, compaction and
    /// settled callbacks. This is deliberately stronger than Agent idleness.
    pub async fn wait_for_idle(&self) {
        self.activity.wait_for_idle().await;
    }

    /// Returns whether either product message queue contains pending input.
    pub fn has_pending_messages(&self) -> bool {
        self.activity.has_pending_messages()
    }

    /// Atomically captures initial state and subscribes to subsequent product
    /// events. Consumers should ignore revisions at or below the snapshot's
    /// revision and refresh via [`Self::snapshot`] after receiver lag.
    pub fn subscribe(&self) -> crate::AgentSessionSubscription {
        let subscription = self.events.subscribe();
        self.publish_initial_fallback_notice();
        subscription
    }

    /// Observe publications synchronously without the broadcast capacity/lag contract.
    /// Retain the returned guard; callbacks run in revision order outside session locks.
    pub fn observe_events(
        &self,
        observer: Arc<dyn SessionEventObserver>,
    ) -> SessionEventObserverGuard {
        let guard = self.events.observe(observer);
        self.publish_initial_fallback_notice();
        guard
    }

    /// Acknowledge observer delivery through the publications preceding this call.
    /// Abort releases the producer but does not discard data already accepted by an observer.
    pub(crate) async fn flush_events(
        &self,
        signal: pi_core::AbortSignal,
    ) -> Result<(), crate::SessionError> {
        self.events
            .flush_observers(signal)
            .await
            .map_err(crate::SessionError::Runtime)
    }

    fn publish_initial_fallback_notice(&self) {
        let message = self
            .initial_model_fallback_message
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(message) = message {
            self.events
                .publish_extension_notice(message, crate::NoticeLevel::Warning);
        }
    }

    /// Publishes a transient, presentation-neutral notice from an extension.
    /// The notice is delivered to active frontend subscribers and is not
    /// written into the session store.
    pub fn notify_plugin(&self, message: String, level: crate::NoticeLevel) {
        self.publish_plugin_notice(message, level);
    }

    pub(crate) fn publish_plugin_notice(
        &self,
        message: String,
        level: crate::NoticeLevel,
    ) -> crate::RevisionedAgentSessionEvent {
        self.events.publish_extension_notice(message, level)
    }

    pub(crate) fn plugin_driver(&self) -> &PluginDriver {
        &self.plugin_driver
    }

    pub(crate) fn session_dispatch_context(&self) -> &SessionDispatchContext {
        &self.session_dispatch_context
    }

    pub fn cache_warming_mode(&self) -> CacheWarmingMode {
        self.cache_warmer.mode()
    }

    pub fn cache_warming_status(&self) -> CacheWarmingStatus {
        self.cache_warmer.status(self)
    }

    pub fn set_cache_warming_mode(&self, mode: CacheWarmingMode) {
        self.cache_warmer.set_mode(mode);
    }

    #[cfg(test)]
    pub(crate) fn set_cache_warming_delay_override_for_test(&self, delay_ms: Option<u64>) {
        self.cache_warmer.set_delay_override_for_test(delay_ms);
    }
}

#[cfg(test)]
mod tests;
