#![forbid(unsafe_code)]

//! Product session runtime, managed generations and plugin capability adapters.
//!
//! Durable values and storage live in the internal `history` module and are re-exported
//! here. [`Session`] owns one frontend-facing session across managed replacements,
//! while read-only [`GenerationHandle`] values allow pre-activation observation without
//! exposing internal runtime mutations.

extern crate self as pi_session;

#[doc(hidden)]
pub use async_trait::async_trait as __plugin_async_trait;

pub(crate) mod actor;
mod error;
mod history;
mod management;
mod raw_json;
mod ring_buffer;
mod runtime;
mod store;
pub use error::SessionError;
pub use history::*;
pub use store::{CommitReceipt, SessionStore};
pub mod plugin;

pub use ring_buffer::{
    CursorDeliveryMode, EVENT_RING_CAPACITY, EventRingBuffer, SessionEventCursor,
    SessionStreamEvent, SessionStreamPayload, SessionStreamUpdate,
};
pub use runtime::{GenerationHandle, SessionCatalog, SessionHistory, WeakGenerationHandle};

pub use management::{
    AllocatedSessionTarget, LiveRuntimeScopeId, NewSessionAllocationRequest,
    PreparedSessionGeneration, RepositorySessionFactory, SessionGenerationActivation,
    SessionGenerationFactory, SessionGenerationOverlay, SessionGenerationRequest,
    SessionPersistenceSnapshot, SessionReplacement, default_allocate_new_session,
};
pub use runtime::compaction::{
    ContextUsageEstimate, GenericCompactionPolicy, SUMMARIZATION_SYSTEM_PROMPT,
    SessionCompactionPolicy, calculate_context_tokens, current_session_context_tokens,
    estimate_context_tokens, estimate_message_context_tokens,
};
pub(crate) use runtime::compaction::{compact, estimate_session_context_tokens, estimate_tokens};
pub use runtime::{
    PendingRecoveryPhase, PendingRecoverySummary, PendingToolSummary, PromptDisposition,
    PromptOutcome, ReplayOptions, ResumeOutcome, SessionCompactionResult, SessionInput,
    ShellExecutionOptions,
};

pub use management::{IsolatedSessionObservation, IsolatedSessionUsageSnapshot};
pub use management::{SessionObservation, SessionResetReason, SessionUpdate, SessionVersion};
pub use runtime::events::{
    AgentSessionEvent, AgentSessionSnapshot, AgentSessionSubscription, AutoRetrySnapshot,
    BashExecutionSnapshot, CompactionSnapshot, EntryAppendOrigin, GenerationEventReceiver,
    QueueSnapshot, QueueUpdateOrigin, QueuedMessageSnapshot, RevisionedAgentSessionEvent,
    SummarizationSource,
};

pub use management::{
    CreateSessionOptions, IntoSessionLocator, IsolatedSessions, OpenSessionOptions, Session,
    SessionCompaction, SessionConfig, SessionManager, SessionManagerError, SessionNavigation,
    SessionPersistenceConfig, SessionQueue, SessionSource, WeakSession,
};
pub use pi_agent::SystemPromptInspection;
pub use pi_contract::{ForkPosition, NoticeLevel};
pub use plugin::{
    PiPluginContext, PluginContextBinding, PluginMcpMutation, PluginMcpMutationAccess,
    PluginProviderAuthAccess, PluginProviderMutation, PluginProviderMutationAccess, PluginUiBridge,
};
pub use plugin::{
    PluginError, SessionBeforeCompactEvent, SessionBeforeCompactResult, SessionBeforeForkEvent,
    SessionBeforeForkResult, SessionBeforeSwitchEvent, SessionBeforeSwitchResult,
    SessionBeforeTreeEvent, SessionBeforeTreeResult, SessionCompactEvent,
    SessionCompactFailedEvent, SessionForkPosition, SessionHook, SessionIdentity,
    SessionInfoChangedEvent, SessionPluginContext, SessionShutdownEvent, SessionShutdownReason,
    SessionStartEvent, SessionStartReason, SessionSwitchReason, SessionTreeEvent,
    SessionTreeSummary, TreePreparation,
};
pub use runtime::SessionShellExecutor;
pub use runtime::{
    AutoRetrySettings, CACHE_WARMING_IDLE_CONTINUATION_PROBABILITY, CACHE_WARMING_MAX_AGE_MS,
    CACHE_WARMING_MAX_IDLE_AGE_MS, CACHE_WARMING_MINIMUM_EXPECTED_SAVINGS, CacheWarmingAction,
    CacheWarmingDecision, CacheWarmingMode, CacheWarmingPhase, CacheWarmingState,
    CacheWarmingStatus, CompactionSettingsResolver, GenerationFreshness, InitialModelRequest,
    InitialModelResolveError, InitialModelSelection, ModelCycleResult, ModelSwitchPolicy,
    RestoredSessionConfiguration, RestoredToolSelection, SessionInitialModelSource,
    SessionInitialState, SessionOptions, SessionRuntimeInventory, SessionSetting,
    SessionSettingsWriter, StartupResourceDiagnostic, StartupResourceEntry,
    ToolSelectionAvailability, evaluate_cache_warming, format_cache_warming_status,
    format_cache_warming_usage, get_cache_warming_delay_ms, get_prompt_cache_ttl_ms,
    is_cache_warming_replayable, resolve_model_scope, validate_initial_model_scope,
};

pub(crate) use pi_core::time::unix_timestamp_ms as now_ms;

pub(crate) fn next_unique_id(_kind: &str) -> String {
    uuid::Uuid::now_v7().to_string()
}

#[cfg(test)]
pub(crate) fn test_raw_json(
    value: serde_json::Value,
) -> std::sync::Arc<serde_json::value::RawValue> {
    crate::raw_json::document(&value).expect("test JSON serializes")
}

#[cfg(test)]
pub(crate) fn test_session_records(value: &serde_json::Value) -> Vec<crate::SessionRecord> {
    value
        .as_array()
        .expect("session record fixture is an array")
        .iter()
        .map(|record| {
            crate::history::decode_session_record(test_raw_json(record.clone()))
                .expect("session record fixture decodes")
        })
        .collect()
}
