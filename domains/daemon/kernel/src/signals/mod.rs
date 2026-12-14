pub mod config;
pub mod policy;
pub mod router;
pub mod state;
#[cfg(test)]
mod tests;

pub use config::{
    DEFAULT_SIGNAL_COALESCE_WINDOW_SECONDS, DEFAULT_SIGNAL_MAX_WAKES_PER_DAY,
    MAX_SIGNAL_REGEX_BYTES, MAX_SIGNALS_CONFIG_BYTES, SIGNALS_CONFIG_FILE_NAME, SignalCeiling,
    SignalCeilingOverlay, SignalCoalesce, SignalCoalesceOverlay, SignalConfig, SignalLimits,
    SignalLimitsOverlay, SignalMatch, SignalPreset, SignalRule, SignalSenderKind, SignalSource,
    SignalTestInput, SignalTestResult, load_signals_config,
};
pub use policy::{
    SignalDispatch, SignalExecutionPolicy, SignalIsolation, SignalOutputTarget, SignalPlaybook,
    SignalReplyPolicy, SignalWorkspaceAccess,
};
pub use router::{SignalRouteOutcome, SignalRouter};
pub use state::{
    SIGNAL_COALESCE_BUCKET_TTL_MS, SignalCardHandoff, SignalHandoffMetadata,
    SignalRuleStatusSnapshot, SignalRuleStore,
};
