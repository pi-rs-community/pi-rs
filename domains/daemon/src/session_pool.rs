//! Unified `SessionPool` managing both interactive coding sessions and background
//! Always-On daemon session hubs on `pi-rpc` v2 `Arc<RawValue>` frames with atomic
//! `(epoch, seq, snapshot)` subscription and SQLite lease enforcement.

pub use crate::interactive::{
    CreateInteractiveSessionRequest, DEFAULT_INTERACTIVE_IDLE_TTL, InteractiveSessionEntry,
    InteractiveSessionManager as SessionPool, InteractiveSessionSnapshot, MAX_RING_BYTES,
    MAX_RING_EVENTS, PromoteSessionResult, SequencedRpcEvent, SessionBroadcastHub, SessionHubEvent,
    SessionKind, SessionProfile, SubscribePlan, SubscriberGuard, UnifiedSessionSummary,
};
