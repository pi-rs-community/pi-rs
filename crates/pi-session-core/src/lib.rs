#![forbid(unsafe_code)]

//! Domain-neutral, zero-disk, zero-tokio Pi v4 session state, context projection,
//! recovery reduction, pure JSONL codec, and async storage ports.
//!
//! This crate performs zero filesystem I/O and has no runtime dependency on Tokio.
//! Hosts that store sessions in local `.jsonl` or SQLite backends (such as `pi-session-store`),
//! Postgres, Redis, S3, or memory implement [`SessionJournal`] and
//! [`SessionRepository`].

mod arena;
mod cache_stats;
mod codec;
mod journal;
mod projection;
mod provenance;
mod raw_json;
mod reducer;
mod repository;
mod runs;
mod state;
mod system_snapshot;
mod transcript;
mod types;
mod usage;
mod validation;

pub use arena::{ArenaNode, CompactionCheckpoint, EntryArena, EntryId};
pub use cache_stats::{
    CACHE_MISS_NOISE_FLOOR_TOKENS, CACHE_MISS_NOTICE_MIN_COST, CACHE_MISS_NOTICE_MIN_TOKENS,
    CACHE_TTL_MS, CACHE_WARM_USAGE_KIND, CacheMiss, CacheMissTracker, CacheWasteTotals,
    compute_cache_waste, detect_cache_miss, format_cache_miss_notice, should_notify_cache_miss,
};
pub use codec::{
    DecodedJsonl, DecodedSessionState, JsonlTailRepair, decode_header_line, decode_jsonl_bytes,
    decode_jsonl_slice, decode_jsonl_transcript_bytes, decode_jsonl_transcript_slice,
    decode_mutation_raw, decode_session_record, encode_header_line, encode_mutation_line,
    encode_mutations_jsonl, encode_session_jsonl, normalize_entry_for_commit, validate_header,
    write_json_line, write_mutations_jsonl,
};
pub use journal::{
    CommitDurability, LoadedSessionJournal, OpenedJournal, OpenedJournalParts, SessionJournal,
    SessionLocation, StagedJournal, StagedPublicationGuard,
};
pub use projection::{
    ContextEntryTransform, CustomEntryContextMessageProjector, SessionContext,
    SessionContextBuildOptions, SessionModel, agent_message_to_provider_message,
    agent_message_to_runtime_message, annotate_compaction, build_context_entries,
    build_session_context, build_session_context_and_entries, default_context_entry_transform,
    is_interrupted_assistant, project_session_entries, session_entry_to_context_messages,
    validate_context_edit,
};
pub use provenance::{
    CUSTOM_TYPE as ISOLATED_CONTEXT_TYPE, InheritedSessionContext, IsolatedContextSeed,
    ORIGIN_CUSTOM_TYPE as ISOLATED_ORIGIN_TYPE, fork_entries,
    is_seed as is_inherited_context_entry, retain_recent_turns,
};
pub use reducer::{
    EffectiveLaneConfiguration, LaneAction, LaneEffect, LaneOperationState, LaneReductionInput,
    LaneReductionResult, LaneState, LaneStepOutcome, LaneStepState, LaneToolIntent,
    NewestOwnEntryState, OperationTargetState, RecordLogCorruption, RecordLogCorruptionReason,
    RecordLogSlice, TerminalFailureSource, TerminalFailureState, ToolBatchCallState,
    ToolBatchState, reduce_lane_operation, reduce_lane_state, validate_record_log,
};
pub use repository::{InMemorySessionRepository, SessionRepository};
pub use runs::{RunOutcome, RunSummary, summarize_main_lane_runs, summarize_runs};
pub use state::{IntoJournalMessage, PreparedFork, SessionState, ValidatedBatch};
pub use system_snapshot::current_system_snapshot;
pub use types::*;
pub use usage::{aggregate_document_usage, aggregate_session_usage, session_entry_usage};

pub fn validate_session_id(id: &str) -> Result<(), HistoryError> {
    let valid_edge = |byte: u8| byte.is_ascii_alphanumeric();
    let bytes = id.as_bytes();
    let valid = bytes.first().is_some_and(|byte| valid_edge(*byte))
        && bytes.last().is_some_and(|byte| valid_edge(*byte))
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'));
    if valid {
        Ok(())
    } else {
        Err(HistoryError::InvalidPayload(
            "session id must be non-empty, contain only alphanumeric characters, '-', '_', and '.', and start and end with an alphanumeric character"
                .to_string(),
        ))
    }
}

pub(crate) use pi_core::time::unix_timestamp_ms as now_ms;

pub(crate) fn next_unique_id(_kind: &str) -> String {
    uuid::Uuid::now_v7().to_string()
}

#[cfg(test)]
pub(crate) fn test_raw_json(
    value: serde_json::Value,
) -> std::sync::Arc<serde_json::value::RawValue> {
    raw_json::document(&value).expect("test JSON serializes")
}

#[cfg(test)]
pub(crate) fn block_on<F: std::future::Future>(future: F) -> F::Output {
    use std::sync::Arc;
    use std::task::{Context, Poll, Wake, Waker};
    use std::thread::{self, Thread};

    struct ThreadWaker(Thread);

    impl Wake for ThreadWaker {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.unpark();
        }
    }

    let waker = Waker::from(Arc::new(ThreadWaker(thread::current())));
    let mut context = Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(output) => return output,
            Poll::Pending => thread::park(),
        }
    }
}
