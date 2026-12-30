#![forbid(unsafe_code)]
#![warn(unreachable_pub)]

//! Domain-neutral immutable read-only Wiki memory library, `/dream` command, and dynamic Dreaming primitives.

pub mod command;
pub mod config;
pub mod cursors;
pub mod dream_ops;
pub mod dreaming;
pub mod error;
pub mod fs_guard;
#[cfg(feature = "hermes")]
#[allow(unreachable_pub)]
pub mod hermes;
pub mod inbox_notes;
pub mod plugin;
pub mod prompts;
pub mod security;
pub mod store;
pub mod transcripts;
pub mod verify;

pub use command::{
    DreamCommand, DreamCommandAction, dream_command_completions, dream_command_usage,
    format_auto_dream_notice, format_dream_history, format_dream_run_result, format_dream_status,
    parse_dream_command,
};
pub use config::{
    DreamingConfigOverrides, HERMES_MEMORY_PROVIDER_ID, MemoryProfile, PublishMode,
    SessionSourceKind, WIKI_MEMORY_PROVIDER_ID, WikiDreamingConfig, WikiMemoryConfig,
    load_memory_profile, load_wiki_memory_config, memory_json_has_explicit_wiki_dreaming,
};
pub use cursors::{
    CursorTable, SessionCursorEntry, SessionCursorStatus, StagingReport, StagingRunStatus,
    find_pending_review_report, format_utc_date_iso, generate_dream_run_id, load_staging_report,
    mark_pending_review_superseded, save_staging_report,
};
pub use dream_ops::{
    DreamRunLockGuard, DreamRunRequest, WikiDreamActionResult, WikiDreamOutcomeStatus,
    WikiDreamRunOutput, WikiDreamStoreStatus, acquire_dream_run_lock, apply_staging_run,
    discard_staging_run, format_verification_issues, inspect_wiki_store_status,
    rollback_wiki_revision, try_acquire_dream_run_lock,
};
pub use dreaming::{
    ANALYZER_ALLOWED_TOOLS, ActiveSessionsProvider, AutoDreamGate, DREAM_SCAN_THROTTLE_MS,
    DreamExecutionHint, DreamHostFactory, DreamOutcomeEvent, DreamOutcomeObserver, DreamRunOutcome,
    DreamService, DreamSessionHost, DreamState, DreamStatusSnapshot, DreamingConfigProvider,
    StaticDreamHostFactory, WikiStoreProvider, build_analyzer_overlay, build_organizer_overlay,
    load_dream_state, organizer_allowed_tools, run_wiki_dream, save_dream_state,
};
pub use error::WikiMemoryError;
pub use fs_guard::{
    PublishLockGuard, acquire_publish_lock, atomic_write_private_file_0600,
    ensure_private_dir_0700, read_private_file_nofollow, resolve_safe_store_dir,
};
pub use inbox_notes::{
    InboxSnapshot, InboxSnapshotEntry, consume_unchanged_inbox_notes, count_inbox_notes,
    render_inbox_notes_prompt_section, save_inbox_note, snapshot_inbox_notes,
};
pub use plugin::{
    AUTO_DREAM_POLL_INTERVAL, WIKI_MEMORY_PLUGIN_ID, WIKI_NOTE_SAVE_TOOL_NAME, WikiMemoryPlugin,
    WikiNoteSaveTool,
};
pub use prompts::{build_analyzer_prompt, build_organizer_prompt, build_repair_prompt};
pub use security::MemorySecurityScanner;
pub use store::{CurrentRevisionPointer, RevisionManifest, WikiMemoryStore, WikiPathKind};
pub use transcripts::{
    DiscoveredSessionWork, TranscriptChunk, discover_incremental_sessions,
    wrap_untrusted_transcript,
};
pub use verify::VerificationIssueKind;
pub use verify::{
    StagingDiffSummary, VerificationIssue, VerificationReport, compute_staging_diff,
    verify_staging_workspace,
};
