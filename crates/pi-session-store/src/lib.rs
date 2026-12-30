#![forbid(unsafe_code)]

//! Local session persistence adapters (`pi-session-store`) implementing
//! [`pi_session_core::SessionJournal`] and [`pi_session_core::SessionRepository`].
//!
//! - `jsonl` (default feature): Local filesystem Pi v4 `.jsonl` storage adapter.
//! - `sqlite`: Primary SQLite-WAL session store (`sessions.db`) with dedicated
//!   group-commit writer, read-only WAL query pool, durable cross-process
//!   `session_leases`, and transparent one-time lazy import of legacy `.jsonl` files.

#[cfg(feature = "jsonl")]
pub mod jsonl;
#[cfg(feature = "sqlite")]
pub mod sqlite;

#[cfg(feature = "jsonl")]
pub use jsonl::{
    DecodedJsonl, DecodedSessionState, ExactSessionIdResolution, JsonlJournal,
    JsonlSessionMetadata, JsonlSessionRepo, JsonlTailRepair, NewSessionTarget, SyncPolicy,
    comparable_path, create_jsonl_journal, create_jsonl_journal_with_sync_policy,
    decode_header_line, decode_jsonl_bytes, decode_jsonl_slice, decode_jsonl_transcript_bytes,
    decode_jsonl_transcript_slice, decode_mutation_raw, decode_session_record, encode_header_line,
    encode_mutation_line, encode_mutations_jsonl, encode_session_jsonl, isolated_session_directory,
    isolated_session_path, jsonl_metadata, normalize_entry_for_commit, open_jsonl_journal,
    open_jsonl_journal_with_sync_policy, read_jsonl, read_jsonl_transcript, stage_jsonl_fork,
    stage_session_import, validate_header, write_json_line, write_mutations_jsonl,
};
#[cfg(feature = "sqlite")]
pub use sqlite::{
    ExpectedLease, LeaseHolderKind, SessionLease, SessionLeaseInfo, SqliteJournal,
    SqliteSessionRepo,
};
