#![forbid(unsafe_code)]

//! Local filesystem Pi v4 `.jsonl` session storage adapter for the Coding domain.
//!
//! Implements [`pi_session_core::SessionJournal`] and
//! [`pi_session_core::SessionRepository`] on local `.jsonl` files using
//! `tokio::task::spawn_blocking` for all filesystem I/O, preserving lazy
//! first-conversation materialization, `same_file` writer identity checks,
//! torn-tail repair, atomic fork staging, and non-destructive staged imports.

mod import;
mod journal;
mod paths;
mod repo;
mod store;
mod writer;

pub use import::stage_session_import;
pub use journal::{JsonlJournal, SyncPolicy};
pub use paths::{comparable_path, isolated_session_directory, isolated_session_path};
pub use pi_session_core::{
    DecodedJsonl, DecodedSessionState, JsonlTailRepair, decode_header_line, decode_jsonl_bytes,
    decode_jsonl_slice, decode_jsonl_transcript_bytes, decode_jsonl_transcript_slice,
    decode_mutation_raw, decode_session_record, encode_header_line, encode_mutation_line,
    encode_mutations_jsonl, encode_session_jsonl, normalize_entry_for_commit, validate_header,
    write_json_line, write_mutations_jsonl,
};
pub use repo::{ExactSessionIdResolution, JsonlSessionRepo, NewSessionTarget};
pub use store::{
    JsonlSessionMetadata, create_jsonl_journal, create_jsonl_journal_with_sync_policy,
    jsonl_metadata, open_jsonl_journal, open_jsonl_journal_with_sync_policy, read_jsonl,
    read_jsonl_transcript, stage_jsonl_fork,
};
