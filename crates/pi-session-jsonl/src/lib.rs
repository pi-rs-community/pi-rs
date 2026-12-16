#![forbid(unsafe_code)]

//! Local filesystem Pi v4 `.jsonl` session storage adapter for the Coding domain.
//!
//! Implements [`pi_session_store::SessionJournal`] and
//! [`pi_session_store::SessionRepository`] on local `.jsonl` files using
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
pub use journal::JsonlJournal;
pub use paths::{comparable_path, isolated_session_directory, isolated_session_path};
pub use repo::{ExactSessionIdResolution, JsonlSessionRepo, NewSessionTarget};
pub use store::{
    JsonlSessionMetadata, create_jsonl_journal, jsonl_metadata, open_jsonl_journal, read_jsonl,
    read_jsonl_transcript, stage_jsonl_fork,
};
