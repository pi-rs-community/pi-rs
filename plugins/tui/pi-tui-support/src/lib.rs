//! Shared domain-neutral utilities for first-party and external Ratatui TUI plugins.
//!
//! Provides layered scoped JSON settings persistence (`store`), fast non-blocking `.git/HEAD`
//! branch detection (`git`), compact token/duration formatters (`format`), and diff context
//! trimming (`diff_context`) without pulling any coding-domain or terminal-I/O dependencies.

pub mod diff_context;
pub mod format;
pub mod git;
pub mod store;
