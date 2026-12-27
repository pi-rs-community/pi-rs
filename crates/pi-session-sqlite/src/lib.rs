#![forbid(unsafe_code)]

//! Primary SQLite-WAL session store (`sessions.db`) with dedicated group-commit writer,
//! read-only WAL query pool, durable cross-process `session_leases`, and transparent
//! one-time lazy import of legacy Pi v1-v4 `.jsonl` session files.

pub mod leases;
pub mod migrate_jsonl;
pub mod repo;
pub mod schema;
pub mod writer;

pub use leases::{LeaseHolderKind, SessionLease, SessionLeaseInfo};
pub use repo::{SqliteJournal, SqliteSessionRepo};
