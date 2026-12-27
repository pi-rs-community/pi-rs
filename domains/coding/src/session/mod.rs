//! Coding-specific session adapters selected by each product generation.

mod compaction;
mod metadata;
mod shell;

pub use compaction::CodingCompactionPolicy;
pub use metadata::{
    CODING_LEGACY_LABEL_TYPE, CODING_LEGACY_METADATA_PREFIX, CODING_LEGACY_SESSION_INFO_TYPE,
    CODING_PARENT_SESSION_METADATA_KEY, get_coding_parent_session, set_coding_parent_session,
};
pub use shell::CodingShellExecutor;
