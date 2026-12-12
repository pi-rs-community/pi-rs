#![forbid(unsafe_code)]
#![warn(unreachable_pub)]

//! Domain-neutral immutable read-only Wiki memory library and dynamic Dreaming primitives.

pub mod config;
pub mod error;
pub mod fs_guard;

pub use config::{
    HERMES_MEMORY_PROVIDER_ID, LegacyDreamingFallback, MemoryProfileSelection, PublishMode,
    SessionSourceKind, WIKI_MEMORY_PROVIDER_ID, WikiDreamingConfig, WikiMemoryConfig,
    load_memory_profile_for_terminal, load_wiki_config_for_daemon,
    memory_json_has_explicit_wiki_dreaming,
};
pub use error::WikiMemoryError;
pub use fs_guard::{
    PublishLockGuard, acquire_publish_lock, atomic_write_private_file_0600,
    ensure_private_dir_0700, read_private_file_nofollow, resolve_safe_store_dir,
};
