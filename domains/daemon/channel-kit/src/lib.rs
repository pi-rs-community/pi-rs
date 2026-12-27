#![forbid(unsafe_code)]
#![warn(unreachable_pub)]

//! Shared channel adapter kit (`pi-channel-kit`) providing:
//! - Markdown code-fence-aware message chunking for channel length limits
//! - Private `0700`/`0600` attachment staging directories with symlink guards & TTL GC
//! - Host-owned slash-command lexing and parsing for external messaging channels

pub mod commands;
pub mod markdown;
pub mod staging;

pub use commands::{ParsedSlashCommand, SlashCommandKind, parse_slash_command};
pub use markdown::chunk_markdown_with_fences;
pub use staging::{
    AttachmentStageDir, DEFAULT_ATTACHMENT_TTL, DEFAULT_MAX_STAGED_BYTES, StagedAttachment,
    StagingError, ensure_private_dir, persist_private_file,
};
