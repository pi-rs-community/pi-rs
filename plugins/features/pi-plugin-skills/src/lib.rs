#![forbid(unsafe_code)]

//! Pi-native skill discovery, lazy frontmatter/body loading, `/skill:<name>` commands,
//! `skills_list` / `skill_view` / `skill_manage` tools, and library management.

pub mod catalog;
pub mod frontmatter;
pub mod management;
pub mod plugin;
pub mod tools;

pub use catalog::{
    SkillActivityObserver, SkillCatalog, SkillCollision, SkillDiagnostic, SkillDiagnosticKind,
    SkillDiscoveryMode, SkillFileStamp, SkillInfo, SkillLoaderOptions, SkillOrigin,
    SkillOverridePatterns, SkillPathEntry, SkillPrecedenceTier, SkillPromptEntry,
    SkillPromptProjection, SkillPromptProjector, SkillPromptSelection, SkillPromptText,
    SkillSourceInput, SkillWatchedPath, SourcedSkill, SourcedSkillCatalog, SourcedSkillDiagnostic,
    load_sourced_skills, render_skill_prompt_options, skill_roots,
};
pub use frontmatter::FRONTMATTER_PREFIX_BYTES;
pub use pi_core::glob_overrides::{
    has_glob_pattern, is_override_pattern, is_pattern, split_patterns,
};
pub use plugin::SkillsPlugin;
pub use tools::{
    SKILL_MANAGE_TOOL_NAME, SKILL_VIEW_TOOL_NAME, SKILLS_LIST_TOOL_NAME, SkillContentValidator,
    SkillToolRoots, SkillsToolPresenter,
};

pub(crate) use frontmatter::parse_skill_document;
pub(crate) use pi_core::path::absolute_from_current_dir as absolute;

#[cfg(test)]
use catalog::{
    SkillFileReadTool, format_skills_for_prompt, load_skill_entries, load_skill_roots,
    resolve_skill_entries_with_home,
};
#[cfg(test)]
use frontmatter::{parse_skill_document_owned, try_parse_simple_frontmatter};

#[cfg(test)]
mod tests;
