//! Compatibility shim for Hermes-managed skill roots and `/curator` CLI dispatch.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use pi_plugin_skills::{SkillActivityObserver, SkillInfo};

use crate::hermes::config::HermesMemoryConfig;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedSkillRoots {
    pub global: PathBuf,
    pub project: Option<PathBuf>,
}

pub fn discover_managed_skill_roots(
    agent_dir: &Path,
    cwd: &Path,
    project_trusted: bool,
) -> ManagedSkillRoots {
    let global = HermesMemoryConfig::load_profile(agent_dir)
        .global_dir(agent_dir)
        .join("skills");
    let project = project_trusted
        .then(|| find_project_skills_dir(cwd))
        .flatten();
    ManagedSkillRoots { global, project }
}

pub fn managed_skill_roots(agent_dir: &Path, cwd: &Path, project_trusted: bool) -> Vec<PathBuf> {
    let roots = discover_managed_skill_roots(agent_dir, cwd, project_trusted);
    roots.project.into_iter().chain([roots.global]).collect()
}

pub fn has_trust_requiring_project_skills(cwd: &Path) -> bool {
    find_project_skills_dir(cwd).is_some_and(|dir| dir.is_dir())
}

fn find_project_skills_dir(cwd: &Path) -> Option<PathBuf> {
    let git_root = cwd.ancestors().find(|a| a.join(".git").exists())?;
    let candidate = git_root.join(".hermes").join("skills");
    candidate.is_dir().then_some(candidate)
}

pub fn activity_observer(_roots: Vec<PathBuf>) -> Arc<dyn SkillActivityObserver> {
    Arc::new(NoopSkillObserver)
}

struct NoopSkillObserver;

impl SkillActivityObserver for NoopSkillObserver {
    fn used(&self, _skill: &SkillInfo) {}
}

pub fn execute_local(
    agent_dir: &Path,
    cwd: &Path,
    trusted: bool,
    args: &[String],
) -> Result<Option<String>, String> {
    let roots = discover_managed_skill_roots(agent_dir, cwd, trusted);
    let sub = args.first().map(String::as_str).unwrap_or("status");
    let project = roots
        .project
        .as_ref()
        .map_or_else(|| "(none)".to_string(), |p| p.display().to_string());
    let msg = match sub {
        "status" | "list" | "help" | "--help" | "-h" => format!(
            "Skill curation is provided by `pi-plugin-skills` (`skills_list`, `skill_view`, `skill_manage`).\nHermes skill roots:\n- global: {}\n- project: {project}",
            roots.global.display()
        ),
        _ => format!(
            "Curator subcommand `{sub}` was retired in pi-rs 2.0; use `skill_manage` / `skills_list` / `skill_view` or `pi skills` instead."
        ),
    };
    Ok(Some(msg))
}
