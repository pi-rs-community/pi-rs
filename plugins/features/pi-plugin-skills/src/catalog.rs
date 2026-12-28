//! Skill catalog discovery, precedence resolution, lazy body access, and prompt formatting.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::UNIX_EPOCH;

use pi_contract::{AgentPluginContext, BeforeAgentStartEvent};
use pi_core::{
    glob_overrides::{GlobOverrideMatcher, normalize_lexical},
    path::absolute_from_current_dir as absolute,
    xml::escape_xml,
};
use serde::{Deserialize, Serialize};

use crate::frontmatter::{ParsedSkillDocument, load_skill_body, load_skill_metadata_with_stamp};

const CONFIG_DIR_NAME: &str = ".pi";
const AGENTS_DIR_NAME: &str = ".agents";
const IGNORE_FILE_NAMES: [&str; 3] = [".gitignore", ".ignore", ".fdignore"];
const PARALLEL_SKILL_DISCOVER_MIN_DIRS: usize = 4;
const MAX_SKILL_DISCOVER_WORKERS: usize = 8;
const PARALLEL_SKILL_LOAD_MIN_FILES: usize = 32;
const SKILL_LOAD_TILE_SIZE: usize = 16;
const MAX_SKILL_LOAD_WORKERS: usize = 8;

/// Cross-platform filesystem stamp `(dev, ino, mtime_ns, size)` captured during skill discovery
/// so caches can validate freshness without re-traversing the directory tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SkillFileStamp {
    pub dev: u64,
    pub ino: u64,
    pub mtime_ns: u128,
    pub size: u64,
}

impl SkillFileStamp {
    pub fn from_metadata(meta: &std::fs::Metadata) -> Self {
        let mtime_ns = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map_or(0, |d| d.as_nanos());
        #[cfg(unix)]
        let (dev, ino) = {
            use std::os::unix::fs::MetadataExt;
            (meta.dev(), meta.ino())
        };
        #[cfg(not(unix))]
        let (dev, ino) = (0, 0);
        Self {
            dev,
            ino,
            mtime_ns,
            size: meta.len(),
        }
    }

    pub fn of(path: &Path) -> Option<Self> {
        let meta = std::fs::metadata(path).ok()?;
        Some(Self::from_metadata(&meta))
    }
}

/// One path probed or visited during [`SkillCatalog::load_with_watched_paths`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillWatchedPath {
    pub path: PathBuf,
    pub stamp: Option<SkillFileStamp>,
}

static NEXT_CATALOG_REVISION: AtomicU64 = AtomicU64::new(1);

fn next_catalog_revision() -> u64 {
    NEXT_CATALOG_REVISION.fetch_add(1, Ordering::Relaxed)
}

/// How markdown files are discovered inside a skill directory root.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SkillDiscoveryMode {
    /// Default `.pi/skills` and explicit-path rules: load direct `.md` children at root
    /// and recurse into subdirectories looking for `SKILL.md`.
    #[default]
    Pi,
    /// Agent Skills `.agents/skills` rules: skip direct non-`SKILL.md` files at root
    /// and load `.md` / `SKILL.md` files inside subdirectories.
    Agents,
}

/// Precedence tier used when resolving skill roots (lower wins collisions).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SkillPrecedenceTier {
    /// Explicit CLI `-e` package skills (survives `--no-skills`).
    ExplicitPackage,
    /// Workspace or project `settings.skills` entries (legacy Pi rank 0).
    ProjectConfig,
    /// Trusted project auto-discovered roots and `project_additional_paths` (legacy Pi rank 1).
    ProjectAuto,
    /// User `settings.skills` entries (legacy Pi rank 2).
    UserConfig,
    /// User auto-discovered roots (`<agent-dir>/skills`, `user_additional_paths`, `~/.agents/skills`; legacy Pi rank 3).
    UserAuto,
    /// Configured package skills (legacy Pi rank 4).
    Package,
    /// Generic caller-supplied `additional_paths`.
    #[default]
    Additional,
    /// Direct CLI `--skill <path>` fallback paths (survives `--no-skills`).
    CliFallback,
    /// Extension `resources_discover` skill paths (survives `--no-skills`).
    Discovered,
}

/// Scoped `+`/`-`/`!` override patterns applied to auto-discovered default skill roots.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillOverridePatterns {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_base: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub project_patterns: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_base: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub user_patterns: Vec<String>,
}

/// One configured skill root or file with provenance, precedence tier, and pattern filter rules.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillPathEntry {
    pub path: PathBuf,
    #[serde(default)]
    pub tier: SkillPrecedenceTier,
    #[serde(default)]
    pub mode: SkillDiscoveryMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_info: Option<pi_contract::CommandSourceInfo>,
    #[serde(default)]
    pub report_missing: bool,
    #[serde(default)]
    pub report_non_markdown: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub patterns: Vec<String>,
    #[serde(default)]
    pub overrides_only: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pattern_base_dir: Option<PathBuf>,
}

impl SkillPathEntry {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            tier: SkillPrecedenceTier::Additional,
            mode: SkillDiscoveryMode::Pi,
            source_info: None,
            report_missing: false,
            report_non_markdown: false,
            patterns: Vec::new(),
            overrides_only: false,
            pattern_base_dir: None,
        }
    }

    pub fn with_tier(mut self, tier: SkillPrecedenceTier) -> Self {
        self.tier = tier;
        self
    }

    pub fn with_mode(mut self, mode: SkillDiscoveryMode) -> Self {
        self.mode = mode;
        self
    }

    pub fn with_source_info(mut self, source_info: pi_contract::CommandSourceInfo) -> Self {
        self.source_info = Some(source_info);
        self
    }

    pub fn report_missing(mut self, report_missing: bool) -> Self {
        self.report_missing = report_missing;
        self
    }

    pub fn report_non_markdown(mut self, report_non_markdown: bool) -> Self {
        self.report_non_markdown = report_non_markdown;
        self
    }

    pub fn with_patterns(mut self, patterns: Vec<String>, base_dir: impl Into<PathBuf>) -> Self {
        self.patterns = patterns;
        self.pattern_base_dir = Some(base_dir.into());
        self
    }

    pub fn overrides_only(mut self, overrides_only: bool) -> Self {
        self.overrides_only = overrides_only;
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillLoaderOptions {
    pub cwd: PathBuf,
    pub agent_dir: PathBuf,
    /// Domain-contributed project-tier roots (trust-gated, resolved after `.pi/skills` and before ancestor `.agents/skills`).
    #[serde(default)]
    pub project_additional_paths: Vec<PathBuf>,
    /// Domain-contributed user-tier roots (resolved after `<agent-dir>/skills` and before `~/.agents/skills`).
    #[serde(default)]
    pub user_additional_paths: Vec<PathBuf>,
    pub additional_paths: Vec<PathBuf>,
    /// Explicitly tiered and provenance-tagged skill paths.
    #[serde(default)]
    pub sourced_paths: Vec<SkillPathEntry>,
    /// Scoped `+`/`-`/`!` override patterns applied to auto-discovered default roots.
    #[serde(default)]
    pub default_override_patterns: SkillOverridePatterns,
    /// Trailing CLI `--skill` fallback paths evaluated after enabled resources.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fallback_paths: Vec<PathBuf>,
    /// Includes project roots, agent-dir skills, and the user `~/.agents/skills` root.
    pub include_defaults: bool,
    pub enable_commands: bool,
    #[serde(default = "default_project_trusted")]
    pub project_trusted: bool,
}

fn default_project_trusted() -> bool {
    true
}

impl SkillLoaderOptions {
    pub fn new(cwd: impl Into<PathBuf>, agent_dir: impl Into<PathBuf>) -> Self {
        Self {
            cwd: cwd.into(),
            agent_dir: agent_dir.into(),
            project_additional_paths: Vec::new(),
            user_additional_paths: Vec::new(),
            additional_paths: Vec::new(),
            sourced_paths: Vec::new(),
            default_override_patterns: SkillOverridePatterns::default(),
            fallback_paths: Vec::new(),
            include_defaults: true,
            enable_commands: true,
            project_trusted: true,
        }
    }
}

/// Provenance of a [`SkillInfo`] definition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SkillOrigin {
    /// Pure in-memory skill without any local filesystem path.
    Inline,
    /// Local skill file on disk.
    File { path: PathBuf },
}

impl SkillOrigin {
    pub fn is_inline(&self) -> bool {
        matches!(self, Self::Inline)
    }

    pub fn file_path(&self) -> Option<&Path> {
        match self {
            Self::Inline => None,
            Self::File { path } => Some(path.as_path()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkillInfo {
    pub name: String,
    pub description: String,
    pub origin: SkillOrigin,
    /// In-memory body content. Always populated for `SkillOrigin::Inline` skills; empty for
    /// discovered `SkillOrigin::File` skills until lazily read via [`SkillInfo::load_body`].
    pub content: String,
    pub disable_model_invocation: bool,
}

impl SkillInfo {
    /// Constructs a pure in-memory skill with no filesystem path.
    /// Inline skills are injected directly into `<skills>` in the system prompt
    /// without requiring local `read` or `bash` filesystem tools.
    pub fn inline(
        name: impl Into<String>,
        description: impl Into<String>,
        content: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            description: description.into(),
            origin: SkillOrigin::Inline,
            content: content.into(),
            disable_model_invocation: false,
        }
    }

    /// Constructs a file-backed skill definition.
    pub fn from_file(
        name: impl Into<String>,
        description: impl Into<String>,
        file_path: impl Into<PathBuf>,
        content: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            description: description.into(),
            origin: SkillOrigin::File {
                path: file_path.into(),
            },
            content: content.into(),
            disable_model_invocation: false,
        }
    }

    pub fn with_disable_model_invocation(mut self, disable: bool) -> Self {
        self.disable_model_invocation = disable;
        self
    }

    pub fn is_inline(&self) -> bool {
        self.origin.is_inline()
    }

    pub fn file_path(&self) -> Option<&Path> {
        self.origin.file_path()
    }

    /// Loads the skill's Markdown body lazily. Returns borrowed in-memory content for inline skills
    /// (or file skills constructed with explicit content), and reads + strips YAML frontmatter on
    /// demand for lazily discovered file skills.
    pub fn load_body(&self) -> Result<Cow<'_, str>, std::io::Error> {
        if self.is_inline() || !self.content.is_empty() {
            return Ok(Cow::Borrowed(self.content.as_str()));
        }
        match &self.origin {
            SkillOrigin::Inline => Ok(Cow::Borrowed(self.content.as_str())),
            SkillOrigin::File { path } => load_skill_body(path).map(Cow::Owned),
        }
    }
}

/// Model-facing metadata shared with the Coding prompt's mutable options.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillPromptEntry {
    pub name: String,
    pub description: String,
    pub file_path: PathBuf,
    #[serde(default)]
    pub base_dir: PathBuf,
    #[serde(default)]
    pub source_info: serde_json::Value,
    #[serde(default)]
    pub disable_model_invocation: bool,
}

impl From<&SkillInfo> for SkillPromptEntry {
    fn from(skill: &SkillInfo) -> Self {
        let file_path = skill.file_path().map(Path::to_path_buf).unwrap_or_default();
        let base_dir = skill
            .file_path()
            .and_then(Path::parent)
            .unwrap_or_else(|| Path::new("."))
            .to_path_buf();
        Self {
            name: skill.name.clone(),
            description: skill.description.clone(),
            file_path,
            base_dir,
            source_info: serde_json::to_value(skill_source_info(skill))
                .unwrap_or(serde_json::Value::Null),
            disable_model_invocation: skill.disable_model_invocation,
        }
    }
}

#[derive(Default)]
pub struct SkillPromptText {
    pub text: String,
    pub contributions: Vec<pi_core::PromptContribution>,
}

/// The plugin owns catalog formatting even when a product renderer composes
/// its section from options edited by another extension.
pub fn render_skill_prompt_options(
    skills: &[SkillPromptEntry],
    selected: &[String],
    hidden: &[String],
) -> SkillPromptText {
    let Some(reader) = SkillFileReadTool::from_selection(selected, hidden) else {
        return SkillPromptText::default();
    };
    let skills = skills
        .iter()
        .map(|skill| SkillInfo {
            name: skill.name.clone(),
            description: skill.description.clone(),
            origin: if skill.file_path.as_os_str().is_empty() {
                SkillOrigin::Inline
            } else {
                SkillOrigin::File {
                    path: skill.file_path.clone(),
                }
            },
            content: String::new(),
            disable_model_invocation: skill.disable_model_invocation,
        })
        .collect::<Vec<_>>();
    let rendered = format_skills_for_prompt(skills.iter(), reader);
    SkillPromptText {
        text: rendered.prompt.trim().to_string(),
        contributions: rendered.contributions,
    }
}

/// Observes successful explicit skill expansion. Catalog advertisement alone
/// is not usage. Observers must be best effort and must not change the catalog.
pub trait SkillActivityObserver: Send + Sync {
    fn used(&self, skill: &SkillInfo);
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SkillDiagnosticKind {
    Warning,
    Collision,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillCollision {
    pub name: String,
    pub winner_path: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillDiagnostic {
    pub kind: SkillDiagnosticKind,
    pub message: String,
    pub path: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collision: Option<SkillCollision>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillSourceInput<T> {
    pub path: PathBuf,
    pub source: T,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourcedSkill<T> {
    pub skill: SkillInfo,
    pub source: T,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourcedSkillDiagnostic<T> {
    pub kind: SkillDiagnosticKind,
    pub message: String,
    pub path: PathBuf,
    pub collision: Option<SkillCollision>,
    pub source: T,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourcedSkillCatalog<T> {
    pub skills: Vec<SourcedSkill<T>>,
    pub diagnostics: Vec<SourcedSkillDiagnostic<T>>,
}

/// Immutable generation-local skill discovery result.
///
/// The catalog owns discovery and selection so callers never need to repeat
/// collision, private-path, or model-visibility policy.
#[derive(Debug, Clone)]
pub struct SkillCatalog {
    revision: u64,
    skills: Arc<Vec<SkillInfo>>,
    lazy_bodies: Arc<Vec<OnceLock<String>>>,
    diagnostics: Arc<Vec<SkillDiagnostic>>,
    pub(crate) command_sources: Arc<HashMap<PathBuf, pi_contract::CommandSourceInfo>>,
}

/// Per-run projection requested from a [`SkillCatalog`].
///
/// Additional paths are invocation-private candidates. They do not enter the
/// reusable catalog, and their skills are available only when explicitly named.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SkillPromptSelection {
    pub inherit: bool,
    pub names: Vec<String>,
    pub additional_paths: Vec<PathBuf>,
}

/// Skills and non-fatal diagnostics selected for one model prompt.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SkillPromptProjection {
    skills: Vec<SkillInfo>,
    warnings: Vec<String>,
}

impl SkillPromptProjection {
    pub fn skills(&self) -> &[SkillInfo] {
        &self.skills
    }

    pub fn warnings(&self) -> &[String] {
        &self.warnings
    }
}

/// Adapter seam for selecting a prompt-local view of the immutable skill catalog.
///
/// Normal Pi sessions use the complete catalog. Features that launch a
/// specialized run can provide a projector without changing skill discovery or
/// teaching the generic session runtime about skills.
pub trait SkillPromptProjector: Send + Sync {
    fn project(
        &self,
        context: &AgentPluginContext,
        event: &BeforeAgentStartEvent,
        catalog: &SkillCatalog,
    ) -> SkillPromptProjection;
}

impl SkillCatalog {
    pub fn load(options: &SkillLoaderOptions) -> Self {
        let entries = resolve_skill_entries(options);
        let (skills, diagnostics, command_sources, _) = load_skill_entries_inner(&entries, false);
        let lazy_bodies = (0..skills.len()).map(|_| OnceLock::new()).collect();
        Self {
            revision: next_catalog_revision(),
            skills: Arc::new(skills),
            lazy_bodies: Arc::new(lazy_bodies),
            diagnostics: Arc::new(diagnostics),
            command_sources: Arc::new(command_sources),
        }
    }

    /// Discovers and loads skills while capturing metadata stamps for every probed root,
    /// traversed directory, loaded ignore file, and loaded skill file in the same pass.
    pub fn load_with_watched_paths(options: &SkillLoaderOptions) -> (Self, Vec<SkillWatchedPath>) {
        let entries = resolve_skill_entries(options);
        let (skills, diagnostics, command_sources, watched) =
            load_skill_entries_inner(&entries, true);
        let lazy_bodies = (0..skills.len()).map(|_| OnceLock::new()).collect();
        let catalog = Self {
            revision: next_catalog_revision(),
            skills: Arc::new(skills),
            lazy_bodies: Arc::new(lazy_bodies),
            diagnostics: Arc::new(diagnostics),
            command_sources: Arc::new(command_sources),
        };
        (catalog, watched)
    }

    pub fn from_skills(skills: impl IntoIterator<Item = SkillInfo>) -> Self {
        let skills: Vec<SkillInfo> = skills.into_iter().collect();
        let lazy_bodies = (0..skills.len()).map(|_| OnceLock::new()).collect();
        Self {
            revision: next_catalog_revision(),
            skills: Arc::new(skills),
            lazy_bodies: Arc::new(lazy_bodies),
            diagnostics: Arc::new(Vec::new()),
            command_sources: Arc::new(HashMap::new()),
        }
    }

    /// Lazily loads and memoizes a skill's Markdown body for the lifetime of this catalog
    /// generation (preserving generation immutability while avoiding eager body reads at load).
    pub(crate) fn load_body_cached(&self, index: usize) -> Result<&str, std::io::Error> {
        let skill = &self.skills[index];
        if skill.is_inline() || !skill.content.is_empty() {
            return Ok(skill.content.as_str());
        }
        let slot = &self.lazy_bodies[index];
        if let Some(cached) = slot.get() {
            return Ok(cached.as_str());
        }
        let loaded = skill.load_body()?.into_owned();
        Ok(slot.get_or_init(|| loaded).as_str())
    }

    /// Monotonic catalog revision used for `O(1)` prompt-injection short-circuiting.
    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn skills(&self) -> &[SkillInfo] {
        &self.skills
    }

    pub fn diagnostics(&self) -> &[SkillDiagnostic] {
        &self.diagnostics
    }

    pub fn source_info(&self, skill: &SkillInfo) -> pi_contract::CommandSourceInfo {
        skill
            .file_path()
            .and_then(|path| self.command_sources.get(path))
            .cloned()
            .unwrap_or_else(|| skill_source_info(skill))
    }

    pub fn prompt_entry(&self, skill: &SkillInfo) -> SkillPromptEntry {
        let mut entry = SkillPromptEntry::from(skill);
        entry.source_info =
            serde_json::to_value(self.source_info(skill)).unwrap_or(serde_json::Value::Null);
        entry
    }

    pub fn all_for_prompt(&self) -> SkillPromptProjection {
        SkillPromptProjection {
            skills: self.skills.as_ref().clone(),
            warnings: Vec::new(),
        }
    }

    /// Resolves one prompt-local projection. Explicit agent-local candidates
    /// take precedence over inherited skills with the same name.
    pub fn project(&self, selection: &SkillPromptSelection) -> SkillPromptProjection {
        let (local_skills, local_diagnostics) =
            load_skill_roots(selection.additional_paths.iter().cloned());
        let local_by_name = local_skills
            .iter()
            .map(|skill| (skill.name.as_str(), skill))
            .collect::<HashMap<_, _>>();
        let inherited_by_name = self
            .skills
            .iter()
            .map(|skill| (skill.name.as_str(), skill))
            .collect::<HashMap<_, _>>();

        let mut warnings = local_diagnostics
            .into_iter()
            .map(|diagnostic| {
                format!(
                    "agent-local skill diagnostic at {}: {}",
                    diagnostic.path.display(),
                    diagnostic.message
                )
            })
            .collect::<Vec<_>>();
        let mut selected = Vec::new();
        let mut seen = HashSet::new();
        for name in &selection.names {
            if !seen.insert(name.as_str()) {
                continue;
            }
            match local_by_name
                .get(name.as_str())
                .copied()
                .or_else(|| inherited_by_name.get(name.as_str()).copied())
            {
                Some(skill) => selected.push(skill.clone()),
                None => warnings.push(format!(
                    "configured skill {name:?} was not found in agent-local skillPath entries or the inherited skill catalog"
                )),
            }
        }

        let mut skills = if selection.inherit {
            self.skills.as_ref().clone()
        } else {
            Vec::new()
        };
        for skill in selected {
            if let Some(index) = skills
                .iter()
                .position(|candidate| candidate.name == skill.name)
            {
                skills[index] = skill;
            } else {
                skills.push(skill);
            }
        }
        SkillPromptProjection { skills, warnings }
    }
}

/// Loads source-tagged roots while preserving each caller-owned source value
/// exactly on both skills and diagnostics.
pub fn load_sourced_skills<T: Clone>(
    inputs: impl IntoIterator<Item = SkillSourceInput<T>>,
) -> SourcedSkillCatalog<T> {
    let mut sourced = SourcedSkillCatalog {
        skills: Vec::new(),
        diagnostics: Vec::new(),
    };
    for input in inputs {
        let entry = SkillPathEntry::new(normalize_lexical(&absolute(&input.path)));
        let (skills, diagnostics, _) = load_skill_entries(&[entry]);
        sourced
            .skills
            .extend(skills.into_iter().map(|skill| SourcedSkill {
                skill,
                source: input.source.clone(),
            }));
        sourced
            .diagnostics
            .extend(
                diagnostics
                    .into_iter()
                    .map(|diagnostic| SourcedSkillDiagnostic {
                        kind: diagnostic.kind,
                        message: diagnostic.message,
                        path: diagnostic.path,
                        collision: diagnostic.collision,
                        source: input.source.clone(),
                    }),
            );
    }
    sourced
}

pub(crate) fn skill_source_info(skill: &SkillInfo) -> pi_contract::CommandSourceInfo {
    match &skill.origin {
        SkillOrigin::Inline => pi_contract::CommandSourceInfo {
            path: String::new(),
            source: "inline".to_string(),
            scope: pi_contract::CommandSourceScope::Temporary,
            origin: pi_contract::CommandSourceOrigin::TopLevel,
            base_dir: None,
            changelog_path: None,
        },
        SkillOrigin::File { path } => pi_contract::CommandSourceInfo {
            path: path.to_string_lossy().into_owned(),
            source: "local".to_string(),
            scope: pi_contract::CommandSourceScope::Temporary,
            origin: pi_contract::CommandSourceOrigin::TopLevel,
            base_dir: path
                .parent()
                .map(|parent| parent.to_string_lossy().into_owned()),
            changelog_path: None,
        },
    }
}

pub fn skill_roots(options: &SkillLoaderOptions) -> Vec<PathBuf> {
    resolve_skill_entries(options)
        .into_iter()
        .map(|entry| entry.path)
        .collect()
}

pub(crate) fn resolve_skill_entries(options: &SkillLoaderOptions) -> Vec<SkillPathEntry> {
    let home = std::env::var_os("HOME").map(PathBuf::from);
    resolve_skill_entries_with_home(options, home.as_deref())
}

fn resolve_against_cwd(path: &Path, cwd: &Path) -> PathBuf {
    let resolved = if path.is_absolute() {
        path.to_path_buf()
    } else {
        cwd.join(path)
    };
    normalize_lexical(&resolved)
}

fn base_dir_for_root(root: &Path) -> String {
    if root.is_file() {
        root.parent().unwrap_or(root)
    } else {
        root
    }
    .to_string_lossy()
    .into_owned()
}

pub(crate) fn resolve_skill_entries_with_home(
    options: &SkillLoaderOptions,
    home: Option<&Path>,
) -> Vec<SkillPathEntry> {
    let cwd = normalize_lexical(&absolute(&options.cwd));
    let agent_dir = normalize_lexical(&absolute(&options.agent_dir));
    let user_skills =
        home.map(|home| resolve_against_cwd(&home.join(AGENTS_DIR_NAME).join("skills"), &cwd));
    let project_base = options
        .default_override_patterns
        .project_base
        .as_deref()
        .map(|base| resolve_against_cwd(base, &cwd))
        .unwrap_or_else(|| cwd.join(CONFIG_DIR_NAME));
    let user_base = options
        .default_override_patterns
        .user_base
        .as_deref()
        .map(|base| resolve_against_cwd(base, &cwd))
        .unwrap_or_else(|| agent_dir.clone());
    let project_patterns = &options.default_override_patterns.project_patterns;
    let user_patterns = &options.default_override_patterns.user_patterns;

    let mut entries = Vec::new();
    if options.include_defaults && options.project_trusted {
        let project_skills_dir = cwd.join(CONFIG_DIR_NAME).join("skills");
        let base_dir = base_dir_for_root(&project_skills_dir);
        entries.push(
            SkillPathEntry::new(project_skills_dir)
                .with_tier(SkillPrecedenceTier::ProjectAuto)
                .with_mode(SkillDiscoveryMode::Pi)
                .with_patterns(project_patterns.clone(), &project_base)
                .overrides_only(true)
                .with_source_info(pi_contract::CommandSourceInfo {
                    path: String::new(),
                    source: "local".to_string(),
                    scope: pi_contract::CommandSourceScope::Project,
                    origin: pi_contract::CommandSourceOrigin::TopLevel,
                    base_dir: Some(base_dir),
                    changelog_path: None,
                }),
        );
    }
    if options.project_trusted {
        for path in &options.project_additional_paths {
            let resolved = resolve_against_cwd(path, &cwd);
            let base_dir = base_dir_for_root(&resolved);
            entries.push(
                SkillPathEntry::new(resolved)
                    .with_tier(SkillPrecedenceTier::ProjectAuto)
                    .with_mode(SkillDiscoveryMode::Pi)
                    .with_patterns(project_patterns.clone(), &project_base)
                    .overrides_only(true)
                    .with_source_info(pi_contract::CommandSourceInfo {
                        path: String::new(),
                        source: "local".to_string(),
                        scope: pi_contract::CommandSourceScope::Project,
                        origin: pi_contract::CommandSourceOrigin::TopLevel,
                        base_dir: Some(base_dir),
                        changelog_path: None,
                    }),
            );
        }
    }
    if options.include_defaults && options.project_trusted {
        for skills_dir in ancestor_agent_skill_dirs(&cwd, user_skills.as_deref()) {
            let agents_base = skills_dir.parent().unwrap_or(&skills_dir).to_path_buf();
            let base_dir = base_dir_for_root(&skills_dir);
            entries.push(
                SkillPathEntry::new(skills_dir)
                    .with_tier(SkillPrecedenceTier::ProjectAuto)
                    .with_mode(SkillDiscoveryMode::Agents)
                    .with_patterns(project_patterns.clone(), &agents_base)
                    .overrides_only(true)
                    .with_source_info(pi_contract::CommandSourceInfo {
                        path: String::new(),
                        source: "local".to_string(),
                        scope: pi_contract::CommandSourceScope::Project,
                        origin: pi_contract::CommandSourceOrigin::TopLevel,
                        base_dir: Some(base_dir),
                        changelog_path: None,
                    }),
            );
        }
    }
    if options.include_defaults {
        let user_skills_dir = agent_dir.join("skills");
        let base_dir = base_dir_for_root(&user_skills_dir);
        entries.push(
            SkillPathEntry::new(user_skills_dir)
                .with_tier(SkillPrecedenceTier::UserAuto)
                .with_mode(SkillDiscoveryMode::Pi)
                .with_patterns(user_patterns.clone(), &user_base)
                .overrides_only(true)
                .with_source_info(pi_contract::CommandSourceInfo {
                    path: String::new(),
                    source: "local".to_string(),
                    scope: pi_contract::CommandSourceScope::User,
                    origin: pi_contract::CommandSourceOrigin::TopLevel,
                    base_dir: Some(base_dir),
                    changelog_path: None,
                }),
        );
    }
    for path in &options.user_additional_paths {
        let resolved = resolve_against_cwd(path, &cwd);
        let base_dir = base_dir_for_root(&resolved);
        entries.push(
            SkillPathEntry::new(resolved)
                .with_tier(SkillPrecedenceTier::UserAuto)
                .with_mode(SkillDiscoveryMode::Pi)
                .with_patterns(user_patterns.clone(), &user_base)
                .overrides_only(true)
                .with_source_info(pi_contract::CommandSourceInfo {
                    path: String::new(),
                    source: "local".to_string(),
                    scope: pi_contract::CommandSourceScope::User,
                    origin: pi_contract::CommandSourceOrigin::TopLevel,
                    base_dir: Some(base_dir),
                    changelog_path: None,
                }),
        );
    }
    if options.include_defaults
        && let Some(user_skills) = user_skills
    {
        let agents_base = user_skills.parent().unwrap_or(&user_skills).to_path_buf();
        let base_dir = base_dir_for_root(&user_skills);
        entries.push(
            SkillPathEntry::new(user_skills)
                .with_tier(SkillPrecedenceTier::UserAuto)
                .with_mode(SkillDiscoveryMode::Agents)
                .with_patterns(user_patterns.clone(), &agents_base)
                .overrides_only(true)
                .with_source_info(pi_contract::CommandSourceInfo {
                    path: String::new(),
                    source: "local".to_string(),
                    scope: pi_contract::CommandSourceScope::User,
                    origin: pi_contract::CommandSourceOrigin::TopLevel,
                    base_dir: Some(base_dir),
                    changelog_path: None,
                }),
        );
    }

    for mut entry in options.sourced_paths.iter().cloned() {
        entry.path = resolve_against_cwd(&entry.path, &cwd);
        if let Some(base) = &entry.pattern_base_dir {
            entry.pattern_base_dir = Some(resolve_against_cwd(base, &cwd));
        }
        entries.push(entry);
    }

    for path in &options.additional_paths {
        let resolved = resolve_against_cwd(path, &cwd);
        let base_dir = base_dir_for_root(&resolved);
        entries.push(
            SkillPathEntry::new(resolved)
                .with_tier(SkillPrecedenceTier::Additional)
                .with_mode(SkillDiscoveryMode::Pi)
                .with_source_info(pi_contract::CommandSourceInfo {
                    path: String::new(),
                    source: "local".to_string(),
                    scope: pi_contract::CommandSourceScope::Temporary,
                    origin: pi_contract::CommandSourceOrigin::TopLevel,
                    base_dir: Some(base_dir),
                    changelog_path: None,
                }),
        );
    }

    for path in &options.fallback_paths {
        let resolved = resolve_against_cwd(path, &cwd);
        entries.push(
            SkillPathEntry::new(resolved)
                .with_tier(SkillPrecedenceTier::CliFallback)
                .with_mode(SkillDiscoveryMode::Pi)
                .report_missing(true)
                .report_non_markdown(true)
                .with_source_info(pi_contract::CommandSourceInfo {
                    path: String::new(),
                    source: "cli".to_string(),
                    scope: pi_contract::CommandSourceScope::Temporary,
                    origin: pi_contract::CommandSourceOrigin::TopLevel,
                    base_dir: None,
                    changelog_path: None,
                }),
        );
    }

    entries.sort_by_key(|entry| entry.tier);
    entries
}

pub(crate) fn load_skill_roots(
    roots: impl IntoIterator<Item = PathBuf>,
) -> (Vec<SkillInfo>, Vec<SkillDiagnostic>) {
    let entries = roots
        .into_iter()
        .map(|path| SkillPathEntry::new(normalize_lexical(&absolute(&path))))
        .collect::<Vec<_>>();
    let (skills, diagnostics, _) = load_skill_entries(&entries);
    (skills, diagnostics)
}

pub(crate) fn load_skill_entries(
    entries: &[SkillPathEntry],
) -> (
    Vec<SkillInfo>,
    Vec<SkillDiagnostic>,
    HashMap<PathBuf, pi_contract::CommandSourceInfo>,
) {
    let (skills, diagnostics, command_sources, _) = load_skill_entries_inner(entries, false);
    (skills, diagnostics, command_sources)
}

#[allow(clippy::type_complexity)]
fn load_skill_entries_inner(
    entries: &[SkillPathEntry],
    collect_watched: bool,
) -> (
    Vec<SkillInfo>,
    Vec<SkillDiagnostic>,
    HashMap<PathBuf, pi_contract::CommandSourceInfo>,
    Vec<SkillWatchedPath>,
) {
    let mut skills = Vec::new();
    let mut diagnostics = Vec::new();
    let mut command_sources = HashMap::new();
    let mut names = HashMap::<String, PathBuf>::new();
    let mut real_paths = HashSet::new();
    let mut disabled_auto_paths = HashSet::new();
    let mut watched = Vec::new();
    for entry in entries {
        collect_skill_entry(
            entry,
            &mut skills,
            &mut diagnostics,
            &mut command_sources,
            &mut names,
            &mut real_paths,
            &mut disabled_auto_paths,
            collect_watched.then_some(&mut watched),
        );
    }
    if collect_watched && watched.len() > 1 {
        let mut seen = HashSet::with_capacity(watched.len());
        watched.retain(|item| seen.insert(item.path.clone()));
    }
    (skills, diagnostics, command_sources, watched)
}

#[allow(clippy::too_many_arguments)]
fn collect_skill_entry(
    entry: &SkillPathEntry,
    skills: &mut Vec<SkillInfo>,
    diagnostics: &mut Vec<SkillDiagnostic>,
    command_sources: &mut HashMap<PathBuf, pi_contract::CommandSourceInfo>,
    names: &mut HashMap<String, PathBuf>,
    real_paths: &mut HashSet<PathBuf>,
    disabled_auto_paths: &mut HashSet<PathBuf>,
    mut watched: Option<&mut Vec<SkillWatchedPath>>,
) {
    let root = &entry.path;
    let metadata = match std::fs::metadata(root) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            if let Some(watched) = watched.as_deref_mut() {
                watched.push(SkillWatchedPath {
                    path: root.clone(),
                    stamp: None,
                });
            }
            if entry.report_missing {
                diagnostics.push(SkillDiagnostic {
                    kind: SkillDiagnosticKind::Warning,
                    message: "skill path does not exist".to_string(),
                    path: root.clone(),
                    collision: None,
                });
            }
            return;
        }
        Err(error) => {
            if let Some(watched) = watched.as_deref_mut() {
                watched.push(SkillWatchedPath {
                    path: root.clone(),
                    stamp: None,
                });
            }
            if entry.report_missing {
                diagnostics.push(SkillDiagnostic {
                    kind: SkillDiagnosticKind::Warning,
                    message: error.to_string(),
                    path: root.clone(),
                    collision: None,
                });
            }
            return;
        }
    };

    if let Some(watched) = watched.as_deref_mut() {
        watched.push(SkillWatchedPath {
            path: root.clone(),
            stamp: Some(SkillFileStamp::from_metadata(&metadata)),
        });
    }

    let discovered = if metadata.is_file() {
        if root.extension().is_none_or(|ext| ext != "md") {
            if entry.report_non_markdown {
                diagnostics.push(SkillDiagnostic {
                    kind: SkillDiagnosticKind::Warning,
                    message: "skill path is not a markdown file".to_string(),
                    path: root.clone(),
                    collision: None,
                });
            }
            return;
        }
        let canonical =
            std::fs::canonicalize(root).unwrap_or_else(|_| normalize_lexical(&absolute(root)));
        let declared = root.file_name().is_some_and(|name| name == "SKILL.md");
        vec![DiscoveredSkillFile {
            path: root.clone(),
            canonical_path: canonical,
            declared,
        }]
    } else if metadata.is_dir() {
        discover_skill_files_with_watched(root, entry.mode, watched.as_deref_mut())
    } else {
        return;
    };

    let default_base = if metadata.is_file() {
        root.parent().unwrap_or(root)
    } else {
        root.as_path()
    };
    let pattern_base = entry.pattern_base_dir.as_deref().unwrap_or(default_base);
    let compiled_matcher = (!entry.patterns.is_empty())
        .then(|| GlobOverrideMatcher::compile(&entry.patterns).ok())
        .flatten();

    let mut candidates = Vec::new();
    for candidate in discovered {
        if entry.overrides_only && disabled_auto_paths.contains(&candidate.canonical_path) {
            continue;
        }
        if !entry.patterns.is_empty() {
            let enabled = match &compiled_matcher {
                Some(matcher) if entry.overrides_only => {
                    matcher.is_enabled_by_overrides(&candidate.path, pattern_base, true)
                }
                Some(matcher) => {
                    matcher.is_enabled_by_patterns(&candidate.path, pattern_base, true)
                }
                None => entry.overrides_only,
            };
            if !enabled {
                if !entry.overrides_only {
                    disabled_auto_paths.insert(candidate.canonical_path);
                }
                continue;
            }
        }
        if !real_paths.insert(candidate.canonical_path) {
            continue;
        }
        candidates.push((candidate.path, candidate.declared));
    }

    if candidates.is_empty() {
        return;
    }

    let capture_stamps = watched.is_some();
    let loaded = load_skill_candidates(&candidates, capture_stamps);
    for ((parsed, file_stamp), (file, _)) in loaded.into_iter().zip(candidates) {
        if let Some(watched) = watched.as_deref_mut() {
            watched.push(SkillWatchedPath {
                path: parsed
                    .skill
                    .as_ref()
                    .and_then(|s| s.file_path().map(Path::to_path_buf))
                    .unwrap_or_else(|| file.clone()),
                stamp: file_stamp,
            });
        }
        for message in parsed.warnings {
            diagnostics.push(SkillDiagnostic {
                kind: SkillDiagnosticKind::Warning,
                message,
                path: file.clone(),
                collision: None,
            });
        }
        if let Some(skill) = parsed.skill {
            if let Some(winner) = names.get(&skill.name) {
                diagnostics.push(SkillDiagnostic {
                    kind: SkillDiagnosticKind::Collision,
                    message: format!(
                        "name {:?} collision; winner: {}",
                        skill.name,
                        winner.display()
                    ),
                    path: file,
                    collision: Some(SkillCollision {
                        name: skill.name,
                        winner_path: winner.clone(),
                    }),
                });
            } else {
                let file_path = skill
                    .file_path()
                    .map(Path::to_path_buf)
                    .unwrap_or_else(|| file.clone());
                let mut info = entry
                    .source_info
                    .clone()
                    .unwrap_or_else(|| skill_source_info(&skill));
                info.path = file_path.to_string_lossy().into_owned();
                if info.base_dir.is_none() && info.source != "cli" {
                    info.base_dir = Some(base_dir_for_root(root));
                }
                command_sources.insert(file_path.clone(), info);
                names.insert(skill.name.clone(), file_path);
                skills.push(skill);
            }
        }
    }
}

/// Parses frontmatter prefixes with deterministic tile ordering, using bounded parallelism for
/// large skill libraries while staying single-threaded for small sets.
fn load_skill_candidates(
    candidates: &[(PathBuf, bool)],
    capture_stamps: bool,
) -> Vec<(ParsedSkillDocument, Option<SkillFileStamp>)> {
    if candidates.len() < PARALLEL_SKILL_LOAD_MIN_FILES {
        return candidates
            .iter()
            .map(|(path, declared)| load_skill_metadata_with_stamp(path, *declared, capture_stamps))
            .collect();
    }
    let tile_count = candidates.len().div_ceil(SKILL_LOAD_TILE_SIZE);
    let workers = std::thread::available_parallelism()
        .map_or(1, usize::from)
        .clamp(1, MAX_SKILL_LOAD_WORKERS)
        .min(tile_count);
    if workers <= 1 {
        return candidates
            .iter()
            .map(|(path, declared)| load_skill_metadata_with_stamp(path, *declared, capture_stamps))
            .collect();
    }

    type LoadedSkillTile = Vec<(ParsedSkillDocument, Option<SkillFileStamp>)>;
    let next_tile = AtomicUsize::new(0);
    let tile_results: Vec<Mutex<Option<LoadedSkillTile>>> =
        (0..tile_count).map(|_| Mutex::new(None)).collect();
    std::thread::scope(|scope| {
        let run_worker = || {
            loop {
                let tile_idx = next_tile.fetch_add(1, Ordering::Relaxed);
                if tile_idx >= tile_count {
                    break;
                }
                let start = tile_idx * SKILL_LOAD_TILE_SIZE;
                let end = (start + SKILL_LOAD_TILE_SIZE).min(candidates.len());
                let parsed = candidates[start..end]
                    .iter()
                    .map(|(path, declared)| {
                        load_skill_metadata_with_stamp(path, *declared, capture_stamps)
                    })
                    .collect::<Vec<_>>();
                *tile_results[tile_idx]
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(parsed);
            }
        };
        let mut handles = Vec::with_capacity(workers - 1);
        for _ in 1..workers {
            handles.push(scope.spawn(run_worker));
        }
        run_worker();
        for handle in handles {
            handle.join().expect("skill loader worker panicked");
        }
    });
    let mut results = Vec::with_capacity(candidates.len());
    for slot in tile_results {
        if let Some(tile) = slot
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
        {
            results.extend(tile);
        }
    }
    results
}

fn ancestor_agent_skill_dirs(cwd: &Path, user_skills: Option<&Path>) -> Vec<PathBuf> {
    let git_root = project_root(cwd);
    let user_skills = user_skills.map(|path| normalize_lexical(&absolute(path)));
    let mut roots = Vec::new();
    for ancestor in cwd.ancestors() {
        let skills = normalize_lexical(&ancestor.join(AGENTS_DIR_NAME).join("skills"));
        if user_skills
            .as_ref()
            .is_none_or(|user_skills| normalize_lexical(&absolute(&skills)) != *user_skills)
        {
            roots.push(skills);
        }
        if git_root == Some(ancestor) {
            break;
        }
    }
    roots
}

fn project_root(cwd: &Path) -> Option<&Path> {
    cwd.ancestors()
        .find(|ancestor| ancestor.join(".git").exists())
}

pub(crate) struct DiscoveredSkillFile {
    pub(crate) path: PathBuf,
    pub(crate) canonical_path: PathBuf,
    pub(crate) declared: bool,
}

fn load_dir_ignore(
    dir: &Path,
    mut watched: Option<&mut Vec<SkillWatchedPath>>,
) -> Option<ignore::gitignore::Gitignore> {
    let mut probe = dir.to_path_buf();
    let mut builder: Option<ignore::gitignore::GitignoreBuilder> = None;
    for filename in IGNORE_FILE_NAMES {
        probe.push(filename);
        if let Ok(meta) = std::fs::metadata(&probe)
            && meta.is_file()
        {
            if let Some(watched) = watched.as_deref_mut() {
                watched.push(SkillWatchedPath {
                    path: probe.clone(),
                    stamp: Some(SkillFileStamp::from_metadata(&meta)),
                });
            }
            let b = builder.get_or_insert_with(|| ignore::gitignore::GitignoreBuilder::new(dir));
            let _ = b.add(&probe);
        }
        probe.pop();
    }
    builder.and_then(|b| b.build().ok())
}

fn is_ignored_by_stacks(
    base_stack: &[ignore::gitignore::Gitignore],
    local_stack: &[ignore::gitignore::Gitignore],
    path: &Path,
    is_dir: bool,
) -> bool {
    for matcher in local_stack.iter().rev().chain(base_stack.iter().rev()) {
        match matcher.matched(path, is_dir) {
            ignore::Match::Ignore(_) => return true,
            ignore::Match::Whitelist(_) => return false,
            ignore::Match::None => {}
        }
    }
    false
}

fn dir_entry_is_ignore_file(name: &std::ffi::OsStr) -> bool {
    IGNORE_FILE_NAMES
        .iter()
        .any(|candidate| name == std::ffi::OsStr::new(candidate))
}

fn resolve_declared_skill_entry(
    entry: &std::fs::DirEntry,
    canonical_root: &Path,
) -> Option<(PathBuf, PathBuf)> {
    let declared = entry.path();
    let canonical_path = match entry.file_type().ok() {
        Some(ft) if ft.is_file() => Some(canonical_root.join("SKILL.md")),
        Some(ft) if ft.is_symlink() => declared.is_file().then(|| {
            std::fs::canonicalize(&declared)
                .unwrap_or_else(|_| normalize_lexical(&absolute(&declared)))
        }),
        Some(ft) if ft.is_dir() => None,
        _ => std::fs::symlink_metadata(&declared).ok().and_then(|meta| {
            let file_type = meta.file_type();
            if file_type.is_file() {
                Some(canonical_root.join("SKILL.md"))
            } else if file_type.is_symlink() && declared.is_file() {
                Some(
                    std::fs::canonicalize(&declared)
                        .unwrap_or_else(|_| normalize_lexical(&absolute(&declared))),
                )
            } else {
                None
            }
        }),
    };
    canonical_path.map(|canonical| (declared, canonical))
}

/// Deterministic directory discovery using bounded parallelism across top-level subdirectories
/// for large skill trees, while reusing a single `read_dir` pass per directory to avoid redundant
/// ignore-file `stat` probes on leaf `SKILL.md` directories.
#[allow(dead_code)]
pub(crate) fn discover_skill_files(
    root: &Path,
    mode: SkillDiscoveryMode,
) -> Vec<DiscoveredSkillFile> {
    discover_skill_files_with_watched(root, mode, None)
}

fn discover_skill_files_with_watched(
    root: &Path,
    mode: SkillDiscoveryMode,
    mut watched: Option<&mut Vec<SkillWatchedPath>>,
) -> Vec<DiscoveredSkillFile> {
    if !root.is_dir() {
        return Vec::new();
    }
    let canonical_root =
        std::fs::canonicalize(root).unwrap_or_else(|_| normalize_lexical(&absolute(root)));
    let mut visited = HashSet::new();
    if !visited.insert(canonical_root.clone()) {
        return Vec::new();
    }
    let mut entries = std::fs::read_dir(root)
        .ok()
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .collect::<Vec<_>>();

    let mut base_ignore = Vec::new();
    if entries
        .iter()
        .any(|entry| dir_entry_is_ignore_file(&entry.file_name()))
        && let Some(matcher) = load_dir_ignore(root, watched.as_deref_mut())
    {
        base_ignore.push(matcher);
    }

    if let Some(skill_entry) = entries.iter().find(|entry| entry.file_name() == "SKILL.md")
        && let Some((declared, canonical_path)) =
            resolve_declared_skill_entry(skill_entry, &canonical_root)
        && !is_ignored_by_stacks(&base_ignore, &[], &declared, false)
    {
        return vec![DiscoveredSkillFile {
            path: declared,
            canonical_path,
            declared: true,
        }];
    }

    entries.sort_by_key(std::fs::DirEntry::file_name);
    let include_markdown = matches!(mode, SkillDiscoveryMode::Pi);

    enum TopLevelItem {
        File(DiscoveredSkillFile),
        Dir(usize),
    }

    let mut items = Vec::with_capacity(entries.len());
    let mut subdirs: Vec<(PathBuf, PathBuf)> = Vec::new();
    for entry in entries {
        let file_name = entry.file_name();
        let name = file_name.to_string_lossy();
        if name.starts_with('.') || name == "node_modules" || name == "SKILL.md" {
            continue;
        }
        let path = entry.path();
        match entry.file_type().ok() {
            Some(ft) if ft.is_dir() => {
                if is_ignored_by_stacks(&base_ignore, &[], &path, true) {
                    continue;
                }
                let child_canonical = canonical_root.join(&file_name);
                if visited.insert(child_canonical.clone()) {
                    let slot = subdirs.len();
                    subdirs.push((path, child_canonical));
                    items.push(TopLevelItem::Dir(slot));
                }
            }
            Some(ft) if ft.is_file() => {
                if include_markdown
                    && path.extension().is_some_and(|ext| ext == "md")
                    && !is_ignored_by_stacks(&base_ignore, &[], &path, false)
                {
                    items.push(TopLevelItem::File(DiscoveredSkillFile {
                        path,
                        canonical_path: canonical_root.join(&file_name),
                        declared: false,
                    }));
                }
            }
            _ => {
                if path.is_dir() {
                    if is_ignored_by_stacks(&base_ignore, &[], &path, true) {
                        continue;
                    }
                    let child_canonical = std::fs::canonicalize(&path)
                        .unwrap_or_else(|_| normalize_lexical(&absolute(&path)));
                    if visited.insert(child_canonical.clone()) {
                        let slot = subdirs.len();
                        subdirs.push((path, child_canonical));
                        items.push(TopLevelItem::Dir(slot));
                    }
                } else if include_markdown
                    && path.is_file()
                    && path.extension().is_some_and(|ext| ext == "md")
                    && !is_ignored_by_stacks(&base_ignore, &[], &path, false)
                {
                    let canonical_path = std::fs::canonicalize(&path)
                        .unwrap_or_else(|_| normalize_lexical(&absolute(&path)));
                    items.push(TopLevelItem::File(DiscoveredSkillFile {
                        path,
                        canonical_path,
                        declared: false,
                    }));
                }
            }
        }
    }

    let workers = if subdirs.len() < PARALLEL_SKILL_DISCOVER_MIN_DIRS {
        1
    } else {
        std::thread::available_parallelism()
            .map_or(1, usize::from)
            .clamp(1, MAX_SKILL_DISCOVER_WORKERS)
            .min(subdirs.len())
    };

    if workers <= 1 {
        let mut files = Vec::new();
        let mut local_ignore = Vec::new();
        for item in items {
            match item {
                TopLevelItem::File(file) => files.push(file),
                TopLevelItem::Dir(slot) => {
                    let (ref path, ref canonical) = subdirs[slot];
                    discover_skill_files_inner(
                        path,
                        canonical,
                        1,
                        mode,
                        &base_ignore,
                        &mut local_ignore,
                        &mut visited,
                        &mut files,
                        watched.as_deref_mut(),
                    );
                }
            }
        }
        return files;
    }

    type DiscoveredSlot = (Vec<DiscoveredSkillFile>, Vec<SkillWatchedPath>);
    let collect_watched = watched.is_some();
    let next_slot = AtomicUsize::new(0);
    let slot_results: Vec<Mutex<Option<DiscoveredSlot>>> =
        (0..subdirs.len()).map(|_| Mutex::new(None)).collect();
    let base_visited = &visited;
    let base_ignore_ref = &base_ignore;
    let subdirs_ref = &subdirs;

    std::thread::scope(|scope| {
        let run_worker = || {
            let mut local_ignore = Vec::new();
            loop {
                let slot = next_slot.fetch_add(1, Ordering::Relaxed);
                if slot >= subdirs_ref.len() {
                    break;
                }
                let (ref path, ref canonical) = subdirs_ref[slot];
                let mut local_visited = base_visited.clone();
                let mut local_files = Vec::new();
                let mut local_watched = Vec::new();
                discover_skill_files_inner(
                    path,
                    canonical,
                    1,
                    mode,
                    base_ignore_ref,
                    &mut local_ignore,
                    &mut local_visited,
                    &mut local_files,
                    collect_watched.then_some(&mut local_watched),
                );
                *slot_results[slot]
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) =
                    Some((local_files, local_watched));
            }
        };
        let mut handles = Vec::with_capacity(workers - 1);
        for _ in 1..workers {
            handles.push(scope.spawn(run_worker));
        }
        run_worker();
        for handle in handles {
            handle.join().expect("skill discovery worker panicked");
        }
    });

    let mut files = Vec::new();
    for item in items {
        match item {
            TopLevelItem::File(file) => files.push(file),
            TopLevelItem::Dir(slot) => {
                if let Some((slot_files, slot_watched)) = slot_results[slot]
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take()
                {
                    files.extend(slot_files);
                    if let Some(watched) = watched.as_deref_mut() {
                        watched.extend(slot_watched);
                    }
                }
            }
        }
    }
    files
}

#[allow(clippy::too_many_arguments)]
fn discover_skill_files_inner(
    root: &Path,
    canonical_root: &Path,
    depth: usize,
    mode: SkillDiscoveryMode,
    base_ignore: &[ignore::gitignore::Gitignore],
    ignore_stack: &mut Vec<ignore::gitignore::Gitignore>,
    visited: &mut HashSet<PathBuf>,
    out: &mut Vec<DiscoveredSkillFile>,
    mut watched: Option<&mut Vec<SkillWatchedPath>>,
) {
    if let Some(watched) = watched.as_deref_mut() {
        watched.push(SkillWatchedPath {
            path: root.to_path_buf(),
            stamp: SkillFileStamp::of(root),
        });
    }

    let declared = root.join("SKILL.md");
    if let Ok(meta) = std::fs::symlink_metadata(&declared) {
        let pushed_ignore = if let Some(matcher) = load_dir_ignore(root, watched.as_deref_mut()) {
            ignore_stack.push(matcher);
            true
        } else {
            false
        };
        let file_type = meta.file_type();
        let canonical_declared = if file_type.is_file() {
            Some(canonical_root.join("SKILL.md"))
        } else if file_type.is_symlink() && declared.is_file() {
            Some(
                std::fs::canonicalize(&declared)
                    .unwrap_or_else(|_| normalize_lexical(&absolute(&declared))),
            )
        } else {
            None
        };
        if let Some(canonical_path) = canonical_declared
            && !is_ignored_by_stacks(base_ignore, ignore_stack, &declared, false)
        {
            out.push(DiscoveredSkillFile {
                path: declared,
                canonical_path,
                declared: true,
            });
            if pushed_ignore {
                ignore_stack.pop();
            }
            return;
        }
        discover_skill_children(
            root,
            canonical_root,
            depth,
            mode,
            base_ignore,
            ignore_stack,
            visited,
            out,
            false,
            watched,
        );
        if pushed_ignore {
            ignore_stack.pop();
        }
        return;
    }

    discover_skill_children(
        root,
        canonical_root,
        depth,
        mode,
        base_ignore,
        ignore_stack,
        visited,
        out,
        true,
        watched,
    );
}

#[allow(clippy::too_many_arguments)]
fn discover_skill_children(
    root: &Path,
    canonical_root: &Path,
    depth: usize,
    mode: SkillDiscoveryMode,
    base_ignore: &[ignore::gitignore::Gitignore],
    ignore_stack: &mut Vec<ignore::gitignore::Gitignore>,
    visited: &mut HashSet<PathBuf>,
    out: &mut Vec<DiscoveredSkillFile>,
    check_ignore: bool,
    mut watched: Option<&mut Vec<SkillWatchedPath>>,
) {
    let mut entries = std::fs::read_dir(root)
        .ok()
        .into_iter()
        .flatten()
        .filter_map(Result::ok)
        .collect::<Vec<_>>();

    let pushed_ignore = if check_ignore
        && entries
            .iter()
            .any(|entry| dir_entry_is_ignore_file(&entry.file_name()))
        && let Some(matcher) = load_dir_ignore(root, watched.as_deref_mut())
    {
        ignore_stack.push(matcher);
        true
    } else {
        false
    };

    entries.sort_by_key(std::fs::DirEntry::file_name);
    let include_markdown = match mode {
        SkillDiscoveryMode::Pi => depth == 0,
        SkillDiscoveryMode::Agents => depth > 0,
    };
    for entry in entries {
        let file_name = entry.file_name();
        let name = file_name.to_string_lossy();
        if name.starts_with('.') || name == "node_modules" || name == "SKILL.md" {
            continue;
        }
        let path = entry.path();
        match entry.file_type().ok() {
            Some(ft) if ft.is_dir() => {
                if is_ignored_by_stacks(base_ignore, ignore_stack, &path, true) {
                    continue;
                }
                let child_canonical = canonical_root.join(&file_name);
                if visited.insert(child_canonical.clone()) {
                    discover_skill_files_inner(
                        &path,
                        &child_canonical,
                        depth + 1,
                        mode,
                        base_ignore,
                        ignore_stack,
                        visited,
                        out,
                        watched.as_deref_mut(),
                    );
                }
            }
            Some(ft) if ft.is_file() => {
                if include_markdown
                    && path.extension().is_some_and(|ext| ext == "md")
                    && !is_ignored_by_stacks(base_ignore, ignore_stack, &path, false)
                {
                    out.push(DiscoveredSkillFile {
                        path,
                        canonical_path: canonical_root.join(&file_name),
                        declared: false,
                    });
                }
            }
            _ => {
                if path.is_dir() {
                    if is_ignored_by_stacks(base_ignore, ignore_stack, &path, true) {
                        continue;
                    }
                    let child_canonical = std::fs::canonicalize(&path)
                        .unwrap_or_else(|_| normalize_lexical(&absolute(&path)));
                    if visited.insert(child_canonical.clone()) {
                        discover_skill_files_inner(
                            &path,
                            &child_canonical,
                            depth + 1,
                            mode,
                            base_ignore,
                            ignore_stack,
                            visited,
                            out,
                            watched.as_deref_mut(),
                        );
                    }
                } else if include_markdown
                    && path.is_file()
                    && path.extension().is_some_and(|ext| ext == "md")
                    && !is_ignored_by_stacks(base_ignore, ignore_stack, &path, false)
                {
                    let canonical_path = std::fs::canonicalize(&path)
                        .unwrap_or_else(|_| normalize_lexical(&absolute(&path)));
                    out.push(DiscoveredSkillFile {
                        path,
                        canonical_path,
                        declared: false,
                    });
                }
            }
        }
    }

    if pushed_ignore {
        ignore_stack.pop();
    }
}

#[derive(Default, Clone)]
pub(crate) struct FormattedSkillPrompt {
    pub(crate) prompt: String,
    pub(crate) contributions: Vec<pi_core::PromptContribution>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SkillFileReadTool {
    Read,
    Bash,
    Indirect,
}

impl SkillFileReadTool {
    pub(crate) fn from_selection(selected: &[String], hidden: &[String]) -> Option<Self> {
        let selected = |name| selected.iter().any(|tool| tool == name);
        let hidden = |name| hidden.iter().any(|tool| tool == name);
        if selected("read") && !hidden("read") {
            Some(Self::Read)
        } else if selected("bash") && !hidden("bash") {
            Some(Self::Bash)
        } else if selected("read") || selected("bash") {
            Some(Self::Indirect)
        } else {
            None
        }
    }

    pub(crate) fn slot_index(self) -> usize {
        match self {
            Self::Read => 0,
            Self::Bash => 1,
            Self::Indirect => 2,
        }
    }

    fn instruction(self) -> &'static str {
        match self {
            Self::Read => {
                "Use the read tool to load a skill's file when the task matches its description."
            }
            Self::Bash => "Use bash to load a skill's file when the task matches its description.",
            Self::Indirect => "Load a skill's file when the task matches its description.",
        }
    }
}

pub(crate) fn format_skills_for_prompt<'a>(
    skills: impl IntoIterator<Item = &'a SkillInfo>,
    reader: SkillFileReadTool,
) -> FormattedSkillPrompt {
    let visible = skills
        .into_iter()
        .filter(|skill| !skill.disable_model_invocation)
        .collect::<Vec<_>>();
    if visible.is_empty() {
        return FormattedSkillPrompt::default();
    }
    let mut prompt = format!(
        "\n\nThe following skills provide specialized instructions for specific tasks.\n{}\nResolve relative paths against the skill's directory (parent of SKILL.md). Use absolute paths in tool calls.\n\n<available_skills>\n",
        reader.instruction(),
    );
    let mut contributions = Vec::with_capacity(visible.len());
    for skill in visible {
        let Some(path) = skill.file_path() else {
            continue;
        };
        let entry = format!(
            "  <skill>\n    <name>{}</name>\n    <description>{}</description>\n    <location>{}</location>\n  </skill>\n",
            escape_xml(&skill.name),
            escape_xml(&skill.description),
            escape_xml(&path.to_string_lossy())
        );
        prompt.push_str(&entry);
        contributions.push(pi_core::PromptContribution {
            category: pi_core::ContextCategory::Skills,
            name: skill.name.clone(),
            text: entry,
        });
    }
    prompt.push_str("</available_skills>");
    FormattedSkillPrompt {
        prompt,
        contributions,
    }
}
