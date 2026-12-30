use std::collections::HashSet;
use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};

use glob::{MatchOptions, Pattern};
use ignore::gitignore::{Gitignore, GitignoreBuilder};
use path_clean::PathClean;
use pi_settings::PackageFilter;

use crate::package_manager::source::{
    ParsedSource, SourceScope, canonical_or_original, parse_source, posix_path,
};
use crate::package_manager::{
    IGNORE_FILE_NAMES, ResolvedExtensionIdentity, ResolvedPackageResources, ResolvedPromptResource,
    ResolvedResourceOrigin, ResolvedResourceScope, ResolvedSkillResource,
};

#[derive(Debug, Clone)]
pub(crate) struct PiManifest {
    pub(crate) extensions: Option<Vec<String>>,
    pub(crate) skills: Option<Vec<String>>,
    pub(crate) prompts: Option<Vec<String>>,
    pub(crate) themes: Option<Vec<String>>,
}

#[derive(Debug, Clone)]
pub(crate) struct ExtensionMetadata {
    pub(crate) source: String,
    pub(crate) scope: SourceScope,
    pub(crate) origin: ExtensionOrigin,
}

impl ExtensionMetadata {
    pub(crate) fn top_level(source: &str, scope: SourceScope) -> Self {
        Self {
            source: source.to_string(),
            scope,
            origin: ExtensionOrigin::TopLevel,
        }
    }

    pub(crate) fn package(source: &str, scope: SourceScope) -> Self {
        Self {
            source: source.to_string(),
            scope,
            origin: ExtensionOrigin::Package,
        }
    }

    fn rank(&self) -> u8 {
        if self.origin == ExtensionOrigin::Package {
            return 6;
        }
        let scope = match self.scope {
            SourceScope::Workspace => 0,
            SourceScope::Project => 2,
            SourceScope::User | SourceScope::Temporary => 4,
        };
        scope + u8::from(self.source != "local")
    }
}

impl From<SourceScope> for ResolvedResourceScope {
    fn from(scope: SourceScope) -> Self {
        match scope {
            SourceScope::Workspace => Self::Workspace,
            SourceScope::Project => Self::Project,
            SourceScope::User => Self::User,
            SourceScope::Temporary => Self::Temporary,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExtensionOrigin {
    Package,
    TopLevel,
}

impl From<ExtensionOrigin> for ResolvedResourceOrigin {
    fn from(origin: ExtensionOrigin) -> Self {
        match origin {
            ExtensionOrigin::Package => Self::Package,
            ExtensionOrigin::TopLevel => Self::TopLevel,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ResolvedExtension {
    pub(crate) path: PathBuf,
    pub(crate) enabled: bool,
    pub(crate) metadata: ExtensionMetadata,
}

impl ResolvedExtension {
    pub(crate) fn identity(&self) -> ResolvedExtensionIdentity {
        if self.metadata.origin == ExtensionOrigin::Package
            && (self.metadata.scope != SourceScope::Temporary
                || !matches!(parse_source(&self.metadata.source), ParsedSource::Local(_)))
        {
            ResolvedExtensionIdentity::Package(self.metadata.source.clone())
        } else {
            ResolvedExtensionIdentity::Path(self.path.clone())
        }
    }
}

pub(crate) fn read_pi_manifest(directory: &Path) -> Option<PiManifest> {
    let value: serde_json::Value =
        serde_json::from_slice(&fs::read(directory.join("package.json")).ok()?).ok()?;
    let pi = value.get("pi")?.as_object()?;
    let string_list = |key: &str| {
        let values = pi.get(key)?.as_array()?;
        values
            .iter()
            .map(|value| value.as_str().map(str::to_string))
            .collect::<Option<Vec<_>>>()
    };
    Some(PiManifest {
        extensions: string_list("extensions"),
        skills: string_list("skills"),
        prompts: string_list("prompts"),
        themes: string_list("themes"),
    })
}

pub(crate) fn discover_extensions(directory: &Path) -> Vec<PathBuf> {
    if !directory.exists() {
        return Vec::new();
    }
    if let Some(entries) = resolve_extension_entries(directory) {
        return entries;
    }
    let ignore = build_ignore_matcher(directory);
    let mut entries: Vec<_> = match fs::read_dir(directory) {
        Ok(entries) => entries.filter_map(Result::ok).collect(),
        Err(_) => return Vec::new(),
    };
    entries.sort_by_key(|entry| entry.file_name());
    let mut discovered = Vec::new();
    for entry in entries {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with('.') || name == "node_modules" {
            continue;
        }
        let path = entry.path();
        let Ok(metadata) = fs::metadata(&path) else {
            continue;
        };
        if ignore.as_ref().is_some_and(|ignore| {
            ignore
                .matched_path_or_any_parents(&path, metadata.is_dir())
                .is_ignore()
        }) {
            continue;
        }
        if metadata.is_file() && (name.ends_with(".ts") || name.ends_with(".js")) {
            discovered.push(path);
        } else if metadata.is_dir() {
            discovered.extend(resolve_extension_entries(&path).unwrap_or_default());
        }
    }
    discovered
}

fn build_ignore_matcher(root: &Path) -> Option<Gitignore> {
    let mut builder = GitignoreBuilder::new(root);
    for filename in IGNORE_FILE_NAMES {
        let path = root.join(filename);
        if path.exists() {
            let _ = builder.add(path);
        }
    }
    builder.build().ok()
}

fn resolve_extension_entries(directory: &Path) -> Option<Vec<PathBuf>> {
    if let Some(entries) = read_pi_manifest(directory).and_then(|manifest| manifest.extensions)
        && !entries.is_empty()
    {
        let resolved: Vec<_> = entries
            .into_iter()
            .map(|entry| directory.join(entry).clean())
            .filter(|entry| entry.exists())
            .collect();
        if !resolved.is_empty() {
            return Some(resolved);
        }
    }
    ["index.ts", "index.js"]
        .into_iter()
        .map(|name| directory.join(name))
        .find(|entry| entry.exists())
        .map(|entry| vec![entry])
}

pub(crate) fn collect_package_extensions(
    package_root: &Path,
    extensions: &mut Vec<ResolvedExtension>,
    filter: Option<&PackageFilter>,
    metadata: ExtensionMetadata,
) -> bool {
    if let Some(filter) = filter {
        let files = collect_manifest_files(package_root);
        if filter.autoload == Some(false) {
            for (path, enabled) in apply_autoload_disabled_patterns(
                &files,
                filter.extensions.as_deref().unwrap_or_default(),
                package_root,
            ) {
                add_extension(extensions, path, metadata.clone(), enabled);
            }
        } else if let Some(patterns) = &filter.extensions {
            let enabled = if patterns.is_empty() {
                HashSet::new()
            } else {
                apply_patterns(&files, patterns, package_root)
            };
            for path in files {
                let is_enabled = enabled.contains(&path);
                add_extension(extensions, path, metadata.clone(), is_enabled);
            }
        } else {
            for path in files {
                add_extension(extensions, path, metadata.clone(), true);
            }
        }
        return true;
    }

    if let Some(manifest) = read_pi_manifest(package_root) {
        if let Some(entries) = manifest.extensions {
            for path in manifest_extension_files(package_root, &entries) {
                add_extension(extensions, path, metadata.clone(), true);
            }
        }
        return true;
    }
    let convention = package_root.join("extensions");
    if !convention.exists() {
        return false;
    }
    for path in discover_extensions(&convention) {
        add_extension(extensions, path, metadata.clone(), true);
    }
    true
}

pub(crate) fn collect_package_contents(
    package_root: &Path,
    extensions: &mut Vec<ResolvedExtension>,
    resources: &mut ResolvedPackageResources,
    filter: Option<&PackageFilter>,
    metadata: ExtensionMetadata,
) -> bool {
    let resource_metadata = metadata.clone();
    let recognized = collect_package_extensions(package_root, extensions, filter, metadata);
    let skills = collect_package_resource_paths(package_root, ResourceKind::Skill, filter);
    let prompts = collect_package_resource_paths(package_root, ResourceKind::Prompt, filter);
    let themes = collect_package_resource_paths(package_root, ResourceKind::Theme, filter);
    let has_resources = !skills.is_empty() || !prompts.is_empty() || !themes.is_empty();
    resources
        .skills
        .extend(skills.into_iter().map(|path| ResolvedSkillResource {
            path,
            source: resource_metadata.source.clone(),
            scope: resource_metadata.scope.into(),
            origin: resource_metadata.origin.into(),
            base_dir: package_root.to_path_buf(),
            explicit_cli: false,
        }));
    resources
        .prompts
        .extend(prompts.into_iter().map(|path| ResolvedPromptResource {
            path,
            source: resource_metadata.source.clone(),
            scope: resource_metadata.scope.into(),
            origin: resource_metadata.origin.into(),
            base_dir: package_root.to_path_buf(),
            explicit_cli: false,
        }));
    resources.themes.extend(themes);
    recognized || has_resources || read_pi_manifest(package_root).is_some()
}

#[derive(Debug, Clone, Copy)]
enum ResourceKind {
    Skill,
    Prompt,
    Theme,
}

impl ResourceKind {
    fn directory(self) -> &'static str {
        match self {
            Self::Skill => "skills",
            Self::Prompt => "prompts",
            Self::Theme => "themes",
        }
    }

    fn manifest_entries(self, manifest: &PiManifest) -> Option<&[String]> {
        match self {
            Self::Skill => manifest.skills.as_deref(),
            Self::Prompt => manifest.prompts.as_deref(),
            Self::Theme => manifest.themes.as_deref(),
        }
    }

    fn filter_patterns(self, filter: &PackageFilter) -> Option<&[String]> {
        match self {
            Self::Skill => filter.skills.as_deref(),
            Self::Prompt => filter.prompts.as_deref(),
            Self::Theme => filter.themes.as_deref(),
        }
    }
}

fn collect_package_resource_paths(
    package_root: &Path,
    kind: ResourceKind,
    filter: Option<&PackageFilter>,
) -> Vec<PathBuf> {
    let manifest = read_pi_manifest(package_root);
    let files = match (&manifest, filter) {
        (Some(manifest), Some(_)) => kind.manifest_entries(manifest).map_or_else(
            || collect_resource_files(&package_root.join(kind.directory()), kind),
            |entries| manifest_resource_files(package_root, entries, kind),
        ),
        (Some(manifest), None) => kind
            .manifest_entries(manifest)
            .map_or_else(Vec::new, |entries| {
                manifest_resource_files(package_root, entries, kind)
            }),
        (None, _) => collect_resource_files(&package_root.join(kind.directory()), kind),
    };
    let Some(filter) = filter else {
        return files;
    };
    let patterns = kind.filter_patterns(filter);
    if filter.autoload == Some(false) {
        return apply_autoload_disabled_patterns(
            &files,
            patterns.unwrap_or_default(),
            package_root,
        )
        .into_iter()
        .filter_map(|(path, enabled)| enabled.then_some(path))
        .collect();
    }
    let Some(patterns) = patterns else {
        return files;
    };
    if patterns.is_empty() {
        return Vec::new();
    }
    let enabled = apply_patterns(&files, patterns, package_root);
    files
        .into_iter()
        .filter(|path| enabled.contains(path))
        .collect()
}

fn manifest_resource_files(
    package_root: &Path,
    entries: &[String],
    kind: ResourceKind,
) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    for entry in entries.iter().filter(|entry| !is_override_pattern(entry)) {
        if has_glob_pattern(entry) {
            let pattern = package_root.join(entry).to_string_lossy().into_owned();
            if let Ok(matches) = glob::glob(&pattern) {
                paths.extend(matches.filter_map(Result::ok).map(|path| path.clean()));
            }
        } else {
            paths.push(package_root.join(entry).clean());
        }
    }
    let files = paths
        .into_iter()
        .flat_map(|path| collect_resource_files(&path, kind))
        .collect::<Vec<_>>();
    let overrides = entries
        .iter()
        .filter(|entry| is_override_pattern(entry))
        .cloned()
        .collect::<Vec<_>>();
    if overrides.is_empty() {
        files
    } else {
        let enabled = apply_patterns(&files, &overrides, package_root);
        files
            .into_iter()
            .filter(|path| enabled.contains(path))
            .collect()
    }
}

fn collect_resource_files(path: &Path, kind: ResourceKind) -> Vec<PathBuf> {
    if path.is_file() {
        return (path.extension().is_some_and(|extension| {
            extension
                == if matches!(kind, ResourceKind::Theme) {
                    "json"
                } else {
                    "md"
                }
        }))
        .then(|| path.to_path_buf())
        .into_iter()
        .collect();
    }
    if !path.is_dir() {
        return Vec::new();
    }
    let root = path.to_path_buf();
    let mut ignore_stack = Vec::new();
    let mut output = Vec::new();
    collect_resource_directory(path, &root, kind, &mut ignore_stack, &mut output);
    output
}

fn is_ignored_by_stack(stack: &[Gitignore], path: &Path, is_dir: bool) -> bool {
    for matcher in stack.iter().rev() {
        match matcher.matched(path, is_dir) {
            ignore::Match::Ignore(_) => return true,
            ignore::Match::Whitelist(_) => return false,
            ignore::Match::None => {}
        }
    }
    false
}

fn collect_resource_directory(
    directory: &Path,
    root: &Path,
    kind: ResourceKind,
    ignore_stack: &mut Vec<Gitignore>,
    output: &mut Vec<PathBuf>,
) {
    let pushed_ignore = if let Some(matcher) = build_ignore_matcher(directory) {
        ignore_stack.push(matcher);
        true
    } else {
        false
    };
    let mut entries = match fs::read_dir(directory) {
        Ok(entries) => entries.filter_map(Result::ok).collect::<Vec<_>>(),
        Err(_) => {
            if pushed_ignore {
                ignore_stack.pop();
            }
            return;
        }
    };
    entries.sort_by_key(fs::DirEntry::file_name);
    if matches!(kind, ResourceKind::Skill) {
        let declared = directory.join("SKILL.md");
        if declared.is_file() && !is_ignored_by_stack(ignore_stack, &declared, false) {
            output.push(declared);
            if pushed_ignore {
                ignore_stack.pop();
            }
            return;
        }
    }
    for entry in entries {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with('.')
            || name == "node_modules"
            || (matches!(kind, ResourceKind::Skill) && name == "SKILL.md")
        {
            continue;
        }
        let path = entry.path();
        if path.is_dir() {
            if is_ignored_by_stack(ignore_stack, &path, true) {
                continue;
            }
            collect_resource_directory(&path, root, kind, ignore_stack, output);
        } else if path.extension().is_some_and(|extension| {
            extension
                == if matches!(kind, ResourceKind::Theme) {
                    "json"
                } else {
                    "md"
                }
        }) && (matches!(kind, ResourceKind::Prompt | ResourceKind::Theme)
            || directory == root)
            && !is_ignored_by_stack(ignore_stack, &path, false)
        {
            output.push(path);
        }
    }
    if pushed_ignore {
        ignore_stack.pop();
    }
}

fn collect_manifest_files(package_root: &Path) -> Vec<PathBuf> {
    if let Some(entries) = read_pi_manifest(package_root).and_then(|manifest| manifest.extensions)
        && !entries.is_empty()
    {
        return manifest_extension_files(package_root, &entries);
    }
    let convention = package_root.join("extensions");
    if convention.exists() {
        discover_extensions(&convention)
    } else {
        Vec::new()
    }
}

fn manifest_extension_files(package_root: &Path, entries: &[String]) -> Vec<PathBuf> {
    let mut resolved = Vec::new();
    for entry in entries.iter().filter(|entry| !is_override_pattern(entry)) {
        if has_glob_pattern(entry) {
            let pattern = package_root.join(entry).to_string_lossy().into_owned();
            if let Ok(matches) = glob::glob(&pattern) {
                resolved.extend(matches.filter_map(Result::ok).map(|path| path.clean()));
            }
        } else {
            resolved.push(package_root.join(entry).clean());
        }
    }
    let files = collect_extension_files(&resolved);
    let patterns: Vec<_> = entries
        .iter()
        .filter(|entry| is_override_pattern(entry))
        .cloned()
        .collect();
    if patterns.is_empty() {
        files
    } else {
        let enabled = apply_patterns(&files, &patterns, package_root);
        files
            .into_iter()
            .filter(|path| enabled.contains(path))
            .collect()
    }
}

pub(crate) fn collect_extension_files(paths: &[PathBuf]) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for path in paths {
        let Ok(metadata) = fs::metadata(path) else {
            continue;
        };
        if metadata.is_file() {
            files.push(path.clone());
        } else if metadata.is_dir() {
            files.extend(discover_extensions(path));
        }
    }
    files
}

pub(crate) fn add_extension(
    extensions: &mut Vec<ResolvedExtension>,
    path: PathBuf,
    metadata: ExtensionMetadata,
    enabled: bool,
) {
    if !extensions.iter().any(|entry| entry.path == path) {
        extensions.push(ResolvedExtension {
            path,
            enabled,
            metadata,
        });
    }
}

pub(crate) fn sort_and_dedupe(mut extensions: Vec<ResolvedExtension>) -> Vec<ResolvedExtension> {
    extensions.sort_by_key(|entry| entry.metadata.rank());
    let mut seen = HashSet::new();
    extensions
        .into_iter()
        .filter(|entry| seen.insert(canonical_or_original(&entry.path)))
        .collect()
}

pub(crate) fn dedupe_paths(paths: Vec<PathBuf>) -> Vec<PathBuf> {
    let mut seen = HashSet::new();
    paths
        .into_iter()
        .filter(|path| seen.insert(canonical_or_original(path)))
        .collect()
}

pub(crate) fn dedupe_skill_resources(
    resources: Vec<ResolvedSkillResource>,
) -> Vec<ResolvedSkillResource> {
    let mut seen = HashSet::new();
    resources
        .into_iter()
        .filter(|entry| seen.insert(canonical_or_original(&entry.path)))
        .collect()
}

pub(crate) fn dedupe_prompt_resources(
    resources: Vec<ResolvedPromptResource>,
) -> Vec<ResolvedPromptResource> {
    let mut seen = HashSet::new();
    resources
        .into_iter()
        .filter(|entry| seen.insert(canonical_or_original(&entry.path)))
        .collect()
}

pub(crate) fn expand_entry(path: &Path) -> Vec<PathBuf> {
    match fs::metadata(path) {
        Ok(metadata) if metadata.is_dir() => discover_extensions(path),
        Ok(_) => vec![path.to_path_buf()],
        Err(_) => Vec::new(),
    }
}

pub(crate) fn expand_resolved_extension(entry: ResolvedExtension) -> Vec<ResolvedExtension> {
    expand_entry(&entry.path)
        .into_iter()
        .map(|path| ResolvedExtension {
            path,
            enabled: entry.enabled,
            metadata: entry.metadata.clone(),
        })
        .collect()
}

pub(crate) fn apply_patterns(
    paths: &[PathBuf],
    patterns: &[String],
    base: &Path,
) -> HashSet<PathBuf> {
    let mut includes = Vec::new();
    let mut excludes = Vec::new();
    let mut force_includes = Vec::new();
    let mut force_excludes = Vec::new();
    for pattern in patterns {
        if let Some(pattern) = pattern.strip_prefix('+') {
            force_includes.push(pattern.to_string());
        } else if let Some(pattern) = pattern.strip_prefix('-') {
            force_excludes.push(pattern.to_string());
        } else if let Some(pattern) = pattern.strip_prefix('!') {
            excludes.push(pattern.to_string());
        } else {
            includes.push(pattern.clone());
        }
    }
    let mut enabled: HashSet<_> = if includes.is_empty() {
        paths.iter().cloned().collect()
    } else {
        paths
            .iter()
            .filter(|path| matches_any_pattern(path, &includes, base))
            .cloned()
            .collect()
    };
    enabled.retain(|path| !matches_any_pattern(path, &excludes, base));
    for path in paths {
        if matches_any_exact_pattern(path, &force_includes, base) {
            enabled.insert(path.clone());
        }
    }
    enabled.retain(|path| !matches_any_exact_pattern(path, &force_excludes, base));
    enabled
}

pub(crate) fn apply_autoload_disabled_patterns(
    paths: &[PathBuf],
    patterns: &[String],
    base: &Path,
) -> Vec<(PathBuf, bool)> {
    let mut result: Vec<(PathBuf, bool)> = Vec::new();
    for pattern in patterns {
        let prefixed = pattern.starts_with(['+', '-', '!']);
        let target = if prefixed { &pattern[1..] } else { pattern };
        let exact = pattern.starts_with(['+', '-']);
        let enabled = !pattern.starts_with(['-', '!']);
        for path in paths {
            let matches = if exact {
                matches_any_exact_pattern(path, &[target.to_string()], base)
            } else {
                matches_any_pattern(path, &[target.to_string()], base)
            };
            if matches {
                if let Some(existing) = result.iter_mut().find(|(candidate, _)| candidate == path) {
                    existing.1 = enabled;
                } else {
                    result.push((path.clone(), enabled));
                }
            }
        }
    }
    result
}

pub(crate) fn is_enabled_by_overrides(path: &Path, patterns: &[String], base: &Path) -> bool {
    let overrides: Vec<_> = patterns
        .iter()
        .filter(|pattern| is_override_pattern(pattern))
        .collect();
    let excludes: Vec<_> = overrides
        .iter()
        .filter_map(|pattern| pattern.strip_prefix('!'))
        .map(str::to_string)
        .collect();
    let includes: Vec<_> = overrides
        .iter()
        .filter_map(|pattern| pattern.strip_prefix('+'))
        .map(str::to_string)
        .collect();
    let force_excludes: Vec<_> = overrides
        .iter()
        .filter_map(|pattern| pattern.strip_prefix('-'))
        .map(str::to_string)
        .collect();
    let mut enabled = excludes.is_empty() || !matches_any_pattern(path, &excludes, base);
    if matches_any_exact_pattern(path, &includes, base) {
        enabled = true;
    }
    if matches_any_exact_pattern(path, &force_excludes, base) {
        enabled = false;
    }
    enabled
}

pub(crate) fn matches_any_pattern(path: &Path, patterns: &[String], base: &Path) -> bool {
    let relative = pathdiff::diff_paths(path, base)
        .map(|path| posix_path(&path))
        .unwrap_or_default();
    let name = path.file_name().and_then(OsStr::to_str).unwrap_or_default();
    let absolute = posix_path(path);
    let skill_parent = (name == "SKILL.md").then(|| path.parent()).flatten();
    let skill_parent_relative = skill_parent
        .and_then(|parent| pathdiff::diff_paths(parent, base))
        .map(|path| posix_path(&path));
    let skill_parent_name = skill_parent
        .and_then(Path::file_name)
        .and_then(OsStr::to_str);
    let skill_parent_absolute = skill_parent.map(posix_path);
    patterns.iter().any(|pattern| {
        let pattern = pattern.replace('\\', "/");
        glob_matches(&relative, &pattern)
            || glob_matches(name, &pattern)
            || glob_matches(&absolute, &pattern)
            || skill_parent_relative
                .as_deref()
                .is_some_and(|value| glob_matches(value, &pattern))
            || skill_parent_name.is_some_and(|value| glob_matches(value, &pattern))
            || skill_parent_absolute
                .as_deref()
                .is_some_and(|value| glob_matches(value, &pattern))
    })
}

pub(crate) fn matches_any_exact_pattern(path: &Path, patterns: &[String], base: &Path) -> bool {
    let relative = pathdiff::diff_paths(path, base)
        .map(|path| posix_path(&path))
        .unwrap_or_default();
    let absolute = posix_path(path);
    let skill_parent = path
        .file_name()
        .is_some_and(|name| name == "SKILL.md")
        .then(|| path.parent())
        .flatten();
    let skill_parent_relative = skill_parent
        .and_then(|parent| pathdiff::diff_paths(parent, base))
        .map(|path| posix_path(&path));
    let skill_parent_absolute = skill_parent.map(posix_path);
    patterns.iter().any(|pattern| {
        let normalized = pattern
            .strip_prefix("./")
            .or_else(|| pattern.strip_prefix(".\\"))
            .unwrap_or(pattern)
            .replace('\\', "/");
        normalized == relative
            || normalized == absolute
            || skill_parent_relative.as_deref() == Some(normalized.as_str())
            || skill_parent_absolute.as_deref() == Some(normalized.as_str())
    })
}

fn glob_matches(value: &str, pattern: &str) -> bool {
    Pattern::new(pattern).is_ok_and(|pattern| {
        pattern.matches_with(
            value,
            MatchOptions {
                case_sensitive: true,
                require_literal_separator: true,
                require_literal_leading_dot: true,
            },
        )
    })
}

pub(crate) fn is_pattern(value: &str) -> bool {
    is_override_pattern(value) || has_glob_pattern(value)
}

pub(crate) fn is_override_pattern(value: &str) -> bool {
    value.starts_with(['!', '+', '-'])
}

fn has_glob_pattern(value: &str) -> bool {
    value.contains(['*', '?'])
}
