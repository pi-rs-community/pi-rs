//! Pre-compiled glob and `+`/`-`/`!` override pattern matching for skills and prompts.

use std::collections::HashSet;
use std::ffi::OsStr;
use std::path::{Component, Path};

use globset::{GlobBuilder, GlobSet, GlobSetBuilder};

pub use crate::path::normalize_lexical;

pub type GlobError = globset::Error;

/// Returns `true` for `+`, `-`, or `!` override patterns used in `settings.skills` / `settings.prompts`.
pub fn is_override_pattern(entry: &str) -> bool {
    entry.starts_with('!') || entry.starts_with('+') || entry.starts_with('-')
}

/// Returns `true` if `entry` contains glob wildcards (`*` or `?`).
pub fn has_glob_pattern(entry: &str) -> bool {
    entry.contains('*') || entry.contains('?')
}

/// Returns `true` if `entry` is either an override pattern or a glob pattern.
pub fn is_pattern(entry: &str) -> bool {
    is_override_pattern(entry) || has_glob_pattern(entry)
}

/// Splits raw entries into plain paths and filter patterns.
pub fn split_patterns(entries: &[String]) -> (Vec<String>, Vec<String>) {
    let mut plain = Vec::new();
    let mut patterns = Vec::new();
    for entry in entries {
        if is_pattern(entry) {
            patterns.push(entry.clone());
        } else {
            plain.push(entry.clone());
        }
    }
    (plain, patterns)
}

#[derive(Debug, Clone)]
struct CompiledGlobGroup {
    set: GlobSet,
    raw_patterns: Vec<String>,
}

impl CompiledGlobGroup {
    fn compile(patterns: &[&str]) -> Result<Self, GlobError> {
        let mut builder = GlobSetBuilder::new();
        let mut raw_patterns = Vec::with_capacity(patterns.len());
        for pattern in patterns {
            let normalized = normalize_pattern(pattern);
            let escaped = escape_non_wildcard_globset_meta(&normalized);
            let glob = GlobBuilder::new(&escaped)
                .literal_separator(true)
                .backslash_escape(true)
                .build()?;
            builder.add(glob);
            raw_patterns.push(normalized);
        }
        Ok(Self {
            set: builder.build()?,
            raw_patterns,
        })
    }

    fn is_empty(&self) -> bool {
        self.raw_patterns.is_empty()
    }

    fn matches_str(&self, candidate: &str) -> bool {
        if self.raw_patterns.is_empty() {
            return false;
        }
        if !has_leading_dot_segment(candidate) {
            return self.set.is_match(candidate);
        }
        for idx in self.set.matches(candidate) {
            if dot_segments_allowed(candidate, &self.raw_patterns[idx]) {
                return true;
            }
        }
        false
    }
}

/// Pre-compiled glob & exact override matcher replacing per-file 2D dynamic-programming matchers.
#[derive(Debug, Clone)]
pub struct GlobOverrideMatcher {
    is_empty: bool,
    includes: CompiledGlobGroup,
    excludes: CompiledGlobGroup,
    force_includes: HashSet<String>,
    force_excludes: HashSet<String>,
}

impl GlobOverrideMatcher {
    pub fn compile(patterns: &[String]) -> Result<Self, GlobError> {
        let mut includes = Vec::new();
        let mut excludes = Vec::new();
        let mut force_includes = HashSet::new();
        let mut force_excludes = HashSet::new();

        for pattern in patterns {
            if let Some(rest) = pattern.strip_prefix('+') {
                force_includes.insert(normalize_exact_pattern(rest));
            } else if let Some(rest) = pattern.strip_prefix('-') {
                force_excludes.insert(normalize_exact_pattern(rest));
            } else if let Some(rest) = pattern.strip_prefix('!') {
                excludes.push(rest);
            } else {
                includes.push(pattern.as_str());
            }
        }

        Ok(Self {
            is_empty: patterns.is_empty(),
            includes: CompiledGlobGroup::compile(&includes)?,
            excludes: CompiledGlobGroup::compile(&excludes)?,
            force_includes,
            force_excludes,
        })
    }

    /// Evaluates `!` glob excludes and `+`/`-` exact overrides (ignoring unprefixed plain includes).
    pub fn is_enabled_by_overrides(
        &self,
        path: &Path,
        base: &Path,
        match_skill_parent: bool,
    ) -> bool {
        if self.is_empty {
            return true;
        }
        let candidates = PathCandidates::build(path, base, match_skill_parent);
        let mut enabled = self.excludes.is_empty() || !candidates.matches_glob(&self.excludes);
        if !self.force_includes.is_empty() && candidates.matches_exact(&self.force_includes) {
            enabled = true;
        }
        if !self.force_excludes.is_empty() && candidates.matches_exact(&self.force_excludes) {
            enabled = false;
        }
        enabled
    }

    /// Evaluates unprefixed glob includes, `!` glob excludes, and `+`/`-` exact overrides.
    pub fn is_enabled_by_patterns(
        &self,
        path: &Path,
        base: &Path,
        match_skill_parent: bool,
    ) -> bool {
        if self.is_empty {
            return true;
        }
        let candidates = PathCandidates::build(path, base, match_skill_parent);
        let mut enabled = self.includes.is_empty() || candidates.matches_glob(&self.includes);
        if enabled && !self.excludes.is_empty() && candidates.matches_glob(&self.excludes) {
            enabled = false;
        }
        if !self.force_includes.is_empty() && candidates.matches_exact(&self.force_includes) {
            enabled = true;
        }
        if !self.force_excludes.is_empty() && candidates.matches_exact(&self.force_excludes) {
            enabled = false;
        }
        enabled
    }
}

/// Convenience helper compiling `patterns` and checking `is_enabled_by_overrides`.
pub fn is_enabled_by_overrides(
    path: &Path,
    patterns: &[String],
    base: &Path,
    match_skill_parent: bool,
) -> bool {
    if patterns.is_empty() {
        return true;
    }
    GlobOverrideMatcher::compile(patterns)
        .map(|matcher| matcher.is_enabled_by_overrides(path, base, match_skill_parent))
        .unwrap_or(true)
}

/// Convenience helper compiling `patterns` and checking `is_enabled_by_patterns`.
pub fn is_enabled_by_patterns(
    path: &Path,
    patterns: &[String],
    base: &Path,
    match_skill_parent: bool,
) -> bool {
    if patterns.is_empty() {
        return true;
    }
    GlobOverrideMatcher::compile(patterns)
        .map(|matcher| matcher.is_enabled_by_patterns(path, base, match_skill_parent))
        .unwrap_or(false)
}

struct PathCandidates {
    relative: Option<String>,
    name: String,
    absolute: String,
    parent_relative: Option<String>,
    parent_name: Option<String>,
    parent_absolute: Option<String>,
}

impl PathCandidates {
    fn build(path: &Path, base: &Path, match_skill_parent: bool) -> Self {
        let normalized_path = normalize_lexical(path);
        let normalized_base = normalize_lexical(base);
        let relative =
            relative_posix(&normalized_path, &normalized_base).filter(|rel| !rel.is_empty());
        let name = normalized_path
            .file_name()
            .and_then(OsStr::to_str)
            .unwrap_or_default()
            .to_string();
        let absolute = posix_path(&normalized_path);

        let skill_parent = (match_skill_parent && name == "SKILL.md")
            .then(|| normalized_path.parent())
            .flatten();
        let parent_relative = skill_parent
            .and_then(|parent| relative_posix(parent, &normalized_base))
            .filter(|rel| !rel.is_empty());
        let parent_name = skill_parent
            .and_then(Path::file_name)
            .and_then(OsStr::to_str)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        let parent_absolute = skill_parent.map(posix_path);

        Self {
            relative,
            name,
            absolute,
            parent_relative,
            parent_name,
            parent_absolute,
        }
    }

    fn matches_glob(&self, group: &CompiledGlobGroup) -> bool {
        self.relative
            .as_deref()
            .is_some_and(|rel| group.matches_str(rel))
            || (!self.name.is_empty() && group.matches_str(&self.name))
            || group.matches_str(&self.absolute)
            || self
                .parent_relative
                .as_deref()
                .is_some_and(|rel| group.matches_str(rel))
            || self
                .parent_name
                .as_deref()
                .is_some_and(|parent| group.matches_str(parent))
            || self
                .parent_absolute
                .as_deref()
                .is_some_and(|parent| group.matches_str(parent))
    }

    fn matches_exact(&self, exact_set: &HashSet<String>) -> bool {
        self.relative
            .as_deref()
            .is_some_and(|rel| exact_set.contains(rel))
            || exact_set.contains(&self.absolute)
            || self
                .parent_relative
                .as_deref()
                .is_some_and(|rel| exact_set.contains(rel))
            || self
                .parent_absolute
                .as_deref()
                .is_some_and(|parent| exact_set.contains(parent))
    }
}

fn normalize_pattern(pattern: &str) -> String {
    pattern
        .strip_prefix("./")
        .or_else(|| pattern.strip_prefix(".\\"))
        .unwrap_or(pattern)
        .replace('\\', "/")
}

fn normalize_exact_pattern(pattern: &str) -> String {
    let stripped = normalize_pattern(pattern);
    posix_path(&normalize_lexical(Path::new(&stripped)))
}

fn posix_path(path: &Path) -> String {
    crate::path::slash_path(path)
}

fn relative_posix(path: &Path, base: &Path) -> Option<String> {
    let path_components: Vec<Component<'_>> = path.components().collect();
    let base_components: Vec<Component<'_>> = base.components().collect();

    if path_components.first() != base_components.first() {
        return None;
    }

    let mut common = 0;
    while common < path_components.len()
        && common < base_components.len()
        && path_components[common] == base_components[common]
    {
        common += 1;
    }

    let mut parts = Vec::new();
    for _ in common..base_components.len() {
        parts.push("..".to_string());
    }
    for component in &path_components[common..] {
        if let Component::Normal(segment) = component {
            parts.push(segment.to_string_lossy().into_owned());
        }
    }
    Some(parts.join("/"))
}

fn escape_non_wildcard_globset_meta(pattern: &str) -> String {
    let mut out = String::with_capacity(pattern.len());
    for ch in pattern.chars() {
        if matches!(ch, '[' | ']' | '{' | '}' | '\\') {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

#[inline]
fn has_leading_dot_segment(candidate: &str) -> bool {
    candidate.starts_with('.') || candidate.contains("/.")
}

fn dot_segments_allowed(value: &str, pattern: &str) -> bool {
    let val_segs: Vec<&str> = value.split('/').collect();
    let pat_segs: Vec<&str> = pattern.split('/').collect();
    let p_len = pat_segs.len();
    let v_len = val_segs.len();
    let stride = v_len + 1;
    let mut dp = vec![false; (p_len + 1) * stride];
    dp[p_len * stride + v_len] = true;

    for pi in (0..p_len).rev() {
        if pat_segs[pi] == "**" {
            for vi in (0..=v_len).rev() {
                let skip = dp[(pi + 1) * stride + vi];
                let consume =
                    vi < v_len && !val_segs[vi].starts_with('.') && dp[pi * stride + vi + 1];
                dp[pi * stride + vi] = skip || consume;
            }
        } else {
            for vi in 0..v_len {
                if val_segs[vi].starts_with('.') && !pat_segs[pi].starts_with('.') {
                    dp[pi * stride + vi] = false;
                } else {
                    dp[pi * stride + vi] = dp[(pi + 1) * stride + vi + 1]
                        && segment_wildcard_matches(val_segs[vi], pat_segs[pi]);
                }
            }
        }
    }
    dp[0]
}

fn segment_wildcard_matches(value: &str, pattern: &str) -> bool {
    let v: Vec<char> = value.chars().collect();
    let p: Vec<char> = pattern.chars().collect();
    let (mut vi, mut pi) = (0, 0);
    let mut star_pi = None;
    let mut star_vi = 0;

    while vi < v.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == v[vi]) {
            vi += 1;
            pi += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_pi = Some(pi);
            star_vi = vi;
            pi += 1;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_vi += 1;
            vi = star_vi;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    #[test]
    fn override_and_glob_patterns_match_skill_md_parent_and_hide_dotfiles() {
        let base = Path::new("/project/.pi");
        let calendar = Path::new("/project/.pi/skills/calendar/SKILL.md");
        let deploy = Path::new("/project/.pi/skills/deploy/SKILL.md");
        let hidden = Path::new("/project/.pi/skills/.secret/SKILL.md");

        assert!(!is_enabled_by_overrides(
            calendar,
            &["-skills/calendar".into()],
            base,
            true
        ));
        assert!(is_enabled_by_overrides(
            deploy,
            &["-skills/calendar".into()],
            base,
            true
        ));
        assert!(!is_enabled_by_overrides(
            calendar,
            &["!calendar".into()],
            base,
            true
        ));
        assert!(is_enabled_by_overrides(
            calendar,
            &["!skills/*".into(), "+skills/calendar".into()],
            base,
            true
        ));
        assert!(!is_enabled_by_overrides(
            calendar,
            &["+skills/calendar".into(), "-skills/calendar".into()],
            base,
            true
        ));
        assert!(is_enabled_by_patterns(
            calendar,
            &["skills/cal*".into()],
            base,
            true
        ));
        assert!(!is_enabled_by_patterns(
            deploy,
            &["skills/cal*".into()],
            base,
            true
        ));
        assert!(!is_enabled_by_patterns(
            hidden,
            &["skills/**".into()],
            base,
            true
        ));
        assert!(is_enabled_by_patterns(
            hidden,
            &["skills/.secret".into()],
            base,
            true
        ));
    }

    #[test]
    fn repeated_globstar_against_dot_path_evaluates_in_linear_time() {
        let base = Path::new("/workspace");
        let dot_candidate =
            Path::new("/workspace/s1/s2/s3/s4/s5/s6/s7/s8/s9/s10/s11/s12/s13/s14/s15/.pi/SKILL.md");
        let adversarial = format!("s1/{}/SKILL.md", vec!["**"; 24].join("/"));
        let start = std::time::Instant::now();
        let matched = is_enabled_by_patterns(dot_candidate, &[adversarial], base, true);
        let elapsed = start.elapsed();
        assert!(!matched);
        assert!(
            elapsed < std::time::Duration::from_millis(20),
            "check_dot_alignment exhibited exponential backtracking ({elapsed:?})"
        );
    }
}
