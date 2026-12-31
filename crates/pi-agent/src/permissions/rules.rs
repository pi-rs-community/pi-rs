use std::fmt;
use std::str::FromStr;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::shell_classifier::{
    basename_of, bash_matches_allow_pattern, bash_matches_restrict_pattern,
};

/// Orthogonal permission mode for verified Owner sessions in unattended daemon mode.
///
/// Modeled after Claude Code's permission modes and composed with declarative
/// `deny` > `ask` > `allow` [`PermissionRuleSet`] rules and permanent built-in high-risk
/// guardrails.
///
/// Security invariants that no mode may relax:
/// - Background wakes (`is_background_wake == true`) always hard-deny standing `schedule` mutations,
///   clamp [`OwnerPermissionMode::Bypass`] to [`OwnerPermissionMode::Auto`], and use conservative
///   [`OwnerPermissionMode::Default`] fallbacks for unallowlisted mutations.
/// - Explicit `deny` rules always win over `ask`, `allow`, built-in defaults, and `Bypass`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum OwnerPermissionMode {
    /// Conservative baseline: read-only builtins, read-only MCP tools, safe read-only shell
    /// commands, isolated-worktree file edits & allowlisted build commands, and direct-owner
    /// schedule actions; other mutating/external calls defer for approval.
    Default,
    /// Auto-approves local file edits (`write`, `edit`, `hashline_edit`, `apply_patch`) outside
    /// sensitive credential paths, while still prompting on non-readonly `bash`, subagents, and
    /// external/mutating tools.
    #[serde(alias = "acceptEdits", alias = "accept_edits")]
    AcceptEdits,
    /// Recommended daemon default: auto-approves routine local development operations (file edits,
    /// routine local shell, subagents) on direct Owner turns while enforcing `deny`/`ask` rules,
    /// built-in high-risk guardrails (`rm -rf`, `git push`, `sudo`, credentials, `curl | sh`),
    /// and prompting on mutating external/MCP tools or `codemode`. Background wakes stay
    /// conservative (`Default` fallback).
    #[default]
    Auto,
    /// Strict read-only inspection mode: denies all mutating calls without prompting.
    Plan,
    /// Non-interactive fail-closed mode: any action not pre-authorized by rules or read-only
    /// defaults is denied instead of deferring for approval.
    #[serde(alias = "dontAsk", alias = "dont_ask")]
    DontAsk,
    /// Skips approval prompts on direct Owner turns (`!is_background_wake`) while still enforcing
    /// explicit `deny` rules and background-wake clamps.
    #[serde(
        alias = "bypassPermissions",
        alias = "bypass-permissions",
        alias = "bypass_permissions"
    )]
    Bypass,
}

impl OwnerPermissionMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::AcceptEdits => "accept-edits",
            Self::Auto => "auto",
            Self::Plan => "plan",
            Self::DontAsk => "dont-ask",
            Self::Bypass => "bypass",
        }
    }
}

impl fmt::Display for OwnerPermissionMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for OwnerPermissionMode {
    type Err = String;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "default" => Ok(Self::Default),
            "accept-edits" | "accept_edits" | "acceptedits" => Ok(Self::AcceptEdits),
            "auto" => Ok(Self::Auto),
            "plan" => Ok(Self::Plan),
            "dont-ask" | "dont_ask" | "dontask" => Ok(Self::DontAsk),
            "bypass" | "bypass-permissions" | "bypass_permissions" | "bypasspermissions" => {
                Ok(Self::Bypass)
            }
            other => Err(format!(
                "invalid daemon permission mode `{other}`: expected `default`, `accept-edits`, `auto`, `plan`, `dont-ask`, or `bypass`"
            )),
        }
    }
}

/// Summary counts of configured declarative permission rules reported by `pi daemon status`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionRuleCounts {
    pub deny: usize,
    pub ask: usize,
    pub allow: usize,
}

impl PermissionRuleCounts {
    pub fn total(self) -> usize {
        self.deny + self.ask + self.allow
    }
}

/// Declarative rule list bucket (`allow`, `ask`, or `deny`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PermissionRuleBucket {
    Allow,
    Ask,
    Deny,
}

impl PermissionRuleBucket {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Allow => "allow",
            Self::Ask => "ask",
            Self::Deny => "deny",
        }
    }
}

/// Declarative tool permission rules evaluated strictly in `deny` > `ask` > `allow` order.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct PermissionRuleSet {
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub deny: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub ask: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub allow: Vec<String>,
}

impl PermissionRuleSet {
    pub fn is_empty(&self) -> bool {
        self.deny.is_empty() && self.ask.is_empty() && self.allow.is_empty()
    }

    pub fn counts(&self) -> PermissionRuleCounts {
        PermissionRuleCounts {
            deny: self.deny.len(),
            ask: self.ask.len(),
            allow: self.allow.len(),
        }
    }

    /// Appends a rule to `allow` if not already present (after trimming). Returns `true` if added.
    pub fn add_allow_rule(&mut self, rule: impl Into<String>) -> bool {
        self.add_rule(PermissionRuleBucket::Allow, rule)
    }

    /// Appends a rule to `bucket` if not already present (after trimming). Returns `true` if added.
    pub fn add_rule(&mut self, bucket: PermissionRuleBucket, rule: impl Into<String>) -> bool {
        let trimmed = rule.into().trim().to_owned();
        if trimmed.is_empty() {
            return false;
        }
        let target = match bucket {
            PermissionRuleBucket::Allow => &mut self.allow,
            PermissionRuleBucket::Ask => &mut self.ask,
            PermissionRuleBucket::Deny => &mut self.deny,
        };
        if target.iter().any(|existing| existing.trim() == trimmed) {
            return false;
        }
        target.push(trimmed);
        true
    }

    /// Removes matching rules from `bucket` (after trimming). Returns `true` if any rule was removed.
    pub fn remove_rule(&mut self, bucket: PermissionRuleBucket, rule: &str) -> bool {
        let trimmed = rule.trim();
        if trimmed.is_empty() {
            return false;
        }
        let target = match bucket {
            PermissionRuleBucket::Allow => &mut self.allow,
            PermissionRuleBucket::Ask => &mut self.ask,
            PermissionRuleBucket::Deny => &mut self.deny,
        };
        let before = target.len();
        target.retain(|existing| existing.trim() != trimmed);
        target.len() != before
    }

    /// Returns the first matching rule string in `deny`, if any.
    pub fn match_deny(&self, tool_name: &str, canonical_args: &Value) -> Option<&str> {
        match_restrict_rules(&self.deny, tool_name, canonical_args)
    }

    /// Returns the first matching rule string in `deny`, expanding `~/` against `home_dir`.
    pub fn match_deny_with_home(
        &self,
        tool_name: &str,
        canonical_args: &Value,
        home_dir: Option<&str>,
    ) -> Option<&str> {
        match_restrict_rules_with_home(&self.deny, tool_name, canonical_args, home_dir)
    }

    /// Returns the first matching rule string in `ask`, if any.
    pub fn match_ask(&self, tool_name: &str, canonical_args: &Value) -> Option<&str> {
        match_restrict_rules(&self.ask, tool_name, canonical_args)
    }

    /// Returns the first matching rule string in `ask`, expanding `~/` against `home_dir`.
    pub fn match_ask_with_home(
        &self,
        tool_name: &str,
        canonical_args: &Value,
        home_dir: Option<&str>,
    ) -> Option<&str> {
        match_restrict_rules_with_home(&self.ask, tool_name, canonical_args, home_dir)
    }

    /// Returns the first matching rule string in `allow`, if any.
    pub fn match_allow(&self, tool_name: &str, canonical_args: &Value) -> Option<&str> {
        match_allow_rules(&self.allow, tool_name, canonical_args)
    }

    /// Returns the first matching rule string in `allow`, expanding `~/` against `home_dir`.
    pub fn match_allow_with_home(
        &self,
        tool_name: &str,
        canonical_args: &Value,
        home_dir: Option<&str>,
    ) -> Option<&str> {
        match_allow_rules_with_home(&self.allow, tool_name, canonical_args, home_dir)
    }

    /// Pre-parses `deny`, `ask`, and `allow` rule buckets into immutable `Arc<[PermissionRule]>` slices.
    pub fn compile(&self) -> CompiledPermissionRules {
        CompiledPermissionRules::from_rule_set(self)
    }
}

/// Pre-parsed permission rule buckets eliminating per-tool-call rule string parsing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompiledPermissionRules {
    pub deny: Arc<[PermissionRule]>,
    pub ask: Arc<[PermissionRule]>,
    pub allow: Arc<[PermissionRule]>,
}

impl CompiledPermissionRules {
    pub fn from_rule_set(set: &PermissionRuleSet) -> Self {
        let parse_bucket = |bucket: &[String]| -> Arc<[PermissionRule]> {
            bucket
                .iter()
                .filter_map(|raw| PermissionRule::parse(raw))
                .collect::<Vec<_>>()
                .into()
        };
        Self {
            deny: parse_bucket(&set.deny),
            ask: parse_bucket(&set.ask),
            allow: parse_bucket(&set.allow),
        }
    }

    pub fn match_deny<'a>(
        &'a self,
        tool_name: &str,
        canonical_args: &Value,
    ) -> Option<&'a PermissionRule> {
        self.match_deny_with_context(tool_name, canonical_args, None, None)
    }

    pub fn match_deny_with_context<'a>(
        &'a self,
        tool_name: &str,
        canonical_args: &Value,
        profile: Option<&pi_plugin::ToolPermissionProfile>,
        home_dir: Option<&str>,
    ) -> Option<&'a PermissionRule> {
        self.deny.iter().find(|rule| {
            rule.matches_with_context(
                tool_name,
                canonical_args,
                profile,
                home_dir,
                RuleMatchMode::Restrict,
            )
        })
    }

    pub fn match_ask<'a>(
        &'a self,
        tool_name: &str,
        canonical_args: &Value,
    ) -> Option<&'a PermissionRule> {
        self.match_ask_with_context(tool_name, canonical_args, None, None)
    }

    pub fn match_ask_with_context<'a>(
        &'a self,
        tool_name: &str,
        canonical_args: &Value,
        profile: Option<&pi_plugin::ToolPermissionProfile>,
        home_dir: Option<&str>,
    ) -> Option<&'a PermissionRule> {
        self.ask.iter().find(|rule| {
            rule.matches_with_context(
                tool_name,
                canonical_args,
                profile,
                home_dir,
                RuleMatchMode::Restrict,
            )
        })
    }

    pub fn match_allow<'a>(
        &'a self,
        tool_name: &str,
        canonical_args: &Value,
    ) -> Option<&'a PermissionRule> {
        self.match_allow_with_context(tool_name, canonical_args, None, None)
    }

    pub fn match_allow_with_context<'a>(
        &'a self,
        tool_name: &str,
        canonical_args: &Value,
        profile: Option<&pi_plugin::ToolPermissionProfile>,
        home_dir: Option<&str>,
    ) -> Option<&'a PermissionRule> {
        self.allow.iter().find(|rule| {
            rule.matches_with_context(
                tool_name,
                canonical_args,
                profile,
                home_dir,
                RuleMatchMode::Allow,
            )
        })
    }
}

pub fn match_allow_rules<'a>(
    rules: &'a [String],
    tool_name: &str,
    canonical_args: &Value,
) -> Option<&'a str> {
    match_allow_rules_with_home(rules, tool_name, canonical_args, None)
}

pub fn match_allow_rules_with_home<'a>(
    rules: &'a [String],
    tool_name: &str,
    canonical_args: &Value,
    home_dir: Option<&str>,
) -> Option<&'a str> {
    rules.iter().map(String::as_str).find(|raw| {
        PermissionRule::parse(raw).is_some_and(|rule| {
            rule.matches_with_context(
                tool_name,
                canonical_args,
                None,
                home_dir,
                RuleMatchMode::Allow,
            )
        })
    })
}

pub fn match_restrict_rules<'a>(
    rules: &'a [String],
    tool_name: &str,
    canonical_args: &Value,
) -> Option<&'a str> {
    match_restrict_rules_with_home(rules, tool_name, canonical_args, None)
}

pub fn match_restrict_rules_with_home<'a>(
    rules: &'a [String],
    tool_name: &str,
    canonical_args: &Value,
    home_dir: Option<&str>,
) -> Option<&'a str> {
    rules.iter().map(String::as_str).find(|raw| {
        PermissionRule::parse(raw).is_some_and(|rule| {
            rule.matches_with_context(
                tool_name,
                canonical_args,
                None,
                home_dir,
                RuleMatchMode::Restrict,
            )
        })
    })
}

/// Default per-call timeout for the optional `Auto` mode LLM safety classifier (6 seconds).
pub const DEFAULT_AUTO_CLASSIFIER_TIMEOUT_MS: u64 = 6_000;

/// Live configuration for the optional async `Auto` mode safety classifier.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct AutoClassifierConfig {
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub timeout_ms: u64,
}

impl Default for AutoClassifierConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            model: None,
            timeout_ms: DEFAULT_AUTO_CLASSIFIER_TIMEOUT_MS,
        }
    }
}

/// Complete live permission configuration shared between host reload, `ApprovalService` rule
/// persistence, and [`crate::ApprovalGatePlugin`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct PermissionConfig {
    pub mode: OwnerPermissionMode,
    #[serde(flatten)]
    pub rules: PermissionRuleSet,
    #[serde(default)]
    pub auto_classifier: AutoClassifierConfig,
}

impl PermissionConfig {
    pub fn new(mode: OwnerPermissionMode, rules: PermissionRuleSet) -> Self {
        Self {
            mode,
            rules,
            auto_classifier: AutoClassifierConfig::default(),
        }
    }

    pub fn with_auto_classifier(mut self, auto_classifier: AutoClassifierConfig) -> Self {
        self.auto_classifier = auto_classifier;
        self
    }
}

/// Evaluation polarity for [`PermissionRule::matches`].
///
/// - [`RuleMatchMode::Restrict`] (`deny` / `ask`) inspects both full commands and every
///   compound sub-segment (`&&`, `||`, `;`, `|`, `$(...)`, backticks) so compound commands
///   cannot bypass restrictions.
/// - [`RuleMatchMode::Allow`] fails closed on unquoted compound shell operators, command
///   substitutions, and non-`/dev/null` redirections unless explicitly present in the rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RuleMatchMode {
    Restrict,
    Allow,
}

/// Parsed Claude Code-compatible permission rule such as `Bash(cargo test *)`, `Read(.env)`,
/// `Edit(src/**)`, `SpawnAgent(scout)`, or `mcp__pulse__*`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PermissionRule {
    pub tool_pattern: String,
    pub specifier: Option<String>,
}

impl fmt::Display for PermissionRule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.specifier {
            Some(spec) => write!(f, "{}({spec})", self.tool_pattern),
            None => f.write_str(&self.tool_pattern),
        }
    }
}

impl PermissionRule {
    pub fn parse(raw: &str) -> Option<Self> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return None;
        }
        if let Some(open) = trimmed.find('(') {
            if !trimmed.ends_with(')') || open == 0 {
                return None;
            }
            let tool_part = trimmed[..open].trim();
            if tool_part.is_empty() {
                return None;
            }
            let spec_part = trimmed[open + 1..trimmed.len() - 1].trim();
            let specifier = if spec_part.is_empty() || spec_part == "*" {
                None
            } else {
                Some(spec_part.to_owned())
            };
            Some(Self {
                tool_pattern: canonicalize_rule_tool_name(tool_part),
                specifier,
            })
        } else {
            Some(Self {
                tool_pattern: canonicalize_rule_tool_name(trimmed),
                specifier: None,
            })
        }
    }

    fn matches_with_context(
        &self,
        tool_name: &str,
        canonical_args: &Value,
        profile: Option<&pi_plugin::ToolPermissionProfile>,
        home_dir: Option<&str>,
        mode: RuleMatchMode,
    ) -> bool {
        let canonical_tool = canonicalize_rule_tool_name(tool_name);
        let rule_alias = profile
            .and_then(|p| p.rule_name.as_deref())
            .map(canonicalize_rule_tool_name);
        let name_matched = tool_identifier_matches(&self.tool_pattern, &canonical_tool)
            || rule_alias
                .as_deref()
                .is_some_and(|alias| tool_identifier_matches(&self.tool_pattern, alias));
        if !name_matched {
            return false;
        }
        let Some(ref spec) = self.specifier else {
            return true;
        };

        if let Some(prof) = profile {
            if prof.effect_kind == pi_plugin::ToolPermissionEffect::Shell
                || prof.shell_command.is_some()
            {
                let Some(cmd) = prof
                    .shell_command
                    .as_deref()
                    .or_else(|| canonical_args.get("command").and_then(Value::as_str))
                else {
                    return false;
                };
                return match mode {
                    RuleMatchMode::Restrict => bash_matches_restrict_pattern(cmd, spec),
                    RuleMatchMode::Allow => bash_matches_allow_pattern(cmd, spec),
                };
            }
            if !prof.target_paths.is_empty()
                || prof.uses_target_paths
                || prof.effect_kind == pi_plugin::ToolPermissionEffect::MutatingFile
            {
                let fallback_paths;
                let paths: &[String] = if !prof.target_paths.is_empty() {
                    &prof.target_paths
                } else if prof.uses_target_paths {
                    &[]
                } else {
                    fallback_paths = extract_file_paths(&canonical_tool, canonical_args);
                    &fallback_paths
                };
                if paths.is_empty() {
                    return false;
                }
                return match mode {
                    RuleMatchMode::Restrict => paths
                        .iter()
                        .any(|p| path_glob_matches_with_home(spec, p, home_dir)),
                    RuleMatchMode::Allow => paths
                        .iter()
                        .all(|p| path_glob_matches_with_home(spec, p, home_dir)),
                };
            }
            if let Some(ref rule_spec) = prof.rule_specifier {
                return wildcard_match(spec, rule_spec.trim());
            }
        }

        // Structural JSON fallback when a tool does not declare explicit shell/path/specifier hints.
        if let Some(cmd) = canonical_args.get("command").and_then(Value::as_str)
            && canonical_args
                .as_object()
                .is_some_and(|map| !map.contains_key("path") && !map.contains_key("action"))
        {
            return match mode {
                RuleMatchMode::Restrict => bash_matches_restrict_pattern(cmd, spec),
                RuleMatchMode::Allow => bash_matches_allow_pattern(cmd, spec),
            };
        }
        let paths = extract_file_paths(&canonical_tool, canonical_args);
        if !paths.is_empty() {
            return match mode {
                RuleMatchMode::Restrict => paths
                    .iter()
                    .any(|p| path_glob_matches_with_home(spec, p, home_dir)),
                RuleMatchMode::Allow => paths
                    .iter()
                    .all(|p| path_glob_matches_with_home(spec, p, home_dir)),
            };
        }
        for key in ["action", "agent", "name", "role"] {
            if let Some(val) = canonical_args.get(key).and_then(Value::as_str) {
                return wildcard_match(spec, val.trim());
            }
        }
        let rendered = canonical_json_string(canonical_args);
        wildcard_match(spec, &rendered)
    }
}

fn tool_identifier_matches(pattern: &str, candidate: &str) -> bool {
    if wildcard_match(pattern, candidate) {
        return true;
    }
    if pattern.contains(['*', '?']) {
        return false;
    }
    let norm_pat = pattern.replace(['_', '-'], "");
    let norm_cand = candidate.replace(['_', '-'], "");
    norm_pat == norm_cand
        || matches!(
            (norm_pat.as_str(), norm_cand.as_str()),
            ("glob", "find") | ("find", "glob") | ("agent", "spawnagent") | ("spawnagent", "agent")
        )
}

/// Normalizes PascalCase or mixed-case rule identifiers (for example `SpawnAgent`,
/// `HashlineEdit`, `Read`) into lowercase `snake_case` without hardcoding tool tables.
pub fn canonicalize_rule_tool_name(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let has_upper = trimmed.bytes().any(|b| b.is_ascii_uppercase());
    if !has_upper {
        return trimmed.to_owned();
    }
    if !trimmed.contains('_') && !trimmed.contains('-') && !trimmed.contains('*') {
        let chars: Vec<char> = trimmed.chars().collect();
        let mut out = String::with_capacity(trimmed.len() + 4);
        for (idx, &ch) in chars.iter().enumerate() {
            if ch.is_ascii_uppercase() {
                if idx > 0 {
                    let prev = chars[idx - 1];
                    let next_is_lower = chars
                        .get(idx + 1)
                        .is_some_and(|next| next.is_ascii_lowercase());
                    if prev.is_ascii_lowercase()
                        || prev.is_ascii_digit()
                        || (prev.is_ascii_uppercase() && next_is_lower)
                    {
                        out.push('_');
                    }
                }
                out.push(ch.to_ascii_lowercase());
            } else {
                out.push(ch);
            }
        }
        return out;
    }
    trimmed.to_ascii_lowercase()
}

pub fn extract_file_paths(_tool: &str, canonical_args: &Value) -> Vec<String> {
    let mut paths = Vec::new();
    for key in ["path", "file_path", "file", "dir", "directory", "target"] {
        if let Some(p) = canonical_args.get(key).and_then(Value::as_str) {
            let trimmed = p.trim();
            if !trimmed.is_empty() {
                paths.push(trimmed.to_owned());
            }
        }
    }
    if let Some(patch_text) = canonical_args
        .get("patch")
        .or_else(|| canonical_args.get("input"))
        .and_then(Value::as_str)
    {
        for line in patch_text.lines() {
            let trimmed = line.trim();
            for prefix in [
                "*** Update File:",
                "*** Add File:",
                "*** Delete File:",
                "*** Move to:",
            ] {
                if let Some(rest) = trimmed.strip_prefix(prefix) {
                    let candidate = rest.trim();
                    if !candidate.is_empty() {
                        paths.push(candidate.to_owned());
                    }
                }
            }
        }
    }
    paths
}

pub fn normalize_path_for_match(raw: &str) -> String {
    let replaced = raw.trim().replace('\\', "/");
    let stripped = replaced.strip_prefix("./").unwrap_or(&replaced);
    stripped.to_owned()
}

/// Resolves the user home directory strictly from an injected [`pi_core::Environment`]
/// without reading ambient `std::env`.
pub fn extract_home_from_env(env: Option<&pi_core::Environment>) -> Option<String> {
    let env = env?;
    if let Ok(Some(home)) = env.metadata::<String>("homeDir") {
        let trimmed = home.trim();
        if !trimmed.is_empty() {
            return Some(normalize_path_for_match(trimmed));
        }
    }
    if let Ok(Some(map)) = env.metadata::<std::collections::BTreeMap<String, String>>("env")
        && let Some(path) =
            pi_core::path::user_home_dir_from(|key| map.get(key).map(std::ffi::OsString::from))
    {
        return Some(normalize_path_for_match(&path.to_string_lossy()));
    }
    pi_core::path::user_home_dir_from(|key| {
        env.metadata::<String>(key)
            .ok()
            .flatten()
            .map(std::ffi::OsString::from)
    })
    .map(|path| normalize_path_for_match(&path.to_string_lossy()))
}

fn expand_tilde_with_home(path: &str, home_dir: Option<&str>) -> Option<String> {
    let home = home_dir?;
    let home_norm = home.trim_end_matches('/');
    if home_norm.is_empty() {
        return None;
    }
    if path == "~" {
        Some(home_norm.to_owned())
    } else {
        path.strip_prefix("~/")
            .map(|rest| format!("{home_norm}/{rest}"))
    }
}

#[allow(dead_code)]
fn path_glob_matches(pattern: &str, candidate: &str) -> bool {
    path_glob_matches_with_home(pattern, candidate, None)
}

fn path_glob_matches_with_home(pattern: &str, candidate: &str, home_dir: Option<&str>) -> bool {
    let pat_norm = normalize_path_for_match(pattern);
    let cand_norm = normalize_path_for_match(candidate);

    if !pat_norm.contains('/') {
        let base = basename_of(&cand_norm);
        if wildcard_match(&pat_norm, &cand_norm) || wildcard_match(&pat_norm, base) {
            return true;
        }
    }

    if path_segments_glob_match(&pat_norm, &cand_norm) {
        return true;
    }

    // Match after expanding `~/` against the Environment-supplied home directory on either side.
    let pat_expanded =
        expand_tilde_with_home(&pat_norm, home_dir).unwrap_or_else(|| pat_norm.clone());
    let cand_expanded =
        expand_tilde_with_home(&cand_norm, home_dir).unwrap_or_else(|| cand_norm.clone());
    path_segments_glob_match(&pat_expanded, &cand_expanded)
}

fn path_segments_glob_match(pattern: &str, path: &str) -> bool {
    let pat_segs: Vec<&str> = pattern.split('/').filter(|s| !s.is_empty()).collect();
    let path_segs: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    if pattern.starts_with('/') != path.starts_with('/')
        && !pattern.starts_with("**/")
        && pattern.starts_with('/')
    {
        return false;
    }
    let m = pat_segs.len();
    let n = path_segs.len();
    let mut dp = vec![vec![false; n + 1]; m + 1];
    dp[0][0] = true;
    for i in 1..=m {
        if pat_segs[i - 1] == "**" {
            dp[i][0] = dp[i - 1][0];
        }
    }
    for i in 1..=m {
        for j in 1..=n {
            if pat_segs[i - 1] == "**" {
                dp[i][j] = dp[i - 1][j] || dp[i][j - 1];
            } else if wildcard_match(pat_segs[i - 1], path_segs[j - 1]) {
                dp[i][j] = dp[i - 1][j - 1];
            }
        }
    }
    dp[m][n]
}

/// Linear-time glob matcher supporting `*` (0+ chars) and `?` (1 char).
pub fn wildcard_match(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_idx: Option<usize> = None;
    let mut match_ti = 0usize;

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_idx = Some(pi);
            match_ti = ti;
            pi += 1;
        } else if let Some(si) = star_idx {
            pi = si + 1;
            match_ti += 1;
            ti = match_ti;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

/// Formats `value` into deterministic RFC-8785 / sorted-key canonical JSON without
/// insignificant whitespace (independent of `serde_json`'s `preserve_order` feature).
pub fn canonical_json_string(value: &Value) -> String {
    let mut out = String::new();
    write_canonical_json(value, &mut out);
    out
}

fn write_canonical_json(value: &Value, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(true) => out.push_str("true"),
        Value::Bool(false) => out.push_str("false"),
        Value::Number(number) => {
            if number.as_i64().is_none()
                && number.as_u64().is_none()
                && number.as_f64() == Some(0.0)
            {
                out.push('0');
            } else {
                out.push_str(&serde_json::to_string(number).expect("serialize JSON number"));
            }
        }
        Value::String(text) => {
            out.push_str(&serde_json::to_string(text).expect("serialize JSON string"));
        }
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_canonical_json(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by(|(left, _), (right, _)| left.encode_utf16().cmp(right.encode_utf16()));
            out.push('{');
            for (index, (key, item)) in entries.into_iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::to_string(key).expect("serialize JSON key"));
                out.push(':');
                write_canonical_json(item, out);
            }
            out.push('}');
        }
    }
}

/// Computes the lowercase hex SHA-256 digest over [`canonical_json_string`].
pub fn canonical_args_hash(value: &Value) -> String {
    canonical_args_hash_str(&canonical_json_string(value))
}

pub fn canonical_args_hash_str(canonical_json: &str) -> String {
    let digest = Sha256::digest(canonical_json.as_bytes());
    let mut hex = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}
