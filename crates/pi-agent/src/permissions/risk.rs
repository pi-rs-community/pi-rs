use std::borrow::Cow;
use std::collections::BTreeSet;

use pi_plugin::{ToolPermissionEffect, ToolPermissionProfile};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::policy::PermissionPolicy;
use super::rules::{
    CompiledPermissionRules, OwnerPermissionMode, PermissionRuleSet, canonicalize_rule_tool_name,
    extract_file_paths, normalize_path_for_match,
};
use super::shell_classifier::{
    basename_of, extract_git_subcommand, extract_shell_segments, is_safe_readonly_shell_command,
    loose_shell_words, split_shell_outside_quotes, suggest_safe_bash_allow_rule,
    unwrap_command_program,
};

/// Result of deterministic policy evaluation before optional async `Auto` classification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeterministicPolicyOutcome {
    Decided(PolicyDecision),
    NeedsAutoClassifier,
}

/// Outcome of policy evaluation for a candidate tool invocation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum PolicyDecision {
    /// Pre-authorized read-only, rule-allowed, or mode-approved action; execute without prompting.
    Allow,
    /// Requires owner approval before executing.
    DeferForApproval { summary: String },
    /// Hard-denied (such as explicit `deny` rules, `Plan`, `DontAsk`, or background clamps).
    Deny { reason: String },
}

impl PolicyDecision {
    pub fn is_allow(&self) -> bool {
        matches!(self, Self::Allow)
    }

    pub fn is_defer(&self) -> bool {
        matches!(self, Self::DeferForApproval { .. })
    }

    pub fn is_deny(&self) -> bool {
        matches!(self, Self::Deny { .. })
    }

    pub fn summary_or_empty(&self) -> String {
        match self {
            Self::DeferForApproval { summary } => summary.clone(),
            _ => String::new(),
        }
    }
}

/// Intersects a global [`OwnerPermissionMode`] with a permission ceiling.
///
/// Always clamps [`OwnerPermissionMode::Bypass`] to [`OwnerPermissionMode::Auto`] first, then
/// applies strictness order: `Plan` > `DontAsk` > `Default` > `AcceptEdits` > `Auto` (only
/// tightens, never widens).
pub fn intersect_permission_mode(
    global: OwnerPermissionMode,
    ceiling: OwnerPermissionMode,
) -> OwnerPermissionMode {
    let clamp = |mode| match mode {
        OwnerPermissionMode::Bypass => OwnerPermissionMode::Auto,
        other => other,
    };
    let g = clamp(global);
    let c = clamp(ceiling);
    if g == OwnerPermissionMode::Plan || c == OwnerPermissionMode::Plan {
        return OwnerPermissionMode::Plan;
    }
    if g == OwnerPermissionMode::DontAsk || c == OwnerPermissionMode::DontAsk {
        return OwnerPermissionMode::DontAsk;
    }
    let rank = |mode| match mode {
        OwnerPermissionMode::Default => 0_u8,
        OwnerPermissionMode::AcceptEdits => 1,
        OwnerPermissionMode::Auto => 2,
        OwnerPermissionMode::Plan | OwnerPermissionMode::DontAsk | OwnerPermissionMode::Bypass => {
            unreachable!("Plan, DontAsk, and Bypass handled above")
        }
    };
    if rank(g) <= rank(c) { g } else { c }
}

pub fn finalize_ask(mode: OwnerPermissionMode, summary: String) -> PolicyDecision {
    match mode {
        OwnerPermissionMode::Plan | OwnerPermissionMode::DontAsk => {
            PolicyDecision::Deny { reason: summary }
        }
        OwnerPermissionMode::Default
        | OwnerPermissionMode::AcceptEdits
        | OwnerPermissionMode::Auto => PolicyDecision::DeferForApproval { summary },
        OwnerPermissionMode::Bypass => PolicyDecision::Allow,
    }
}

/// Deterministic permission evaluator shared by interactive frontends (CLI, TUI, RPC, `--print`).
///
/// Evaluation order:
/// 1. Explicit `permissions.deny` rules (wins over every mode, including `Bypass`).
/// 2. Explicit `permissions.ask` rules (skipped only in `Bypass`; denied in `Plan` / `DontAsk`).
/// 3. Explicit `permissions.allow` rules (in `Plan`, only read-only calls remain allowed).
/// 4. Built-in high-risk guardrails (`rm -rf`, `git push`, `sudo`, credentials, `curl | sh`,
///    protected `.pi/agent/*.json` configs — skipped only in `Bypass`).
/// 5. Orthogonal mode defaults (`Bypass` / `Plan` / `Default` / `AcceptEdits` / `Auto` / `DontAsk`)
///    with read-only builtins, safe read-only shell classification, and host-verified read-only MCP
///    tools.
#[derive(Debug, Clone, Default)]
pub struct InteractivePolicyEvaluator {
    extra_readonly_tools: BTreeSet<String>,
    home_dir: Option<String>,
}

impl InteractivePolicyEvaluator {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_readonly_tools(
        mut self,
        tools: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        for tool in tools {
            let trimmed = tool.into().trim().to_owned();
            if !trimmed.is_empty() {
                self.extra_readonly_tools.insert(trimmed);
            }
        }
        self
    }

    pub fn with_environment(mut self, env: &pi_core::Environment) -> Self {
        self.home_dir = super::rules::extract_home_from_env(Some(env));
        self
    }

    pub fn is_plan_readonly_call(&self, tool: &str, canonical_args: &Value) -> bool {
        let policy = PermissionPolicy::new(OwnerPermissionMode::Plan, PermissionRuleSet::default())
            .with_readonly_tools(self.extra_readonly_tools.iter().cloned());
        policy.is_plan_readonly_call(tool, canonical_args)
    }

    /// Evaluates one interactive tool call and reports both the [`PolicyDecision`] and whether a
    /// high-risk guardrail or explicit `ask` rule matched.
    pub fn evaluate(
        &self,
        mode: OwnerPermissionMode,
        rules: &PermissionRuleSet,
        tool_name: &str,
        canonical_args: &Value,
    ) -> (PolicyDecision, bool) {
        let compiled = rules.compile();
        self.evaluate_compiled(mode, &compiled, tool_name, canonical_args)
    }

    /// Evaluates one interactive tool call against pre-parsed [`CompiledPermissionRules`].
    pub fn evaluate_compiled(
        &self,
        mode: OwnerPermissionMode,
        rules: &CompiledPermissionRules,
        tool_name: &str,
        canonical_args: &Value,
    ) -> (PolicyDecision, bool) {
        self.evaluate_compiled_with_profile(mode, rules, tool_name, canonical_args, None)
    }

    pub fn evaluate_compiled_with_profile(
        &self,
        mode: OwnerPermissionMode,
        rules: &CompiledPermissionRules,
        tool_name: &str,
        canonical_args: &Value,
        profile: Option<&ToolPermissionProfile>,
    ) -> (PolicyDecision, bool) {
        let mut policy = PermissionPolicy::from_compiled(mode, rules.clone())
            .with_readonly_tools(self.extra_readonly_tools.iter().cloned());
        if let Some(ref home) = self.home_dir
            && let Ok(env) = pi_core::Environment::builder().metadata("homeDir", home)
        {
            policy = policy.with_environment(&env.build());
        }
        let (decision, high_risk) =
            policy.decide_interactive_with_profile(tool_name, canonical_args, profile);
        (decision.into_policy_decision(), high_risk)
    }
}

/// Minimal structural fallback used ONLY when `PermissionPolicy` / `InteractivePolicyEvaluator`
/// is invoked standalone without a live `pi_plugin::Tool` instance (e.g. unit tests or `!bash`).
pub(crate) fn infer_fallback_permission_profile(
    tool_name: &str,
    canonical_args: &Value,
) -> ToolPermissionProfile {
    let canonical = canonicalize_rule_tool_name(tool_name);
    let mut paths = extract_file_paths(&canonical, canonical_args);
    match canonical.as_str() {
        "read" => ToolPermissionProfile::read_only()
            .with_target_paths(paths)
            .with_rule_name("Read"),
        "grep" | "find" | "ls" => {
            if paths.is_empty() {
                paths.push(".".to_owned());
            }
            ToolPermissionProfile::read_only()
                .with_target_paths(paths)
                .with_rule_name(pascal_case_rule_name(&canonical))
        }
        "write" | "edit" | "hashline_edit" | "apply_patch" => {
            ToolPermissionProfile::mutating_file(paths)
                .with_rule_name(pascal_case_rule_name(&canonical))
        }
        "bash" => ToolPermissionProfile::shell(
            canonical_args
                .get("command")
                .and_then(Value::as_str)
                .map(str::to_owned),
        ),
        "powershell" => ToolPermissionProfile::shell(
            canonical_args
                .get("command")
                .and_then(Value::as_str)
                .map(str::to_owned),
        )
        .with_plan_readonly(Some(false))
        .with_rule_name("PowerShell"),
        _ => {
            let mut p = ToolPermissionProfile::external_side_effect();
            if !paths.is_empty() {
                p = p.with_target_paths(paths);
            }
            p
        }
    }
}

pub fn pascal_case_rule_name(snake: &str) -> String {
    if snake.contains("__") {
        return snake.to_owned();
    }
    let mut out = String::with_capacity(snake.len());
    for segment in snake.split(['_', '-']).filter(|s| !s.is_empty()) {
        let mut chars = segment.chars();
        if let Some(first) = chars.next() {
            out.push(first.to_ascii_uppercase());
            out.extend(chars);
        }
    }
    if out.is_empty() {
        snake.to_owned()
    } else {
        out
    }
}

/// Suggests a narrow, safe `permissions.allow` rule for an approval card's "Always Allow" button.
pub fn suggest_allow_rule(tool_name: &str, canonical_args: &Value) -> Option<String> {
    suggest_allow_rule_with_profile(tool_name, canonical_args, None)
}

pub fn suggest_allow_rule_with_profile(
    tool_name: &str,
    canonical_args: &Value,
    profile: Option<&ToolPermissionProfile>,
) -> Option<String> {
    let tool = tool_name.trim();
    if tool.is_empty() {
        return None;
    }
    let eff: Cow<'_, ToolPermissionProfile> = profile
        .map(Cow::Borrowed)
        .unwrap_or_else(|| Cow::Owned(infer_fallback_permission_profile(tool, canonical_args)));
    if detect_builtin_high_risk_with_profile(tool, canonical_args, Some(&eff)).is_some() {
        return None;
    }

    if eff.effect_kind == ToolPermissionEffect::Shell {
        if eff.plan_readonly == Some(false) {
            return None;
        }
        let cmd = eff
            .shell_command
            .as_deref()
            .or_else(|| canonical_args.get("command").and_then(Value::as_str))?;
        return suggest_safe_bash_allow_rule(cmd);
    }

    if let Some(ref spec) = eff.rule_specifier {
        let clean = spec.trim();
        if clean.is_empty() || clean.contains(['(', ')', '*', '\n', '\r']) {
            return None;
        }
        let prefix = eff
            .rule_name
            .clone()
            .unwrap_or_else(|| pascal_case_rule_name(&canonicalize_rule_tool_name(tool)));
        return (!prefix.contains(['(', ')', '\n', '\r'])).then(|| format!("{prefix}({clean})"));
    }

    if let Some(ref prefix) = eff.rule_name {
        return (!prefix.contains(['(', ')', '\n', '\r'])).then(|| prefix.clone());
    }

    if matches!(
        eff.effect_kind,
        ToolPermissionEffect::MutatingFile | ToolPermissionEffect::Delegation
    ) {
        let prefix = pascal_case_rule_name(&canonicalize_rule_tool_name(tool));
        return (!prefix.contains(['(', ')', '\n', '\r'])).then_some(prefix);
    }

    (!tool.contains(['(', ')', '\n', '\r'])).then(|| tool.to_owned())
}

/// Detects permanent built-in high-risk actions that always prompt for approval (in `Default`,
/// `AcceptEdits`, and `Auto`) or deny (in `Plan` / `DontAsk`), unless explicitly pre-authorized by
/// `permissions.allow` or skipped in direct-Owner `Bypass`.
pub fn detect_builtin_high_risk(tool_name: &str, canonical_args: &Value) -> Option<String> {
    detect_builtin_high_risk_with_profile(tool_name, canonical_args, None)
}

pub fn detect_builtin_high_risk_with_profile(
    tool_name: &str,
    canonical_args: &Value,
    profile: Option<&ToolPermissionProfile>,
) -> Option<String> {
    let tool = canonicalize_rule_tool_name(tool_name);
    let eff: Cow<'_, ToolPermissionProfile> = profile
        .map(Cow::Borrowed)
        .unwrap_or_else(|| Cow::Owned(infer_fallback_permission_profile(&tool, canonical_args)));

    match eff.effect_kind {
        ToolPermissionEffect::ReadOnly => {
            let fallback_paths;
            let paths: &[String] = if !eff.target_paths.is_empty() {
                &eff.target_paths
            } else {
                fallback_paths = extract_file_paths(&tool, canonical_args);
                &fallback_paths
            };
            for path in paths {
                if is_sensitive_credential_path(path) {
                    return Some(format!(
                        "Accessing sensitive path `{}` via `{tool}` requires owner approval.",
                        summarize_snippet(path, 80)
                    ));
                }
            }
            None
        }
        ToolPermissionEffect::MutatingFile => {
            let fallback_paths;
            let paths: &[String] = if !eff.target_paths.is_empty() {
                &eff.target_paths
            } else {
                fallback_paths = extract_file_paths(&tool, canonical_args);
                &fallback_paths
            };
            for path in paths {
                if is_sensitive_credential_path(path) {
                    return Some(format!(
                        "Accessing sensitive path `{}` via `{tool}` requires owner approval.",
                        summarize_snippet(path, 80)
                    ));
                }
                if is_protected_daemon_config_path(path) {
                    return Some(format!(
                        "Modifying protected Pi config `{}` via `{tool}` requires owner approval.",
                        summarize_snippet(path, 80)
                    ));
                }
            }
            None
        }
        ToolPermissionEffect::Shell => {
            for path in &eff.target_paths {
                if is_sensitive_credential_path(path) {
                    return Some(format!(
                        "Accessing sensitive path `{}` via `{tool}` requires owner approval.",
                        summarize_snippet(path, 80)
                    ));
                }
                if is_protected_daemon_config_path(path) {
                    return Some(format!(
                        "Modifying protected Pi config `{}` via `{tool}` requires owner approval.",
                        summarize_snippet(path, 80)
                    ));
                }
            }
            let cmd = eff
                .shell_command
                .as_deref()
                .or_else(|| canonical_args.get("command").and_then(Value::as_str))?;
            detect_high_risk_bash_command(cmd)
        }
        ToolPermissionEffect::ExternalSideEffect => {
            let fallback_paths;
            let paths: &[String] = if !eff.target_paths.is_empty() {
                &eff.target_paths
            } else {
                fallback_paths = extract_file_paths(&tool, canonical_args);
                &fallback_paths
            };
            for path in paths {
                if is_sensitive_credential_path(path) {
                    return Some(format!(
                        "Accessing sensitive path `{}` via `{tool}` requires owner approval.",
                        summarize_snippet(path, 80)
                    ));
                }
                if is_protected_daemon_config_path(path) {
                    return Some(format!(
                        "Modifying protected Pi config `{}` via `{tool}` requires owner approval.",
                        summarize_snippet(path, 80)
                    ));
                }
            }
            None
        }
        ToolPermissionEffect::Delegation => None,
    }
}

fn detect_high_risk_bash_command(cmd: &str) -> Option<String> {
    // 1. Check pipelines for remote download piped into a shell/interpreter (`curl ... | sh`).
    if has_pipe_to_shell_remote_exec(cmd) {
        return Some(format!(
            "High-risk remote pipe-to-shell command `{}` requires owner approval.",
            summarize_snippet(cmd, 120)
        ));
    }

    // 2. Non-readonly shell commands mentioning protected `~/.pi/agent/*.json` config files
    //    (including inline `python3 -c` / `node -e` scripts) require owner approval.
    if !is_safe_readonly_shell_command(cmd)
        && let Some(cfg_name) = find_protected_daemon_config_mention(cmd)
    {
        return Some(format!(
            "Shell command potentially modifying protected Pi config `{cfg_name}` requires owner approval."
        ));
    }

    // 3. Inspect every compound segment (`&&`, `||`, `;`, `|`, `\n`, `$(...)`, backticks).
    for segment in extract_shell_segments(cmd) {
        if let Some(reason) = detect_high_risk_bash_segment(&segment) {
            return Some(reason);
        }
    }
    None
}

fn has_pipe_to_shell_remote_exec(cmd: &str) -> bool {
    for chain in split_shell_outside_quotes(cmd, &[";", "&&", "||", "\n"]) {
        let pipe_parts = split_shell_outside_quotes(&chain, &["|"]);
        if pipe_parts.len() < 2 {
            continue;
        }
        let mut saw_downloader = false;
        for part in pipe_parts {
            let words = loose_shell_words(&part);
            let Some((prog, _)) = unwrap_command_program(&words) else {
                continue;
            };
            if matches!(prog, "curl" | "wget" | "fetch") {
                saw_downloader = true;
            } else if saw_downloader
                && matches!(
                    prog,
                    "sh" | "bash"
                        | "zsh"
                        | "dash"
                        | "ksh"
                        | "ash"
                        | "python"
                        | "python3"
                        | "node"
                        | "perl"
                        | "ruby"
                        | "eval"
                )
            {
                return true;
            }
        }
    }
    false
}

fn detect_high_risk_bash_segment(segment: &str) -> Option<String> {
    let words = loose_shell_words(segment);
    let (program, args) = unwrap_command_program(&words)?;

    // Check if any token references a sensitive credential/config file.
    for arg in args {
        let candidate = arg
            .split_once('=')
            .map(|(_, rhs)| rhs)
            .unwrap_or(arg.as_str());
        if is_sensitive_credential_path(candidate) {
            return Some(format!(
                "Shell command touching sensitive path `{}` requires owner approval.",
                summarize_snippet(candidate, 80)
            ));
        }
    }

    // Privilege escalation & system control.
    if matches!(
        program,
        "sudo"
            | "su"
            | "doas"
            | "launchctl"
            | "systemctl"
            | "shutdown"
            | "reboot"
            | "halt"
            | "poweroff"
            | "mkfs"
            | "wipefs"
            | "shred"
            | "killall"
    ) || program.starts_with("mkfs.")
    {
        return Some(format!(
            "High-risk system/privilege command `{}` requires owner approval.",
            summarize_snippet(segment, 120)
        ));
    }

    match program {
        "rm" => {
            let mut recursive = false;
            let mut force = false;
            let mut targets = Vec::new();
            let mut end_of_flags = false;
            for arg in args {
                if !end_of_flags && arg == "--" {
                    end_of_flags = true;
                    continue;
                }
                if !end_of_flags && arg.starts_with("--") {
                    if arg == "--recursive" {
                        recursive = true;
                    } else if arg == "--force" {
                        force = true;
                    }
                } else if !end_of_flags && arg.starts_with('-') && arg.len() > 1 {
                    for ch in arg[1..].chars() {
                        if matches!(ch, 'r' | 'R') {
                            recursive = true;
                        } else if ch == 'f' {
                            force = true;
                        }
                    }
                } else {
                    targets.push(arg.as_str());
                }
            }
            let targets_root_or_home = targets.iter().any(|t| {
                matches!(
                    t.trim(),
                    "/" | "/*" | "~" | "~/" | "~/*" | "$HOME" | "${HOME}" | "$HOME/*"
                )
            });
            if (recursive && force) || (recursive && targets_root_or_home) || targets_root_or_home {
                return Some(format!(
                    "High-risk destructive deletion `{}` requires owner approval.",
                    summarize_snippet(segment, 120)
                ));
            }
        }
        "dd" => {
            if args
                .iter()
                .any(|arg| arg.starts_with("if=") || arg.starts_with("of="))
            {
                return Some(format!(
                    "High-risk raw disk operation `{}` requires owner approval.",
                    summarize_snippet(segment, 120)
                ));
            }
        }
        "diskutil" => {
            if args.first().is_some_and(|sub| {
                let lower = sub.to_ascii_lowercase();
                lower.starts_with("erase")
                    || lower.starts_with("partition")
                    || lower.starts_with("zero")
            }) {
                return Some(format!(
                    "High-risk disk operation `{}` requires owner approval.",
                    summarize_snippet(segment, 120)
                ));
            }
        }
        "chmod" => {
            let recursive = args.iter().any(|a| {
                a == "-R"
                    || a == "--recursive"
                    || (a.starts_with('-') && !a.starts_with("--") && a.contains('R'))
            });
            let world_writable = args
                .iter()
                .any(|a| a == "777" || a == "0777" || a == "a+rwx");
            let root_target = args.iter().any(|a| a == "/");
            if (recursive && world_writable) || root_target {
                return Some(format!(
                    "High-risk permission mutation `{}` requires owner approval.",
                    summarize_snippet(segment, 120)
                ));
            }
        }
        "pkill" => {
            if args
                .iter()
                .any(|a| a == "-9" || a == "-KILL" || a == "-SIGKILL")
            {
                return Some(format!(
                    "High-risk process termination `{}` requires owner approval.",
                    summarize_snippet(segment, 120)
                ));
            }
        }
        "kill" => {
            let sigkill = args
                .iter()
                .any(|a| a == "-9" || a == "-KILL" || a == "-SIGKILL");
            let broad_target = args.iter().any(|a| a == "-1" || a == "1");
            if sigkill && broad_target {
                return Some(format!(
                    "High-risk process termination `{}` requires owner approval.",
                    summarize_snippet(segment, 120)
                ));
            }
        }
        "git" => {
            if let Some((sub, rest)) = extract_git_subcommand(args) {
                let high_risk = match sub {
                    "push" => true,
                    "reset" => rest.iter().any(|a| a == "--hard"),
                    "clean" => rest.iter().any(|a| {
                        a == "--force"
                            || (a.starts_with('-') && !a.starts_with("--") && a.contains('f'))
                    }),
                    "checkout" => rest
                        .windows(2)
                        .any(|w| w[0] == "--" && (w[1] == "." || w[1] == "./")),
                    "restore" => rest.iter().any(|a| a == "." || a == "./"),
                    "worktree" => rest.iter().any(|a| a == "remove"),
                    "branch" => {
                        let force_delete_short = rest.iter().any(|a| {
                            a == "-D"
                                || (a.starts_with('-') && !a.starts_with("--") && a.contains('D'))
                        });
                        let has_delete = rest.iter().any(|a| {
                            a == "-d"
                                || a == "--delete"
                                || (a.starts_with('-') && !a.starts_with("--") && a.contains('d'))
                        });
                        let has_force = rest.iter().any(|a| {
                            a == "-f"
                                || a == "--force"
                                || (a.starts_with('-') && !a.starts_with("--") && a.contains('f'))
                        });
                        force_delete_short || (has_delete && has_force)
                    }
                    _ => false,
                };
                if high_risk {
                    return Some(format!(
                        "High-risk Git command `{}` requires owner approval.",
                        summarize_snippet(segment, 120)
                    ));
                }
            }
        }
        "npm" | "pnpm" | "yarn" | "cargo" | "poetry" => {
            if args.first().map(String::as_str) == Some("publish") {
                return Some(format!(
                    "High-risk package publish `{}` requires owner approval.",
                    summarize_snippet(segment, 120)
                ));
            }
        }
        "twine" => {
            if args.first().map(String::as_str) == Some("upload") {
                return Some(format!(
                    "High-risk package upload `{}` requires owner approval.",
                    summarize_snippet(segment, 120)
                ));
            }
        }
        "gh" => {
            let sub1 = args.first().map(String::as_str);
            let sub2 = args.get(1).map(String::as_str);
            if matches!(
                (sub1, sub2),
                (Some("pr"), Some("merge"))
                    | (Some("release"), Some("create" | "delete"))
                    | (Some("repo"), Some("delete"))
            ) {
                return Some(format!(
                    "High-risk GitHub mutation `{}` requires owner approval.",
                    summarize_snippet(segment, 120)
                ));
            }
        }
        "kubectl" => {
            if args
                .first()
                .is_some_and(|s| matches!(s.as_str(), "delete" | "apply" | "drain" | "cordon"))
            {
                return Some(format!(
                    "High-risk cluster mutation `{}` requires owner approval.",
                    summarize_snippet(segment, 120)
                ));
            }
        }
        "terraform" | "tofu" => {
            if args
                .first()
                .is_some_and(|s| matches!(s.as_str(), "destroy" | "apply"))
            {
                return Some(format!(
                    "High-risk infrastructure mutation `{}` requires owner approval.",
                    summarize_snippet(segment, 120)
                ));
            }
        }
        "helm" => {
            if args
                .first()
                .is_some_and(|s| matches!(s.as_str(), "uninstall" | "delete"))
            {
                return Some(format!(
                    "High-risk Helm mutation `{}` requires owner approval.",
                    summarize_snippet(segment, 120)
                ));
            }
        }
        "eval"
            if segment.contains("curl")
                || segment.contains("wget")
                || segment.contains("$(")
                || segment.contains('`') =>
        {
            return Some(format!(
                "High-risk dynamic `eval` command `{}` requires owner approval.",
                summarize_snippet(segment, 120)
            ));
        }
        _ => {}
    }

    None
}

pub fn is_sensitive_credential_path(raw: &str) -> bool {
    let trimmed = raw.trim().trim_matches(['\'', '"']);
    if trimmed.is_empty() {
        return false;
    }
    let norm = normalize_path_for_match(trimmed);
    let lower = norm.to_ascii_lowercase();
    let base = basename_of(&lower);

    if matches!(
        base,
        ".env.example" | ".env.sample" | ".env.template" | ".env.dist"
    ) {
        return false;
    }
    if base == ".env" || base.starts_with(".env.") {
        return true;
    }

    if matches!(base, "id_rsa" | "id_ed25519" | "id_ecdsa" | "id_dsa") {
        return true;
    }

    for dir in ["/.ssh/", "/.aws/", "/.gnupg/"] {
        if lower.contains(dir)
            || lower.starts_with(&dir[1..])
            || lower.starts_with(&format!("~{dir}"))
            || lower == dir.trim_matches('/')
            || lower == format!("~/{}", dir.trim_matches('/'))
        {
            return true;
        }
    }

    for pi_secret in [
        "/.pi/agent/auth.json",
        "/.pi/agent/channels.json",
        "/.pi/agent/daemon/state.db",
    ] {
        let without_slash = &pi_secret[1..];
        if lower.ends_with(pi_secret) || lower == without_slash || lower == format!("~{pi_secret}")
        {
            return true;
        }
    }

    false
}

const PROTECTED_DAEMON_CONFIG_FILES: [&str; 4] = [
    "workspaces.json",
    "models.json",
    "settings.json",
    "signals.json",
];

pub fn is_protected_daemon_config_path(raw: &str) -> bool {
    let trimmed = raw.trim().trim_matches(['\'', '"']);
    if trimmed.is_empty() {
        return false;
    }
    let norm = normalize_path_for_match(trimmed);
    let lower = norm.to_ascii_lowercase();
    for file in PROTECTED_DAEMON_CONFIG_FILES {
        let suffix = format!("/.pi/agent/{file}");
        let without_slash = &suffix[1..];
        if lower.ends_with(&suffix) || lower == without_slash || lower == format!("~{suffix}") {
            return true;
        }
    }
    false
}

pub fn find_protected_daemon_config_mention(cmd: &str) -> Option<&'static str> {
    let lower = cmd.replace('\\', "/").to_ascii_lowercase();
    if !lower.contains(".pi") {
        return None;
    }
    PROTECTED_DAEMON_CONFIG_FILES
        .into_iter()
        .find(|&file| lower.contains(file))
}

pub fn summarize_snippet(raw: &str, max_chars: usize) -> String {
    let trimmed = raw.trim();
    let mut out = String::new();
    for (idx, ch) in trimmed.chars().enumerate() {
        if idx >= max_chars {
            out.push_str("...");
            break;
        }
        if ch.is_control() {
            out.push(' ');
        } else {
            out.push(ch);
        }
    }
    out
}
