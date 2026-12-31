//! Unified declarative permission policy shared across interactive frontends (CLI, TUI, RPC,
//! `--print`) and unattended daemon turns (`PromptInteractive` vs `SuspendUnattended`).

use std::borrow::Cow;
use std::collections::BTreeSet;

use pi_plugin::{ToolPermissionEffect, ToolPermissionProfile};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::risk::{
    PolicyDecision, detect_builtin_high_risk_with_profile, infer_fallback_permission_profile,
    summarize_snippet,
};
use super::rules::{
    CompiledPermissionRules, OwnerPermissionMode, PermissionRuleSet, extract_home_from_env,
};
use super::shell_classifier::is_safe_readonly_shell_command;

/// Execution venue deciding how approval-required calls settle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PermissionExecutionTarget {
    /// Attached human UI available (TUI / RPC / ACP): prompt inline without suspending the turn.
    Interactive,
    /// Unattended background / daemon turn: suspend at tool-batch safepoint for external approval.
    Unattended,
}

/// Unified four-way permission decision replacing disconnected interactive vs unattended outcomes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum PermissionDecision {
    Allow,
    Deny { reason: String },
    PromptInteractive { summary: String },
    SuspendUnattended { summary: String },
}

impl PermissionDecision {
    pub fn into_policy_decision(self) -> PolicyDecision {
        match self {
            Self::Allow => PolicyDecision::Allow,
            Self::Deny { reason } => PolicyDecision::Deny { reason },
            Self::PromptInteractive { summary } | Self::SuspendUnattended { summary } => {
                PolicyDecision::DeferForApproval { summary }
            }
        }
    }
}

/// Unified `deny` > `ask` > `allow` > built-in high-risk > orthogonal mode evaluator.
#[derive(Debug, Clone)]
pub struct PermissionPolicy {
    mode: OwnerPermissionMode,
    compiled_rules: CompiledPermissionRules,
    extra_readonly_tools: BTreeSet<String>,
    plan_mode_instructions: Option<String>,
    home_dir: Option<String>,
}

impl PermissionPolicy {
    pub fn new(mode: OwnerPermissionMode, rules: PermissionRuleSet) -> Self {
        Self {
            mode,
            compiled_rules: rules.compile(),
            extra_readonly_tools: BTreeSet::new(),
            plan_mode_instructions: None,
            home_dir: None,
        }
    }

    pub fn from_compiled(
        mode: OwnerPermissionMode,
        compiled_rules: CompiledPermissionRules,
    ) -> Self {
        Self {
            mode,
            compiled_rules,
            extra_readonly_tools: BTreeSet::new(),
            plan_mode_instructions: None,
            home_dir: None,
        }
    }

    #[must_use]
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

    #[must_use]
    pub fn with_plan_mode_instructions(mut self, instructions: impl Into<String>) -> Self {
        let text = instructions.into();
        if !text.trim().is_empty() {
            self.plan_mode_instructions = Some(text);
        }
        self
    }

    pub fn plan_mode_instructions(&self) -> Option<&str> {
        self.plan_mode_instructions.as_deref()
    }

    #[must_use]
    pub fn with_environment(mut self, env: &pi_core::Environment) -> Self {
        self.home_dir = extract_home_from_env(Some(env));
        self
    }

    pub fn mode(&self) -> OwnerPermissionMode {
        self.mode
    }

    pub fn compiled_rules(&self) -> &CompiledPermissionRules {
        &self.compiled_rules
    }

    pub fn is_plan_readonly_call(&self, tool: &str, canonical_args: &Value) -> bool {
        self.is_plan_readonly_with_profile(tool, canonical_args, None)
    }

    pub fn is_plan_readonly_with_profile(
        &self,
        tool: &str,
        canonical_args: &Value,
        profile: Option<&ToolPermissionProfile>,
    ) -> bool {
        if self.extra_readonly_tools.contains(tool) {
            return true;
        }
        let eff = profile
            .map(Cow::Borrowed)
            .unwrap_or_else(|| Cow::Owned(infer_fallback_permission_profile(tool, canonical_args)));
        match eff.plan_readonly {
            Some(allowed) => allowed,
            None => {
                eff.effect_kind == ToolPermissionEffect::Shell
                    && eff
                        .shell_command
                        .as_deref()
                        .is_some_and(is_safe_readonly_shell_command)
            }
        }
    }

    pub fn decide_interactive(
        &self,
        tool_name: &str,
        canonical_args: &Value,
    ) -> (PermissionDecision, bool) {
        self.evaluate_with_profile(
            PermissionExecutionTarget::Interactive,
            tool_name,
            canonical_args,
            None,
        )
    }

    pub fn decide_interactive_with_profile(
        &self,
        tool_name: &str,
        canonical_args: &Value,
        profile: Option<&ToolPermissionProfile>,
    ) -> (PermissionDecision, bool) {
        self.evaluate_with_profile(
            PermissionExecutionTarget::Interactive,
            tool_name,
            canonical_args,
            profile,
        )
    }

    pub fn decide_unattended(
        &self,
        tool_name: &str,
        canonical_args: &Value,
    ) -> (PermissionDecision, bool) {
        self.evaluate_with_profile(
            PermissionExecutionTarget::Unattended,
            tool_name,
            canonical_args,
            None,
        )
    }

    /// Evaluates `(decision, high_risk_or_explicit_rule_matched)` for `target`.
    pub fn evaluate(
        &self,
        target: PermissionExecutionTarget,
        tool_name: &str,
        canonical_args: &Value,
    ) -> (PermissionDecision, bool) {
        self.evaluate_with_profile(target, tool_name, canonical_args, None)
    }

    pub fn evaluate_with_profile(
        &self,
        target: PermissionExecutionTarget,
        tool_name: &str,
        canonical_args: &Value,
        profile: Option<&ToolPermissionProfile>,
    ) -> (PermissionDecision, bool) {
        let tool = tool_name.trim();
        let mode = self.mode;
        let rules = &self.compiled_rules;
        let eff: Cow<'_, ToolPermissionProfile> = if self.extra_readonly_tools.contains(tool) {
            let mut base = profile
                .cloned()
                .unwrap_or_else(|| infer_fallback_permission_profile(tool, canonical_args));
            base.effect_kind = ToolPermissionEffect::ReadOnly;
            base.plan_readonly = Some(true);
            base.owner_preauthorized = true;
            Cow::Owned(base)
        } else {
            profile.map(Cow::Borrowed).unwrap_or_else(|| {
                Cow::Owned(infer_fallback_permission_profile(tool, canonical_args))
            })
        };
        let home_dir = self.home_dir.as_deref();

        let settle_ask = |summary: String| -> PermissionDecision {
            match mode {
                OwnerPermissionMode::Plan | OwnerPermissionMode::DontAsk => {
                    PermissionDecision::Deny { reason: summary }
                }
                OwnerPermissionMode::Bypass => PermissionDecision::Allow,
                OwnerPermissionMode::Default
                | OwnerPermissionMode::AcceptEdits
                | OwnerPermissionMode::Auto => match target {
                    PermissionExecutionTarget::Interactive => {
                        PermissionDecision::PromptInteractive { summary }
                    }
                    PermissionExecutionTarget::Unattended => {
                        PermissionDecision::SuspendUnattended { summary }
                    }
                },
            }
        };

        // 1. Explicit `deny` overrides everything, including `Bypass`.
        if let Some(rule) =
            rules.match_deny_with_context(tool, canonical_args, Some(&eff), home_dir)
        {
            return (
                PermissionDecision::Deny {
                    reason: format!("Tool `{tool}` is denied by `permissions.deny` rule `{rule}`."),
                },
                true,
            );
        }

        // 2. Explicit `ask` overrides `allow` and mode defaults (skipped only in `Bypass`).
        if mode != OwnerPermissionMode::Bypass
            && let Some(rule) =
                rules.match_ask_with_context(tool, canonical_args, Some(&eff), home_dir)
        {
            return (
                settle_ask(format!(
                    "Tool `{tool}` matched `permissions.ask` rule `{rule}` and requires approval."
                )),
                true,
            );
        }

        // 3. Explicit `allow` rules (Plan mode remains strictly read-only).
        if rules
            .match_allow_with_context(tool, canonical_args, Some(&eff), home_dir)
            .is_some()
        {
            if mode == OwnerPermissionMode::Plan
                && !self.is_plan_readonly_with_profile(tool, canonical_args, Some(&eff))
            {
                return (
                    PermissionDecision::Deny {
                        reason: format!(
                            "Tool `{tool}` is denied in `plan` mode (read-only inspection only). Switch out of Plan mode to modify files or run mutating commands."
                        ),
                    },
                    false,
                );
            }
            return (PermissionDecision::Allow, false);
        }

        // 4. Built-in high-risk guardrails (skipped only in `Bypass`).
        if mode != OwnerPermissionMode::Bypass
            && let Some(risk_reason) =
                detect_builtin_high_risk_with_profile(tool, canonical_args, Some(&eff))
        {
            return (settle_ask(risk_reason), true);
        }

        // 5. Orthogonal mode defaults driven declaratively by `ToolPermissionProfile`.
        if mode == OwnerPermissionMode::Bypass {
            return (PermissionDecision::Allow, false);
        }

        if mode == OwnerPermissionMode::Plan {
            if self.is_plan_readonly_with_profile(tool, canonical_args, Some(&eff)) {
                return (PermissionDecision::Allow, false);
            }
            return (
                PermissionDecision::Deny {
                    reason: format!(
                        "Tool `{tool}` is denied in `plan` mode (read-only inspection only). Switch out of Plan mode to modify files or run mutating commands."
                    ),
                },
                false,
            );
        }

        if eff.owner_preauthorized || eff.effect_kind == ToolPermissionEffect::ReadOnly {
            return (PermissionDecision::Allow, false);
        }

        match eff.effect_kind {
            ToolPermissionEffect::ReadOnly => (PermissionDecision::Allow, false),
            ToolPermissionEffect::MutatingFile => {
                if matches!(
                    mode,
                    OwnerPermissionMode::AcceptEdits | OwnerPermissionMode::Auto
                ) {
                    return (PermissionDecision::Allow, false);
                }
                let target_hint = eff
                    .target_paths
                    .first()
                    .map(|path| format!(" on `{}`", summarize_snippet(path, 80)))
                    .unwrap_or_default();
                (
                    settle_ask(format!(
                        "File modification via `{tool}`{target_hint} requires approval."
                    )),
                    false,
                )
            }
            ToolPermissionEffect::Shell => match eff.shell_command.as_deref() {
                Some(cmd) => {
                    let shell_readonly_eligible = eff.plan_readonly != Some(false);
                    if (shell_readonly_eligible && is_safe_readonly_shell_command(cmd))
                        || mode == OwnerPermissionMode::Auto
                    {
                        (PermissionDecision::Allow, false)
                    } else {
                        (
                            settle_ask(format!(
                                "Shell command `{}` requires approval.",
                                summarize_snippet(cmd, 120)
                            )),
                            false,
                        )
                    }
                }
                None => (
                    settle_ask(
                        "Shell invocation without a string `command` argument requires approval."
                            .to_owned(),
                    ),
                    false,
                ),
            },
            ToolPermissionEffect::Delegation => {
                if mode == OwnerPermissionMode::Auto {
                    (PermissionDecision::Allow, false)
                } else {
                    (
                        settle_ask(format!(
                            "Spawning a subagent via `{tool}` requires approval."
                        )),
                        false,
                    )
                }
            }
            ToolPermissionEffect::ExternalSideEffect => (
                settle_ask(format!("Tool `{tool}` requires approval to execute.")),
                false,
            ),
        }
    }
}

#[cfg(test)]
mod review_regression_tests {
    use pi_plugin::ToolPermissionProfile;
    use serde_json::json;

    use super::*;
    use crate::permissions::{
        CompiledPermissionRules, OwnerPermissionMode, PermissionRuleSet, detect_builtin_high_risk,
        detect_builtin_high_risk_with_profile, suggest_allow_rule_with_profile,
    };

    #[test]
    fn suggest_allow_rule_rejects_non_readonly_shell_and_invalid_specifiers() {
        let ps_profile = ToolPermissionProfile::shell(Some("Remove-Item -Recurse ./tmp".into()))
            .with_plan_readonly(Some(false))
            .with_rule_name("PowerShell");
        assert_eq!(
            suggest_allow_rule_with_profile(
                "powershell",
                &json!({"command": "Remove-Item -Recurse ./tmp"}),
                Some(&ps_profile),
            ),
            None,
            "non-readonly Shell tools like PowerShell must never suggest a blanket unscoped allow rule"
        );

        let wildcard_spec_profile = ToolPermissionProfile::external_side_effect()
            .with_rule_name("Schedule")
            .with_rule_specifier(Some("create*".into()));
        assert_eq!(
            suggest_allow_rule_with_profile(
                "schedule",
                &json!({"action": "create*"}),
                Some(&wildcard_spec_profile),
            ),
            None,
            "invalid rule_specifier must fail closed to None rather than broadening to unscoped rule_name"
        );
    }

    #[test]
    fn detect_high_risk_checks_external_side_effect_paths_and_hashline_fallback() {
        let ext_profile = ToolPermissionProfile::external_side_effect().with_target_paths([".env"]);
        assert!(
            detect_builtin_high_risk_with_profile(
                "custom_plugin_tool",
                &json!({"uri": ".env"}),
                Some(&ext_profile),
            )
            .is_some(),
            "ExternalSideEffect tools declaring sensitive target_paths must trigger high-risk guardrail"
        );

        assert!(
            detect_builtin_high_risk("hashline_edit", &json!({"path": ".env"})).is_some(),
            "standalone detect_builtin_high_risk must guard hashline_edit on .env"
        );
        assert!(
            detect_builtin_high_risk(
                "apply_patch",
                &json!({"patch": "*** Update File: ~/.pi/agent/settings.json\n"})
            )
            .is_some(),
            "standalone detect_builtin_high_risk must guard apply_patch on protected daemon config"
        );
    }

    #[test]
    fn rules_preserve_glob_and_agent_aliases_and_do_not_match_pattern_json_when_path_omitted() {
        let rules = CompiledPermissionRules::from_rule_set(&PermissionRuleSet {
            deny: vec!["Glob(secrets/**)".into(), "Agent(scout)".into()],
            allow: vec!["Grep(*docs*)".into()],
            ask: Vec::new(),
        });

        let find_profile = ToolPermissionProfile::read_only()
            .with_target_paths(["secrets/api.key"])
            .with_rule_name("Find");
        assert!(
            rules
                .match_deny_with_context(
                    "find",
                    &json!({"path": "secrets/api.key", "pattern": "*"}),
                    Some(&find_profile),
                    None,
                )
                .is_some(),
        );

        let agent_profile = ToolPermissionProfile::delegation(Some("scout".into()));
        assert!(
            rules
                .match_deny_with_context(
                    "spawn_agent",
                    &json!({"agent": "scout"}),
                    Some(&agent_profile),
                    None,
                )
                .is_some(),
        );

        let omitted_path_grep = ToolPermissionProfile::read_only()
            .with_target_paths(Vec::<String>::new())
            .with_rule_name("Grep");
        assert_eq!(
            rules.match_allow_with_context(
                "grep",
                &json!({"pattern": "PRIVATE_KEY|docs"}),
                Some(&omitted_path_grep),
                None,
            ),
            None,
            "path-scoped ReadOnly tools with empty target_paths must not fall back to matching raw JSON pattern text"
        );
    }

    #[test]
    fn extra_readonly_tools_preserve_target_paths_for_high_risk_and_deny_rules() {
        let policy =
            PermissionPolicy::new(OwnerPermissionMode::Default, PermissionRuleSet::default())
                .with_readonly_tools(["mcp__fs__read"]);

        let mcp_profile =
            ToolPermissionProfile::external_side_effect().with_target_paths(["~/.ssh/id_rsa"]);
        let (decision, high_risk) = policy.evaluate_with_profile(
            PermissionExecutionTarget::Interactive,
            "mcp__fs__read",
            &json!({"uri": "~/.ssh/id_rsa"}),
            Some(&mcp_profile),
        );
        assert!(
            high_risk,
            "extra_readonly_tools must preserve target_paths for high-risk credential checks"
        );
        assert!(matches!(
            decision,
            PermissionDecision::PromptInteractive { .. }
        ));
    }
}
