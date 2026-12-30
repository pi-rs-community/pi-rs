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
            Cow::Owned(ToolPermissionProfile::read_only())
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
