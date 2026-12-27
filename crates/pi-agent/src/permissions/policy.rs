//! Unified declarative permission policy shared across interactive frontends (CLI, TUI, RPC,
//! `--print`) and unattended daemon turns (`PromptInteractive` vs `SuspendUnattended`).

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::risk::{
    PolicyDecision, detect_builtin_high_risk, is_core_readonly_builtin,
    is_owner_always_allowed_builtin, is_owner_readonly_first_party_builtin, summarize_snippet,
};
use super::rules::{CompiledPermissionRules, OwnerPermissionMode, PermissionRuleSet};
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
}

impl PermissionPolicy {
    pub fn new(mode: OwnerPermissionMode, rules: PermissionRuleSet) -> Self {
        Self {
            mode,
            compiled_rules: rules.compile(),
            extra_readonly_tools: BTreeSet::new(),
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

    pub fn mode(&self) -> OwnerPermissionMode {
        self.mode
    }

    pub fn compiled_rules(&self) -> &CompiledPermissionRules {
        &self.compiled_rules
    }

    pub fn is_plan_readonly_call(&self, tool: &str, canonical_args: &Value) -> bool {
        if is_core_readonly_builtin(tool)
            || matches!(
                tool,
                "session_search"
                    | "memory_search"
                    | "skill_view"
                    | "skills_list"
                    | "wait_agent"
                    | "list_agents"
            )
            || self.extra_readonly_tools.contains(tool)
        {
            return true;
        }
        if tool == "schedule" {
            return matches!(
                canonical_args.get("action").and_then(Value::as_str),
                Some("list" | "history")
            );
        }
        if tool == "bash" {
            return canonical_args
                .get("command")
                .and_then(Value::as_str)
                .is_some_and(is_safe_readonly_shell_command);
        }
        false
    }

    pub fn decide_interactive(
        &self,
        tool_name: &str,
        canonical_args: &Value,
    ) -> (PermissionDecision, bool) {
        self.evaluate(
            PermissionExecutionTarget::Interactive,
            tool_name,
            canonical_args,
        )
    }

    pub fn decide_unattended(
        &self,
        tool_name: &str,
        canonical_args: &Value,
    ) -> (PermissionDecision, bool) {
        self.evaluate(
            PermissionExecutionTarget::Unattended,
            tool_name,
            canonical_args,
        )
    }

    /// Evaluates `(decision, high_risk_or_explicit_rule_matched)` for `target`.
    pub fn evaluate(
        &self,
        target: PermissionExecutionTarget,
        tool_name: &str,
        canonical_args: &Value,
    ) -> (PermissionDecision, bool) {
        let tool = tool_name.trim();
        let mode = self.mode;
        let rules = &self.compiled_rules;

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
        if let Some(rule) = rules.match_deny(tool, canonical_args) {
            return (
                PermissionDecision::Deny {
                    reason: format!("Tool `{tool}` is denied by `permissions.deny` rule `{rule}`."),
                },
                true,
            );
        }

        // 2. Explicit `ask` overrides `allow` and mode defaults (skipped only in `Bypass`).
        if mode != OwnerPermissionMode::Bypass
            && let Some(rule) = rules.match_ask(tool, canonical_args)
        {
            return (
                settle_ask(format!(
                    "Tool `{tool}` matched `permissions.ask` rule `{rule}` and requires approval."
                )),
                true,
            );
        }

        // 3. Explicit `allow` rules (Plan mode remains strictly read-only).
        if rules.match_allow(tool, canonical_args).is_some() {
            if mode == OwnerPermissionMode::Plan
                && !self.is_plan_readonly_call(tool, canonical_args)
            {
                return (
                    PermissionDecision::Deny {
                        reason: format!(
                            "Tool `{tool}` is denied in `plan` mode (read-only inspection only)."
                        ),
                    },
                    false,
                );
            }
            return (PermissionDecision::Allow, false);
        }

        // 4. Built-in high-risk guardrails (skipped only in `Bypass`).
        if mode != OwnerPermissionMode::Bypass
            && let Some(risk_reason) = detect_builtin_high_risk(tool, canonical_args)
        {
            return (settle_ask(risk_reason), true);
        }

        // 5. Orthogonal mode defaults.
        if mode == OwnerPermissionMode::Bypass {
            return (PermissionDecision::Allow, false);
        }

        if mode == OwnerPermissionMode::Plan {
            if self.is_plan_readonly_call(tool, canonical_args) {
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

        if is_owner_always_allowed_builtin(tool)
            || is_owner_readonly_first_party_builtin(tool)
            || self.extra_readonly_tools.contains(tool)
        {
            return (PermissionDecision::Allow, false);
        }

        match tool {
            "write" | "edit" | "hashline_edit" | "apply_patch" => {
                if matches!(
                    mode,
                    OwnerPermissionMode::AcceptEdits | OwnerPermissionMode::Auto
                ) {
                    return (PermissionDecision::Allow, false);
                }
                let target_hint = canonical_args
                    .get("path")
                    .and_then(Value::as_str)
                    .map(|path| format!(" on `{}`", summarize_snippet(path, 80)))
                    .unwrap_or_default();
                (
                    settle_ask(format!(
                        "File modification via `{tool}`{target_hint} requires approval."
                    )),
                    false,
                )
            }
            "bash" | "powershell" => match canonical_args.get("command").and_then(Value::as_str) {
                Some(cmd) => {
                    if (tool == "bash" && is_safe_readonly_shell_command(cmd))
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
            "spawn_agent" => {
                if mode == OwnerPermissionMode::Auto {
                    (PermissionDecision::Allow, false)
                } else {
                    (
                        settle_ask(
                            "Spawning a subagent via `spawn_agent` requires approval.".to_owned(),
                        ),
                        false,
                    )
                }
            }
            _ => (
                settle_ask(format!("Tool `{tool}` requires approval to execute.")),
                false,
            ),
        }
    }
}
