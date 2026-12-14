use std::collections::BTreeSet;
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use pi_plugin::AgentPluginContext;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::home_guard::{
    ProtectedHomeTarget, is_mutating_file_tool, is_personal_notes_file_call,
    tool_mutates_background_protected, tool_mutates_daemon_instructions,
    tool_targets_instructions_md_stateless,
};
use super::rules::{
    OwnerPermissionMode, PermissionConfig, PermissionRuleSet, canonicalize_rule_tool_name,
    extract_file_paths, match_allow_rules, match_restrict_rules, normalize_path_for_match,
};
use super::shell_classifier::{
    basename_of, extract_git_subcommand, extract_shell_segments, is_safe_readonly_shell_command,
    loose_shell_words, matches_allowlisted_build_command, split_shell_outside_quotes,
    suggest_safe_bash_allow_rule, unwrap_command_program,
};
use crate::{AccessProfile, DaemonHomeMemory, SignalExecutionPolicy, SignalWorkspaceAccess};

/// Optional pluggable synchronous risk classifier invoked in [`OwnerPermissionMode::Auto`] for
/// direct Owner turns after explicit `deny`/`ask`/`allow` rules and built-in deterministic
/// high-risk guardrails.
///
/// Returning `Some(decision)` overrides the default mode fallback; returning `None` falls through
/// to the built-in `Auto` mode decision.
pub trait RiskClassifier: Send + Sync {
    fn classify(
        &self,
        profile: &AccessProfile,
        tool_name: &str,
        canonical_args: &Value,
    ) -> Option<PolicyDecision>;
}

/// Structured context passed to an [`AsyncRiskClassifier`] for ambiguous `Auto`-mode tool calls.
#[derive(Debug, Clone)]
pub struct RiskClassificationRequest {
    pub profile: AccessProfile,
    pub tool_name: String,
    pub canonical_args: Value,
    pub cwd: Option<PathBuf>,
    pub in_isolated_worktree: bool,
    pub workspace_name: Option<String>,
    pub current_user_intent: Option<String>,
}

/// Optional async context-aware risk classifier invoked by [`crate::ApprovalGatePlugin`] only
/// when [`UnattendedPolicy::evaluate_deterministic`] returns
/// [`DeterministicPolicyOutcome::NeedsAutoClassifier`].
///
/// Implementations MUST fail closed to [`PolicyDecision::DeferForApproval`] on timeout, provider
/// error, or malformed classifier output.
#[async_trait]
pub trait AsyncRiskClassifier: Send + Sync {
    async fn classify(
        &self,
        context: &AgentPluginContext,
        request: &RiskClassificationRequest,
    ) -> PolicyDecision;
}

/// Result of deterministic policy evaluation before optional async `Auto` classification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeterministicPolicyOutcome {
    Decided(PolicyDecision),
    NeedsAutoClassifier,
}

/// Outcome of [`UnattendedPolicy::evaluate`] for a candidate tool invocation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum PolicyDecision {
    /// Pre-authorized read-only, rule-allowed, or mode-approved action; execute without prompting.
    Allow,
    /// Requires owner approval; pause at 0 extra LLM turns when unattended.
    DeferForApproval { summary: String },
    /// Hard-denied (such as explicit `deny` rules, `Plan`/`DontAsk`, or background-wake schedule mutations); never escalates to Outbox.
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
}

/// Intersects a global [`OwnerPermissionMode`] with a signal rule's permission ceiling.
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

/// Orthogonal unattended permission evaluator combining:
/// 1. Background-wake anti-self-escalation clamps,
/// 2. Declarative `deny` > `ask` > `allow` [`PermissionRuleSet`] rules,
/// 3. Permanent built-in high-risk `ask` guardrails,
/// 4. Orthogonal [`OwnerPermissionMode`] defaults + optional pluggable [`RiskClassifier`].
#[derive(Clone, Default)]
pub struct UnattendedPolicy {
    config: PermissionConfig,
    extra_readonly_tools: BTreeSet<String>,
    risk_classifier: Option<Arc<dyn RiskClassifier>>,
    daemon_home: Option<DaemonHomeMemory>,
    cwd: Option<PathBuf>,
    signal_policy: Option<SignalExecutionPolicy>,
}

impl fmt::Debug for UnattendedPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UnattendedPolicy")
            .field("config", &self.config)
            .field("extra_readonly_tools", &self.extra_readonly_tools)
            .field("has_risk_classifier", &self.risk_classifier.is_some())
            .field("daemon_home", &self.daemon_home)
            .field("cwd", &self.cwd)
            .field("signal_policy", &self.signal_policy)
            .finish()
    }
}

impl UnattendedPolicy {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_permission_mode(mut self, mode: OwnerPermissionMode) -> Self {
        self.config.mode = mode;
        self
    }

    pub fn permission_mode(&self) -> OwnerPermissionMode {
        self.config.mode
    }

    pub fn with_rules(mut self, rules: PermissionRuleSet) -> Self {
        self.config.rules = rules;
        self
    }

    pub fn rules(&self) -> &PermissionRuleSet {
        &self.config.rules
    }

    pub fn with_permission_config(mut self, config: PermissionConfig) -> Self {
        self.config = config;
        self
    }

    pub fn permission_config(&self) -> &PermissionConfig {
        &self.config
    }

    /// Attaches an optional pluggable [`RiskClassifier`] (for example, a future LLM safety
    /// classifier) consulted during direct Owner [`OwnerPermissionMode::Auto`] evaluation.
    pub fn with_risk_classifier(mut self, classifier: Arc<dyn RiskClassifier>) -> Self {
        self.risk_classifier = Some(classifier);
        self
    }

    /// Registers additional host-verified read-only tools (such as read-only MCP tools).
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

    pub fn is_extra_readonly_tool(&self, tool_name: &str) -> bool {
        self.extra_readonly_tools.contains(tool_name)
    }

    /// Attaches [`DaemonHomeMemory`] so `instructions.md` constitutional protections and
    /// `PersonalNotes` (`index.md`, `notes/**`) write exemptions are enforced at policy evaluation time.
    pub fn with_daemon_home(mut self, home: DaemonHomeMemory) -> Self {
        self.daemon_home = Some(home);
        self
    }

    pub fn daemon_home(&self) -> Option<&DaemonHomeMemory> {
        self.daemon_home.as_ref()
    }

    /// Sets the live working directory used to resolve relative paths against [`Self::daemon_home`].
    pub fn with_cwd(mut self, cwd: impl Into<PathBuf>) -> Self {
        self.cwd = Some(cwd.into());
        self
    }

    /// Attaches a fail-closed [`SignalExecutionPolicy`] ceiling for signal-triggered wakes.
    pub fn with_signal_policy(mut self, policy: SignalExecutionPolicy) -> Self {
        self.signal_policy = Some(policy);
        self
    }

    /// Attaches or clears an optional [`SignalExecutionPolicy`].
    pub fn with_optional_signal_policy(mut self, policy: Option<SignalExecutionPolicy>) -> Self {
        self.signal_policy = policy;
        self
    }

    pub fn signal_policy(&self) -> Option<&SignalExecutionPolicy> {
        self.signal_policy.as_ref()
    }

    pub fn cwd(&self) -> Option<&PathBuf> {
        self.cwd.as_ref()
    }

    pub fn evaluate(
        &self,
        profile: &AccessProfile,
        tool_name: &str,
        canonical_args: &Value,
    ) -> PolicyDecision {
        match self.evaluate_deterministic(profile, tool_name, canonical_args) {
            DeterministicPolicyOutcome::Decided(decision) => decision,
            DeterministicPolicyOutcome::NeedsAutoClassifier => PolicyDecision::Allow,
        }
    }

    /// Evaluates all deterministic permission rules, background clamps, built-in high-risk
    /// guardrails, and fast-path allowlists. Returns
    /// [`DeterministicPolicyOutcome::NeedsAutoClassifier`] ONLY for direct-Owner `Auto`-mode
    /// mutating calls that require optional async semantic classification (non-readonly
    /// unallowlisted `bash`, or out-of-worktree file writes) when `auto_classifier.enabled` is true.
    pub fn evaluate_deterministic(
        &self,
        profile: &AccessProfile,
        tool_name: &str,
        canonical_args: &Value,
    ) -> DeterministicPolicyOutcome {
        use DeterministicPolicyOutcome::{Decided, NeedsAutoClassifier};

        let tool = tool_name.trim();
        match profile {
            AccessProfile::Owner {
                in_isolated_worktree,
                allowlisted_build_commands,
                is_background_wake,
            } => {
                let effective_bg = *is_background_wake || self.signal_policy.is_some();

                // Step 1: Background wakes never self-escalate standing schedules, and clamp Bypass -> Auto.
                if effective_bg && tool == "schedule" {
                    match canonical_args.get("action").and_then(Value::as_str) {
                        Some("follow_up" | "list" | "history") => {}
                        Some(action) => {
                            return Decided(PolicyDecision::Deny {
                                reason: format!(
                                    "Schedule action `{action}` is denied during background wakes (only `follow_up`, `list`, and `history` are permitted without direct human prompt)."
                                ),
                            });
                        }
                        None => {
                            return Decided(PolicyDecision::Deny {
                                reason: "Schedule invocation without a read-only or `follow_up` action is denied during background wakes.".to_owned(),
                            });
                        }
                    }
                }

                let effective_mode = match self.signal_policy {
                    Some(ref sig) => {
                        intersect_permission_mode(self.config.mode, sig.permission_mode)
                    }
                    None if *is_background_wake
                        && self.config.mode == OwnerPermissionMode::Bypass =>
                    {
                        OwnerPermissionMode::Auto
                    }
                    None => self.config.mode,
                };

                // Step 2: Top-tier constitutional guard protecting `instructions.md` (and on
                // background wakes `playbooks/**` and `signals.json`; plus `index.md`/`notes/**`
                // read-only on signal wakes) above user `allow` rules and `Bypass`.
                if let Some(ref home) = self.daemon_home {
                    let base_cwd = self.cwd.as_deref().unwrap_or_else(|| home.home_dir());
                    if effective_bg {
                        if let Some(target) = tool_mutates_background_protected(
                            home,
                            base_cwd,
                            tool,
                            canonical_args,
                            self.signal_policy.is_some(),
                        ) {
                            let reason = match target {
                                ProtectedHomeTarget::Instructions => format!(
                                    "Modifying protected daemon instructions `{}` is denied during background wakes.",
                                    home.instructions_path().display()
                                ),
                                ProtectedHomeTarget::Playbooks => format!(
                                    "Modifying protected daemon playbooks `{}` is denied during background wakes.",
                                    home.playbooks_dir().display()
                                ),
                                ProtectedHomeTarget::SignalsConfig => {
                                    "Modifying protected daemon signals configuration `signals.json` is denied during background wakes."
                                        .to_owned()
                                }
                                ProtectedHomeTarget::PersonalNotes => format!(
                                    "Tool `{tool}` cannot modify personal notes (`index.md`/`notes/**`) during signal wakes (read-only)."
                                ),
                            };
                            return Decided(PolicyDecision::Deny { reason });
                        }
                    } else if tool_mutates_daemon_instructions(home, base_cwd, tool, canonical_args)
                    {
                        if let Some(rule) = self.config.rules.match_deny(tool, canonical_args) {
                            return Decided(PolicyDecision::Deny {
                                reason: format!(
                                    "Tool `{tool}` is denied by `permissions.deny` rule `{rule}`."
                                ),
                            });
                        }
                        if effective_mode != OwnerPermissionMode::Bypass
                            && let Some(rule) = self.config.rules.match_ask(tool, canonical_args)
                        {
                            return Decided(finalize_ask(
                                effective_mode,
                                format!(
                                    "Tool `{tool}` matched `permissions.ask` rule `{rule}` and requires owner approval."
                                ),
                            ));
                        }
                        if effective_mode == OwnerPermissionMode::Bypass {
                            return Decided(PolicyDecision::Allow);
                        }
                        return Decided(finalize_ask(
                            effective_mode,
                            format!(
                                "Modifying protected daemon instructions `{}` requires explicit owner approval.",
                                home.instructions_path().display()
                            ),
                        ));
                    }
                }

                // Step 3: Explicit user `deny` rules override EVERYTHING (including Bypass and allow).
                if let Some(rule) = self.config.rules.match_deny(tool, canonical_args) {
                    return Decided(PolicyDecision::Deny {
                        reason: format!(
                            "Tool `{tool}` is denied by `permissions.deny` rule `{rule}`."
                        ),
                    });
                }

                // Step 3b: Signal rule extra `deny` / `ask` overlays and fail-closed non-worktree
                // write fence (prevents non-worktree file writes from ever being allowed or asked).
                if let Some(ref sig) = self.signal_policy {
                    if tool == "wiki_note_save" {
                        return Decided(PolicyDecision::Deny {
                            reason: "Tool `wiki_note_save` is denied during untrusted signal wakes (Wiki memory is strictly read-only)."
                                .to_owned(),
                        });
                    }
                    if let Some(rule) = match_restrict_rules(&sig.extra_deny, tool, canonical_args)
                    {
                        return Decided(PolicyDecision::Deny {
                            reason: format!(
                                "Tool `{tool}` is denied by signal rule `{}` `extraDeny` (`{rule}`).",
                                sig.rule_id
                            ),
                        });
                    }
                    if !*in_isolated_worktree && is_mutating_file_tool(tool) {
                        let target_hint = canonical_args
                            .get("path")
                            .and_then(Value::as_str)
                            .map(|path| format!(" on `{}`", summarize_snippet(path, 80)))
                            .unwrap_or_default();
                        return Decided(PolicyDecision::Deny {
                            reason: format!(
                                "File modification via `{tool}`{target_hint} outside an isolated worktree is denied during signal wakes."
                            ),
                        });
                    }
                    if let Some(rule) = match_restrict_rules(&sig.extra_ask, tool, canonical_args) {
                        return Decided(finalize_ask(
                            effective_mode,
                            format!(
                                "Tool `{tool}` matched signal rule `{}` `extraAsk` (`{rule}`) and requires owner approval.",
                                sig.rule_id
                            ),
                        ));
                    }
                }

                // Step 4: Explicit user `ask` rules override `allow` and mode defaults
                // (skipped only in Bypass on direct Owner turns; becomes Deny in Plan/DontAsk).
                if effective_mode != OwnerPermissionMode::Bypass
                    && let Some(rule) = self.config.rules.match_ask(tool, canonical_args)
                {
                    return Decided(finalize_ask(
                        effective_mode,
                        format!(
                            "Tool `{tool}` matched `permissions.ask` rule `{rule}` and requires owner approval."
                        ),
                    ));
                }

                // Step 4b: Personal-note exemption (`index.md`, `notes/**`) after user deny/ask
                // rules, keeping them strictly read-only in `Plan` mode and on signal wakes.
                if let Some(ref home) = self.daemon_home {
                    let base_cwd = self.cwd.as_deref().unwrap_or_else(|| home.home_dir());
                    if is_personal_notes_file_call(home, base_cwd, tool, canonical_args) {
                        if (effective_mode == OwnerPermissionMode::Plan
                            || self.signal_policy.is_some())
                            && is_mutating_file_tool(tool)
                        {
                            return Decided(PolicyDecision::Deny {
                                reason: if self.signal_policy.is_some() {
                                    format!(
                                        "Tool `{tool}` cannot modify personal notes (`index.md`/`notes/**`) during signal wakes (read-only)."
                                    )
                                } else {
                                    format!(
                                        "Tool `{tool}` is denied in `plan` mode (read-only inspection only)."
                                    )
                                },
                            });
                        }
                        return Decided(PolicyDecision::Allow);
                    }
                }

                // Step 5: Explicit user `allow` rules — skipped completely on signal wakes so
                // interactive DM `allow` rules can never bypass signal ceilings or worktree isolation.
                if self.signal_policy.is_none()
                    && self
                        .config
                        .rules
                        .match_allow(tool, canonical_args)
                        .is_some()
                {
                    if effective_mode == OwnerPermissionMode::Plan
                        && !self.is_plan_readonly_call(tool, canonical_args)
                    {
                        return Decided(PolicyDecision::Deny {
                            reason: format!(
                                "Tool `{tool}` is denied in `plan` mode (read-only inspection only)."
                            ),
                        });
                    }
                    return Decided(PolicyDecision::Allow);
                }

                // Step 6: Built-in high-risk guardrails (active in Auto, AcceptEdits, Default,
                // Plan, DontAsk; skipped only in direct-Owner Bypass).
                if effective_mode != OwnerPermissionMode::Bypass
                    && let Some(risk_reason) = detect_builtin_high_risk(tool, canonical_args)
                {
                    return Decided(finalize_ask(effective_mode, risk_reason));
                }

                // Step 6b: Explicit per-rule signal `allowReadOnly` rules (strictly after
                // constitutional guards, global/signal deny/ask, non-worktree write fence, and
                // Step 6 high-risk guardrails). Effective even under `Plan` mode.
                if let Some(ref sig) = self.signal_policy
                    && !sig.allow_read_only.is_empty()
                {
                    let canonical_tool = canonicalize_rule_tool_name(tool);
                    let normalized_tool =
                        canonical_tool.to_ascii_lowercase().replace(['_', '-'], "");
                    let step6b_forbidden = is_mutating_file_tool(&canonical_tool)
                        || matches!(
                            normalized_tool.as_str(),
                            "workspaceenter"
                                | "schedule"
                                | "outboxsend"
                                | "wikinotesave"
                                | "codemode"
                                | "spawnagent"
                                | "sendmessage"
                                | "followuptask"
                                | "checkpointsave"
                                | "interruptagent"
                                | "memory"
                                | "powershell"
                        );
                    if !step6b_forbidden
                        && match_allow_rules(&sig.allow_read_only, tool, canonical_args).is_some()
                    {
                        return Decided(PolicyDecision::Allow);
                    }
                }

                // Step 7: Orthogonal mode fallback (+ optional RiskClassifier in Auto).
                if effective_mode == OwnerPermissionMode::Bypass {
                    return Decided(PolicyDecision::Allow);
                }

                if let Some(ref sig) = self.signal_policy
                    && tool == "workspace_enter"
                {
                    return Decided(evaluate_signal_workspace_enter(
                        sig,
                        effective_mode,
                        canonical_args,
                    ));
                }

                if effective_mode == OwnerPermissionMode::Plan {
                    if self.is_plan_readonly_call(tool, canonical_args) {
                        return Decided(PolicyDecision::Allow);
                    }
                    return Decided(PolicyDecision::Deny {
                        reason: format!(
                            "Tool `{tool}` is denied in `plan` mode (read-only inspection only)."
                        ),
                    });
                }

                // Always-allowed read-only builtins, read-only first-party tools, and host-verified
                // read-only MCP tools (`readOnlyHint: true`).
                if is_owner_always_allowed_builtin(tool)
                    || is_owner_readonly_first_party_builtin(tool)
                    || self.extra_readonly_tools.contains(tool)
                {
                    return Decided(PolicyDecision::Allow);
                }

                let direct_owner_auto =
                    effective_mode == OwnerPermissionMode::Auto && !effective_bg;

                if tool == "wiki_note_save" {
                    return Decided(PolicyDecision::Allow);
                }

                match tool {
                    "schedule" => Decided(match canonical_args.get("action").and_then(Value::as_str) {
                        Some("follow_up" | "list" | "history") => PolicyDecision::Allow,
                        Some("create" | "pause" | "resume" | "remove" | "run_now") => {
                            PolicyDecision::Allow
                        }
                        Some(action) => finalize_ask(
                            effective_mode,
                            format!(
                                "Schedule action `{action}` modifies standing schedules and requires owner approval."
                            ),
                        ),
                        None => finalize_ask(
                            effective_mode,
                            "Schedule invocation without a read-only or `follow_up` action requires owner approval."
                                .to_owned(),
                        ),
                    }),
                    "write" | "edit" | "hashline_edit" | "apply_patch" => {
                        if self.signal_policy.is_some() && !*in_isolated_worktree {
                            let target_hint = canonical_args
                                .get("path")
                                .and_then(Value::as_str)
                                .map(|path| format!(" on `{}`", summarize_snippet(path, 80)))
                                .unwrap_or_default();
                            return Decided(PolicyDecision::Deny {
                                reason: format!(
                                    "File modification via `{tool}`{target_hint} outside an isolated worktree is denied during signal wakes."
                                ),
                            });
                        }
                        if effective_mode == OwnerPermissionMode::AcceptEdits || *in_isolated_worktree
                        {
                            return Decided(PolicyDecision::Allow);
                        }
                        if direct_owner_auto {
                            if let Some(decision) =
                                self.consult_risk_classifier(profile, tool, canonical_args)
                            {
                                return Decided(decision);
                            }
                            if self.config.auto_classifier.enabled {
                                return NeedsAutoClassifier;
                            }
                            return Decided(PolicyDecision::Allow);
                        }
                        let target_hint = canonical_args
                            .get("path")
                            .and_then(Value::as_str)
                            .map(|path| format!(" on `{}`", summarize_snippet(path, 80)))
                            .unwrap_or_default();
                        Decided(finalize_ask(
                            effective_mode,
                            format!(
                                "File modification via `{tool}`{target_hint} outside an isolated worktree requires `workspace_enter` or owner approval."
                            ),
                        ))
                    }
                    "bash" => match canonical_args.get("command").and_then(Value::as_str) {
                        Some(cmd) => {
                            if is_safe_readonly_shell_command(cmd)
                                || (*in_isolated_worktree
                                    && matches_allowlisted_build_command(
                                        cmd,
                                        allowlisted_build_commands,
                                    ))
                            {
                                Decided(PolicyDecision::Allow)
                            } else if direct_owner_auto {
                                if let Some(decision) =
                                    self.consult_risk_classifier(profile, tool, canonical_args)
                                {
                                    return Decided(decision);
                                }
                                if self.config.auto_classifier.enabled {
                                    return NeedsAutoClassifier;
                                }
                                Decided(PolicyDecision::Allow)
                            } else {
                                Decided(finalize_ask(
                                    effective_mode,
                                    format!(
                                        "Shell command `{}` requires owner approval.",
                                        summarize_snippet(cmd, 120)
                                    ),
                                ))
                            }
                        }
                        None => Decided(finalize_ask(
                            effective_mode,
                            "Shell invocation without a string `command` argument requires owner approval."
                                .to_owned(),
                        )),
                    },
                    "spawn_agent" => {
                        if direct_owner_auto {
                            if let Some(decision) =
                                self.consult_risk_classifier(profile, tool, canonical_args)
                            {
                                return Decided(decision);
                            }
                            return Decided(PolicyDecision::Allow);
                        }
                        Decided(finalize_ask(
                            effective_mode,
                            "Spawning a subagent via `spawn_agent` requires owner approval."
                                .to_owned(),
                        ))
                    }
                    _ => {
                        // External/mutating MCP tools, `codemode`, and unknown tools require
                        // explicit `allow` rules, `Bypass`, or approval (never widened by the
                        // cheap async `Auto` classifier; only an explicit sync `RiskClassifier`
                        // attached in tests/code can override).
                        if direct_owner_auto
                            && let Some(decision) =
                                self.consult_risk_classifier(profile, tool, canonical_args)
                        {
                            return Decided(decision);
                        }
                        Decided(finalize_ask(
                            effective_mode,
                            format!(
                                "Tool `{tool}` is not pre-authorized for unattended execution and requires owner approval."
                            ),
                        ))
                    }
                }
            }
        }
    }

    fn is_plan_readonly_call(&self, tool: &str, canonical_args: &Value) -> bool {
        if tool == "workspace_enter"
            && let Some(ref sig) = self.signal_policy
        {
            return evaluate_signal_workspace_enter(sig, OwnerPermissionMode::Plan, canonical_args)
                .is_allow();
        }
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

    fn consult_risk_classifier(
        &self,
        profile: &AccessProfile,
        tool_name: &str,
        canonical_args: &Value,
    ) -> Option<PolicyDecision> {
        self.risk_classifier
            .as_ref()
            .and_then(|classifier| classifier.classify(profile, tool_name, canonical_args))
    }
}

fn evaluate_signal_workspace_enter(
    sig: &SignalExecutionPolicy,
    effective_mode: OwnerPermissionMode,
    canonical_args: &Value,
) -> PolicyDecision {
    if sig.workspace_access == SignalWorkspaceAccess::None {
        return PolicyDecision::Deny {
            reason: format!(
                "`workspace_enter` is denied by signal rule `{}` (`workspaceAccess: none`).",
                sig.rule_id
            ),
        };
    }
    if let Some(ref allowed) = sig.allowed_workspace {
        let requested_ws = canonical_args
            .get("workspace")
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        if requested_ws != allowed.trim() {
            return PolicyDecision::Deny {
                reason: format!(
                    "`workspace_enter` for workspace `{requested_ws}` is denied by signal rule `{}` (restricted to `{allowed}`).",
                    sig.rule_id
                ),
            };
        }
    }
    let mode = canonical_args
        .get("mode")
        .and_then(Value::as_str)
        .map(str::trim);
    match mode {
        Some("read_only") => PolicyDecision::Allow,
        Some("isolated_worktree") => {
            if effective_mode == OwnerPermissionMode::Plan
                || sig.workspace_access != SignalWorkspaceAccess::IsolatedWorktree
            {
                PolicyDecision::Deny {
                    reason: format!(
                        "`workspace_enter` with mode `isolated_worktree` is denied by signal rule `{}` (effective mode `{effective_mode}`, workspaceAccess `{:?}`).",
                        sig.rule_id, sig.workspace_access
                    ),
                }
            } else {
                PolicyDecision::Allow
            }
        }
        _ => PolicyDecision::Deny {
            reason: format!(
                "`workspace_enter` requires mode `read_only` or `isolated_worktree` under signal rule `{}`.",
                sig.rule_id
            ),
        },
    }
}

fn finalize_ask(mode: OwnerPermissionMode, summary: String) -> PolicyDecision {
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

/// Suggests a narrow, safe `permissions.allow` rule for an approval card's "Remember Rule" button.
///
/// Returns `None` for any call matching built-in high-risk guardrails, compound/redirected shell
/// commands, or arbitrary shell/script interpreters (`sh`, `bash`, `python3`, `node`, `eval`, etc.)
/// so dangerous actions remain one-time approval only.
pub fn suggest_allow_rule(tool_name: &str, canonical_args: &Value) -> Option<String> {
    let tool = tool_name.trim();
    if tool.is_empty()
        || detect_builtin_high_risk(tool, canonical_args).is_some()
        || tool_targets_instructions_md_stateless(tool, canonical_args)
    {
        return None;
    }

    match tool {
        "bash" => {
            let cmd = canonical_args.get("command").and_then(Value::as_str)?;
            suggest_safe_bash_allow_rule(cmd)
        }
        "read" => Some("Read".to_owned()),
        "write" => Some("Write".to_owned()),
        "edit" => Some("Edit".to_owned()),
        "hashline_edit" => Some("HashlineEdit".to_owned()),
        "apply_patch" => Some("ApplyPatch".to_owned()),
        "spawn_agent" => {
            let agent = canonical_args
                .get("agent")
                .or_else(|| canonical_args.get("name"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty() && !s.contains(['(', ')', '*', '\n', '\r']));
            match agent {
                Some(agent) => Some(format!("SpawnAgent({agent})")),
                None => Some("SpawnAgent".to_owned()),
            }
        }
        "schedule" => {
            let action = canonical_args
                .get("action")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty() && !s.contains(['(', ')', '*', '\n', '\r']))?;
            Some(format!("Schedule({action})"))
        }
        other => (!other.contains(['(', ')', '\n', '\r'])).then(|| other.to_owned()),
    }
}

/// Detects permanent built-in high-risk actions that always prompt for approval (in `Default`,
/// `AcceptEdits`, and `Auto`) or deny (in `Plan` / `DontAsk`), unless explicitly pre-authorized by
/// `permissions.allow` or skipped in direct-Owner `Bypass`.
pub fn detect_builtin_high_risk(tool_name: &str, canonical_args: &Value) -> Option<String> {
    let tool = canonicalize_rule_tool_name(tool_name);
    match tool.as_str() {
        "read" => {
            for path in extract_file_paths(tool.as_str(), canonical_args) {
                if is_sensitive_credential_path(&path) {
                    return Some(format!(
                        "Accessing sensitive path `{}` via `{tool}` requires owner approval.",
                        summarize_snippet(&path, 80)
                    ));
                }
            }
            None
        }
        "write" | "edit" | "hashline_edit" | "apply_patch" => {
            for path in extract_file_paths(tool.as_str(), canonical_args) {
                if is_sensitive_credential_path(&path) {
                    return Some(format!(
                        "Accessing sensitive path `{}` via `{tool}` requires owner approval.",
                        summarize_snippet(&path, 80)
                    ));
                }
                if is_protected_daemon_config_path(&path) {
                    return Some(format!(
                        "Modifying protected Pi config `{}` via `{tool}` requires owner approval.",
                        summarize_snippet(&path, 80)
                    ));
                }
            }
            None
        }
        "bash" => {
            let cmd = canonical_args.get("command").and_then(Value::as_str)?;
            detect_high_risk_bash_command(cmd)
        }
        _ => None,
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

fn is_sensitive_credential_path(raw: &str) -> bool {
    let trimmed = raw.trim().trim_matches(['\'', '"']);
    if trimmed.is_empty() {
        return false;
    }
    let norm = normalize_path_for_match(trimmed);
    let lower = norm.to_ascii_lowercase();
    let base = basename_of(&lower);

    // Explicitly allow safe template/example env files.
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

fn is_protected_daemon_config_path(raw: &str) -> bool {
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

fn find_protected_daemon_config_mention(cmd: &str) -> Option<&'static str> {
    let lower = cmd.replace('\\', "/").to_ascii_lowercase();
    if !lower.contains(".pi") {
        return None;
    }
    PROTECTED_DAEMON_CONFIG_FILES
        .into_iter()
        .find(|&file| lower.contains(file))
}

fn is_core_readonly_builtin(tool: &str) -> bool {
    matches!(
        tool,
        "read"
            | "grep"
            | "find"
            | "ls"
            | "tool_search"
            | "outbox_send"
            | "channel_thread_context"
            | "mcp_resources"
    )
}

fn is_owner_always_allowed_builtin(tool: &str) -> bool {
    is_core_readonly_builtin(tool)
        || matches!(
            tool,
            "workspace_enter" | "checkpoint_save" | "session_search" | "memory_search" | "memory"
        )
}

fn is_owner_readonly_first_party_builtin(tool: &str) -> bool {
    matches!(
        tool,
        "skill_view" | "skills_list" | "wait_agent" | "list_agents" | "interrupt_agent"
    )
}

fn summarize_snippet(raw: &str, max_chars: usize) -> String {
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
