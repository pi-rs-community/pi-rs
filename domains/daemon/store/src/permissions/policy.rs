use std::collections::BTreeSet;
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
pub use pi_agent::permissions::risk::{
    DeterministicPolicyOutcome, PolicyDecision, intersect_permission_mode,
};
use pi_agent::permissions::risk::{
    detect_builtin_high_risk_with_profile, finalize_ask, pascal_case_rule_name,
    suggest_allow_rule_with_profile, summarize_snippet,
};
use pi_plugin::{AgentPluginContext, ToolPermissionProfile};
use serde_json::Value;

use super::home_guard::{
    ProtectedHomeTarget, is_mutating_file_tool, is_personal_notes_file_call,
    tool_mutates_background_protected, tool_mutates_daemon_instructions,
    tool_targets_instructions_md_stateless,
};
use super::rules::{
    OwnerPermissionMode, PermissionConfig, PermissionRuleSet, canonicalize_rule_tool_name,
    match_allow_rules_with_home, match_restrict_rules_with_home,
};
use super::shell_classifier::{is_safe_readonly_shell_command, matches_allowlisted_build_command};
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

        let user_home_owned =
            pi_core::path::user_home_dir().map(|p| p.to_string_lossy().into_owned());
        let user_home = user_home_owned.as_deref();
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
                        if let Some(rule) =
                            self.config
                                .rules
                                .match_deny_with_home(tool, canonical_args, user_home)
                        {
                            return Decided(PolicyDecision::Deny {
                                reason: format!(
                                    "Tool `{tool}` is denied by `permissions.deny` rule `{rule}`."
                                ),
                            });
                        }
                        if effective_mode != OwnerPermissionMode::Bypass
                            && let Some(rule) = self.config.rules.match_ask_with_home(
                                tool,
                                canonical_args,
                                user_home,
                            )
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
                if let Some(rule) =
                    self.config
                        .rules
                        .match_deny_with_home(tool, canonical_args, user_home)
                {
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
                    if let Some(rule) = match_restrict_rules_with_home(
                        &sig.extra_deny,
                        tool,
                        canonical_args,
                        user_home,
                    ) {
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
                    if let Some(rule) = match_restrict_rules_with_home(
                        &sig.extra_ask,
                        tool,
                        canonical_args,
                        user_home,
                    ) {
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
                    && let Some(rule) =
                        self.config
                            .rules
                            .match_ask_with_home(tool, canonical_args, user_home)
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
                        .match_allow_with_home(tool, canonical_args, user_home)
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
                        && match_allow_rules_with_home(
                            &sig.allow_read_only,
                            tool,
                            canonical_args,
                            user_home,
                        )
                        .is_some()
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
                if is_daemon_owner_always_allowed_builtin(tool)
                    || is_daemon_owner_readonly_first_party_builtin(tool)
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
        if is_daemon_core_readonly_builtin(tool)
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

fn is_daemon_core_readonly_builtin(tool: &str) -> bool {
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

fn is_daemon_owner_always_allowed_builtin(tool: &str) -> bool {
    is_daemon_core_readonly_builtin(tool)
        || matches!(
            tool,
            "workspace_enter" | "checkpoint_save" | "session_search" | "memory_search" | "memory"
        )
}

fn is_daemon_owner_readonly_first_party_builtin(tool: &str) -> bool {
    matches!(
        tool,
        "skill_view" | "skills_list" | "wait_agent" | "list_agents" | "interrupt_agent"
    )
}

pub(super) fn daemon_tool_permission_profile(
    tool_name: &str,
    canonical_args: &Value,
) -> ToolPermissionProfile {
    let canonical = canonicalize_rule_tool_name(tool_name);
    let paths = pi_agent::permissions::rules::extract_file_paths(&canonical, canonical_args);
    match canonical.as_str() {
        "read" | "grep" | "find" | "ls" => ToolPermissionProfile::read_only()
            .with_target_paths(paths)
            .with_rule_name(pascal_case_rule_name(&canonical)),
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
        "spawn_agent" => {
            let agent = canonical_args
                .get("agent")
                .or_else(|| canonical_args.get("name"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            ToolPermissionProfile::delegation(agent)
        }
        "schedule" => {
            let action = canonical_args
                .get("action")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let base = match action.as_deref() {
                Some("list" | "history") => ToolPermissionProfile::read_only(),
                _ => ToolPermissionProfile::external_side_effect(),
            };
            if let Some(act) = action {
                base.with_rule_name("Schedule")
                    .with_rule_specifier(Some(act))
            } else {
                base
            }
        }
        _ if is_daemon_core_readonly_builtin(&canonical)
            || is_daemon_owner_readonly_first_party_builtin(&canonical)
            || matches!(canonical.as_str(), "session_search" | "memory_search") =>
        {
            ToolPermissionProfile::read_only().with_target_paths(paths)
        }
        "workspace_enter" | "checkpoint_save" | "memory" | "wiki_note_save" => {
            ToolPermissionProfile::owner_preauthorized_state().with_target_paths(paths)
        }
        _ => ToolPermissionProfile::external_side_effect().with_target_paths(paths),
    }
}

/// Detects permanent built-in high-risk actions for daemon approval evaluation.
pub fn detect_builtin_high_risk(tool_name: &str, canonical_args: &Value) -> Option<String> {
    let profile = daemon_tool_permission_profile(tool_name, canonical_args);
    detect_builtin_high_risk_with_profile(tool_name, canonical_args, Some(&profile))
}

/// Suggests a narrow, safe `permissions.allow` rule for an approval card's "Remember Rule" button.
///
/// Returns `None` for any call matching built-in high-risk guardrails, daemon `instructions.md`
/// mutations, compound/redirected shell commands, or arbitrary shell/script interpreters.
pub fn suggest_allow_rule(tool_name: &str, canonical_args: &Value) -> Option<String> {
    if tool_targets_instructions_md_stateless(tool_name, canonical_args) {
        return None;
    }
    if canonicalize_rule_tool_name(tool_name) == "schedule"
        && canonical_args
            .get("action")
            .and_then(Value::as_str)
            .map(str::trim)
            .is_none_or(|s| s.is_empty() || s.contains(['(', ')', '*', '\n', '\r']))
    {
        return None;
    }
    let profile = daemon_tool_permission_profile(tool_name, canonical_args);
    suggest_allow_rule_with_profile(tool_name, canonical_args, Some(&profile))
}
