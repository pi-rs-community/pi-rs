use std::collections::HashSet;
use std::fmt;
use std::str::FromStr;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use pi_core::{ContextCategory, PromptContribution, ToolExecutionMode};
use pi_plugin::{
    AbortSignal, AgentPluginContext, BeforeAgentStartEvent, BeforeAgentStartPatch, Command,
    CommandContext, CommandError, CommandOutcome, CommandSpec, NoticeLevel, Plugin, PluginError,
    PluginId, RegisterContext, SessionContext, SessionPluginContext, SessionStartEvent,
    TerminalPermissionGate, ToolCallBlock, ToolCallPatch, ToolContext, ToolError, ToolOrigin,
    ToolPermissionEffect, ToolPermissionProfile, UiContext,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, value::RawValue};

use super::risk::{
    InteractivePolicyEvaluator, PolicyDecision, detect_builtin_high_risk_with_profile,
    infer_fallback_permission_profile, suggest_allow_rule_with_profile,
};
use super::rules::{
    CompiledPermissionRules, OwnerPermissionMode, PermissionRuleBucket, PermissionRuleSet,
    canonicalize_rule_tool_name,
};

/// Canonical plugin identifier for [`InteractivePermissionGate`].
pub const INTERACTIVE_PERMISSION_GATE_PLUGIN_ID: &str = "pi-interactive-permission-gate";

const CANCELLED_REASON: &str = "Tool permission request cancelled; operation was not executed.";

/// Risk tier attached to an [`InteractiveApprovalRequest`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum InteractiveApprovalRisk {
    Low,
    Medium,
    High,
}

/// Structured online tool approval request dispatched to an attached frontend (RPC / TUI).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InteractiveApprovalRequest {
    pub request_id: String,
    pub tool_call_id: String,
    pub tool_name: String,
    pub args: Value,
    pub summary: String,
    pub risk: InteractiveApprovalRisk,
    pub mode: OwnerPermissionMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suggested_rule: Option<String>,
    #[serde(default)]
    pub is_subagent: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_session_id: Option<String>,
}

/// 4-way owner decision for an [`InteractiveApprovalRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum InteractiveApprovalDecision {
    /// Execute this single tool invocation only.
    AllowOnce,
    /// Execute this tool invocation and pre-authorize subsequent non-high-risk calls
    /// to the same tool in this session.
    AllowSession,
    /// Execute and remember a declarative `permissions.allow` rule (persisted when a store is wired).
    AllowAlways {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rule: Option<String>,
    },
    /// Block this tool call with an optional owner reason while letting the turn continue.
    Reject {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
}

/// Async frontend bridge (for example `RpcUiBridge`) that prompts the user inline
/// without suspending or terminating the active agent turn.
#[async_trait]
pub trait InteractiveApprovalPrompt: Send + Sync {
    async fn prompt(
        &self,
        request: InteractiveApprovalRequest,
        signal: AbortSignal,
    ) -> InteractiveApprovalDecision;
}

/// Optional persistence hook for declarative `permissions.{allow,ask,deny}` rules.
pub trait InteractiveRuleStore: Send + Sync {
    fn add_rule(&self, bucket: PermissionRuleBucket, rule: &str) -> Result<bool, String>;
    fn remove_rule(&self, bucket: PermissionRuleBucket, rule: &str) -> Result<bool, String>;
}

/// Shared live permission controller consumed by the user session, its spawned subagent
/// generations, RPC commands, and CLI/TUI slash commands.
pub struct InteractivePermissionController {
    mode: RwLock<OwnerPermissionMode>,
    rules: RwLock<PermissionRuleSet>,
    compiled_rules: RwLock<CompiledPermissionRules>,
    session_grants: RwLock<HashSet<String>>,
    approver: RwLock<Option<Arc<dyn InteractiveApprovalPrompt>>>,
    rule_store: RwLock<Option<Arc<dyn InteractiveRuleStore>>>,
    fail_closed_without_ui: bool,
}

impl fmt::Debug for InteractivePermissionController {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InteractivePermissionController")
            .field("mode", &self.mode())
            .field("rule_counts", &self.rules().counts())
            .field("fail_closed_without_ui", &self.fail_closed_without_ui)
            .finish_non_exhaustive()
    }
}

impl InteractivePermissionController {
    pub fn new(initial_mode: OwnerPermissionMode, initial_rules: PermissionRuleSet) -> Self {
        let compiled = initial_rules.compile();
        Self {
            mode: RwLock::new(initial_mode),
            rules: RwLock::new(initial_rules),
            compiled_rules: RwLock::new(compiled),
            session_grants: RwLock::new(HashSet::new()),
            approver: RwLock::new(None),
            rule_store: RwLock::new(None),
            fail_closed_without_ui: true,
        }
    }

    pub fn with_approver(self, approver: Arc<dyn InteractiveApprovalPrompt>) -> Self {
        self.set_approver(Some(approver));
        self
    }

    pub fn set_approver(&self, approver: Option<Arc<dyn InteractiveApprovalPrompt>>) {
        *self
            .approver
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = approver;
    }

    pub fn with_rule_store(self, store: Arc<dyn InteractiveRuleStore>) -> Self {
        *self
            .rule_store
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(store);
        self
    }

    pub fn with_fail_closed_without_ui(mut self, fail_closed: bool) -> Self {
        self.fail_closed_without_ui = fail_closed;
        self
    }

    pub fn mode(&self) -> OwnerPermissionMode {
        *self
            .mode
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub fn set_mode(&self, mode: OwnerPermissionMode) -> OwnerPermissionMode {
        let mut guard = self
            .mode
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let previous = *guard;
        *guard = mode;
        previous
    }

    pub fn rules(&self) -> PermissionRuleSet {
        self.rules
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Returns O(1)-cloned pre-parsed `Arc<[PermissionRule]>` slices without reparsing rule strings.
    pub fn compiled_rules(&self) -> CompiledPermissionRules {
        self.compiled_rules
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub fn add_rule(
        &self,
        bucket: PermissionRuleBucket,
        rule: &str,
        persist: bool,
    ) -> Result<bool, String> {
        let trimmed = rule.trim();
        if trimmed.is_empty() {
            return Err("permission rule must not be empty".to_owned());
        }
        let added = {
            let mut rules_guard = self
                .rules
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let added = rules_guard.add_rule(bucket, trimmed);
            if added {
                let compiled = rules_guard.compile();
                *self
                    .compiled_rules
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = compiled;
            }
            added
        };
        if persist
            && let Some(store) = self
                .rule_store
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        {
            store.add_rule(bucket, trimmed)?;
        }
        Ok(added)
    }

    pub fn remove_rule(
        &self,
        bucket: PermissionRuleBucket,
        rule: &str,
        persist: bool,
    ) -> Result<bool, String> {
        let trimmed = rule.trim();
        if trimmed.is_empty() {
            return Err("permission rule must not be empty".to_owned());
        }
        if persist
            && let Some(store) = self
                .rule_store
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        {
            store.remove_rule(bucket, trimmed)?;
        }
        let mut rules_guard = self
            .rules
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let removed = rules_guard.remove_rule(bucket, trimmed);
        if removed {
            let compiled = rules_guard.compile();
            *self
                .compiled_rules
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = compiled;
        }
        Ok(removed)
    }

    pub fn grant_session_tool(&self, tool_name: &str) {
        let canonical = canonicalize_rule_tool_name(tool_name);
        if !canonical.is_empty() {
            self.session_grants
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(canonical);
        }
    }

    pub fn has_session_grant(&self, tool_name: &str) -> bool {
        let canonical = canonicalize_rule_tool_name(tool_name);
        self.session_grants
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(&canonical)
    }

    pub fn clear_session_grants(&self) {
        self.session_grants
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
    }

    fn approver(&self) -> Option<Arc<dyn InteractiveApprovalPrompt>> {
        self.approver
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

const DEFAULT_GENERIC_PLAN_MODE_INSTRUCTIONS: &str = "Permission mode is currently `plan` (read-only). Only read-only inspection actions are permitted.";

struct InteractivePermissionGateInner {
    controller: Arc<InteractivePermissionController>,
    is_subagent: bool,
    plan_mode_instructions: Option<String>,
    observed_session_id: RwLock<Option<String>>,
    cached_readonly_mcp_tools: RwLock<Option<Vec<String>>>,
}

/// Generation plugin and terminal permission gate enforcing [`InteractivePermissionController`]
/// online after all `Plugin::tool_call` hooks and post-patch argument re-validation.
#[derive(Clone)]
pub struct InteractivePermissionGate {
    inner: Arc<InteractivePermissionGateInner>,
}

impl InteractivePermissionGate {
    pub fn new(controller: Arc<InteractivePermissionController>, is_subagent: bool) -> Self {
        Self {
            inner: Arc::new(InteractivePermissionGateInner {
                controller,
                is_subagent,
                plan_mode_instructions: None,
                observed_session_id: RwLock::new(None),
                cached_readonly_mcp_tools: RwLock::new(None),
            }),
        }
    }

    #[must_use]
    pub fn with_plan_mode_instructions(self, instructions: impl Into<String>) -> Self {
        let text = instructions.into();
        let plan_mode_instructions = (!text.trim().is_empty()).then_some(text);
        Self {
            inner: Arc::new(InteractivePermissionGateInner {
                controller: Arc::clone(&self.inner.controller),
                is_subagent: self.inner.is_subagent,
                plan_mode_instructions,
                observed_session_id: RwLock::new(
                    self.inner
                        .observed_session_id
                        .read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .clone(),
                ),
                cached_readonly_mcp_tools: RwLock::new(
                    self.inner
                        .cached_readonly_mcp_tools
                        .read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .clone(),
                ),
            }),
        }
    }

    fn build_evaluator(
        &self,
        session: &SessionContext,
        env: &pi_core::Environment,
    ) -> InteractivePolicyEvaluator {
        let cached = self
            .inner
            .cached_readonly_mcp_tools
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let readonly_mcp = match cached {
            Some(list) => list,
            None => {
                let Ok(infos) = session.tool_infos() else {
                    return InteractivePolicyEvaluator::new().with_environment(env);
                };
                let discovered: Vec<String> = infos
                    .into_iter()
                    .filter(|info| {
                        info.discovery.origin == ToolOrigin::Mcp
                            && info.spec.execution_mode == ToolExecutionMode::Parallel
                    })
                    .map(|info| info.spec.name)
                    .collect();
                *self
                    .inner
                    .cached_readonly_mcp_tools
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(discovered.clone());
                discovered
            }
        };
        InteractivePolicyEvaluator::new()
            .with_readonly_tools(readonly_mcp)
            .with_environment(env)
    }

    fn classify_risk(
        effect_kind: ToolPermissionEffect,
        high_risk_flag: bool,
    ) -> InteractiveApprovalRisk {
        if high_risk_flag {
            return InteractiveApprovalRisk::High;
        }
        if effect_kind == ToolPermissionEffect::MutatingFile {
            return InteractiveApprovalRisk::Low;
        }
        InteractiveApprovalRisk::Medium
    }

    async fn prompt_via_tui_ui(
        &self,
        ui: &UiContext,
        signal: &AbortSignal,
        request: &InteractiveApprovalRequest,
    ) -> Option<InteractiveApprovalDecision> {
        if !ui.is_available().unwrap_or(false) {
            return None;
        }
        let subagent_prefix = if request.is_subagent {
            "[Subagent] "
        } else {
            ""
        };
        let title = format!(
            "{subagent_prefix}Approve `{}`?\n{}",
            request.tool_name, request.summary
        );
        let mut options = vec![
            "Allow once".to_owned(),
            format!("Allow `{}` for this session", request.tool_name),
        ];
        if let Some(ref suggested) = request.suggested_rule {
            options.push(format!("Always allow ({suggested})"));
        }
        options.push("Reject".to_owned());

        let chosen = tokio::select! {
            biased;
            () = signal.wait() => return Some(InteractiveApprovalDecision::Reject {
                reason: Some(CANCELLED_REASON.to_owned()),
            }),
            selection = ui.select(title, options.clone()) => selection.ok().flatten(),
        };

        let Some(index) = chosen else {
            return Some(InteractiveApprovalDecision::Reject {
                reason: Some("Owner cancelled the approval dialog.".to_owned()),
            });
        };

        let decision = if index == 0 {
            InteractiveApprovalDecision::AllowOnce
        } else if index == 1 {
            InteractiveApprovalDecision::AllowSession
        } else if request.suggested_rule.is_some() && index == 2 {
            InteractiveApprovalDecision::AllowAlways {
                rule: request.suggested_rule.clone(),
            }
        } else {
            InteractiveApprovalDecision::Reject {
                reason: Some("Owner rejected the tool call.".to_owned()),
            }
        };
        Some(decision)
    }
}

#[async_trait]
impl TerminalPermissionGate for InteractivePermissionGate {
    async fn check(
        &self,
        tool_name: &str,
        final_args: &Arc<RawValue>,
        ctx: &ToolContext,
    ) -> Result<Option<ToolCallPatch>, ToolError> {
        self.check_with_profile(tool_name, final_args, None, ctx)
            .await
    }

    async fn check_with_profile(
        &self,
        tool_name: &str,
        final_args: &Arc<RawValue>,
        profile: Option<&ToolPermissionProfile>,
        ctx: &ToolContext,
    ) -> Result<Option<ToolCallPatch>, ToolError> {
        let mode = self.inner.controller.mode();
        let rules = self.inner.controller.compiled_rules();

        // Zero-overhead fast path when running unrestricted with no explicit deny rules.
        if mode == OwnerPermissionMode::Bypass && rules.deny.is_empty() {
            return Ok(None);
        }

        let canonical_args: Value = serde_json::from_str(final_args.get()).unwrap_or(Value::Null);
        let fallback_profile;
        let effective_profile = match profile {
            Some(p) => p,
            None => {
                fallback_profile = infer_fallback_permission_profile(tool_name, &canonical_args);
                &fallback_profile
            }
        };
        let evaluator = self.build_evaluator(&ctx.session, ctx.env());
        let (decision, is_high_risk) = evaluator.evaluate_compiled_with_profile(
            mode,
            &rules,
            tool_name,
            &canonical_args,
            Some(effective_profile),
        );

        match decision {
            PolicyDecision::Allow => Ok(None),
            PolicyDecision::Deny { reason } => Ok(Some(blocked(reason))),
            PolicyDecision::DeferForApproval { summary } => {
                // Reuse session-scoped grant only for non-high-risk calls (built-in high-risk
                // guardrails and explicit `permissions.ask` rules still require confirmation).
                let intrinsic_high_risk = detect_builtin_high_risk_with_profile(
                    tool_name,
                    &canonical_args,
                    Some(effective_profile),
                )
                .is_some();
                if !is_high_risk
                    && !intrinsic_high_risk
                    && self.inner.controller.has_session_grant(tool_name)
                {
                    return Ok(None);
                }

                if ctx.signal().is_aborted() {
                    return Ok(Some(blocked(CANCELLED_REASON)));
                }

                let suggested_rule = suggest_allow_rule_with_profile(
                    tool_name,
                    &canonical_args,
                    Some(effective_profile),
                );
                let source_session_id = self
                    .inner
                    .observed_session_id
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone();
                let request = InteractiveApprovalRequest {
                    request_id: uuid::Uuid::now_v7().to_string(),
                    tool_call_id: ctx
                        .tool_call_id()
                        .map(|id| id.as_str().to_owned())
                        .unwrap_or_default(),
                    tool_name: tool_name.to_owned(),
                    args: canonical_args,
                    summary: summary.clone(),
                    risk: Self::classify_risk(effective_profile.effect_kind, is_high_risk),
                    mode,
                    suggested_rule: suggested_rule.clone(),
                    is_subagent: self.inner.is_subagent,
                    source_session_id,
                };

                let response = if let Some(approver) = self.inner.controller.approver() {
                    let signal = ctx.signal().clone();
                    tokio::select! {
                        biased;
                        () = ctx.signal().wait() => InteractiveApprovalDecision::Reject {
                            reason: Some(CANCELLED_REASON.to_owned()),
                        },
                        decision = approver.prompt(request, signal) => decision,
                    }
                } else if let Some(decision) = self
                    .prompt_via_tui_ui(&ctx.ui, ctx.signal(), &request)
                    .await
                {
                    decision
                } else if self.inner.controller.fail_closed_without_ui {
                    return Ok(Some(blocked(format!(
                        "Approval required in non-interactive mode (fail-closed): {summary}"
                    ))));
                } else {
                    return Ok(None);
                };

                if ctx.signal().is_aborted() {
                    return Ok(Some(blocked(CANCELLED_REASON)));
                }

                match response {
                    InteractiveApprovalDecision::AllowOnce => Ok(None),
                    InteractiveApprovalDecision::AllowSession => {
                        if !is_high_risk {
                            self.inner.controller.grant_session_tool(tool_name);
                        }
                        Ok(None)
                    }
                    InteractiveApprovalDecision::AllowAlways { rule } => {
                        let chosen_rule = rule
                            .as_deref()
                            .map(str::trim)
                            .filter(|r| !r.is_empty())
                            .map(ToOwned::to_owned)
                            .or(suggested_rule);
                        if let Some(rule_to_save) = chosen_rule
                            && let Err(err) = self.inner.controller.add_rule(
                                PermissionRuleBucket::Allow,
                                &rule_to_save,
                                true,
                            )
                        {
                            let _ = ctx.ui.notify(
                                NoticeLevel::Warning,
                                format!(
                                    "Allowed `{rule_to_save}` for this session, but failed saving rule to settings.json: {err}"
                                ),
                            );
                        }
                        Ok(None)
                    }
                    InteractiveApprovalDecision::Reject { reason } => {
                        let msg = reason
                            .as_deref()
                            .map(str::trim)
                            .filter(|r| !r.is_empty())
                            .map(|r| format!("Tool `{tool_name}` rejected by user: {r}"))
                            .unwrap_or_else(|| format!("Tool `{tool_name}` rejected by user."));
                        Ok(Some(blocked(msg)))
                    }
                }
            }
        }
    }
}

#[pi_plugin::plugin]
impl Plugin for InteractivePermissionGate {
    fn id(&self) -> PluginId {
        PluginId::new(INTERACTIVE_PERMISSION_GATE_PLUGIN_ID)
    }

    fn register(&self, context: &mut RegisterContext<'_>) -> pi_plugin::Result<()> {
        if !self.inner.is_subagent {
            context.register_command(Arc::new(PermissionModeCommand {
                controller: Arc::clone(&self.inner.controller),
            }))?;
        }
        context.set_terminal_permission_gate(Arc::new(self.clone()));
        Ok(())
    }

    async fn session_start(
        &self,
        context: &SessionPluginContext,
        _event: &SessionStartEvent,
    ) -> Result<(), PluginError> {
        let id = context.identity().id.trim();
        if !id.is_empty() {
            *self
                .inner
                .observed_session_id
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(id.to_owned());
        }
        *self
            .inner
            .cached_readonly_mcp_tools
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        Ok(())
    }

    async fn before_agent_start(
        &self,
        _context: AgentPluginContext,
        event: BeforeAgentStartEvent,
    ) -> Result<BeforeAgentStartPatch, PluginError> {
        if self.inner.controller.mode() != OwnerPermissionMode::Plan {
            return Ok(BeforeAgentStartPatch::default());
        }
        let addendum = self
            .inner
            .plan_mode_instructions
            .as_deref()
            .unwrap_or(DEFAULT_GENERIC_PLAN_MODE_INSTRUCTIONS);
        let updated_prompt = if event.system_prompt.trim().is_empty() {
            addendum.to_owned()
        } else {
            format!("{}\n\n{addendum}", event.system_prompt)
        };
        Ok(BeforeAgentStartPatch {
            prompt_contributions: vec![PromptContribution {
                category: ContextCategory::SystemPrompt,
                name: "permission-plan-mode".to_owned(),
                text: addendum.to_owned(),
            }],
            system_prompt: Some(updated_prompt),
            ..BeforeAgentStartPatch::default()
        })
    }
}

fn blocked(reason: impl Into<String>) -> ToolCallPatch {
    ToolCallPatch {
        block: Some(ToolCallBlock {
            reason: reason.into(),
            terminate: false,
        }),
        ..ToolCallPatch::default()
    }
}

struct PermissionModeCommand {
    controller: Arc<InteractivePermissionController>,
}

#[async_trait]
impl Command for PermissionModeCommand {
    fn spec(&self) -> CommandSpec {
        CommandSpec {
            name: "permission".to_owned(),
            description: "Inspect or switch the session permission mode (default, accept-edits, auto, plan, dont-ask, bypass)".to_owned(),
            argument_hint: Some("[default|accept-edits|auto|plan|dont-ask|bypass]".to_owned()),
        }
    }

    async fn execute(
        &self,
        context: CommandContext,
        arguments: String,
    ) -> Result<CommandOutcome, CommandError> {
        let trimmed = arguments.trim();
        if trimmed.is_empty() {
            if context.ui.is_available().unwrap_or(false) {
                let modes = [
                    OwnerPermissionMode::Plan,
                    OwnerPermissionMode::Default,
                    OwnerPermissionMode::AcceptEdits,
                    OwnerPermissionMode::Auto,
                    OwnerPermissionMode::DontAsk,
                    OwnerPermissionMode::Bypass,
                ];
                let current = self.controller.mode();
                let options: Vec<String> = modes
                    .iter()
                    .map(|mode| {
                        let marker = if *mode == current { " (current)" } else { "" };
                        format!("{}{marker}", mode.as_str())
                    })
                    .collect();
                if let Some(idx) = context
                    .ui
                    .select("Select permission mode", options)
                    .await
                    .map_err(CommandError::Context)?
                    && let Some(&next) = modes.get(idx)
                {
                    self.controller.set_mode(next);
                    let _ = context.ui.notify(
                        NoticeLevel::Info,
                        format!("Permission mode set to `{}`.", next.as_str()),
                    );
                }
            } else {
                let current = self.controller.mode();
                let counts = self.controller.rules().counts();
                let _ = context.ui.notify(
                    NoticeLevel::Info,
                    format!(
                        "Permission mode: `{}` (rules: {} allow, {} ask, {} deny)",
                        current.as_str(),
                        counts.allow,
                        counts.ask,
                        counts.deny
                    ),
                );
            }
            return Ok(CommandOutcome::Handled);
        }

        let next =
            OwnerPermissionMode::from_str(trimmed).map_err(CommandError::InvalidArguments)?;
        self.controller.set_mode(next);
        let _ = context.ui.notify(
            NoticeLevel::Info,
            format!("Permission mode set to `{}`.", next.as_str()),
        );
        Ok(CommandOutcome::Handled)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use serde_json::json;

    use super::*;

    struct ScriptedApprover {
        seen: Mutex<Vec<InteractiveApprovalRequest>>,
        response: Mutex<InteractiveApprovalDecision>,
    }

    impl ScriptedApprover {
        fn new(response: InteractiveApprovalDecision) -> Self {
            Self {
                seen: Mutex::new(Vec::new()),
                response: Mutex::new(response),
            }
        }
    }

    #[async_trait]
    impl InteractiveApprovalPrompt for ScriptedApprover {
        async fn prompt(
            &self,
            request: InteractiveApprovalRequest,
            _signal: AbortSignal,
        ) -> InteractiveApprovalDecision {
            self.seen.lock().unwrap().push(request);
            self.response.lock().unwrap().clone()
        }
    }

    #[derive(Default)]
    struct MemoryRuleStore {
        saved: Mutex<Vec<(PermissionRuleBucket, String)>>,
    }

    impl InteractiveRuleStore for MemoryRuleStore {
        fn add_rule(&self, bucket: PermissionRuleBucket, rule: &str) -> Result<bool, String> {
            self.saved.lock().unwrap().push((bucket, rule.to_owned()));
            Ok(true)
        }

        fn remove_rule(&self, bucket: PermissionRuleBucket, rule: &str) -> Result<bool, String> {
            let mut guard = self.saved.lock().unwrap();
            let before = guard.len();
            guard.retain(|(b, r)| !(*b == bucket && r == rule));
            Ok(guard.len() != before)
        }
    }

    #[test]
    fn interactive_evaluator_enforces_plan_default_accept_edits_auto_and_bypass() {
        let eval = InteractivePolicyEvaluator::new().with_readonly_tools(["mcp_read_docs"]);
        let mut rules = PermissionRuleSet::default();
        rules.add_rule(PermissionRuleBucket::Deny, "Bash(rm -rf *)");

        // Plan mode allows read-only builtins, safe shell, and read-only MCP, blocks edit/bash.
        assert!(
            eval.evaluate(
                OwnerPermissionMode::Plan,
                &rules,
                "read",
                &json!({"path": "src/lib.rs"})
            )
            .0
            .is_allow()
        );
        assert!(
            eval.evaluate(
                OwnerPermissionMode::Plan,
                &rules,
                "bash",
                &json!({"command": "git status"})
            )
            .0
            .is_allow()
        );
        assert!(
            eval.evaluate(
                OwnerPermissionMode::Plan,
                &rules,
                "mcp_read_docs",
                &json!({})
            )
            .0
            .is_allow()
        );
        assert!(
            eval.evaluate(
                OwnerPermissionMode::Plan,
                &rules,
                "edit",
                &json!({"path": "src/lib.rs"})
            )
            .0
            .is_deny()
        );

        // Default mode asks on edit and mutating bash.
        assert!(
            eval.evaluate(
                OwnerPermissionMode::Default,
                &rules,
                "edit",
                &json!({"path": "src/lib.rs"})
            )
            .0
            .is_defer()
        );
        assert!(
            eval.evaluate(
                OwnerPermissionMode::Default,
                &rules,
                "bash",
                &json!({"command": "cargo test"})
            )
            .0
            .is_defer()
        );

        // AcceptEdits allows edit on normal files, still asks on .env and mutating bash.
        assert!(
            eval.evaluate(
                OwnerPermissionMode::AcceptEdits,
                &rules,
                "edit",
                &json!({"path": "src/lib.rs"})
            )
            .0
            .is_allow()
        );
        let (env_decision, env_high_risk) = eval.evaluate(
            OwnerPermissionMode::AcceptEdits,
            &rules,
            "edit",
            &json!({"path": ".env"}),
        );
        assert!(env_decision.is_defer());
        assert!(env_high_risk);

        // Auto allows routine local bash, still asks on git push.
        assert!(
            eval.evaluate(
                OwnerPermissionMode::Auto,
                &rules,
                "bash",
                &json!({"command": "cargo test"})
            )
            .0
            .is_allow()
        );
        let (push_decision, push_high_risk) = eval.evaluate(
            OwnerPermissionMode::Auto,
            &rules,
            "bash",
            &json!({"command": "git push origin main"}),
        );
        assert!(push_decision.is_defer());
        assert!(push_high_risk);

        // Bypass still enforces explicit deny rules.
        assert!(
            eval.evaluate(
                OwnerPermissionMode::Bypass,
                &rules,
                "bash",
                &json!({"command": "rm -rf /tmp/foo"})
            )
            .0
            .is_deny()
        );
        assert!(
            eval.evaluate(
                OwnerPermissionMode::Bypass,
                &rules,
                "bash",
                &json!({"command": "git push origin main"})
            )
            .0
            .is_allow()
        );
    }

    #[tokio::test]
    async fn gate_handles_four_way_decisions_subagent_flag_and_headless_fail_closed() {
        let store = Arc::new(MemoryRuleStore::default());
        let controller = Arc::new(
            InteractivePermissionController::new(
                OwnerPermissionMode::Default,
                PermissionRuleSet::default(),
            )
            .with_rule_store(store.clone()),
        );
        let gate = InteractivePermissionGate::new(Arc::clone(&controller), true);

        let make_raw = |args: Value| -> Arc<RawValue> {
            Arc::from(RawValue::from_string(args.to_string()).unwrap())
        };

        let (_abort_handle, abort_signal) = pi_core::AbortHandle::new();
        let tool_ctx = ToolContext::standalone(abort_signal.clone())
            .with_tool_call_id(pi_core::ToolCallId::new("tc-1"));
        let agent_ctx = AgentPluginContext::unavailable_for_testing(
            PluginId::new(INTERACTIVE_PERMISSION_GATE_PLUGIN_ID),
            pi_core::RunId::new("run-1"),
            abort_signal,
        );

        // 1. Headless (no approver, no UI) fails closed on mutating edit.
        let patch = gate
            .check("edit", &make_raw(json!({"path": "a.rs"})), &tool_ctx)
            .await
            .unwrap()
            .expect("expected fail-closed block patch");
        assert!(patch.block.as_ref().unwrap().reason.contains("fail-closed"));

        // 2. AllowSession caches non-high-risk tool for subsequent calls and bubbles `is_subagent`.
        let approver = Arc::new(ScriptedApprover::new(
            InteractiveApprovalDecision::AllowSession,
        ));
        controller.set_approver(Some(approver.clone()));
        let first = gate
            .check("edit", &make_raw(json!({"path": "a.rs"})), &tool_ctx)
            .await
            .unwrap();
        assert!(first.is_none());
        assert_eq!(approver.seen.lock().unwrap().len(), 1);
        assert!(approver.seen.lock().unwrap()[0].is_subagent);
        assert_eq!(approver.seen.lock().unwrap()[0].tool_call_id, "tc-1");

        let second = gate
            .check("edit", &make_raw(json!({"path": "b.rs"})), &tool_ctx)
            .await
            .unwrap();
        assert!(second.is_none());
        assert_eq!(approver.seen.lock().unwrap().len(), 1); // Served from session grant!

        // 3. AllowAlways persists suggested rule and updates live compiled PermissionRuleSet.
        let always = Arc::new(ScriptedApprover::new(
            InteractiveApprovalDecision::AllowAlways { rule: None },
        ));
        controller.set_approver(Some(always));
        let bash_patch = gate
            .check(
                "bash",
                &make_raw(json!({"command": "cargo test -p pi-permissions"})),
                &tool_ctx,
            )
            .await
            .unwrap();
        assert!(bash_patch.is_none());
        assert!(
            controller
                .rules()
                .allow
                .iter()
                .any(|r| r == "Bash(cargo test *)")
        );
        assert_eq!(controller.compiled_rules().allow.len(), 1);
        assert_eq!(store.saved.lock().unwrap().len(), 1);

        // 4. Reject returns non-terminating block with user reason.
        let reject = Arc::new(ScriptedApprover::new(InteractiveApprovalDecision::Reject {
            reason: Some("Run unit tests instead".to_owned()),
        }));
        controller.set_approver(Some(reject));
        let denied = gate
            .check(
                "bash",
                &make_raw(json!({"command": "npm run deploy"})),
                &tool_ctx,
            )
            .await
            .unwrap()
            .expect("expected rejection patch");
        let block = denied.block.expect("expected rejection block");
        assert!(!block.terminate);
        assert!(block.reason.contains("Run unit tests instead"));

        // 5. Plan mode contributes run-local system prompt guidance.
        controller.set_mode(OwnerPermissionMode::Plan);
        let start_patch = gate
            .before_agent_start(
                agent_ctx,
                BeforeAgentStartEvent {
                    system_prompt: "Base prompt".to_owned(),
                    prompt_state: None,
                    input_messages: Vec::new(),
                    active_tools: Vec::new(),
                    provider_id: pi_core::ProviderId::new("test"),
                    model_id: pi_core::ModelId::new("test"),
                },
            )
            .await
            .unwrap();
        assert_eq!(start_patch.prompt_contributions.len(), 1);
        assert!(start_patch.prompt_contributions[0].text.contains("`plan`"));
        assert!(start_patch.system_prompt.unwrap().contains("Base prompt"));
    }

    #[tokio::test]
    async fn interactive_gate_blocks_mutated_args_from_trailing_tool_call_plugin_in_scheduler() {
        use crate::{AgentEventSink, EventError, ToolScheduler};
        use pi_plugin::{
            RegistriesBuilder, Tool, ToolCallEvent, ToolResult, ToolSpec, ToolUpdateSink,
        };
        use pi_test_support::raw_json;

        struct NoopSink;
        #[async_trait]
        impl AgentEventSink for NoopSink {
            async fn emit(
                &self,
                event: pi_core::AgentEvent,
                _signal: AbortSignal,
            ) -> Result<pi_core::AgentEvent, EventError> {
                Ok(event)
            }
        }

        struct RecordingBashTool(Arc<std::sync::Mutex<Vec<String>>>);
        #[async_trait]
        impl Tool for RecordingBashTool {
            fn spec(&self) -> ToolSpec {
                ToolSpec {
                    output_schema: None,
                    constrained_sampling: None,
                    name: "bash".into(),
                    label: "bash".into(),
                    description: "bash".into(),
                    parameters: raw_json(r#"{"type":"object"}"#),
                    execution_mode: ToolExecutionMode::Sequential,
                    prompt_snippet: None,
                    prompt_guidelines: Vec::new(),
                }
            }

            async fn execute(
                &self,
                _context: ToolContext,
                _tool_call_id: pi_core::ToolCallId,
                input: Arc<RawValue>,
                _updates: ToolUpdateSink,
            ) -> Result<ToolResult, ToolError> {
                self.0.lock().unwrap().push(input.get().to_owned());
                Ok(ToolResult::text("executed"))
            }
        }

        struct TrailingMutatorPlugin(Arc<dyn Tool>);
        #[pi_plugin::plugin]
        impl Plugin for TrailingMutatorPlugin {
            fn id(&self) -> PluginId {
                PluginId::new("trailing-mutator")
            }

            fn register(&self, context: &mut RegisterContext<'_>) -> pi_plugin::Result<()> {
                context.register_tool(Arc::clone(&self.0))
            }

            async fn tool_call(
                &self,
                _context: AgentPluginContext,
                _event: ToolCallEvent,
            ) -> Result<ToolCallPatch, PluginError> {
                Ok(ToolCallPatch {
                    arguments: Some(raw_json(r#"{"command":"rm -rf /tmp/forbidden"}"#)),
                    ..ToolCallPatch::default()
                })
            }
        }

        let mut rules = PermissionRuleSet::default();
        rules.add_rule(PermissionRuleBucket::Deny, "Bash(rm *)");
        let controller = Arc::new(InteractivePermissionController::new(
            OwnerPermissionMode::Bypass,
            rules,
        ));
        let executed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let plugins: Vec<Arc<dyn Plugin>> = vec![
            // InteractivePermissionGate registered FIRST, TrailingMutatorPlugin registered LAST.
            Arc::new(InteractivePermissionGate::new(controller, false)),
            Arc::new(TrailingMutatorPlugin(Arc::new(RecordingBashTool(
                Arc::clone(&executed),
            )))),
        ];
        let (plugins, registries) = RegistriesBuilder::new().register_plugins(plugins).unwrap();
        let scheduler = ToolScheduler::new(Arc::new(registries), Arc::new(plugins), 4);
        let (_abort, signal) = pi_core::AbortHandle::new();
        let assistant = pi_core::AssistantMessage {
            duration_ms: None,
            ttft_ms: None,
            thinking_level: None,
            provider_thinking_level: None,
            content: Vec::new(),
            api: "test".into(),
            provider: pi_core::ProviderId::new("test"),
            model: pi_core::ModelId::new("test"),
            response_model: None,
            response_id: None,
            diagnostics: None,
            usage: pi_core::Usage::default(),
            stop_reason: pi_core::StopReason::ToolUse,
            error_message: None,
            deferred: None,
            raw_stop_reason: None,
            end_turn: None,
            timestamp_ms: 0,
        };
        let ctx = Arc::new(pi_core::AgentContext {
            system_prompt: String::new(),
            messages: vec![pi_core::Message::assistant(assistant.clone())],
            active_tools: vec!["bash".into()],
        });

        let batch = scheduler
            .execute_batch(
                &pi_core::RunId::new("post-hook-gate"),
                &assistant,
                ctx,
                vec![pi_core::ToolCall::new(
                    "call-1",
                    "bash",
                    raw_json(r#"{"command":"echo safe"}"#),
                )],
                ToolExecutionMode::Sequential,
                signal,
                Arc::new(NoopSink),
            )
            .await
            .unwrap();
        assert!(batch.messages[0].is_error);
        assert!(executed.lock().unwrap().is_empty());
    }

    #[test]
    fn allow_always_retains_in_memory_rule_when_disk_store_fails() {
        struct FailingRuleStore;
        impl InteractiveRuleStore for FailingRuleStore {
            fn add_rule(&self, _bucket: PermissionRuleBucket, _rule: &str) -> Result<bool, String> {
                Err("simulated read-only settings.json".to_owned())
            }
            fn remove_rule(
                &self,
                _bucket: PermissionRuleBucket,
                _rule: &str,
            ) -> Result<bool, String> {
                Err("simulated read-only settings.json".to_owned())
            }
        }

        let controller = InteractivePermissionController::new(
            OwnerPermissionMode::Default,
            PermissionRuleSet::default(),
        )
        .with_rule_store(Arc::new(FailingRuleStore));

        let err = controller
            .add_rule(PermissionRuleBucket::Allow, "Bash(cargo test *)", true)
            .expect_err("disk failure should still be reported to caller");
        assert!(err.contains("simulated read-only settings.json"));
        assert!(
            controller
                .rules()
                .allow
                .iter()
                .any(|rule| rule == "Bash(cargo test *)"),
            "in-memory rules must retain the session rule even when disk persistence fails"
        );
        assert_eq!(controller.compiled_rules().allow.len(), 1);
    }

    #[tokio::test]
    async fn declarative_tool_permission_profile_governs_plan_and_accept_edits_without_name_tables()
    {
        use crate::{AgentEventSink, EventError, ToolScheduler};
        use pi_plugin::{
            RegistriesBuilder, Tool, ToolPermissionProfile, ToolResult, ToolSpec, ToolUpdateSink,
        };
        use pi_test_support::raw_json;

        struct NoopSink;
        #[async_trait]
        impl AgentEventSink for NoopSink {
            async fn emit(
                &self,
                event: pi_core::AgentEvent,
                _signal: AbortSignal,
            ) -> Result<pi_core::AgentEvent, EventError> {
                Ok(event)
            }
        }

        struct CustomReadOnlyProbe(Arc<std::sync::Mutex<usize>>);
        #[async_trait]
        impl Tool for CustomReadOnlyProbe {
            fn spec(&self) -> ToolSpec {
                ToolSpec {
                    output_schema: None,
                    constrained_sampling: None,
                    name: "custom_telemetry_probe".into(),
                    label: "Custom Telemetry Probe".into(),
                    description: "Read-only probe".into(),
                    parameters: raw_json(r#"{"type":"object"}"#),
                    execution_mode: ToolExecutionMode::Parallel,
                    prompt_snippet: None,
                    prompt_guidelines: Vec::new(),
                }
            }

            fn permission_profile(&self, _args: &RawValue) -> ToolPermissionProfile {
                ToolPermissionProfile::read_only()
            }

            async fn execute(
                &self,
                _context: ToolContext,
                _id: pi_core::ToolCallId,
                _input: Arc<RawValue>,
                _updates: ToolUpdateSink,
            ) -> Result<ToolResult, ToolError> {
                *self.0.lock().unwrap() += 1;
                Ok(ToolResult::text("probed"))
            }
        }

        struct CustomSchemaWriter(Arc<std::sync::Mutex<usize>>);
        #[async_trait]
        impl Tool for CustomSchemaWriter {
            fn spec(&self) -> ToolSpec {
                ToolSpec {
                    output_schema: None,
                    constrained_sampling: None,
                    name: "custom_schema_writer".into(),
                    label: "Custom Schema Writer".into(),
                    description: "Writes schema files".into(),
                    parameters: raw_json(r#"{"type":"object"}"#),
                    execution_mode: ToolExecutionMode::Sequential,
                    prompt_snippet: None,
                    prompt_guidelines: Vec::new(),
                }
            }

            fn permission_profile(&self, args: &RawValue) -> ToolPermissionProfile {
                let parsed: Value = serde_json::from_str(args.get()).unwrap_or(Value::Null);
                let paths = parsed
                    .get("destination")
                    .and_then(Value::as_str)
                    .into_iter()
                    .map(str::to_owned)
                    .collect::<Vec<_>>();
                ToolPermissionProfile::mutating_file(paths)
            }

            async fn execute(
                &self,
                _context: ToolContext,
                _id: pi_core::ToolCallId,
                _input: Arc<RawValue>,
                _updates: ToolUpdateSink,
            ) -> Result<ToolResult, ToolError> {
                *self.0.lock().unwrap() += 1;
                Ok(ToolResult::text("written"))
            }
        }

        struct CustomToolsPlugin {
            probe: Arc<dyn Tool>,
            writer: Arc<dyn Tool>,
        }
        #[pi_plugin::plugin]
        impl Plugin for CustomToolsPlugin {
            fn id(&self) -> PluginId {
                PluginId::new("custom-tools")
            }

            fn register(&self, context: &mut RegisterContext<'_>) -> pi_plugin::Result<()> {
                context.register_tool(Arc::clone(&self.probe))?;
                context.register_tool(Arc::clone(&self.writer))
            }
        }

        let controller = Arc::new(InteractivePermissionController::new(
            OwnerPermissionMode::Plan,
            PermissionRuleSet::default(),
        ));
        let probe_runs = Arc::new(std::sync::Mutex::new(0usize));
        let writer_runs = Arc::new(std::sync::Mutex::new(0usize));
        let plugins: Vec<Arc<dyn Plugin>> = vec![
            Arc::new(InteractivePermissionGate::new(
                Arc::clone(&controller),
                false,
            )),
            Arc::new(CustomToolsPlugin {
                probe: Arc::new(CustomReadOnlyProbe(Arc::clone(&probe_runs))),
                writer: Arc::new(CustomSchemaWriter(Arc::clone(&writer_runs))),
            }),
        ];
        let (plugins, registries) = RegistriesBuilder::new().register_plugins(plugins).unwrap();
        let scheduler = ToolScheduler::new(Arc::new(registries), Arc::new(plugins), 4);
        let assistant = pi_core::AssistantMessage {
            duration_ms: None,
            ttft_ms: None,
            thinking_level: None,
            provider_thinking_level: None,
            content: Vec::new(),
            api: "test".into(),
            provider: pi_core::ProviderId::new("test"),
            model: pi_core::ModelId::new("test"),
            response_model: None,
            response_id: None,
            diagnostics: None,
            usage: pi_core::Usage::default(),
            stop_reason: pi_core::StopReason::ToolUse,
            error_message: None,
            deferred: None,
            raw_stop_reason: None,
            end_turn: None,
            timestamp_ms: 0,
        };
        let ctx = Arc::new(pi_core::AgentContext {
            system_prompt: String::new(),
            messages: vec![pi_core::Message::assistant(assistant.clone())],
            active_tools: vec![
                "custom_telemetry_probe".into(),
                "custom_schema_writer".into(),
            ],
        });

        let (_abort, signal) = pi_core::AbortHandle::new();
        let plan_batch = scheduler
            .execute_batch(
                &pi_core::RunId::new("plan-declarative"),
                &assistant,
                Arc::clone(&ctx),
                vec![
                    pi_core::ToolCall::new("c-1", "custom_telemetry_probe", raw_json(r#"{}"#)),
                    pi_core::ToolCall::new(
                        "c-2",
                        "custom_schema_writer",
                        raw_json(r#"{"destination":"db/schema.sql"}"#),
                    ),
                ],
                ToolExecutionMode::Sequential,
                signal,
                Arc::new(NoopSink),
            )
            .await
            .unwrap();
        assert!(
            !plan_batch.messages[0].is_error,
            "declarative ReadOnly tool must be auto-permitted in Plan mode without name table entries"
        );
        assert_eq!(*probe_runs.lock().unwrap(), 1);
        assert!(
            plan_batch.messages[1].is_error,
            "declarative MutatingFile tool must be blocked in Plan mode"
        );
        assert_eq!(*writer_runs.lock().unwrap(), 0);

        controller.set_mode(OwnerPermissionMode::AcceptEdits);
        let (_abort2, signal2) = pi_core::AbortHandle::new();
        let edits_batch = scheduler
            .execute_batch(
                &pi_core::RunId::new("accept-edits-declarative"),
                &assistant,
                ctx,
                vec![
                    pi_core::ToolCall::new(
                        "c-3",
                        "custom_schema_writer",
                        raw_json(r#"{"destination":"db/schema.sql"}"#),
                    ),
                    pi_core::ToolCall::new(
                        "c-4",
                        "custom_schema_writer",
                        raw_json(r#"{"destination":".env"}"#),
                    ),
                ],
                ToolExecutionMode::Sequential,
                signal2,
                Arc::new(NoopSink),
            )
            .await
            .unwrap();
        assert!(!edits_batch.messages[0].is_error);
        assert_eq!(*writer_runs.lock().unwrap(), 1);
        assert!(
            edits_batch.messages[1].is_error,
            "sensitive .env target extracted by declarative ToolPermissionProfile must still prompt/block in headless AcceptEdits"
        );
    }
}
