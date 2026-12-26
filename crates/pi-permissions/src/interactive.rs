use std::collections::HashSet;
use std::fmt;
use std::str::FromStr;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use pi_core::{ContextCategory, PromptContribution, ToolExecutionMode};
use pi_plugin::{
    AbortSignal, AgentPluginContext, BeforeAgentStartEvent, BeforeAgentStartPatch, Command,
    CommandContext, CommandError, CommandOutcome, CommandSpec, NoticeLevel, Plugin, PluginError,
    PluginId, RegisterContext, SessionPluginContext, SessionStartEvent, ToolCallBlock,
    ToolCallEvent, ToolCallPatch, ToolOrigin,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::risk::{
    InteractivePolicyEvaluator, PolicyDecision, is_mutating_file_tool, suggest_allow_rule,
};
use crate::rules::{
    OwnerPermissionMode, PermissionRuleBucket, PermissionRuleSet, canonicalize_rule_tool_name,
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
        Self {
            mode: RwLock::new(initial_mode),
            rules: RwLock::new(initial_rules),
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
        if persist
            && let Some(store) = self
                .rule_store
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        {
            store.add_rule(bucket, trimmed)?;
        }
        let added = self
            .rules
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .add_rule(bucket, trimmed);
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
        let removed = self
            .rules
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove_rule(bucket, trimmed);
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

/// Generation plugin enforcing [`InteractivePermissionController`] online in `tool_call`
/// without suspending/restarting the turn.
pub struct InteractivePermissionGate {
    controller: Arc<InteractivePermissionController>,
    is_subagent: bool,
    observed_session_id: RwLock<Option<String>>,
    cached_readonly_mcp_tools: RwLock<Option<Vec<String>>>,
}

impl InteractivePermissionGate {
    pub fn new(controller: Arc<InteractivePermissionController>, is_subagent: bool) -> Self {
        Self {
            controller,
            is_subagent,
            observed_session_id: RwLock::new(None),
            cached_readonly_mcp_tools: RwLock::new(None),
        }
    }

    fn build_evaluator(&self, context: &AgentPluginContext) -> InteractivePolicyEvaluator {
        let cached = self
            .cached_readonly_mcp_tools
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let readonly_mcp = match cached {
            Some(list) => list,
            None => {
                let Ok(infos) = context.session.tool_infos() else {
                    return InteractivePolicyEvaluator::new();
                };
                let discovered: Vec<String> = infos
                    .into_iter()
                    .filter_map(|info| {
                        (info.discovery.origin == ToolOrigin::Mcp
                            && info.spec.execution_mode == ToolExecutionMode::Parallel)
                            .then_some(info.spec.name)
                    })
                    .collect();
                *self
                    .cached_readonly_mcp_tools
                    .write()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(discovered.clone());
                discovered
            }
        };
        InteractivePolicyEvaluator::new().with_readonly_tools(readonly_mcp)
    }

    fn classify_risk(tool_name: &str, high_risk_flag: bool) -> InteractiveApprovalRisk {
        if high_risk_flag {
            return InteractiveApprovalRisk::High;
        }
        if is_mutating_file_tool(tool_name) {
            return InteractiveApprovalRisk::Low;
        }
        InteractiveApprovalRisk::Medium
    }

    async fn prompt_via_tui_ui(
        &self,
        context: &AgentPluginContext,
        request: &InteractiveApprovalRequest,
    ) -> Option<InteractiveApprovalDecision> {
        if !context.ui.is_available().unwrap_or(false) {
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
            () = context.signal().wait() => return Some(InteractiveApprovalDecision::Reject {
                reason: Some(CANCELLED_REASON.to_owned()),
            }),
            selection = context.ui.select(title, options.clone()) => selection.ok().flatten(),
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

#[pi_plugin::plugin]
impl Plugin for InteractivePermissionGate {
    fn id(&self) -> PluginId {
        PluginId::new(INTERACTIVE_PERMISSION_GATE_PLUGIN_ID)
    }

    fn register(&self, context: &mut RegisterContext<'_>) -> pi_plugin::Result<()> {
        if !self.is_subagent {
            context.register_command(Arc::new(PermissionModeCommand {
                controller: Arc::clone(&self.controller),
            }))?;
        }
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
                .observed_session_id
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(id.to_owned());
        }
        *self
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
        if self.controller.mode() != OwnerPermissionMode::Plan {
            return Ok(BeforeAgentStartPatch::default());
        }
        let addendum = "Permission mode is currently `plan` (read-only). You may inspect files, search code, and run safe read-only commands, but you MUST NOT edit files or execute mutating shell commands. Present a clear, concrete plan for user review.";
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

    async fn tool_call(
        &self,
        context: AgentPluginContext,
        event: ToolCallEvent,
    ) -> Result<ToolCallPatch, PluginError> {
        let mode = self.controller.mode();
        let rules = self.controller.rules();

        // Zero-overhead fast path when running unrestricted with no explicit deny rules.
        if mode == OwnerPermissionMode::Bypass && rules.deny.is_empty() {
            return Ok(ToolCallPatch::default());
        }

        let tool_name = event.tool_call.name.clone();
        let canonical_args: Value =
            serde_json::from_str(event.validated_args.get()).unwrap_or(Value::Null);
        let evaluator = self.build_evaluator(&context);
        let (decision, is_high_risk) =
            evaluator.evaluate(mode, &rules, &tool_name, &canonical_args);

        match decision {
            PolicyDecision::Allow => Ok(ToolCallPatch::default()),
            PolicyDecision::Deny { reason } => Ok(blocked(reason)),
            PolicyDecision::DeferForApproval { summary } => {
                // Reuse session-scoped grant only for non-high-risk calls (built-in high-risk
                // guardrails and explicit `permissions.ask` rules still require confirmation).
                if !is_high_risk && self.controller.has_session_grant(&tool_name) {
                    return Ok(ToolCallPatch::default());
                }

                if context.signal().is_aborted() {
                    return Ok(blocked(CANCELLED_REASON));
                }

                let suggested_rule = suggest_allow_rule(&tool_name, &canonical_args);
                let source_session_id = self
                    .observed_session_id
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone();
                let request = InteractiveApprovalRequest {
                    request_id: uuid::Uuid::now_v7().to_string(),
                    tool_call_id: event.tool_call.id.as_str().to_owned(),
                    tool_name: tool_name.clone(),
                    args: canonical_args,
                    summary: summary.clone(),
                    risk: Self::classify_risk(&tool_name, is_high_risk),
                    mode,
                    suggested_rule: suggested_rule.clone(),
                    is_subagent: self.is_subagent,
                    source_session_id,
                };

                let response = if let Some(approver) = self.controller.approver() {
                    let signal = context.signal().clone();
                    tokio::select! {
                        biased;
                        () = context.signal().wait() => InteractiveApprovalDecision::Reject {
                            reason: Some(CANCELLED_REASON.to_owned()),
                        },
                        decision = approver.prompt(request, signal) => decision,
                    }
                } else if let Some(decision) = self.prompt_via_tui_ui(&context, &request).await {
                    decision
                } else if self.controller.fail_closed_without_ui {
                    return Ok(blocked(format!(
                        "Approval required in non-interactive mode (fail-closed): {summary}"
                    )));
                } else {
                    return Ok(ToolCallPatch::default());
                };

                if context.signal().is_aborted() {
                    return Ok(blocked(CANCELLED_REASON));
                }

                match response {
                    InteractiveApprovalDecision::AllowOnce => Ok(ToolCallPatch::default()),
                    InteractiveApprovalDecision::AllowSession => {
                        if !is_high_risk {
                            self.controller.grant_session_tool(&tool_name);
                        }
                        Ok(ToolCallPatch::default())
                    }
                    InteractiveApprovalDecision::AllowAlways { rule } => {
                        let chosen_rule = rule
                            .as_deref()
                            .map(str::trim)
                            .filter(|r| !r.is_empty())
                            .map(ToOwned::to_owned)
                            .or(suggested_rule);
                        if let Some(rule_to_save) = chosen_rule {
                            let _ = self.controller.add_rule(
                                PermissionRuleBucket::Allow,
                                &rule_to_save,
                                true,
                            );
                        }
                        Ok(ToolCallPatch::default())
                    }
                    InteractiveApprovalDecision::Reject { reason } => {
                        let msg = reason
                            .as_deref()
                            .map(str::trim)
                            .filter(|r| !r.is_empty())
                            .map(|r| format!("Tool `{tool_name}` rejected by user: {r}"))
                            .unwrap_or_else(|| format!("Tool `{tool_name}` rejected by user."));
                        Ok(blocked(msg))
                    }
                }
            }
        }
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

        let make_event = |tool: &str, args: Value| {
            let raw: Arc<serde_json::value::RawValue> =
                Arc::from(serde_json::value::RawValue::from_string(args.to_string()).unwrap());
            ToolCallEvent {
                assistant_message: pi_core::AssistantMessage {
                    duration_ms: None,
                    ttft_ms: None,
                    thinking_level: None,
                    provider_thinking_level: None,
                    content: Vec::new(),
                    api: "test".to_owned(),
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
                },
                tool_call: pi_core::ToolCall {
                    id: pi_core::ToolCallId::new("tc-1"),
                    name: tool.to_owned(),
                    namespace: None,
                    arguments: Arc::clone(&raw),
                    thought_signature: None,
                },
                validated_args: raw,
                context: Arc::new(pi_plugin::AgentContext {
                    system_prompt: String::new(),
                    messages: Vec::new(),
                    active_tools: Vec::new(),
                }),
                parent_tool_call_id: None,
            }
        };

        let (_abort_handle, abort_signal) = pi_core::AbortHandle::new();
        let ctx = AgentPluginContext::unavailable_for_testing(
            PluginId::new(INTERACTIVE_PERMISSION_GATE_PLUGIN_ID),
            pi_core::RunId::new("run-1"),
            abort_signal,
        );

        // 1. Headless (no approver, no UI) fails closed on mutating edit.
        let patch = gate
            .tool_call(ctx.clone(), make_event("edit", json!({"path": "a.rs"})))
            .await
            .unwrap();
        assert!(patch.block.is_some());
        assert!(patch.block.as_ref().unwrap().reason.contains("fail-closed"));

        // 2. AllowSession caches non-high-risk tool for subsequent calls and bubbles `is_subagent`.
        let approver = Arc::new(ScriptedApprover::new(
            InteractiveApprovalDecision::AllowSession,
        ));
        controller.set_approver(Some(approver.clone()));
        let first = gate
            .tool_call(ctx.clone(), make_event("edit", json!({"path": "a.rs"})))
            .await
            .unwrap();
        assert!(first.block.is_none());
        assert_eq!(approver.seen.lock().unwrap().len(), 1);
        assert!(approver.seen.lock().unwrap()[0].is_subagent);

        let second = gate
            .tool_call(ctx.clone(), make_event("edit", json!({"path": "b.rs"})))
            .await
            .unwrap();
        assert!(second.block.is_none());
        assert_eq!(approver.seen.lock().unwrap().len(), 1); // Served from session grant!

        // 3. AllowAlways persists suggested rule and updates live PermissionRuleSet.
        let always = Arc::new(ScriptedApprover::new(
            InteractiveApprovalDecision::AllowAlways { rule: None },
        ));
        controller.set_approver(Some(always));
        let bash_patch = gate
            .tool_call(
                ctx.clone(),
                make_event("bash", json!({"command": "cargo test -p pi-permissions"})),
            )
            .await
            .unwrap();
        assert!(bash_patch.block.is_none());
        assert!(
            controller
                .rules()
                .allow
                .iter()
                .any(|r| r == "Bash(cargo test *)")
        );
        assert_eq!(store.saved.lock().unwrap().len(), 1);

        // 4. Reject returns non-terminating block with user reason.
        let reject = Arc::new(ScriptedApprover::new(InteractiveApprovalDecision::Reject {
            reason: Some("Run unit tests instead".to_owned()),
        }));
        controller.set_approver(Some(reject));
        let denied = gate
            .tool_call(
                ctx.clone(),
                make_event("bash", json!({"command": "npm run deploy"})),
            )
            .await
            .unwrap();
        let block = denied.block.expect("expected rejection block");
        assert!(!block.terminate);
        assert!(block.reason.contains("Run unit tests instead"));

        // 5. Plan mode contributes run-local system prompt guidance.
        controller.set_mode(OwnerPermissionMode::Plan);
        let start_patch = gate
            .before_agent_start(
                ctx,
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
}
