use std::fmt;
use std::sync::{Arc, RwLock};

use pi_channel_sdk::ThreadKey;
use pi_contract::{
    AbortSignal, AgentPluginContext, Plugin, PluginError, PluginId, SessionPluginContext,
    SessionStartEvent, ToolCallBlock, ToolCallEvent, ToolCallPatch, ToolCallSuspend,
};
use pi_core::SuspendReason;
use serde_json::Value;

use super::approval_types::{
    APPROVAL_GATE_PLUGIN_ID, InlineApprovalDecision, InlineApprovalRequest,
};
use super::policy::{
    AsyncRiskClassifier, DeterministicPolicyOutcome, PolicyDecision, RiskClassificationRequest,
    UnattendedPolicy,
};
use super::rules::{
    OwnerPermissionMode, PermissionConfig, canonical_args_hash_str, canonical_json_string,
};
use super::service::{ApprovalService, DeferApprovalParams};
use crate::outbox::clean_opt_string;
use crate::{
    AccessProfile, DaemonStore, DurableOutbox, OutboxTarget, RunOutboxContext,
    SignalExecutionPolicy,
};

type ClockFn = Arc<dyn Fn() -> i64 + Send + Sync>;

/// Unified [`Plugin`] enforcing [`UnattendedPolicy`], 0-token batch deferral,
/// live [`super::InlineApprover`] passthrough, and one-time [`super::ApprovalGrant`] verification.
pub struct ApprovalGatePlugin {
    service: ApprovalService,
    policy: UnattendedPolicy,
    shared_permission_mode: Option<Arc<RwLock<OwnerPermissionMode>>>,
    shared_permission_config: Option<Arc<RwLock<PermissionConfig>>>,
    access_profile: Arc<RwLock<AccessProfile>>,
    has_shared_access_profile: bool,
    signal_policy: Arc<RwLock<Option<SignalExecutionPolicy>>>,
    has_shared_signal_policy: bool,
    default_run_context: Option<RunOutboxContext>,
    default_target: OutboxTarget,
    default_workspace: Option<String>,
    session_id_override: Option<String>,
    observed_session_id: RwLock<Option<String>>,
    cached_readonly_mcp_tools: RwLock<Option<Vec<String>>>,
    clock: ClockFn,
    has_custom_clock: bool,
    async_risk_classifier: Option<Arc<dyn AsyncRiskClassifier>>,
}

impl Clone for ApprovalGatePlugin {
    fn clone(&self) -> Self {
        Self {
            service: self.service.clone(),
            policy: self.policy.clone(),
            shared_permission_mode: self.shared_permission_mode.clone(),
            shared_permission_config: self.shared_permission_config.clone(),
            access_profile: Arc::clone(&self.access_profile),
            has_shared_access_profile: self.has_shared_access_profile,
            signal_policy: Arc::clone(&self.signal_policy),
            has_shared_signal_policy: self.has_shared_signal_policy,
            default_run_context: self.default_run_context.clone(),
            default_target: self.default_target.clone(),
            default_workspace: self.default_workspace.clone(),
            session_id_override: self.session_id_override.clone(),
            observed_session_id: RwLock::new(None),
            cached_readonly_mcp_tools: RwLock::new(None),
            clock: Arc::clone(&self.clock),
            has_custom_clock: self.has_custom_clock,
            async_risk_classifier: self.async_risk_classifier.clone(),
        }
    }
}

impl fmt::Debug for ApprovalGatePlugin {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ApprovalGatePlugin")
            .field("service", &self.service)
            .field("policy", &self.policy)
            .field("default_target", &self.default_target)
            .field("default_workspace", &self.default_workspace)
            .field("session_id_override", &self.session_id_override)
            .finish_non_exhaustive()
    }
}

impl ApprovalGatePlugin {
    pub fn new(service: ApprovalService) -> Self {
        Self {
            service,
            policy: UnattendedPolicy::new(),
            shared_permission_mode: None,
            shared_permission_config: None,
            access_profile: Arc::new(RwLock::new(AccessProfile::owner())),
            has_shared_access_profile: false,
            signal_policy: Arc::new(RwLock::new(None)),
            has_shared_signal_policy: false,
            default_run_context: None,
            default_target: OutboxTarget::DefaultOwner,
            default_workspace: None,
            session_id_override: None,
            observed_session_id: RwLock::new(None),
            cached_readonly_mcp_tools: RwLock::new(None),
            clock: Arc::new(pi_core::time::unix_timestamp_ms),
            has_custom_clock: false,
            async_risk_classifier: None,
        }
    }

    pub fn from_store_and_outbox(store: DaemonStore, outbox: DurableOutbox) -> Self {
        Self::new(ApprovalService::new(store, outbox))
    }

    pub fn service(&self) -> &ApprovalService {
        &self.service
    }

    pub fn policy(&self) -> &UnattendedPolicy {
        &self.policy
    }

    pub fn with_policy(mut self, policy: UnattendedPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// Attaches a live shared [`OwnerPermissionMode`] handle so `pi daemon reload` can switch
    /// permission tiers without recreating already-loaded sessions.
    pub fn with_shared_permission_mode(mut self, mode: Arc<RwLock<OwnerPermissionMode>>) -> Self {
        self.shared_permission_mode = Some(mode);
        self
    }

    /// Attaches a live shared [`PermissionConfig`] (mode + declarative `deny`/`ask`/`allow`
    /// rules) so `pi daemon reload` and remembered Feishu approval rules take effect immediately
    /// across already-loaded sessions.
    pub fn with_shared_permission_config(mut self, config: Arc<RwLock<PermissionConfig>>) -> Self {
        self.shared_permission_config = Some(config);
        self
    }

    pub fn with_access_profile(mut self, profile: AccessProfile) -> Self {
        self.access_profile = Arc::new(RwLock::new(profile));
        self.has_shared_access_profile = false;
        self
    }

    pub fn with_shared_access_profile(mut self, profile: Arc<RwLock<AccessProfile>>) -> Self {
        self.access_profile = profile;
        self.has_shared_access_profile = true;
        self
    }

    pub fn with_signal_policy(mut self, policy: SignalExecutionPolicy) -> Self {
        self.signal_policy = Arc::new(RwLock::new(Some(policy)));
        self.has_shared_signal_policy = false;
        self
    }

    pub fn with_shared_signal_policy(
        mut self,
        policy: Arc<RwLock<Option<SignalExecutionPolicy>>>,
    ) -> Self {
        self.signal_policy = policy;
        self.has_shared_signal_policy = true;
        self
    }

    pub fn with_run_context(mut self, run_context: RunOutboxContext) -> Self {
        if !self.has_shared_access_profile {
            self.access_profile = Arc::new(RwLock::new(run_context.access_profile().clone()));
        }
        self.default_target = run_context.target().clone();
        if self.default_workspace.is_none() {
            self.default_workspace = run_context.workspace().map(str::to_owned);
        }
        self.default_run_context = Some(run_context);
        self
    }

    pub fn with_target(mut self, target: OutboxTarget) -> Self {
        self.default_target = target;
        self
    }

    pub fn with_thread(mut self, thread: ThreadKey) -> Self {
        self.default_target = OutboxTarget::thread(thread);
        self
    }

    pub fn with_workspace(mut self, workspace: impl Into<String>) -> Self {
        self.default_workspace = Some(workspace.into());
        self
    }

    pub fn with_session_id(mut self, session_id: impl Into<String>) -> Self {
        self.session_id_override = Some(session_id.into());
        self
    }

    pub fn with_clock<F>(mut self, clock: F) -> Self
    where
        F: Fn() -> i64 + Send + Sync + 'static,
    {
        self.clock = Arc::new(clock);
        self.has_custom_clock = true;
        self
    }

    /// Attaches an optional async context-aware [`AsyncRiskClassifier`] consulted ONLY when
    /// `UnattendedPolicy::evaluate_deterministic` returns
    /// `DeterministicPolicyOutcome::NeedsAutoClassifier`.
    pub fn with_async_risk_classifier(mut self, classifier: Arc<dyn AsyncRiskClassifier>) -> Self {
        self.async_risk_classifier = Some(classifier);
        self
    }

    fn resolve_session_id(&self, context: &AgentPluginContext) -> String {
        if let Some(ref explicit) = self.session_id_override
            && !explicit.trim().is_empty()
        {
            return explicit.trim().to_owned();
        }
        if let Ok(id) = context.session.id()
            && !id.trim().is_empty()
        {
            return id;
        }
        if let Some(observed) = self
            .observed_session_id
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            && !observed.trim().is_empty()
        {
            return observed;
        }
        "standalone".to_owned()
    }

    fn resolve_run_context<'a>(
        &'a self,
        context: &'a AgentPluginContext,
    ) -> Option<&'a RunOutboxContext> {
        context
            .env()
            .get::<RunOutboxContext>()
            .or(self.default_run_context.as_ref())
    }

    fn resolve_access_profile(
        &self,
        context: &AgentPluginContext,
        run_ctx: Option<&RunOutboxContext>,
    ) -> AccessProfile {
        let env_profile = context.env().get::<AccessProfile>();
        let plugin_profile = self
            .access_profile
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();

        let any_background_wake = run_ctx
            .is_some_and(|ctx| ctx.access_profile().is_background_wake())
            || env_profile.is_some_and(AccessProfile::is_background_wake)
            || plugin_profile.is_background_wake();

        let resolved = if let Some(profile) = env_profile {
            profile.clone()
        } else if self.has_shared_access_profile {
            plugin_profile
        } else if let Some(ctx) = run_ctx {
            ctx.access_profile().clone()
        } else {
            plugin_profile
        };
        resolved.with_background_wake(any_background_wake)
    }

    fn resolve_signal_policy(&self, context: &AgentPluginContext) -> Option<SignalExecutionPolicy> {
        if let Some(policy) = context.env().get::<SignalExecutionPolicy>() {
            return Some(policy.clone());
        }
        self.signal_policy
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .or_else(|| self.policy.signal_policy().cloned())
    }

    fn effective_policy(&self, context: &AgentPluginContext) -> UnattendedPolicy {
        let mut policy = self.policy.clone();
        if let Some(ref shared_config) = self.shared_permission_config {
            let shared = shared_config
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            let mut merged_rules = shared.rules;
            for rule in &policy.rules().deny {
                if !merged_rules.deny.contains(rule) {
                    merged_rules.deny.push(rule.clone());
                }
            }
            for rule in &policy.rules().ask {
                if !merged_rules.ask.contains(rule) {
                    merged_rules.ask.push(rule.clone());
                }
            }
            for rule in &policy.rules().allow {
                if !merged_rules.allow.contains(rule) {
                    merged_rules.allow.push(rule.clone());
                }
            }
            policy = policy.with_permission_config(
                PermissionConfig::new(shared.mode, merged_rules)
                    .with_auto_classifier(shared.auto_classifier),
            );
        } else if let Some(ref shared_mode) = self.shared_permission_mode {
            let mode = *shared_mode
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            policy = policy.with_permission_mode(mode);
        }
        if let Some(sig) = self.resolve_signal_policy(context) {
            policy = policy.with_signal_policy(sig);
        }
        if let Some(active_cwd) = self
            .resolve_run_context(context)
            .and_then(RunOutboxContext::active_cwd)
        {
            policy = policy.with_cwd(active_cwd);
        }
        let cached_readonly = self
            .cached_readonly_mcp_tools
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let discovered_readonly_mcp = match cached_readonly {
            Some(cached) => cached,
            None => {
                let Ok(infos) = context.session.tool_infos() else {
                    return policy;
                };
                let discovered: Vec<String> = infos
                    .into_iter()
                    .filter_map(|info| {
                        (info.discovery.origin == pi_contract::ToolOrigin::Mcp
                            && info.spec.execution_mode == pi_core::ToolExecutionMode::Parallel)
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
        policy.with_readonly_tools(discovered_readonly_mcp)
    }

    fn resolve_now_ms(&self, run_ctx: Option<&RunOutboxContext>) -> i64 {
        if self.has_custom_clock {
            return (self.clock)();
        }
        run_ctx.map_or_else(|| (self.clock)(), RunOutboxContext::now_ms_or_wall_clock)
    }

    #[allow(clippy::too_many_arguments)]
    async fn evaluate_tool_decision(
        &self,
        context: &AgentPluginContext,
        policy: &UnattendedPolicy,
        profile: &AccessProfile,
        session_id: &str,
        tool_name: &str,
        parsed_args: &Value,
        workspace: Option<&str>,
        now_ms: i64,
    ) -> Result<PolicyDecision, PluginError> {
        match policy.evaluate_deterministic(profile, tool_name, parsed_args) {
            DeterministicPolicyOutcome::Decided(decision) => Ok(decision),
            DeterministicPolicyOutcome::NeedsAutoClassifier => {
                let Some(ref classifier) = self.async_risk_classifier else {
                    return Ok(PolicyDecision::Allow);
                };

                // If the owner already granted an explicit one-time or session-wide ApprovalGrant
                // for this exact invocation, skip re-calling the LLM classifier on the resumed run
                // and let the standard `DeferForApproval` grant path consume/verify it cleanly.
                let canonical_json = canonical_json_string(parsed_args);
                let args_hash = canonical_args_hash_str(&canonical_json);
                let available_grants = self
                    .service
                    .count_available_grants(session_id, tool_name, &args_hash, now_ms)
                    .map_err(|err| PluginError::Failure(err.to_string()))?;
                if available_grants > 0 {
                    return Ok(PolicyDecision::DeferForApproval {
                        summary: format!(
                            "Auto-mode classifier bypassed for pre-approved `{tool_name}` grant."
                        ),
                    });
                }

                let in_isolated_worktree = matches!(
                    profile,
                    AccessProfile::Owner {
                        in_isolated_worktree: true,
                        ..
                    }
                );
                let request = RiskClassificationRequest {
                    profile: profile.clone(),
                    tool_name: tool_name.to_owned(),
                    canonical_args: parsed_args.clone(),
                    cwd: policy.cwd().cloned(),
                    in_isolated_worktree,
                    workspace_name: workspace.map(str::to_owned),
                    current_user_intent: None,
                };
                Ok(classifier.classify(context, &request).await)
            }
        }
    }

    async fn resolve_inline_decision(
        &self,
        request: InlineApprovalRequest,
        signal: AbortSignal,
    ) -> Option<InlineApprovalDecision> {
        let approver = self.service.inline_approver(&request.session_id)?;
        Some(approver.prompt_approval(request, signal).await)
    }
}

#[pi_contract::plugin]
impl Plugin for ApprovalGatePlugin {
    fn id(&self) -> PluginId {
        PluginId::new(APPROVAL_GATE_PLUGIN_ID)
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

    async fn tool_call(
        &self,
        context: AgentPluginContext,
        event: ToolCallEvent,
    ) -> Result<ToolCallPatch, PluginError> {
        let session_id = self.resolve_session_id(&context);
        let run_ctx = self.resolve_run_context(&context);
        let profile = self.resolve_access_profile(&context, run_ctx);
        let now_ms = self.resolve_now_ms(run_ctx);
        let workspace = run_ctx
            .and_then(RunOutboxContext::workspace)
            .or(self.default_workspace.as_deref())
            .map(str::to_owned);

        let parsed_args: Value = match serde_json::from_str(event.validated_args.get()) {
            Ok(val) => val,
            Err(error) => {
                return Ok(ToolCallPatch {
                    arguments: None,
                    block: Some(ToolCallBlock {
                        reason: format!(
                            "Blocked `{}` due to unparseable JSON arguments: {error}",
                            event.tool_call.name
                        ),
                        terminate: false,
                    }),
                    ..ToolCallPatch::default()
                });
            }
        };

        let policy = self.effective_policy(&context);
        let decision = self
            .evaluate_tool_decision(
                &context,
                &policy,
                &profile,
                &session_id,
                &event.tool_call.name,
                &parsed_args,
                workspace.as_deref(),
                now_ms,
            )
            .await?;
        match decision {
            PolicyDecision::Allow => Ok(ToolCallPatch::default()),
            PolicyDecision::Deny { reason } => Ok(ToolCallPatch {
                arguments: None,
                block: Some(ToolCallBlock {
                    reason,
                    terminate: false,
                }),
                ..ToolCallPatch::default()
            }),
            PolicyDecision::DeferForApproval { summary } => {
                let canonical_json = canonical_json_string(&parsed_args);
                let args_hash = canonical_args_hash_str(&canonical_json);

                // 1. Verify and atomically consume a one-time ApprovalGrant bound to
                //    (session_id, tool_name, canonical_args_hash).
                if let Some(_grant) = self
                    .service
                    .consume_matching_grant(&session_id, &event.tool_call.name, &args_hash, now_ms)
                    .map_err(|err| PluginError::Failure(err.to_string()))?
                {
                    return Ok(ToolCallPatch::default());
                }

                // 2. Consult online InlineApprover (`pi attach`) if attached to `session_id`.
                if let Some(decision) = self
                    .resolve_inline_decision(
                        InlineApprovalRequest {
                            session_id: session_id.clone(),
                            run_id: context.run_id().as_str().to_owned(),
                            tool_call_id: event.tool_call.id.as_str().to_owned(),
                            tool_name: event.tool_call.name.clone(),
                            canonical_args_json: canonical_json.clone(),
                            canonical_args_hash: args_hash.clone(),
                            summary: summary.clone(),
                            workspace,
                        },
                        context.signal().clone(),
                    )
                    .await
                {
                    match decision {
                        InlineApprovalDecision::Approve => {
                            return Ok(ToolCallPatch::default());
                        }
                        InlineApprovalDecision::Reject { reason } => {
                            let msg = match clean_opt_string(reason) {
                                Some(note) => format!(
                                    "Tool `{}` rejected by attached user: {note}",
                                    event.tool_call.name
                                ),
                                None => format!(
                                    "Tool `{}` rejected by attached user.",
                                    event.tool_call.name
                                ),
                            };
                            return Ok(ToolCallPatch {
                                arguments: None,
                                block: Some(ToolCallBlock {
                                    reason: msg,
                                    terminate: false,
                                }),
                                ..ToolCallPatch::default()
                            });
                        }
                        InlineApprovalDecision::Revise { instruction } => {
                            return Ok(ToolCallPatch {
                                arguments: None,
                                block: Some(ToolCallBlock {
                                    reason: format!(
                                        "Tool `{}` blocked with revision instruction from attached user: {}",
                                        event.tool_call.name,
                                        instruction.trim()
                                    ),
                                    terminate: false,
                                }),
                                ..ToolCallPatch::default()
                            });
                        }
                        InlineApprovalDecision::DeferToAsync => {}
                    }
                }

                // 3. Unattended 0-token deferral: persist PendingApproval + Outbox ApprovalRequest
                //    and suspend the run cleanly at the tool-batch safepoint via `ToolCallPatch::suspend`.
                let signal_policy = self.resolve_signal_policy(&context);
                let (pending, _outbox_record) = self
                    .service
                    .defer_and_enqueue(DeferApprovalParams {
                        session_id: &session_id,
                        run_id: context.run_id().as_str(),
                        tool_call_id: event.tool_call.id.as_str(),
                        tool_name: &event.tool_call.name,
                        canonical_args_json: canonical_json,
                        canonical_args_hash: args_hash,
                        summary,
                        run_ctx,
                        fallback_target: &self.default_target,
                        fallback_workspace: self.default_workspace.as_deref(),
                        signal_policy: signal_policy.as_ref(),
                        now_ms,
                    })
                    .map_err(|err| PluginError::Failure(err.to_string()))?;

                Ok(ToolCallPatch {
                    suspend: Some(ToolCallSuspend::new(
                        format!(
                            "Paused pending human approval ({}): {}",
                            pending.approval_id, pending.summary
                        ),
                        SuspendReason::awaiting_approval(pending.summary.clone())
                            .with_suspend_id(pending.approval_id.clone()),
                    )),
                    ..ToolCallPatch::default()
                })
            }
        }
    }
}
