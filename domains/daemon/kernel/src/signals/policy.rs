use pi_plugin::channel::{OutboundLevel, ReplyPolicy, ThreadKey};
use serde::{Deserialize, Serialize};

use crate::OwnerPermissionMode;

/// Orthogonal kernel dispatch primitive for a matched signal rule.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SignalDispatch {
    /// Zero-token durable burst coalescing and forwarding into Outbox.
    Forward,
    /// Wake an isolated background agent session under a strict permission ceiling.
    #[default]
    Wake,
}

/// Orthogonal workspace-access ceiling for a signal-triggered wake.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SignalWorkspaceAccess {
    #[default]
    None,
    #[serde(alias = "read_only", alias = "read-only")]
    ReadOnly,
    #[serde(alias = "isolated_worktree", alias = "isolated-worktree")]
    IsolatedWorktree,
}

/// Isolation tier for a [`SignalRule`] execution session.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SignalIsolation {
    /// Standard unattended signal wake (Owner read-only Wiki/workspace/allowReadOnly within ceiling).
    #[default]
    Standard,
    /// Physically isolated, ephemeral zero-private Guest sandbox (no Owner persona/Wiki/local tools).
    Guest,
}

impl SignalIsolation {
    pub fn is_standard(&self) -> bool {
        matches!(self, Self::Standard)
    }

    pub fn is_guest(&self) -> bool {
        matches!(self, Self::Guest)
    }
}

/// Outbound delivery destination for forwarded cards and final signal wake reports.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SignalOutputTarget {
    #[default]
    #[serde(alias = "owner_dm")]
    OwnerDm,
    #[serde(alias = "source_thread")]
    SourceThread,
}

/// Reply policy configured on a signal rule ceiling.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SignalReplyPolicy {
    #[default]
    #[serde(alias = "silent_unless_actionable")]
    SilentUnlessActionable,
    #[serde(alias = "always_report", alias = "conversational")]
    AlwaysReport,
}

impl SignalReplyPolicy {
    pub fn to_channel_reply_policy(self) -> ReplyPolicy {
        match self {
            Self::SilentUnlessActionable => ReplyPolicy::SilentUnlessActionable,
            Self::AlwaysReport => ReplyPolicy::Conversational,
        }
    }
}

/// Composable investigation/remediation guidance attached to a signal rule.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct SignalPlaybook {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub skill: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
}

impl SignalPlaybook {
    pub fn is_empty(&self) -> bool {
        self.skill.is_none() && self.file.is_none() && self.instructions.is_none()
    }
}

/// Resolved execution policy attached to a queued signal `InboxClaim` and any suspended approvals.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignalExecutionPolicy {
    pub rule_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_label: Option<String>,
    pub source_thread: ThreadKey,
    pub dispatch: SignalDispatch,
    pub forward_level: OutboundLevel,
    #[serde(default, skip_serializing_if = "SignalIsolation::is_standard")]
    pub isolation: SignalIsolation,
    pub permission_mode: OwnerPermissionMode,
    pub workspace_access: SignalWorkspaceAccess,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_workspace: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_deny: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_ask: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allow_read_only: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub escalate_to_rule: Option<String>,
    pub reply_policy: SignalReplyPolicy,
    pub output_target: SignalOutputTarget,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub playbook: Option<SignalPlaybook>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coalesce_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coalesce_bucket_id: Option<String>,
}
