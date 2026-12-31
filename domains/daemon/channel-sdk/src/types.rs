use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::{
    AbortSignal, Environment, PluginError, PluginId, PrepareContext, PrepareError, PrepareResult,
    Presentation, StreamEvent,
};

/// Canonical conversation/thread routing address across external touchpoints.
///
/// Covers 1:1 direct messages (`conversation_id = open_id`, `thread_id = None`), plain group
/// chats, and topic groups or threaded discussions (`thread_id = Some(root_id)`).
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadKey {
    pub channel_id: String,
    pub conversation_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
}

impl ThreadKey {
    pub fn new(channel_id: impl Into<String>, conversation_id: impl Into<String>) -> Self {
        Self {
            channel_id: channel_id.into(),
            conversation_id: conversation_id.into(),
            thread_id: None,
        }
    }

    pub fn thread(
        channel_id: impl Into<String>,
        conversation_id: impl Into<String>,
        thread_id: impl Into<String>,
    ) -> Self {
        Self {
            channel_id: channel_id.into(),
            conversation_id: conversation_id.into(),
            thread_id: Some(thread_id.into()),
        }
    }

    pub fn with_thread(mut self, thread_id: impl Into<String>) -> Self {
        self.thread_id = Some(thread_id.into());
        self
    }
}

impl fmt::Display for ThreadKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.thread_id {
            Some(thread_id) => write!(
                formatter,
                "{}:{}:{}",
                self.channel_id, self.conversation_id, thread_id
            ),
            None => write!(formatter, "{}:{}", self.channel_id, self.conversation_id),
        }
    }
}

/// External actor identity reported by a touchpoint channel.
///
/// `is_verified_owner` is untrusted adapter metadata; the daemon host's `Inbox` admission layer
/// always verifies ownership against its authoritative pairing state.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelPrincipal {
    pub external_user_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default)]
    pub is_verified_owner: bool,
}

impl ChannelPrincipal {
    pub fn new(external_user_id: impl Into<String>) -> Self {
        Self {
            external_user_id: external_user_id.into(),
            display_name: None,
            is_verified_owner: false,
        }
    }

    pub fn with_display_name(mut self, display_name: impl Into<String>) -> Self {
        self.display_name = Some(display_name.into());
        self
    }

    pub fn with_verified_owner(mut self, is_verified_owner: bool) -> Self {
        self.is_verified_owner = is_verified_owner;
        self
    }
}

/// Channel-neutral inbound attachment reference or inline payload.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InboundAttachment {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    pub uri_or_data: String,
}

/// Default outbound response policy for an inbound event.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ReplyPolicy {
    /// Human direct prompt expecting a conversational reply unless `outbox_send` was called.
    #[default]
    Conversational,
    /// Machine alert or timer wake: stay silent unless the agent explicitly reports actionability.
    SilentUnlessActionable,
}

/// Human resolution on a deferred unattended tool approval request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum ApprovalAction {
    Approve,
    /// Approve this tool call and pre-authorize subsequent calls to the same tool in this session.
    ApproveForSession,
    Reject {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    Revise {
        instruction: String,
    },
}

/// Out-of-band session control directive sent from an external touchpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum ControlAction {
    Interrupt,
    Steer {
        text: String,
    },
    AdoptSession {
        session_id: String,
    },
    /// Text slash control command (such as `/panel`, `/status`, or `/mode auto`).
    Command {
        command: String,
    },
    /// Interactive control panel button or select callback.
    PanelAction {
        action_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value: Option<String>,
    },
}

/// Visual severity hint for a synchronous control action toast response.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ControlToastLevel {
    #[default]
    Info,
    Success,
    Warning,
    Error,
}

/// Short synchronous toast message returned in response to an interactive control callback.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlToast {
    #[serde(default)]
    pub level: ControlToastLevel,
    pub message: String,
}

/// Selectable option entry inside [`ControlPanelRow::Select`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlSelectOption {
    pub label: String,
    pub value: String,
}

/// Interactive button inside [`ControlPanelRow::Buttons`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlPanelButton {
    pub action_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    pub label: String,
    #[serde(default)]
    pub style: OutboundButtonStyle,
    #[serde(default)]
    pub active: bool,
}

/// Channel-neutral interactive row within a declarative [`ControlPanel`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum ControlPanelRow {
    Buttons {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        buttons: Vec<ControlPanelButton>,
    },
    Select {
        action_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
        placeholder: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        selected_value: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        options: Vec<ControlSelectOption>,
    },
}

/// Channel-neutral declarative interactive control panel card IR.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlPanel {
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub badge: Option<String>,
    pub summary_markdown: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rows: Vec<ControlPanelRow>,
}

/// Synchronous host response returned from an admitted control command or panel action.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ControlReply {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub toast: Option<ControlToast>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_panel: Option<ControlPanel>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallback_markdown: Option<String>,
}

/// Semantic payload carried by an [`InboundEnvelope`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum InboundKind {
    Prompt {
        text: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        attachments: Vec<InboundAttachment>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        workspace_hint: Option<String>,
        #[serde(default)]
        reply_policy: ReplyPolicy,
    },
    Alert {
        title: String,
        body: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        coalesce_key: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        workspace_hint: Option<String>,
    },
    TimerWake {
        job_id: String,
        job_name: String,
        prompt: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        workspace_hint: Option<String>,
        #[serde(default)]
        chain_depth: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timeout_seconds: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<std::path::PathBuf>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        workspace: Option<serde_json::Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        options: Option<Box<pi_plugin::IsolatedSessionOptions>>,
    },
    ApprovalDecision {
        approval_id: String,
        decision: ApprovalAction,
        actor_id: String,
    },
    Control {
        action: ControlAction,
    },
    /// Passive channel-observed signal routed through the host's signal rules rather than
    /// treated as a direct human prompt or trusted control command.
    ObservedSignal {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        title: Option<String>,
        body: String,
        #[serde(default)]
        sender_is_bot: bool,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        sender_ids: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message_type: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source_label: Option<String>,
    },
}

impl InboundKind {
    pub fn reply_policy(&self) -> ReplyPolicy {
        match self {
            Self::Prompt { reply_policy, .. } => *reply_policy,
            Self::Alert { .. }
            | Self::TimerWake { .. }
            | Self::ApprovalDecision { .. }
            | Self::Control { .. }
            | Self::ObservedSignal { .. } => ReplyPolicy::SilentUnlessActionable,
        }
    }

    pub fn workspace_hint(&self) -> Option<&str> {
        match self {
            Self::Prompt { workspace_hint, .. }
            | Self::Alert { workspace_hint, .. }
            | Self::TimerWake { workspace_hint, .. } => workspace_hint.as_deref(),
            Self::ApprovalDecision { .. } | Self::Control { .. } | Self::ObservedSignal { .. } => {
                None
            }
        }
    }

    pub fn coalesce_key(&self) -> Option<&str> {
        match self {
            Self::Alert { coalesce_key, .. } => coalesce_key.as_deref(),
            _ => None,
        }
    }
}

/// Normalized inbound event admitted into the daemon's durable Inbox.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InboundEnvelope {
    pub thread: ThreadKey,
    pub sender: ChannelPrincipal,
    pub kind: InboundKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dedupe_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub debounce_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub received_at_ms: Option<i64>,
}

impl InboundEnvelope {
    pub fn new(thread: ThreadKey, sender: ChannelPrincipal, kind: InboundKind) -> Self {
        Self {
            thread,
            sender,
            kind,
            dedupe_key: None,
            debounce_ms: None,
            external_message_id: None,
            received_at_ms: None,
        }
    }

    pub fn with_dedupe_key(mut self, dedupe_key: impl Into<String>) -> Self {
        self.dedupe_key = Some(dedupe_key.into());
        self
    }

    pub fn with_debounce_ms(mut self, debounce_ms: u64) -> Self {
        self.debounce_ms = Some(debounce_ms);
        self
    }

    pub fn with_external_message_id(mut self, external_message_id: impl Into<String>) -> Self {
        self.external_message_id = Some(external_message_id.into());
        self
    }

    pub fn with_received_at_ms(mut self, received_at_ms: i64) -> Self {
        self.received_at_ms = Some(received_at_ms);
        self
    }
}

/// Durable persistence receipt returned once the host Inbox accepts or deduplicates an event.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InboxReceipt {
    pub receipt_id: String,
    #[serde(default)]
    pub deduplicated: bool,
    #[serde(default)]
    pub coalesced: bool,
    #[serde(default)]
    pub ignored: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sync_reply: Option<ControlReply>,
}

impl InboxReceipt {
    pub fn accepted(receipt_id: impl Into<String>) -> Self {
        Self {
            receipt_id: receipt_id.into(),
            deduplicated: false,
            coalesced: false,
            ignored: false,
            sync_reply: None,
        }
    }

    pub fn ignored() -> Self {
        Self {
            receipt_id: String::new(),
            deduplicated: false,
            coalesced: false,
            ignored: true,
            sync_reply: None,
        }
    }

    pub fn with_sync_reply(mut self, reply: ControlReply) -> Self {
        self.sync_reply = Some(reply);
        self
    }
}

/// Domain-neutral error returned by [`InboxSink::admit`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InboxAdmitError {
    #[error("inbox rejected event: {0}")]
    Rejected(String),
    #[error("inbox storage error: {0}")]
    Storage(String),
}

/// Host-supplied inbound event admission port injected into [`ChannelPlugin::start`].
#[async_trait]
pub trait InboxSink: Send + Sync {
    async fn admit(&self, envelope: InboundEnvelope) -> Result<InboxReceipt, InboxAdmitError>;
}

/// Priority/urgency tier governing Outbox Quiet Hours and notification batching.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OutboundLevel {
    /// Direct reply to an interactive human prompt (always delivered immediately).
    #[default]
    DirectReply,
    /// High-priority actionable failure or alert (bypasses Quiet Hours).
    Urgent,
    /// Human approval card blocking a deferred unattended operation (bypasses Quiet Hours).
    ApprovalRequest,
    /// Periodic or streaming status update.
    Progress,
    /// Low-urgency summary held and merged during Quiet Hours.
    Digest,
}

impl OutboundLevel {
    pub fn bypasses_quiet_hours(self) -> bool {
        matches!(
            self,
            Self::DirectReply | Self::Urgent | Self::ApprovalRequest
        )
    }
}

/// Visual emphasis hint for an [`OutboundActionButton`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OutboundButtonStyle {
    #[default]
    Secondary,
    Primary,
    Danger,
}

/// Interactive button attached to an outbound card (such as Approve / Reject).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OutboundActionButton {
    pub id: String,
    pub label: String,
    #[serde(default)]
    pub style: OutboundButtonStyle,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action: Option<ApprovalAction>,
}

/// Coarse semantic classification for a channel-neutral [`OutboundAttachment`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OutboundAttachmentKind {
    Image,
    #[default]
    File,
}

/// Channel-neutral outbound attachment reference queued by the daemon for channel delivery.
///
/// Carries only a canonicalized local filesystem path — raw media bytes or base64 blobs
/// are never stored in the Outbox database.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OutboundAttachment {
    pub name: String,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    pub kind: OutboundAttachmentKind,
}

/// Durable Outbox item dispatched to [`ChannelPlugin::deliver`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OutboundDelivery {
    pub delivery_id: String,
    pub target: ThreadKey,
    pub level: OutboundLevel,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Markdown-formatted message body.
    pub body: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub actions: Vec<OutboundActionButton>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<OutboundAttachment>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control_panel: Option<ControlPanel>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topic_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<String>,
}

impl OutboundDelivery {
    pub fn new(
        delivery_id: impl Into<String>,
        target: ThreadKey,
        level: OutboundLevel,
        body: impl Into<String>,
    ) -> Self {
        Self {
            delivery_id: delivery_id.into(),
            target,
            level,
            title: None,
            body: body.into(),
            reply_to_message_id: None,
            approval_id: None,
            actions: Vec::new(),
            attachments: Vec::new(),
            control_panel: None,
            topic_key: None,
            workspace: None,
        }
    }

    pub fn with_title(mut self, title: impl Into<String>) -> Self {
        self.title = Some(title.into());
        self
    }

    pub fn with_reply_to_message_id(mut self, reply_to_message_id: impl Into<String>) -> Self {
        self.reply_to_message_id = Some(reply_to_message_id.into());
        self
    }

    pub fn with_approval_id(mut self, approval_id: impl Into<String>) -> Self {
        self.approval_id = Some(approval_id.into());
        self
    }

    pub fn with_actions(mut self, actions: Vec<OutboundActionButton>) -> Self {
        self.actions = actions;
        self
    }

    pub fn with_attachments(mut self, attachments: Vec<OutboundAttachment>) -> Self {
        self.attachments = attachments;
        self
    }

    pub fn with_control_panel(mut self, panel: ControlPanel) -> Self {
        self.control_panel = Some(panel);
        self
    }

    pub fn with_topic_key(mut self, topic_key: impl Into<String>) -> Self {
        self.topic_key = Some(topic_key.into());
        self
    }

    pub fn with_workspace(mut self, workspace: impl Into<String>) -> Self {
        self.workspace = Some(workspace.into());
        self
    }
}

/// Platform receipt returned by [`ChannelPlugin::deliver`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OutboundReceipt {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivered_at_ms: Option<i64>,
}

impl OutboundReceipt {
    pub fn new(external_message_id: Option<String>) -> Self {
        Self {
            external_message_id,
            delivered_at_ms: None,
        }
    }

    pub fn with_message_id(external_message_id: impl Into<String>) -> Self {
        Self {
            external_message_id: Some(external_message_id.into()),
            delivered_at_ms: None,
        }
    }
}

/// Transport or routing failure returned by [`ChannelPlugin`] outbound/query operations.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum ChannelDeliveryError {
    #[error("retryable channel delivery error: {message}")]
    Retryable {
        message: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry_after_ms: Option<u64>,
    },
    #[error("permanent channel delivery error: {message}")]
    Permanent { message: String },
    #[error("unknown channel: {channel_id}")]
    UnknownChannel { channel_id: String },
    #[error("channel operation aborted")]
    Aborted,
}

impl ChannelDeliveryError {
    pub fn retryable(message: impl Into<String>, retry_after_ms: Option<u64>) -> Self {
        Self::Retryable {
            message: message.into(),
            retry_after_ms,
        }
    }

    pub fn permanent(message: impl Into<String>) -> Self {
        Self::Permanent {
            message: message.into(),
        }
    }

    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Retryable { .. })
    }

    pub fn retry_after_ms(&self) -> Option<u64> {
        match self {
            Self::Retryable { retry_after_ms, .. } => *retry_after_ms,
            _ => None,
        }
    }
}

/// Handle identifying an in-place editable progress card on an external channel.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LiveProgressTarget {
    pub thread: ThreadKey,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external_message_id: Option<String>,
    pub run_id: String,
}

/// Coarse execution stage for a discrete background run.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RunProgressStage {
    #[default]
    Starting,
    Thinking,
    StreamingResponse,
    ExecutingTools,
    AwaitingApproval,
    Completed,
    Failed,
    Interrupted,
}

/// Throttled semantic snapshot of an active run projected for IM live progress cards.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunProgressView {
    pub stage: RunProgressStage,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headline: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assistant_preview: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub recent_tool_cards: Vec<Presentation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_stream_event: Option<StreamEvent>,
    pub elapsed_ms: u64,
    pub total_tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interrupt_action_id: Option<String>,
}

/// Historical message retrieved from an external chat thread.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadContextMessage {
    pub external_message_id: String,
    pub sender: ChannelPrincipal,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp_ms: Option<i64>,
}

/// Declarative capability flags advertised by a [`ChannelPlugin`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ChannelCapabilities {
    pub live_progress: bool,
    pub interactive_buttons: bool,
    pub thread_context: bool,
    pub attachments: bool,
    pub control_panel: bool,
}

/// Severity level for structured runtime logs emitted via [`ChannelRuntimeContext::log`].
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "camelCase")]
pub enum ChannelLogLevel {
    Error,
    Warn,
    #[default]
    Info,
    Debug,
}

/// Host-supplied structured log sink injected into [`ChannelRuntimeContext`].
///
/// Implementations (such as the daemon's rotating, redacting log writer) must not expose
/// credentials, tokens, or raw user/assistant conversation content.
pub trait ChannelLogSink: Send + Sync {
    fn log(&self, level: ChannelLogLevel, component: &str, message: &str);
}

/// Daemon-supplied runtime capabilities passed to [`ChannelPlugin::start`].
#[derive(Clone)]
pub struct ChannelRuntimeContext {
    plugin_id: PluginId,
    channel_id: String,
    generation: u64,
    inbox: Arc<dyn InboxSink>,
    env: Environment,
    log_sink: Option<Arc<dyn ChannelLogSink>>,
}

impl fmt::Debug for ChannelRuntimeContext {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ChannelRuntimeContext")
            .field("plugin_id", &self.plugin_id)
            .field("channel_id", &self.channel_id)
            .field("generation", &self.generation)
            .field("env", &self.env)
            .field("has_log_sink", &self.log_sink.is_some())
            .finish_non_exhaustive()
    }
}

impl ChannelRuntimeContext {
    pub fn new(inbox: Arc<dyn InboxSink>) -> Self {
        Self {
            plugin_id: PluginId::new("unbound"),
            channel_id: String::new(),
            generation: 1,
            inbox,
            env: Environment::empty(),
            log_sink: None,
        }
    }

    pub fn with_env(mut self, env: Environment) -> Self {
        self.env = env;
        self
    }

    pub fn with_generation(mut self, generation: u64) -> Self {
        self.generation = generation;
        self
    }

    pub fn with_log_sink(mut self, sink: Arc<dyn ChannelLogSink>) -> Self {
        self.log_sink = Some(sink);
        self
    }

    pub(crate) fn for_channel(
        &self,
        plugin_id: PluginId,
        channel_id: String,
        generation: u64,
    ) -> Self {
        Self {
            plugin_id,
            channel_id,
            generation,
            inbox: Arc::clone(&self.inbox),
            env: self.env.clone(),
            log_sink: self.log_sink.clone(),
        }
    }

    pub fn plugin_id(&self) -> &PluginId {
        &self.plugin_id
    }

    pub fn channel_id(&self) -> &str {
        &self.channel_id
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn inbox(&self) -> &Arc<dyn InboxSink> {
        &self.inbox
    }

    pub fn env(&self) -> &Environment {
        &self.env
    }

    pub fn log_sink(&self) -> Option<Arc<dyn ChannelLogSink>> {
        self.log_sink.clone()
    }

    pub fn log(&self, level: ChannelLogLevel, component: &str, message: &str) {
        if let Some(sink) = &self.log_sink {
            sink.log(level, component, message);
        }
    }

    pub async fn admit(&self, envelope: InboundEnvelope) -> Result<InboxReceipt, InboxAdmitError> {
        self.inbox.admit(envelope).await
    }
}

/// Single online diagnostic step reported by [`ChannelPlugin::doctor_probe`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelDoctorStep {
    pub name: String,
    pub ok: bool,
    pub latency_ms: u64,
    pub detail: String,
}

/// Redacted online connectivity diagnostic returned by [`ChannelPlugin::doctor_probe`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelDoctorProbe {
    pub check_id: std::borrow::Cow<'static, str>,
    pub ok: bool,
    pub base_url: String,
    pub bot_identity: Option<String>,
    pub summary_pass: String,
    pub summary_fail: String,
    pub steps: Vec<ChannelDoctorStep>,
}

/// Validated, unpublished channel plugin instance plus redacted `pi daemon doctor` inspection lines.
pub struct PreparedChannelAdapter {
    pub channel_id: String,
    pub plugin: Box<dyn ChannelPlugin>,
    pub config_details: Vec<String>,
    pub config_summary: String,
}

/// Outcome of loading one built-in [`ChannelAdapterDescriptor`] from `channels.json` / environment.
pub enum ChannelConfigLoadOutcome {
    Enabled(PreparedChannelAdapter),
    Disabled {
        unconfigured_file_summary: &'static str,
        absent_env_summary: &'static str,
    },
}

/// Environment variable lookup callback passed into [`ChannelAdapterDescriptor`] hooks.
pub type ChannelEnvLookup<'a> = &'a dyn Fn(&str) -> Option<String>;

/// Root JSON map parsed from `<agent-dir>/channels.json`.
pub type ChannelsJsonRoot = serde_json::Map<String, serde_json::Value>;

/// Function signature for loading a built-in channel adapter's configuration.
pub type ChannelLoadConfigFn = fn(
    agent_dir: &std::path::Path,
    channels_root: Option<&ChannelsJsonRoot>,
    file_present: bool,
    get_env: ChannelEnvLookup<'_>,
) -> std::result::Result<ChannelConfigLoadOutcome, String>;

/// Function signature for extracting raw secret strings to redact from logs and doctor output.
pub type ChannelExtractRawSecretsFn =
    fn(channels_root: Option<&ChannelsJsonRoot>, get_env: ChannelEnvLookup<'_>) -> Vec<String>;

/// Function signature for warning when an OS service relies on uninherited shell secret env vars.
pub type ChannelServiceEnvWarningFn = fn(
    channels_path: &std::path::Path,
    channels_root: Option<&ChannelsJsonRoot>,
    get_env: ChannelEnvLookup<'_>,
) -> Option<String>;

/// Static host descriptor letting `pi-daemon` discover, redact, doctor-probe, and reload
/// built-in channel plugins without hardcoding vendor option structs in `cli_host`.
#[derive(Clone, Copy)]
pub struct ChannelAdapterDescriptor {
    pub channel_id: &'static str,
    pub online_check_id: &'static str,
    pub display_name: &'static str,
    pub load_config: ChannelLoadConfigFn,
    pub extract_raw_secrets: ChannelExtractRawSecretsFn,
    pub service_env_secret_warning: ChannelServiceEnvWarningFn,
}

/// Daemon-level singleton touchpoint plugin spanning `0..N` session sleep/wake cycles.
///
/// Statically linked implementations use `#[pi_channel_sdk::channel_plugin]`, while external `cdylib`
/// libraries use `#[pi_plugin_manager::channel]`.
#[async_trait]
pub trait ChannelPlugin: Send + Sync {
    /// Typed construction inputs, excluded from the runtime trait object.
    type Options: serde::de::DeserializeOwned + Send + Sync + 'static
    where
        Self: Sized;

    /// Reads configuration, validates options, and constructs an unpublished channel plugin.
    /// Return `None` to disable this channel for the candidate daemon generation.
    fn prepare(_context: &PrepareContext, _options: Self::Options) -> PrepareResult<Option<Self>>
    where
        Self: Sized,
    {
        Err(PrepareError::initialization(format!(
            "{} requires a host-provided factory or an implementation of ChannelPlugin::prepare",
            std::any::type_name::<Self>()
        )))
    }

    /// Logical routing identifier matched against [`ThreadKey::channel_id`].
    fn channel_id(&self) -> &str;

    /// Package/plugin identity. Defaults to [`Self::channel_id`] for static plugins;
    /// generated automatically by `#[pi_plugin_manager::channel]` for native `cdylib` plugins.
    fn id(&self) -> PluginId {
        PluginId::new(self.channel_id())
    }

    fn capabilities(&self) -> ChannelCapabilities {
        ChannelCapabilities::default()
    }

    /// Returns any sensitive secret values held by this channel instance so host loggers and
    /// diagnostic reports can redact them automatically.
    fn secret_values_to_redact(&self) -> Vec<String> {
        Vec::new()
    }

    /// Returns the conversation identifiers currently watched by this channel instance.
    fn watch_conversations(&self) -> Vec<String> {
        Vec::new()
    }

    /// Merges daemon `SignalConfig` watch conversation identifiers into this channel's inbound
    /// watch list before the generation starts.
    fn merge_watch_conversations(&mut self, _conversations: &[String]) {}

    /// Executes an optional online connectivity probe for `pi daemon doctor --online`.
    async fn doctor_probe(&self, _cancel: AbortSignal) -> Option<ChannelDoctorProbe> {
        None
    }

    /// Runs the channel's inbound listener/connection loop until `cancel` is signalled.
    async fn start(
        &self,
        _runtime: ChannelRuntimeContext,
        _cancel: AbortSignal,
    ) -> std::result::Result<(), PluginError> {
        Ok(())
    }

    /// Delivers a persisted Outbox item to the external touchpoint.
    async fn deliver(
        &self,
        item: OutboundDelivery,
        signal: AbortSignal,
    ) -> std::result::Result<OutboundReceipt, ChannelDeliveryError>;

    /// Optionally updates an in-place live progress card for an active run.
    async fn update_live_progress(
        &self,
        target: &LiveProgressTarget,
        snapshot: &RunProgressView,
        signal: AbortSignal,
    ) -> std::result::Result<(), ChannelDeliveryError> {
        let _ = (target, snapshot, signal);
        Ok(())
    }

    /// Optionally reads recent messages from an external chat thread for context enrichment.
    async fn read_thread_context(
        &self,
        thread: &ThreadKey,
        limit: usize,
        signal: AbortSignal,
    ) -> std::result::Result<Vec<ThreadContextMessage>, ChannelDeliveryError> {
        let _ = (thread, limit, signal);
        Ok(Vec::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outbound_attachment_and_delivery_serde_roundtrip() {
        let bare = OutboundDelivery::new(
            "del-1",
            ThreadKey::new("test-channel", "conv-1"),
            OutboundLevel::DirectReply,
            "plain reply",
        );
        let bare_json = serde_json::to_value(&bare).expect("serialize bare delivery");
        assert!(
            bare_json.get("attachments").is_none(),
            "empty attachments must be omitted during serialization"
        );
        let decoded_bare: OutboundDelivery =
            serde_json::from_value(bare_json).expect("deserialize bare delivery");
        assert_eq!(decoded_bare, bare);

        let attachments = vec![
            OutboundAttachment {
                name: "plot.png".to_owned(),
                path: "/tmp/plot.png".to_owned(),
                mime_type: Some("image/png".to_owned()),
                kind: OutboundAttachmentKind::Image,
            },
            OutboundAttachment {
                name: "dump.bin".to_owned(),
                path: "/tmp/dump.bin".to_owned(),
                mime_type: None,
                kind: OutboundAttachmentKind::File,
            },
        ];
        let rich = OutboundDelivery::new(
            "del-2",
            ThreadKey::thread("test-channel", "conv-1", "root-1"),
            OutboundLevel::Urgent,
            "with attachments",
        )
        .with_reply_to_message_id("msg-9")
        .with_attachments(attachments.clone());

        let rich_json = serde_json::to_value(&rich).expect("serialize rich delivery");
        assert_eq!(rich_json["replyToMessageId"], "msg-9");
        assert_eq!(rich_json["attachments"][0]["kind"], "image");
        assert_eq!(rich_json["attachments"][0]["mimeType"], "image/png");
        assert_eq!(rich_json["attachments"][1]["kind"], "file");
        assert!(rich_json["attachments"][1].get("mimeType").is_none());

        let roundtripped: OutboundDelivery =
            serde_json::from_value(rich_json).expect("deserialize rich delivery");
        assert_eq!(roundtripped, rich);
        assert_eq!(roundtripped.attachments, attachments);
    }

    #[test]
    fn channel_plugin_abi_version_is_5() {
        assert_eq!(crate::CHANNEL_PLUGIN_ABI_VERSION, 5);
    }

    struct NoopInbox;

    #[async_trait]
    impl InboxSink for NoopInbox {
        async fn admit(&self, _envelope: InboundEnvelope) -> Result<InboxReceipt, InboxAdmitError> {
            Ok(InboxReceipt::ignored())
        }
    }

    #[test]
    fn channel_abi_v4_control_panel_and_log_sink_contracts() {
        let panel = ControlPanel {
            title: "Pi Control Panel".to_owned(),
            badge: Some("auto".to_owned()),
            summary_markdown: "Uptime 10s".to_owned(),
            rows: vec![
                ControlPanelRow::Buttons {
                    label: Some("Mode".to_owned()),
                    buttons: vec![ControlPanelButton {
                        action_id: "panel:mode".to_owned(),
                        value: Some("bypass".to_owned()),
                        label: "Bypass".to_owned(),
                        style: OutboundButtonStyle::Danger,
                        active: true,
                    }],
                },
                ControlPanelRow::Select {
                    action_id: "panel:model".to_owned(),
                    label: Some("Model".to_owned()),
                    placeholder: "Choose model".to_owned(),
                    selected_value: Some("openai/gpt-5".to_owned()),
                    options: vec![ControlSelectOption {
                        label: "openai/gpt-5".to_owned(),
                        value: "openai/gpt-5".to_owned(),
                    }],
                },
            ],
        };

        let reply = ControlReply {
            toast: Some(ControlToast {
                level: ControlToastLevel::Success,
                message: "Switched".to_owned(),
            }),
            updated_panel: Some(panel.clone()),
            fallback_markdown: Some("fallback".to_owned()),
        };

        let receipt = InboxReceipt::accepted("rcpt-1").with_sync_reply(reply.clone());
        let receipt_json = serde_json::to_value(&receipt).unwrap();
        assert_eq!(receipt_json["syncReply"]["toast"]["level"], "success");
        assert_eq!(
            receipt_json["syncReply"]["updatedPanel"]["rows"][0]["type"],
            "buttons"
        );
        assert_eq!(
            receipt_json["syncReply"]["updatedPanel"]["rows"][1]["type"],
            "select"
        );
        let roundtrip: InboxReceipt = serde_json::from_value(receipt_json).unwrap();
        assert_eq!(roundtrip, receipt);

        let bare_receipt = InboxReceipt::accepted("rcpt-0");
        let bare_receipt_json = serde_json::to_value(&bare_receipt).unwrap();
        assert!(bare_receipt_json.get("syncReply").is_none());
        let decoded_bare_receipt: InboxReceipt = serde_json::from_value(bare_receipt_json).unwrap();
        assert_eq!(decoded_bare_receipt, bare_receipt);

        let delivery = OutboundDelivery::new(
            "d-1",
            ThreadKey::new("c", "u"),
            OutboundLevel::DirectReply,
            "fallback",
        )
        .with_control_panel(panel);
        let delivery_json = serde_json::to_value(&delivery).unwrap();
        assert!(delivery_json.get("controlPanel").is_some());
        let d_roundtrip: OutboundDelivery = serde_json::from_value(delivery_json).unwrap();
        assert_eq!(d_roundtrip, delivery);

        let bare_delivery = OutboundDelivery::new(
            "d-0",
            ThreadKey::new("c", "u"),
            OutboundLevel::DirectReply,
            "plain",
        );
        let bare_delivery_json = serde_json::to_value(&bare_delivery).unwrap();
        assert!(bare_delivery_json.get("controlPanel").is_none());
        let decoded_bare_delivery: OutboundDelivery =
            serde_json::from_value(bare_delivery_json).unwrap();
        assert_eq!(decoded_bare_delivery, bare_delivery);

        // ControlAction::Command and ControlAction::PanelAction serde contracts
        let cmd = ControlAction::Command {
            command: "/mode bypass".to_owned(),
        };
        let cmd_json = serde_json::to_value(&cmd).unwrap();
        assert_eq!(cmd_json["type"], "command");
        assert_eq!(cmd_json["command"], "/mode bypass");
        assert_eq!(
            serde_json::from_value::<ControlAction>(cmd_json).unwrap(),
            cmd
        );

        let panel_act_none = ControlAction::PanelAction {
            action_id: "panel:refresh".to_owned(),
            value: None,
        };
        let panel_act_none_json = serde_json::to_value(&panel_act_none).unwrap();
        assert_eq!(panel_act_none_json["type"], "panelAction");
        assert_eq!(panel_act_none_json["actionId"], "panel:refresh");
        assert!(panel_act_none_json.get("value").is_none());
        assert_eq!(
            serde_json::from_value::<ControlAction>(panel_act_none_json).unwrap(),
            panel_act_none
        );

        let panel_act_some = ControlAction::PanelAction {
            action_id: "panel:mode".to_owned(),
            value: Some("auto".to_owned()),
        };
        assert_eq!(
            serde_json::from_str::<ControlAction>(&serde_json::to_string(&panel_act_some).unwrap())
                .unwrap(),
            panel_act_some
        );

        // Backward-compatible deserialization of v3 JSON without new optional fields
        let legacy_caps: ChannelCapabilities = serde_json::from_str("{}").unwrap();
        assert!(!legacy_caps.control_panel);
        let full_caps = ChannelCapabilities {
            control_panel: true,
            ..ChannelCapabilities::default()
        };
        assert_eq!(
            serde_json::from_str::<ChannelCapabilities>(
                &serde_json::to_string(&full_caps).unwrap()
            )
            .unwrap(),
            full_caps
        );

        // ChannelRuntimeContext::log is safe no-op without sink and forwards with sink across for_channel()
        let entries = Arc::new(std::sync::Mutex::new(Vec::new()));
        struct CaptureSink(Arc<std::sync::Mutex<Vec<(ChannelLogLevel, String, String)>>>);
        impl ChannelLogSink for CaptureSink {
            fn log(&self, level: ChannelLogLevel, component: &str, message: &str) {
                self.0
                    .lock()
                    .unwrap()
                    .push((level, component.to_owned(), message.to_owned()));
            }
        }
        let bare = ChannelRuntimeContext::new(Arc::new(NoopInbox));
        assert!(bare.log_sink().is_none());
        bare.log(ChannelLogLevel::Info, "test", "noop");
        let ctx = bare
            .with_log_sink(Arc::new(CaptureSink(Arc::clone(&entries))))
            .for_channel(PluginId::new("p"), "feishu".to_owned(), 2);
        let cloned_sink = ctx.log_sink().expect("log sink propagated via for_channel");
        ctx.log(ChannelLogLevel::Warn, "feishu.ws", "reconnecting");
        cloned_sink.log(ChannelLogLevel::Debug, "feishu.outbound", "sent");
        assert_eq!(
            entries.lock().unwrap().as_slice(),
            &[
                (
                    ChannelLogLevel::Warn,
                    "feishu.ws".to_owned(),
                    "reconnecting".to_owned(),
                ),
                (
                    ChannelLogLevel::Debug,
                    "feishu.outbound".to_owned(),
                    "sent".to_owned(),
                ),
            ]
        );
    }

    #[test]
    fn channel_abi_v5_observed_signal_contracts() {
        assert_eq!(crate::CHANNEL_PLUGIN_ABI_VERSION, 5);

        let full = InboundKind::ObservedSignal {
            title: Some("Build #42 failed".to_owned()),
            body: "cargo test failed".to_owned(),
            sender_is_bot: true,
            sender_ids: vec!["ci-bot".to_owned(), "app_123".to_owned()],
            message_type: Some("webhook".to_owned()),
            source_label: Some("CI Pipeline".to_owned()),
        };
        assert_eq!(full.reply_policy(), ReplyPolicy::SilentUnlessActionable);
        assert_eq!(full.workspace_hint(), None);
        assert_eq!(full.coalesce_key(), None);

        let full_json = serde_json::to_value(&full).expect("serialize full ObservedSignal");
        assert_eq!(full_json["type"], "observedSignal");
        assert_eq!(full_json["title"], "Build #42 failed");
        assert_eq!(full_json["body"], "cargo test failed");
        assert_eq!(full_json["senderIsBot"], true);
        assert_eq!(
            full_json["senderIds"],
            serde_json::json!(["ci-bot", "app_123"])
        );
        assert_eq!(full_json["messageType"], "webhook");
        assert_eq!(full_json["sourceLabel"], "CI Pipeline");
        let full_roundtrip: InboundKind =
            serde_json::from_value(full_json).expect("deserialize full ObservedSignal");
        assert_eq!(full_roundtrip, full);

        let minimal = InboundKind::ObservedSignal {
            title: None,
            body: "heartbeat".to_owned(),
            sender_is_bot: false,
            sender_ids: Vec::new(),
            message_type: None,
            source_label: None,
        };
        assert_eq!(minimal.reply_policy(), ReplyPolicy::SilentUnlessActionable);
        assert_eq!(minimal.workspace_hint(), None);
        assert_eq!(minimal.coalesce_key(), None);

        let minimal_json =
            serde_json::to_value(&minimal).expect("serialize minimal ObservedSignal");
        assert_eq!(minimal_json["type"], "observedSignal");
        assert_eq!(minimal_json["body"], "heartbeat");
        assert_eq!(minimal_json["senderIsBot"], false);
        assert!(minimal_json.get("title").is_none());
        assert!(minimal_json.get("senderIds").is_none());
        assert!(minimal_json.get("messageType").is_none());
        assert!(minimal_json.get("sourceLabel").is_none());

        let decoded_minimal: InboundKind = serde_json::from_value(serde_json::json!({
            "type": "observedSignal",
            "body": "heartbeat"
        }))
        .expect("deserialize minimal ObservedSignal without optional fields");
        assert_eq!(decoded_minimal, minimal);
    }
}
