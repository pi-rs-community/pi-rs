//! Shared strongly-typed control-plane domain definitions (`RpcCommand`, `RpcData`, `RpcStreamEvent`).
//!
//! Used by [`crate::jsonrpc`] (unified JSON-RPC 2.0 wire framing) and [`crate::v1_compat`]
//! (isolated `--mode rpc` v1 legacy compatibility).

use std::sync::Arc;

use pi_agent::QueueMode;
use pi_agent::permissions::{
    InteractiveApprovalDecision, OwnerPermissionMode, PermissionRuleBucket,
};
use pi_core::{AgentEvent, ImageContent, StreamEvent, ThinkingLevel};
use pi_session::AgentSessionEvent;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Multiplexed client request targeting an optional `session_id`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RpcRequest {
    pub id: Arc<str>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<Arc<str>>,
    pub command: RpcCommand,
}

/// Correlated server response to an [`RpcRequest`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RpcResponse {
    pub id: Arc<str>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<Arc<str>>,
    pub result: Result<RpcData, RpcWireError>,
}

/// Sequenced, epoch-stamped streaming event frame scoped to one `session_id`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RpcEventFrame {
    pub session_id: Arc<str>,
    pub epoch: u64,
    pub seq: u64,
    pub event: RpcStreamEvent,
}

/// Typed machine-readable error code for failed [`RpcResponse`]s.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RpcErrorCode {
    ParseError,
    InvalidCommand,
    UnknownCommand,
    SessionNotFound,
    SessionLeased,
    PermissionDenied,
    Cancelled,
    Busy,
    Internal,
}

/// Structured error payload carried in `RpcResponse::result = Err(...)`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RpcWireError {
    pub code: RpcErrorCode,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

impl RpcWireError {
    pub fn new(code: RpcErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            details: None,
        }
    }
}

/// Wire image attachment attached to `prompt`, `steer`, or `follow_up`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RpcImageContent {
    pub data: String,
    pub mime_type: String,
}

impl From<RpcImageContent> for ImageContent {
    fn from(value: RpcImageContent) -> Self {
        Self {
            data: value.data,
            mime_type: value.mime_type,
        }
    }
}

impl From<ImageContent> for RpcImageContent {
    fn from(value: ImageContent) -> Self {
        Self {
            data: value.data,
            mime_type: value.mime_type,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum RpcStreamingBehavior {
    Steer,
    FollowUp,
}

impl From<RpcStreamingBehavior> for pi_plugin::InputStreamingBehavior {
    fn from(value: RpcStreamingBehavior) -> Self {
        match value {
            RpcStreamingBehavior::Steer => Self::Steer,
            RpcStreamingBehavior::FollowUp => Self::FollowUp,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum RpcQueueMode {
    #[serde(rename = "all")]
    All,
    #[serde(rename = "one-at-a-time")]
    OneAtATime,
}

impl From<RpcQueueMode> for QueueMode {
    fn from(value: RpcQueueMode) -> Self {
        match value {
            RpcQueueMode::All => Self::All,
            RpcQueueMode::OneAtATime => Self::OneAtATime,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum RpcThinkingLevel {
    Off,
    Minimal,
    Low,
    Medium,
    High,
    #[serde(alias = "x_high", alias = "xHigh")]
    Xhigh,
    Max,
}

impl From<RpcThinkingLevel> for ThinkingLevel {
    fn from(value: RpcThinkingLevel) -> Self {
        match value {
            RpcThinkingLevel::Off => Self::Off,
            RpcThinkingLevel::Minimal => Self::Minimal,
            RpcThinkingLevel::Low => Self::Low,
            RpcThinkingLevel::Medium => Self::Medium,
            RpcThinkingLevel::High => Self::High,
            RpcThinkingLevel::Xhigh => Self::XHigh,
            RpcThinkingLevel::Max => Self::Max,
        }
    }
}

impl From<ThinkingLevel> for RpcThinkingLevel {
    fn from(value: ThinkingLevel) -> Self {
        match value {
            ThinkingLevel::Off => Self::Off,
            ThinkingLevel::Minimal => Self::Minimal,
            ThinkingLevel::Low => Self::Low,
            ThinkingLevel::Medium => Self::Medium,
            ThinkingLevel::High => Self::High,
            ThinkingLevel::XHigh => Self::Xhigh,
            ThinkingLevel::Max => Self::Max,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum RpcPermissionMode {
    Default,
    #[serde(alias = "accept-edits", alias = "accept_edits")]
    AcceptEdits,
    Plan,
    Auto,
    #[serde(alias = "dont-ask", alias = "dont_ask")]
    DontAsk,
    #[serde(
        alias = "bypassPermissions",
        alias = "bypass-permissions",
        alias = "bypass_permissions"
    )]
    Bypass,
}

impl From<RpcPermissionMode> for OwnerPermissionMode {
    fn from(value: RpcPermissionMode) -> Self {
        match value {
            RpcPermissionMode::Default => Self::Default,
            RpcPermissionMode::AcceptEdits => Self::AcceptEdits,
            RpcPermissionMode::Plan => Self::Plan,
            RpcPermissionMode::Auto => Self::Auto,
            RpcPermissionMode::DontAsk => Self::DontAsk,
            RpcPermissionMode::Bypass => Self::Bypass,
        }
    }
}

impl From<OwnerPermissionMode> for RpcPermissionMode {
    fn from(value: OwnerPermissionMode) -> Self {
        match value {
            OwnerPermissionMode::Default => Self::Default,
            OwnerPermissionMode::AcceptEdits => Self::AcceptEdits,
            OwnerPermissionMode::Plan => Self::Plan,
            OwnerPermissionMode::Auto => Self::Auto,
            OwnerPermissionMode::DontAsk => Self::DontAsk,
            OwnerPermissionMode::Bypass => Self::Bypass,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum RpcPermissionRuleBucket {
    Allow,
    Ask,
    Deny,
}

impl From<RpcPermissionRuleBucket> for PermissionRuleBucket {
    fn from(value: RpcPermissionRuleBucket) -> Self {
        match value {
            RpcPermissionRuleBucket::Allow => Self::Allow,
            RpcPermissionRuleBucket::Ask => Self::Ask,
            RpcPermissionRuleBucket::Deny => Self::Deny,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "decision",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum RpcPermissionDecision {
    AllowOnce,
    AllowSession,
    AllowAlways {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        rule: Option<String>,
    },
    Deny {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    Dismiss {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    Revise {
        instruction: String,
    },
}

impl From<RpcPermissionDecision> for InteractiveApprovalDecision {
    fn from(value: RpcPermissionDecision) -> Self {
        match value {
            RpcPermissionDecision::AllowOnce => Self::AllowOnce,
            RpcPermissionDecision::AllowSession => Self::AllowSession,
            RpcPermissionDecision::AllowAlways { rule } => Self::AllowAlways { rule },
            RpcPermissionDecision::Deny { reason } | RpcPermissionDecision::Dismiss { reason } => {
                Self::Reject { reason }
            }
            RpcPermissionDecision::Revise { instruction } => Self::Reject {
                reason: Some(format!("Revise: {instruction}")),
            },
        }
    }
}

fn default_persist_true() -> bool {
    true
}

/// Complete strongly-typed `pi-rpc` v2 command union.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum RpcCommand {
    // --- Multiplexed daemon / session lifecycle ---
    ListSessions {},
    CreateSession {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        workspace_preset: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
    },
    SubscribeSession {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        from_seq: Option<u64>,
    },
    UnsubscribeSession {},
    ReleaseSessionLease {},

    // --- Interactive responses ---
    UiResponse {
        request_id: Arc<str>,
        value: Value,
    },
    PermissionResponse {
        request_id: Arc<str>,
        decision: RpcPermissionDecision,
    },

    // --- Turn / run execution ---
    Prompt {
        message: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        images: Vec<RpcImageContent>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        streaming_behavior: Option<RpcStreamingBehavior>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        thinking_level: Option<RpcThinkingLevel>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        permission_mode: Option<RpcPermissionMode>,
    },
    Steer {
        message: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        images: Vec<RpcImageContent>,
    },
    FollowUp {
        message: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        images: Vec<RpcImageContent>,
    },
    Abort {},
    Suspend {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    ContinueSuspended {},
    ContinueStopped {},
    ClearQueue {},

    // --- Session navigation & configuration ---
    NewSession {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_session: Option<String>,
    },
    GetState {},
    SetModel {
        provider: String,
        model_id: String,
    },
    CycleModel {},
    GetAvailableModels {},
    SetThinkingLevel {
        level: RpcThinkingLevel,
    },
    CycleThinkingLevel {},
    GetAvailableThinkingLevels {},
    SetSteeringMode {
        mode: RpcQueueMode,
    },
    SetFollowUpMode {
        mode: RpcQueueMode,
    },
    Compact {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        custom_instructions: Option<String>,
    },
    SetAutoCompaction {
        enabled: bool,
    },
    SetAutoRetry {
        enabled: bool,
    },
    AbortRetry {},
    Bash {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        id: Option<String>,
        command: String,
        #[serde(default)]
        exclude_from_context: bool,
    },
    AbortBash {},
    GetSessionStats {},
    GetSessionInspect {},
    ExportHtml {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        output_path: Option<String>,
    },
    SwitchSession {
        session_path: String,
    },
    Fork {
        entry_id: String,
    },
    #[serde(rename = "clone")]
    CloneSession {},
    GetForkMessages {},
    GetEntries {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        since: Option<String>,
    },
    GetRuns {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        since: Option<String>,
    },
    GetTree {},
    NavigateTree {
        entry_id: String,
        #[serde(default)]
        summarize: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        custom_instructions: Option<String>,
        #[serde(default)]
        replace_instructions: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
    },
    SetLabel {
        entry_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
    },
    GetLastAssistantText {},
    SetSessionName {
        name: String,
    },
    GetMessages {},
    GetCommands {},
    ResumeInterrupted {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        restart_limit: Option<u32>,
    },
    AbandonInterrupted {},
    GetPermissionMode {},
    SetPermissionMode {
        mode: RpcPermissionMode,
    },
    GetPermissionRules {},
    AddPermissionRule {
        bucket: RpcPermissionRuleBucket,
        rule: String,
        #[serde(default = "default_persist_true")]
        persist: bool,
    },
    RemovePermissionRule {
        bucket: RpcPermissionRuleBucket,
        rule: String,
        #[serde(default = "default_persist_true")]
        persist: bool,
    },
}

impl RpcCommand {
    pub const fn name(&self) -> &'static str {
        match self {
            Self::ListSessions {} => "list_sessions",
            Self::CreateSession { .. } => "create_session",
            Self::SubscribeSession { .. } => "subscribe_session",
            Self::UnsubscribeSession {} => "unsubscribe_session",
            Self::ReleaseSessionLease {} => "release_session_lease",
            Self::UiResponse { .. } => "ui_response",
            Self::PermissionResponse { .. } => "permission_response",
            Self::Prompt { .. } => "prompt",
            Self::Steer { .. } => "steer",
            Self::FollowUp { .. } => "follow_up",
            Self::Abort {} => "abort",
            Self::Suspend { .. } => "suspend",
            Self::ContinueSuspended {} => "continue_suspended",
            Self::ContinueStopped {} => "continue_stopped",
            Self::ClearQueue {} => "clear_queue",
            Self::NewSession { .. } => "new_session",
            Self::GetState {} => "get_state",
            Self::SetModel { .. } => "set_model",
            Self::CycleModel {} => "cycle_model",
            Self::GetAvailableModels {} => "get_available_models",
            Self::SetThinkingLevel { .. } => "set_thinking_level",
            Self::CycleThinkingLevel {} => "cycle_thinking_level",
            Self::GetAvailableThinkingLevels {} => "get_available_thinking_levels",
            Self::SetSteeringMode { .. } => "set_steering_mode",
            Self::SetFollowUpMode { .. } => "set_follow_up_mode",
            Self::Compact { .. } => "compact",
            Self::SetAutoCompaction { .. } => "set_auto_compaction",
            Self::SetAutoRetry { .. } => "set_auto_retry",
            Self::AbortRetry {} => "abort_retry",
            Self::Bash { .. } => "bash",
            Self::AbortBash {} => "abort_bash",
            Self::GetSessionStats {} => "get_session_stats",
            Self::GetSessionInspect {} => "get_session_inspect",
            Self::ExportHtml { .. } => "export_html",
            Self::SwitchSession { .. } => "switch_session",
            Self::Fork { .. } => "fork",
            Self::CloneSession {} => "clone",
            Self::GetForkMessages {} => "get_fork_messages",
            Self::GetEntries { .. } => "get_entries",
            Self::GetRuns { .. } => "get_runs",
            Self::GetTree {} => "get_tree",
            Self::NavigateTree { .. } => "navigate_tree",
            Self::SetLabel { .. } => "set_label",
            Self::GetLastAssistantText {} => "get_last_assistant_text",
            Self::SetSessionName { .. } => "set_session_name",
            Self::GetMessages {} => "get_messages",
            Self::GetCommands {} => "get_commands",
            Self::ResumeInterrupted { .. } => "resume_interrupted",
            Self::AbandonInterrupted {} => "abandon_interrupted",
            Self::GetPermissionMode {} => "get_permission_mode",
            Self::SetPermissionMode { .. } => "set_permission_mode",
            Self::GetPermissionRules {} => "get_permission_rules",
            Self::AddPermissionRule { .. } => "add_permission_rule",
            Self::RemovePermissionRule { .. } => "remove_permission_rule",
        }
    }

    /// Returns `true` if `cmd_type` is a valid single-session v1/v2 command `type` wire tag.
    pub fn is_known_single_session_type(cmd_type: &str) -> bool {
        matches!(
            cmd_type,
            "prompt"
                | "steer"
                | "follow_up"
                | "abort"
                | "suspend"
                | "continue_suspended"
                | "continue_stopped"
                | "clear_queue"
                | "new_session"
                | "get_state"
                | "set_model"
                | "cycle_model"
                | "get_available_models"
                | "set_thinking_level"
                | "cycle_thinking_level"
                | "get_available_thinking_levels"
                | "set_steering_mode"
                | "set_follow_up_mode"
                | "compact"
                | "set_auto_compaction"
                | "set_auto_retry"
                | "abort_retry"
                | "bash"
                | "abort_bash"
                | "get_session_stats"
                | "get_session_inspect"
                | "export_html"
                | "switch_session"
                | "fork"
                | "clone"
                | "get_fork_messages"
                | "get_entries"
                | "get_runs"
                | "get_tree"
                | "navigate_tree"
                | "set_label"
                | "get_last_assistant_text"
                | "set_session_name"
                | "get_messages"
                | "get_commands"
                | "resume_interrupted"
                | "abandon_interrupted"
                | "get_permission_mode"
                | "set_permission_mode"
                | "get_permission_rules"
                | "add_permission_rule"
                | "remove_permission_rule"
        )
    }
}

/// Summary descriptor for one managed session returned by `list_sessions`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RpcSessionDescriptor {
    pub session_id: Arc<str>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_preset: Option<String>,
    pub is_idle: bool,
    pub updated_at_ms: i64,
}

/// Structured success payload returned in `RpcResponse::result = Ok(...)`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum RpcData {
    Empty,
    Sessions {
        sessions: Vec<RpcSessionDescriptor>,
    },
    SessionCreated {
        session_id: Arc<str>,
        epoch: u64,
        seq: u64,
    },
    SessionSubscribed {
        session_id: Arc<str>,
        epoch: u64,
        seq: u64,
        snapshot: Value,
    },
    SessionLeaseReleased {
        session_id: Arc<str>,
        cwd: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        worktree_path: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        branch: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        storage_key: Option<String>,
    },
    Payload {
        value: Value,
    },
}

/// Strongly-typed streaming event payload inside [`RpcEventFrame`].
///
/// Hot token/tool-argument delta variants (`TextDelta`, `ThinkingDelta`, `ToolCallDelta`)
/// contain pure Rust fields and serialize directly to UTF-8 JSON bytes without intermediate
/// `serde_json::Value` allocations.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum RpcStreamEvent {
    // --- Hot coalescable streaming deltas (zero serde_json::Value) ---
    TextDelta {
        stream_id: Arc<str>,
        content_index: usize,
        delta: String,
    },
    ThinkingDelta {
        stream_id: Arc<str>,
        content_index: usize,
        delta: String,
    },
    ToolCallDelta {
        stream_id: Arc<str>,
        content_index: usize,
        arguments_delta: String,
    },

    // --- Message & block lifecycle ---
    StreamStart {
        stream_id: Arc<str>,
    },
    TextStart {
        stream_id: Arc<str>,
        content_index: usize,
    },
    TextEnd {
        stream_id: Arc<str>,
        content_index: usize,
        content: String,
    },
    ThinkingStart {
        stream_id: Arc<str>,
        content_index: usize,
    },
    ThinkingEnd {
        stream_id: Arc<str>,
        content_index: usize,
        content: String,
    },
    ToolCallStart {
        stream_id: Arc<str>,
        content_index: usize,
        id: String,
        tool_name: String,
    },
    ToolCallEnd {
        stream_id: Arc<str>,
        content_index: usize,
        id: String,
        tool_name: String,
        arguments: Value,
    },
    MessageStart {
        message: Value,
    },
    MessageEnd {
        message: Value,
    },

    // --- Turn & run lifecycle ---
    AgentStart {},
    AgentEnd {
        will_retry: bool,
        message_count: usize,
    },
    AgentSettled {
        aborted: bool,
    },
    TurnStart {},
    TurnEnd {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        stop_reason: Option<String>,
        tool_result_count: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message: Option<Value>,
    },

    // --- Tool execution lifecycle ---
    ToolExecutionStart {
        tool_call_id: String,
        tool_name: String,
        args: Value,
    },
    ToolExecutionUpdate {
        tool_call_id: String,
        tool_name: String,
        args: Value,
        partial_result: Value,
    },
    ToolExecutionEnd {
        tool_call_id: String,
        tool_name: String,
        result: Value,
        is_error: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        duration_ms: Option<u64>,
    },

    // --- Session runtime & control ---
    QueueUpdate {
        steering: Vec<String>,
        follow_up: Vec<String>,
    },
    CompactionStart {
        reason: String,
    },
    CompactionEnd {
        reason: String,
        aborted: bool,
        will_retry: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        estimated_tokens_after: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error_message: Option<String>,
    },
    AutoRetryStart {
        attempt: u32,
        max_attempts: u32,
        delay_ms: u64,
        error_message: String,
    },
    AutoRetryEnd {
        success: bool,
        attempt: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        final_error: Option<String>,
    },
    SuspendRequested {
        reason: String,
    },
    SessionSuspended {
        reason: String,
    },
    SessionInfoChanged {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
    },
    ThinkingLevelChanged {
        level: RpcThinkingLevel,
    },
    BashExecutionUpdate {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        id: Option<String>,
        delta: String,
    },
    GenerationChanged {
        epoch: u64,
        revision: u64,
    },
    Notice {
        level: String,
        message: String,
    },
    UiRequest {
        request_id: Arc<str>,
        method: String,
        payload: Value,
    },
    PermissionRequest {
        request_id: Arc<str>,
        tool_name: String,
        summary: String,
        payload: Value,
    },
    ApprovalRequested {
        approval: Value,
    },
    ApprovalResolved {
        approval: Value,
    },
    RunStarted {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        claim_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        thread: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reply_to_message_id: Option<String>,
    },
    RunFinished {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        claim_id: Option<String>,
        deferred_for_approval: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    SnapshotResync {
        snapshot: Value,
    },
    ExtensionError {
        extension_path: String,
        event: String,
        error: String,
    },
}

/// Projects an [`AgentSessionEvent`] directly into a typed [`RpcStreamEvent`].
///
/// Hot `TextDelta` / `ThinkingDelta` / `ToolCallDelta` updates construct zero `serde_json::Value`
/// allocations.
pub fn session_event_to_v2(
    event: &AgentSessionEvent,
    stream_id: &Arc<str>,
) -> Option<RpcStreamEvent> {
    match event {
        AgentSessionEvent::Agent(agent_event) => match agent_event.as_ref() {
            AgentEvent::AgentStart => Some(RpcStreamEvent::AgentStart {}),
            AgentEvent::AgentEnd { messages } => Some(RpcStreamEvent::AgentEnd {
                will_retry: false,
                message_count: messages.len(),
            }),
            AgentEvent::TurnStart => Some(RpcStreamEvent::TurnStart {}),
            AgentEvent::TurnEnd {
                message,
                tool_results,
            } => Some(RpcStreamEvent::TurnEnd {
                stop_reason: Some(format!("{:?}", message.stop_reason).to_ascii_lowercase()),
                tool_result_count: tool_results.len(),
                message: serde_json::to_value(pi_core::Message::Assistant(Arc::clone(message)))
                    .ok(),
            }),
            AgentEvent::MessageStart { message } => Some(RpcStreamEvent::MessageStart {
                message: serde_json::to_value(message).unwrap_or(Value::Null),
            }),
            AgentEvent::MessageEnd { message } => Some(RpcStreamEvent::MessageEnd {
                message: serde_json::to_value(message).unwrap_or(Value::Null),
            }),
            AgentEvent::MessageUpdate { stream, update } => match update.as_ref() {
                StreamEvent::Start { .. } => Some(RpcStreamEvent::StreamStart {
                    stream_id: Arc::clone(stream_id),
                }),
                StreamEvent::TextStart { content_index } => Some(RpcStreamEvent::TextStart {
                    stream_id: Arc::clone(stream_id),
                    content_index: *content_index,
                }),
                StreamEvent::TextDelta {
                    content_index,
                    delta,
                } => Some(RpcStreamEvent::TextDelta {
                    stream_id: Arc::clone(stream_id),
                    content_index: *content_index,
                    delta: delta.clone(),
                }),
                StreamEvent::TextEnd { content_index, .. } => {
                    let content = stream
                        .snapshot()
                        .and_then(|msg| match msg.content.get(*content_index) {
                            Some(pi_core::ContentBlock::Text(t)) => Some(t.text.clone()),
                            _ => None,
                        })
                        .unwrap_or_default();
                    Some(RpcStreamEvent::TextEnd {
                        stream_id: Arc::clone(stream_id),
                        content_index: *content_index,
                        content,
                    })
                }
                StreamEvent::ThinkingStart { content_index } => {
                    Some(RpcStreamEvent::ThinkingStart {
                        stream_id: Arc::clone(stream_id),
                        content_index: *content_index,
                    })
                }
                StreamEvent::ThinkingDelta {
                    content_index,
                    delta,
                } => Some(RpcStreamEvent::ThinkingDelta {
                    stream_id: Arc::clone(stream_id),
                    content_index: *content_index,
                    delta: delta.clone(),
                }),
                StreamEvent::ThinkingEnd { content_index, .. } => {
                    let content = stream
                        .snapshot()
                        .and_then(|msg| match msg.content.get(*content_index) {
                            Some(pi_core::ContentBlock::Thinking(t)) => Some(t.thinking.clone()),
                            _ => None,
                        })
                        .unwrap_or_default();
                    Some(RpcStreamEvent::ThinkingEnd {
                        stream_id: Arc::clone(stream_id),
                        content_index: *content_index,
                        content,
                    })
                }
                StreamEvent::ToolCallStart {
                    content_index,
                    id,
                    name,
                } => Some(RpcStreamEvent::ToolCallStart {
                    stream_id: Arc::clone(stream_id),
                    content_index: *content_index,
                    id: id.as_str().to_owned(),
                    tool_name: name.clone(),
                }),
                StreamEvent::ToolCallDelta {
                    content_index,
                    arguments_delta,
                } => Some(RpcStreamEvent::ToolCallDelta {
                    stream_id: Arc::clone(stream_id),
                    content_index: *content_index,
                    arguments_delta: arguments_delta.clone(),
                }),
                StreamEvent::ToolCallEnd { content_index, .. } => {
                    let (id, tool_name, arguments) = stream
                        .snapshot()
                        .and_then(|msg| match msg.content.get(*content_index) {
                            Some(pi_core::ContentBlock::ToolCall(tc)) => Some((
                                tc.id.as_str().to_owned(),
                                tc.name.clone(),
                                serde_json::from_str::<Value>(tc.arguments.get())
                                    .unwrap_or(Value::Null),
                            )),
                            _ => None,
                        })
                        .unwrap_or_else(|| (String::new(), String::new(), Value::Null));
                    Some(RpcStreamEvent::ToolCallEnd {
                        stream_id: Arc::clone(stream_id),
                        content_index: *content_index,
                        id,
                        tool_name,
                        arguments,
                    })
                }
                StreamEvent::Metadata { .. } | StreamEvent::ContentMetadata { .. } => None,
                _ => None,
            },
            AgentEvent::ToolExecutionStart {
                tool_call_id,
                tool_name,
                args,
            } => Some(RpcStreamEvent::ToolExecutionStart {
                tool_call_id: tool_call_id.as_str().to_owned(),
                tool_name: tool_name.clone(),
                args: serde_json::from_str(args.get()).unwrap_or(Value::Null),
            }),
            AgentEvent::ToolExecutionUpdate {
                tool_call_id,
                tool_name,
                args,
                partial_result,
            } => Some(RpcStreamEvent::ToolExecutionUpdate {
                tool_call_id: tool_call_id.as_str().to_owned(),
                tool_name: tool_name.clone(),
                args: serde_json::from_str(args.get()).unwrap_or(Value::Null),
                partial_result: crate::json_wire::tool_result_json(partial_result)
                    .unwrap_or(Value::Null),
            }),
            AgentEvent::ToolExecutionEnd {
                tool_call_id,
                tool_name,
                result,
                is_error,
                duration_ms,
            } => Some(RpcStreamEvent::ToolExecutionEnd {
                tool_call_id: tool_call_id.as_str().to_owned(),
                tool_name: tool_name.clone(),
                result: crate::json_wire::tool_result_json(result).unwrap_or(Value::Null),
                is_error: *is_error,
                duration_ms: *duration_ms,
            }),
        },
        AgentSessionEvent::AgentEnd {
            messages,
            will_retry,
        } => Some(RpcStreamEvent::AgentEnd {
            will_retry: *will_retry,
            message_count: messages.len(),
        }),
        AgentSessionEvent::AgentSettled { aborted } => {
            Some(RpcStreamEvent::AgentSettled { aborted: *aborted })
        }
        AgentSessionEvent::SuspendRequested { reason } => Some(RpcStreamEvent::SuspendRequested {
            reason: reason.summary.clone(),
        }),
        AgentSessionEvent::SessionSuspended { reason } => Some(RpcStreamEvent::SessionSuspended {
            reason: reason.summary.clone(),
        }),
        AgentSessionEvent::QueueUpdate {
            origin,
            steering,
            follow_up,
            ..
        } => {
            if *origin == pi_session::QueueUpdateOrigin::Retimed {
                return None;
            }
            Some(RpcStreamEvent::QueueUpdate {
                steering: steering.clone(),
                follow_up: follow_up.clone(),
            })
        }
        AgentSessionEvent::CompactionStart { reason } => Some(RpcStreamEvent::CompactionStart {
            reason: format!("{reason:?}").to_ascii_lowercase(),
        }),
        AgentSessionEvent::CompactionEnd {
            reason,
            estimated_tokens_after,
            aborted,
            will_retry,
            error_message,
            ..
        } => Some(RpcStreamEvent::CompactionEnd {
            reason: format!("{reason:?}").to_ascii_lowercase(),
            aborted: *aborted,
            will_retry: *will_retry,
            estimated_tokens_after: *estimated_tokens_after,
            error_message: error_message.clone(),
        }),
        AgentSessionEvent::AutoRetryStart {
            attempt,
            max_attempts,
            delay_ms,
            error_message,
        } => Some(RpcStreamEvent::AutoRetryStart {
            attempt: *attempt,
            max_attempts: *max_attempts,
            delay_ms: *delay_ms,
            error_message: error_message.clone(),
        }),
        AgentSessionEvent::AutoRetryEnd {
            success,
            attempt,
            final_error,
        } => Some(RpcStreamEvent::AutoRetryEnd {
            success: *success,
            attempt: *attempt,
            final_error: final_error.clone(),
        }),
        AgentSessionEvent::SessionInfoChanged { name } => {
            Some(RpcStreamEvent::SessionInfoChanged { name: name.clone() })
        }
        AgentSessionEvent::PluginNotice { message, level } => Some(RpcStreamEvent::Notice {
            level: format!("{level:?}").to_ascii_lowercase(),
            message: message.clone(),
        }),
        AgentSessionEvent::PluginError { diagnostic } => Some(RpcStreamEvent::ExtensionError {
            extension_path: diagnostic
                .source_path
                .as_deref()
                .unwrap_or(diagnostic.plugin_id.as_str())
                .to_owned(),
            event: diagnostic.hook.as_str().to_owned(),
            error: diagnostic
                .raw_message
                .as_deref()
                .unwrap_or(diagnostic.message.as_str())
                .to_owned(),
        }),
        AgentSessionEvent::ThinkingLevelChanged { level } => {
            Some(RpcStreamEvent::ThinkingLevelChanged {
                level: (*level).into(),
            })
        }
        AgentSessionEvent::BashExecutionUpdate {
            request_id, delta, ..
        } => Some(RpcStreamEvent::BashExecutionUpdate {
            id: request_id.clone(),
            delta: delta.clone(),
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn rpc_permission_mode_accepts_owner_permission_mode_compat_aliases() {
        for (raw, expected) in [
            ("accept_edits", RpcPermissionMode::AcceptEdits),
            ("accept-edits", RpcPermissionMode::AcceptEdits),
            ("acceptEdits", RpcPermissionMode::AcceptEdits),
            ("dont_ask", RpcPermissionMode::DontAsk),
            ("dont-ask", RpcPermissionMode::DontAsk),
            ("dontAsk", RpcPermissionMode::DontAsk),
            ("bypassPermissions", RpcPermissionMode::Bypass),
            ("bypass-permissions", RpcPermissionMode::Bypass),
            ("bypass_permissions", RpcPermissionMode::Bypass),
            ("bypass", RpcPermissionMode::Bypass),
        ] {
            let cmd: RpcCommand = serde_json::from_value(json!({
                "type": "set_permission_mode",
                "mode": raw,
            }))
            .unwrap_or_else(|err| panic!("failed to deserialize mode alias `{raw}`: {err}"));
            assert!(
                matches!(cmd, RpcCommand::SetPermissionMode { mode } if mode == expected),
                "unexpected mode for `{raw}`"
            );
        }
    }
}
