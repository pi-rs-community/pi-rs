//! Strongly-typed `schemars` union definitions for Server → Client requests & notifications.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::JsonRpcId;
use crate::schema::RpcThinkingLevel;

/// Schema-export union of Server → Client JSON-RPC Requests.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "method", content = "params")]
pub enum SchemaServerRequest {
    #[serde(rename = "permission/request")]
    PermissionRequest {
        #[serde(rename = "sessionId")]
        session_id: String,
        #[serde(rename = "toolName")]
        tool_name: String,
        summary: String,
        payload: Value,
    },
    #[serde(rename = "ui/request")]
    UiRequest {
        #[serde(rename = "sessionId")]
        session_id: String,
        #[serde(rename = "dialogMethod")]
        dialog_method: String,
        payload: Value,
    },
}

/// Schema-export union of Server → Client Notifications.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "method", content = "params")]
pub enum SchemaServerNotification {
    #[serde(rename = "$/cancelRequest")]
    CancelRequest {
        id: JsonRpcId,
        reason: String,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "resolvedBy"
        )]
        resolved_by: Option<String>,
    },
    #[serde(rename = "stream/start")]
    StreamStart {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        #[serde(rename = "streamId")]
        stream_id: String,
    },
    #[serde(rename = "stream/textStart")]
    StreamTextStart {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        #[serde(rename = "streamId")]
        stream_id: String,
        #[serde(rename = "contentIndex")]
        content_index: usize,
    },
    #[serde(rename = "stream/textDelta")]
    StreamTextDelta {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        #[serde(rename = "streamId")]
        stream_id: String,
        #[serde(rename = "contentIndex")]
        content_index: usize,
        delta: String,
    },
    #[serde(rename = "stream/textEnd")]
    StreamTextEnd {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        #[serde(rename = "streamId")]
        stream_id: String,
        #[serde(rename = "contentIndex")]
        content_index: usize,
        content: String,
    },
    #[serde(rename = "stream/thinkingStart")]
    StreamThinkingStart {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        #[serde(rename = "streamId")]
        stream_id: String,
        #[serde(rename = "contentIndex")]
        content_index: usize,
    },
    #[serde(rename = "stream/thinkingDelta")]
    StreamThinkingDelta {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        #[serde(rename = "streamId")]
        stream_id: String,
        #[serde(rename = "contentIndex")]
        content_index: usize,
        delta: String,
    },
    #[serde(rename = "stream/thinkingEnd")]
    StreamThinkingEnd {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        #[serde(rename = "streamId")]
        stream_id: String,
        #[serde(rename = "contentIndex")]
        content_index: usize,
        content: String,
    },
    #[serde(rename = "stream/toolCallStart")]
    StreamToolCallStart {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        #[serde(rename = "streamId")]
        stream_id: String,
        #[serde(rename = "contentIndex")]
        content_index: usize,
        id: String,
        #[serde(rename = "toolName")]
        tool_name: String,
    },
    #[serde(rename = "stream/toolCallDelta")]
    StreamToolCallDelta {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        #[serde(rename = "streamId")]
        stream_id: String,
        #[serde(rename = "contentIndex")]
        content_index: usize,
        #[serde(rename = "argumentsDelta")]
        arguments_delta: String,
    },
    #[serde(rename = "stream/toolCallEnd")]
    StreamToolCallEnd {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        #[serde(rename = "streamId")]
        stream_id: String,
        #[serde(rename = "contentIndex")]
        content_index: usize,
        id: String,
        #[serde(rename = "toolName")]
        tool_name: String,
        arguments: Value,
    },
    #[serde(rename = "turn/messageStart")]
    TurnMessageStart {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        message: Value,
    },
    #[serde(rename = "turn/messageEnd")]
    TurnMessageEnd {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        message: Value,
    },
    #[serde(rename = "turn/agentStart")]
    TurnAgentStart {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
    },
    #[serde(rename = "turn/agentEnd")]
    TurnAgentEnd {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        #[serde(rename = "willRetry")]
        will_retry: bool,
        #[serde(rename = "messageCount")]
        message_count: usize,
    },
    #[serde(rename = "turn/agentSettled")]
    TurnAgentSettled {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        aborted: bool,
    },
    #[serde(rename = "turn/start")]
    TurnStart {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
    },
    #[serde(rename = "turn/end")]
    TurnEnd {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "stopReason"
        )]
        stop_reason: Option<String>,
        #[serde(rename = "toolResultCount")]
        tool_result_count: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message: Option<Value>,
    },
    #[serde(rename = "turn/queueUpdated")]
    TurnQueueUpdated {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        steering: Vec<String>,
        #[serde(rename = "followUp")]
        follow_up: Vec<String>,
    },
    #[serde(rename = "turn/bashDelta")]
    TurnBashDelta {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        id: Option<String>,
        delta: String,
    },
    #[serde(rename = "tool/start")]
    ToolStart {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        #[serde(rename = "toolCallId")]
        tool_call_id: String,
        #[serde(rename = "toolName")]
        tool_name: String,
        args: Value,
    },
    #[serde(rename = "tool/update")]
    ToolUpdate {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        #[serde(rename = "toolCallId")]
        tool_call_id: String,
        #[serde(rename = "toolName")]
        tool_name: String,
        args: Value,
        #[serde(rename = "partialResult")]
        partial_result: Value,
    },
    #[serde(rename = "tool/end")]
    ToolEnd {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        #[serde(rename = "toolCallId")]
        tool_call_id: String,
        #[serde(rename = "toolName")]
        tool_name: String,
        result: Value,
        #[serde(rename = "isError")]
        is_error: bool,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "durationMs"
        )]
        duration_ms: Option<u64>,
    },
    #[serde(rename = "session/compactionStart")]
    SessionCompactionStart {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        reason: String,
    },
    #[serde(rename = "session/compactionEnd")]
    SessionCompactionEnd {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        reason: String,
        aborted: bool,
        #[serde(rename = "willRetry")]
        will_retry: bool,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "estimatedTokensAfter"
        )]
        estimated_tokens_after: Option<u64>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "errorMessage"
        )]
        error_message: Option<String>,
    },
    #[serde(rename = "session/autoRetryStart")]
    SessionAutoRetryStart {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        attempt: u32,
        #[serde(rename = "maxAttempts")]
        max_attempts: u32,
        #[serde(rename = "delayMs")]
        delay_ms: u64,
        #[serde(rename = "errorMessage")]
        error_message: String,
    },
    #[serde(rename = "session/autoRetryEnd")]
    SessionAutoRetryEnd {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        success: bool,
        attempt: u32,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "finalError"
        )]
        final_error: Option<String>,
    },
    #[serde(rename = "session/suspendRequested")]
    SessionSuspendRequested {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        reason: String,
    },
    #[serde(rename = "session/suspended")]
    SessionSuspended {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        reason: String,
    },
    #[serde(rename = "session/infoChanged")]
    SessionInfoChanged {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
    },
    #[serde(rename = "session/thinkingLevelChanged")]
    SessionThinkingLevelChanged {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        level: RpcThinkingLevel,
    },
    #[serde(rename = "session/generationChanged")]
    SessionGenerationChanged {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        #[serde(rename = "generationEpoch")]
        generation_epoch: u64,
        revision: u64,
    },
    #[serde(rename = "session/permissionModeChanged")]
    SessionPermissionModeChanged {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        mode: String,
        #[serde(rename = "previousMode")]
        previous_mode: String,
    },
    #[serde(rename = "session/approvalRequested")]
    SessionApprovalRequested {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        approval: Value,
    },
    #[serde(rename = "session/approvalResolved")]
    SessionApprovalResolved {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        approval: Value,
    },
    #[serde(rename = "session/runStarted")]
    SessionRunStarted {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "claimId")]
        claim_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        thread: Option<Value>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "replyToMessageId"
        )]
        reply_to_message_id: Option<String>,
    },
    #[serde(rename = "session/runFinished")]
    SessionRunFinished {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "claimId")]
        claim_id: Option<String>,
        #[serde(rename = "deferredForApproval")]
        deferred_for_approval: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
    },
    #[serde(rename = "session/snapshotResync")]
    SessionSnapshotResync {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        snapshot: Value,
    },
    #[serde(rename = "session/parked")]
    SessionParked {
        #[serde(rename = "sessionId")]
        session_id: String,
        #[serde(rename = "updatedAtMs")]
        updated_at_ms: i64,
    },
    #[serde(rename = "session/extensionError")]
    SessionExtensionError {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        #[serde(rename = "extensionPath")]
        extension_path: String,
        event: String,
        error: String,
    },
    #[serde(rename = "session/closed")]
    SessionClosed {
        #[serde(rename = "sessionId")]
        session_id: String,
        epoch: u64,
        seq: u64,
        reason: String,
    },
    #[serde(rename = "ui/notify")]
    UiNotify(Value),
}
