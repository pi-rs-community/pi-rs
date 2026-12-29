//! Unified strongly-typed JSON-RPC 2.0 Control Plane protocol (`stdio`, `daemon.sock`, `WSS /v1/ws`).
//!
//! Every frame carries `"jsonrpc": "2.0"`. Session-scoped notifications always include
//! `(sessionId, epoch, seq)` in `params`, and hot streaming deltas serialize directly
//! to UTF-8 NDJSON bytes without constructing intermediate `serde_json::Value` trees.

use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::schema::{
    RpcCommand, RpcEventFrame, RpcImageContent, RpcPermissionDecision, RpcPermissionMode,
    RpcPermissionRuleBucket, RpcQueueMode, RpcStreamEvent, RpcStreamingBehavior, RpcThinkingLevel,
};

pub const JSONRPC_VERSION: &str = "2.0";
pub const CONTROL_PLANE_PROTOCOL_VERSION: u32 = 1;

fn default_jsonrpc_version() -> String {
    JSONRPC_VERSION.to_owned()
}

/// Non-null JSON-RPC 2.0 request/response identifier.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum JsonRpcId {
    String(Arc<str>),
    Number(u64),
}

impl JsonRpcId {
    pub fn as_key_str(&self) -> Cow<'_, str> {
        match self {
            Self::String(s) => Cow::Borrowed(s.as_ref()),
            Self::Number(n) => Cow::Owned(n.to_string()),
        }
    }
}

impl From<&str> for JsonRpcId {
    fn from(value: &str) -> Self {
        Self::String(Arc::from(value))
    }
}

impl From<String> for JsonRpcId {
    fn from(value: String) -> Self {
        Self::String(Arc::from(value))
    }
}

impl From<u64> for JsonRpcId {
    fn from(value: u64) -> Self {
        Self::Number(value)
    }
}

/// Standard and application-level JSON-RPC 2.0 error codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum JsonRpcErrorCode {
    ParseError,
    InvalidRequest,
    MethodNotFound,
    InvalidParams,
    InternalError,
    RequestCancelled,
    NotInitialized,
    SessionNotFound,
    SessionLeased,
    PermissionDenied,
    Busy,
    SessionLeasedElsewhere,
}

impl JsonRpcErrorCode {
    pub const fn code(self) -> i32 {
        match self {
            Self::ParseError => -32700,
            Self::InvalidRequest => -32600,
            Self::MethodNotFound => -32601,
            Self::InvalidParams => -32602,
            Self::InternalError => -32603,
            Self::RequestCancelled => -32800,
            Self::NotInitialized => -32000,
            Self::SessionNotFound => -32001,
            Self::SessionLeased => -32002,
            Self::PermissionDenied => -32003,
            Self::Busy => -32004,
            Self::SessionLeasedElsewhere => -32009,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ParseError => "parse_error",
            Self::InvalidRequest => "invalid_request",
            Self::MethodNotFound => "method_not_found",
            Self::InvalidParams => "invalid_params",
            Self::InternalError => "internal_error",
            Self::RequestCancelled => "request_cancelled",
            Self::NotInitialized => "not_initialized",
            Self::SessionNotFound => "session_not_found",
            Self::SessionLeased => "session_leased",
            Self::PermissionDenied => "permission_denied",
            Self::Busy => "busy",
            Self::SessionLeasedElsewhere => "session_leased_elsewhere",
        }
    }
}

/// Machine-readable error details attached to [`JsonRpcError::data`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct JsonRpcErrorData {
    pub code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

/// JSON-RPC 2.0 `error` object.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct JsonRpcError {
    pub code: i32,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Box<JsonRpcErrorData>>,
}

impl JsonRpcError {
    pub fn new(kind: JsonRpcErrorCode, message: impl Into<String>) -> Self {
        Self {
            code: kind.code(),
            message: message.into(),
            data: Some(Box::new(JsonRpcErrorData {
                code: kind.as_str().to_owned(),
                details: None,
            })),
        }
    }

    pub fn with_details(mut self, details: Value) -> Self {
        if let Some(ref mut data) = self.data {
            data.details = Some(details);
        } else {
            self.data = Some(Box::new(JsonRpcErrorData {
                code: "error".to_owned(),
                details: Some(details),
            }));
        }
        self
    }
}

/// Bidirectional JSON-RPC 2.0 Request frame.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct JsonRpcRequest {
    #[serde(default = "default_jsonrpc_version")]
    pub jsonrpc: String,
    pub id: JsonRpcId,
    pub method: String,
    #[serde(default = "empty_object")]
    pub params: Value,
}

/// Bidirectional JSON-RPC 2.0 Success Response frame.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct JsonRpcSuccessResponse {
    #[serde(default = "default_jsonrpc_version")]
    pub jsonrpc: String,
    pub id: JsonRpcId,
    pub result: Value,
}

/// Bidirectional JSON-RPC 2.0 Error Response frame (`id` is `null` when request `id` was unreadable).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct JsonRpcErrorResponse {
    #[serde(default = "default_jsonrpc_version")]
    pub jsonrpc: String,
    pub id: Option<JsonRpcId>,
    pub error: JsonRpcError,
}

/// Bidirectional JSON-RPC 2.0 Notification frame (no `id`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct JsonRpcNotification {
    #[serde(default = "default_jsonrpc_version")]
    pub jsonrpc: String,
    pub method: String,
    #[serde(default = "empty_object")]
    pub params: Value,
}

fn empty_object() -> Value {
    Value::Object(Map::new())
}

/// Server runtime mode reported in [`InitializeResult`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeMode {
    Stdio,
    Mux,
    Daemon,
    Gateway,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PeerInfo {
    pub name: String,
    pub version: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct InitializeAuth {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ticket: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct InitializeParams {
    #[serde(default = "default_protocol_version")]
    pub protocol_version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_info: Option<PeerInfo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<InitializeAuth>,
}

const fn default_protocol_version() -> u32 {
    CONTROL_PLANE_PROTOCOL_VERSION
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct InitializeResult {
    pub protocol_version: u32,
    pub server_info: PeerInfo,
    pub runtime_mode: RuntimeMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_session_id: Option<Arc<str>>,
    pub capabilities: Value,
}

/// Root schema exported to `specs/jsonrpc-v1.schema.json` and `packages/rpc-types/index.d.ts`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct JsonRpcProtocolSchema {
    pub jsonrpc_version: String,
    pub protocol_version: u32,
    pub request: JsonRpcRequest,
    pub success_response: JsonRpcSuccessResponse,
    pub error_response: JsonRpcErrorResponse,
    pub notification: JsonRpcNotification,
    pub initialize_params: InitializeParams,
    pub initialize_result: InitializeResult,
    pub error_code: JsonRpcErrorCode,
    pub client_method: SchemaClientMethod,
    pub server_request: SchemaServerRequest,
    pub server_notification: SchemaServerNotification,
}

/// Schema-export union of Client → Server methods.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "method", content = "params")]
pub enum SchemaClientMethod {
    #[serde(rename = "initialize")]
    Initialize(InitializeParams),
    #[serde(rename = "ping")]
    Ping {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ts: Option<i64>,
    },
    #[serde(rename = "session/list")]
    SessionList {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        workspaces: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "includeStats")]
        include_stats: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        profile: Option<String>,
    },
    #[serde(rename = "session/getSummary")]
    SessionGetSummary {
        #[serde(rename = "sessionId")]
        session_id: String,
    },
    #[serde(rename = "session/getHistory")]
    SessionGetHistory {
        #[serde(rename = "sessionId")]
        session_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "includeTree")]
        include_tree: Option<bool>,
    },
    #[serde(rename = "session/listSidecars")]
    SessionListSidecars {
        #[serde(rename = "parentSessionId")]
        parent_session_id: String,
    },
    #[serde(rename = "session/promoteSidecar")]
    SessionPromoteSidecar {
        #[serde(rename = "sessionId")]
        session_id: String,
    },
    #[serde(rename = "session/create")]
    SessionCreate {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "workspacePreset")]
        workspace_preset: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "additionalDirectories")]
        additional_directories: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "workingDirectoryOverride")]
        working_directory_override: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "permissionMode")]
        permission_mode: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "thinkingLevel")]
        thinking_level: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "systemPrompt")]
        system_prompt: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "trustOverride")]
        trust_override: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "ephemeralMcpServers")]
        ephemeral_mcp_servers: Option<Vec<Value>>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionKind")]
        session_kind: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "parentSessionId")]
        parent_session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "isolatedParentSessionId")]
        isolated_parent_session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ephemeral: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        extensions: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
    },
    #[serde(rename = "session/open")]
    SessionOpen { locator: String },
    #[serde(rename = "session/switch")]
    SessionSwitch {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(rename = "sessionPath")]
        session_path: String,
    },
    #[serde(rename = "session/new")]
    SessionNew {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "parentSession")]
        parent_session: Option<String>,
    },
    #[serde(rename = "session/delete")]
    SessionDelete {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        locator: Option<String>,
    },
    #[serde(rename = "session/search")]
    SessionSearch {
        query: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        workspaces: Option<Vec<String>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        role: Option<String>,
        #[serde(default, rename = "caseSensitive")]
        case_sensitive: bool,
        #[serde(default)]
        regex: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "maxLinesPerSession")]
        max_lines_per_session: Option<usize>,
    },
    #[serde(rename = "session/subscribe")]
    SessionSubscribe {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        epoch: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "fromSeqExclusive")]
        from_seq_exclusive: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "ephemeralMcpServers")]
        ephemeral_mcp_servers: Option<Vec<Value>>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "systemPrompt")]
        system_prompt: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "trustOverride")]
        trust_override: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        extensions: Option<Vec<String>>,
    },
    #[serde(rename = "session/unsubscribe")]
    SessionUnsubscribe {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "session/releaseLease")]
    SessionReleaseLease {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "session/getState")]
    SessionGetState {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "session/setName")]
    SessionSetName {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        name: String,
    },
    #[serde(rename = "session/getMessages")]
    SessionGetMessages {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "session/getEntries")]
    SessionGetEntries {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        since: Option<String>,
    },
    #[serde(rename = "session/getRuns")]
    SessionGetRuns {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        since: Option<String>,
    },
    #[serde(rename = "session/getStats")]
    SessionGetStats {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "session/getInspect")]
    SessionGetInspect {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "session/getCommands")]
    SessionGetCommands {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "session/getLastAssistantText")]
    SessionGetLastAssistantText {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "session/exportHtml")]
    SessionExportHtml {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "outputPath")]
        output_path: Option<String>,
    },
    #[serde(rename = "session/compact")]
    SessionCompact {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "customInstructions")]
        custom_instructions: Option<String>,
    },
    #[serde(rename = "session/setAutoCompaction")]
    SessionSetAutoCompaction {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        enabled: bool,
    },
    #[serde(rename = "session/setAutoRetry")]
    SessionSetAutoRetry {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        enabled: bool,
    },
    #[serde(rename = "session/abortRetry")]
    SessionAbortRetry {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "session/resumeInterrupted")]
    SessionResumeInterrupted {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "restartLimit")]
        restart_limit: Option<u32>,
    },
    #[serde(rename = "session/abandonInterrupted")]
    SessionAbandonInterrupted {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "turn/prompt")]
    TurnPrompt {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        message: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        images: Vec<RpcImageContent>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "streamingBehavior")]
        streaming_behavior: Option<RpcStreamingBehavior>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "thinkingLevel")]
        thinking_level: Option<RpcThinkingLevel>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "permissionMode")]
        permission_mode: Option<RpcPermissionMode>,
    },
    #[serde(rename = "turn/steer")]
    TurnSteer {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        message: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        images: Vec<RpcImageContent>,
    },
    #[serde(rename = "turn/followUp")]
    TurnFollowUp {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        message: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        images: Vec<RpcImageContent>,
    },
    #[serde(rename = "turn/abort")]
    TurnAbort {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "turn/clearQueue")]
    TurnClearQueue {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "turn/setSteeringMode")]
    TurnSetSteeringMode {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        mode: RpcQueueMode,
    },
    #[serde(rename = "turn/setFollowUpMode")]
    TurnSetFollowUpMode {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        mode: RpcQueueMode,
    },
    #[serde(rename = "turn/suspend")]
    TurnSuspend {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
    },
    #[serde(rename = "turn/continueSuspended")]
    TurnContinueSuspended {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "turn/continueStopped")]
    TurnContinueStopped {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "turn/bash")]
    TurnBash {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        command: String,
        #[serde(default, rename = "excludeFromContext")]
        exclude_from_context: bool,
    },
    #[serde(rename = "turn/abortBash")]
    TurnAbortBash {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "model/list")]
    ModelList {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "model/set")]
    ModelSet {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        provider: String,
        #[serde(rename = "modelId")]
        model_id: String,
    },
    #[serde(rename = "model/cycle")]
    ModelCycle {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "model/listThinkingLevels")]
    ModelListThinkingLevels {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "model/setThinkingLevel")]
    ModelSetThinkingLevel {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        level: RpcThinkingLevel,
    },
    #[serde(rename = "model/cycleThinkingLevel")]
    ModelCycleThinkingLevel {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "tree/get")]
    TreeGet {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "tree/navigate")]
    TreeNavigate {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(rename = "entryId")]
        entry_id: String,
        #[serde(default)]
        summarize: bool,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "customInstructions")]
        custom_instructions: Option<String>,
        #[serde(default, rename = "replaceInstructions")]
        replace_instructions: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
    },
    #[serde(rename = "tree/fork")]
    TreeFork {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(rename = "entryId")]
        entry_id: String,
    },
    #[serde(rename = "tree/clone")]
    TreeClone {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "tree/getForkMessages")]
    TreeGetForkMessages {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "tree/setLabel")]
    TreeSetLabel {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        #[serde(rename = "entryId")]
        entry_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
    },
    #[serde(rename = "permission/getMode")]
    PermissionGetMode {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "permission/setMode")]
    PermissionSetMode {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        mode: RpcPermissionMode,
    },
    #[serde(rename = "permission/getRules")]
    PermissionGetRules {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
    },
    #[serde(rename = "permission/addRule")]
    PermissionAddRule {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        bucket: RpcPermissionRuleBucket,
        rule: String,
        #[serde(default = "default_true")]
        persist: bool,
    },
    #[serde(rename = "permission/removeRule")]
    PermissionRemoveRule {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "sessionId")]
        session_id: Option<String>,
        bucket: RpcPermissionRuleBucket,
        rule: String,
        #[serde(default = "default_true")]
        persist: bool,
    },
    #[serde(rename = "daemon/status")]
    DaemonStatus {},
    #[serde(rename = "daemon/reload")]
    DaemonReload {},
    #[serde(rename = "daemon/stop")]
    DaemonStop {},
    #[serde(rename = "daemon/handoff")]
    DaemonHandoff {
        #[serde(rename = "sessionIdOrPath")]
        session_id_or_path: String,
        thread: Value,
    },
    #[serde(rename = "daemon/approve")]
    DaemonApprove {
        #[serde(rename = "approvalId")]
        approval_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "actorId")]
        actor_id: Option<String>,
        #[serde(default, rename = "sessionWide")]
        session_wide: bool,
    },
    #[serde(rename = "daemon/reject")]
    DaemonReject {
        #[serde(rename = "approvalId")]
        approval_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "actorId")]
        actor_id: Option<String>,
        #[serde(default = "default_true")]
        wake: bool,
    },
    #[serde(rename = "daemon/revise")]
    DaemonRevise {
        #[serde(rename = "approvalId")]
        approval_id: String,
        instruction: String,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "actorId")]
        actor_id: Option<String>,
    },
    #[serde(rename = "daemon/pair")]
    DaemonPair {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "channelId")]
        channel_id: Option<String>,
        #[serde(default)]
        list: bool,
        #[serde(default)]
        remote: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        role: Option<String>,
    },
    #[serde(rename = "daemon/listDevices")]
    DaemonListDevices {
        #[serde(default, rename = "includeRevoked")]
        include_revoked: bool,
    },
    #[serde(rename = "daemon/revokeDevice")]
    DaemonRevokeDevice {
        #[serde(rename = "deviceId")]
        device_id: String,
    },
    #[serde(rename = "daemon/listWorktrees")]
    DaemonListWorktrees {},
    #[serde(rename = "daemon/pruneWorktrees")]
    DaemonPruneWorktrees {
        #[serde(rename = "maxIdleMs")]
        max_idle_ms: i64,
    },
    #[serde(rename = "daemon/listSignals")]
    DaemonListSignals {},
    #[serde(rename = "daemon/setSignalPaused")]
    DaemonSetSignalPaused {
        #[serde(rename = "ruleId")]
        rule_id: String,
        paused: bool,
    },
    #[serde(rename = "daemon/dreamTrigger")]
    DaemonDreamTrigger {
        #[serde(default)]
        force: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        focus: Option<String>,
        #[serde(default, rename = "dryRun")]
        dry_run: bool,
    },
    #[serde(rename = "daemon/dreamStatus")]
    DaemonDreamStatus {},
    #[serde(rename = "daemon/dreamApply")]
    DaemonDreamApply {
        #[serde(rename = "runId")]
        run_id: String,
    },
    #[serde(rename = "daemon/dreamDiscard")]
    DaemonDreamDiscard {
        #[serde(rename = "runId")]
        run_id: String,
    },
    #[serde(rename = "daemon/dreamHistory")]
    DaemonDreamHistory {},
    #[serde(rename = "daemon/dreamRollback")]
    DaemonDreamRollback {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "targetRevision")]
        target_revision: Option<u64>,
    },
    #[serde(rename = "workspace/gitStatus")]
    WorkspaceGitStatus {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "workspaceId")]
        workspace_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
    },
    #[serde(rename = "workspace/gitDiff")]
    WorkspaceGitDiff {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "workspaceId")]
        workspace_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        file: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        base: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "maxBytes")]
        max_bytes: Option<usize>,
    },
    #[serde(rename = "workspace/gitBranches")]
    WorkspaceGitBranches {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "workspaceId")]
        workspace_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
    },
    #[serde(rename = "workspace/gitBranchChanges")]
    WorkspaceGitBranchChanges {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "workspaceId")]
        workspace_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        base: Option<String>,
    },
    #[serde(rename = "workspace/gitHunk")]
    WorkspaceGitHunk {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "workspaceId")]
        workspace_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        action: String,
        patch: String,
    },
    #[serde(rename = "workspace/gitCommit")]
    WorkspaceGitCommit {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "workspaceId")]
        workspace_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        message: String,
        #[serde(default, rename = "stageAll")]
        stage_all: bool,
    },
    #[serde(rename = "workspace/gitWorktrees")]
    WorkspaceGitWorktrees {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "workspaceId")]
        workspace_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
    },
    #[serde(rename = "workspace/fileTree")]
    WorkspaceFileTree {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "workspaceId")]
        workspace_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        path: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "maxDepth")]
        max_depth: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "maxEntries")]
        max_entries: Option<usize>,
    },
    #[serde(rename = "workspace/fileContent")]
    WorkspaceFileContent {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "workspaceId")]
        workspace_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        path: String,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "startLine")]
        start_line: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "endLine")]
        end_line: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "maxBytes")]
        max_bytes: Option<usize>,
    },
    #[serde(rename = "workspace/fileSearch")]
    WorkspaceFileSearch {
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "workspaceId")]
        workspace_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cwd: Option<String>,
        query: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<usize>,
    },
}

const fn default_true() -> bool {
    true
}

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
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "resolvedBy")]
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
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "stopReason")]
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
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "durationMs")]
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
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "estimatedTokensAfter")]
        estimated_tokens_after: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "errorMessage")]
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
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "finalError")]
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
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "replyToMessageId")]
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

/// Thread-safe per-connection `initialize` state machine.
#[derive(Debug, Default)]
pub struct HandshakeTracker {
    state: AtomicU8,
}

impl HandshakeTracker {
    const UNINITIALIZED: u8 = 0;
    const INITIALIZED: u8 = 1;

    pub const fn new() -> Self {
        Self {
            state: AtomicU8::new(Self::UNINITIALIZED),
        }
    }

    pub fn is_initialized(&self) -> bool {
        self.state.load(Ordering::Acquire) == Self::INITIALIZED
    }

    pub fn complete_initialize(&self) -> Result<(), JsonRpcError> {
        match self.state.compare_exchange(
            Self::UNINITIALIZED,
            Self::INITIALIZED,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => Ok(()),
            Err(_) => Err(JsonRpcError::new(
                JsonRpcErrorCode::InvalidRequest,
                "connection is already initialized",
            )),
        }
    }

    pub fn require_initialized(&self) -> Result<(), JsonRpcError> {
        if self.is_initialized() {
            Ok(())
        } else {
            Err(JsonRpcError::new(
                JsonRpcErrorCode::NotInitialized,
                "initialize handshake must complete before calling methods",
            ))
        }
    }
}

/// Parsed inbound JSON-RPC 2.0 frame.
#[derive(Debug, Clone, PartialEq)]
pub enum IncomingJsonRpc {
    Request(JsonRpcRequest),
    Notification(JsonRpcNotification),
    Response {
        id: JsonRpcId,
        result: Result<Value, JsonRpcError>,
    },
    /// Valid inbound Error Response carrying `"id": null` (must never be echoed back by a server).
    UnmatchedErrorResponse(JsonRpcError),
    Invalid {
        id: Option<JsonRpcId>,
        error: JsonRpcError,
    },
}

fn parse_id_value(v: &Value) -> Result<Option<JsonRpcId>, ()> {
    match v {
        Value::Null => Ok(None),
        Value::String(s) => Ok(Some(JsonRpcId::String(Arc::from(s.as_str())))),
        Value::Number(n) => n.as_u64().map(|u| Some(JsonRpcId::Number(u))).ok_or(()),
        _ => Err(()),
    }
}

/// Parses a single NDJSON line or WebSocket text payload according to strict JSON-RPC 2.0 rules.
pub fn parse_incoming_jsonrpc(raw: &[u8]) -> IncomingJsonRpc {
    let trimmed = raw.trim_ascii();
    if trimmed.first() == Some(&b'[') {
        return IncomingJsonRpc::Invalid {
            id: None,
            error: JsonRpcError::new(
                JsonRpcErrorCode::InvalidRequest,
                "JSON-RPC batch arrays are not supported",
            ),
        };
    }
    let val: Value = match serde_json::from_slice(trimmed) {
        Ok(v) => v,
        Err(err) => {
            return IncomingJsonRpc::Invalid {
                id: None,
                error: JsonRpcError::new(
                    JsonRpcErrorCode::ParseError,
                    format!("invalid JSON: {err}"),
                ),
            };
        }
    };
    let Some(mut obj) = val.as_object().cloned() else {
        return IncomingJsonRpc::Invalid {
            id: None,
            error: JsonRpcError::new(
                JsonRpcErrorCode::InvalidRequest,
                "JSON-RPC frame root must be a JSON object",
            ),
        };
    };

    let best_effort_id = obj
        .get("id")
        .and_then(|v| parse_id_value(v).ok().flatten());

    if obj.get("jsonrpc").and_then(Value::as_str) != Some(JSONRPC_VERSION) {
        return IncomingJsonRpc::Invalid {
            id: best_effort_id,
            error: JsonRpcError::new(
                JsonRpcErrorCode::InvalidRequest,
                "missing or invalid `jsonrpc: \"2.0\"` version field",
            ),
        };
    }

    let has_method = obj.contains_key("method");
    let has_id = obj.contains_key("id");
    let has_result = obj.contains_key("result");
    let has_error = obj.contains_key("error");

    if has_method {
        if has_result || has_error {
            return IncomingJsonRpc::Invalid {
                id: best_effort_id,
                error: JsonRpcError::new(
                    JsonRpcErrorCode::InvalidRequest,
                    "request/notification frame cannot carry `result` or `error`",
                ),
            };
        }
        let Some(method) = obj
            .remove("method")
            .and_then(|v| match v {
                Value::String(s) if !s.is_empty() => Some(s),
                _ => None,
            })
        else {
            return IncomingJsonRpc::Invalid {
                id: best_effort_id,
                error: JsonRpcError::new(
                    JsonRpcErrorCode::InvalidRequest,
                    "`method` must be a non-empty string",
                ),
            };
        };

        let params = match obj.remove("params") {
            None | Some(Value::Null) => Value::Object(Map::new()),
            Some(Value::Object(map)) => Value::Object(map),
            Some(_) => {
                return IncomingJsonRpc::Invalid {
                    id: best_effort_id,
                    error: JsonRpcError::new(
                        JsonRpcErrorCode::InvalidRequest,
                        "`params` must be a JSON object when provided",
                    ),
                };
            }
        };

        if has_id {
            let id_val = obj.remove("id").unwrap_or(Value::Null);
            match parse_id_value(&id_val) {
                Ok(Some(id)) => IncomingJsonRpc::Request(JsonRpcRequest {
                    jsonrpc: JSONRPC_VERSION.to_owned(),
                    id,
                    method,
                    params,
                }),
                Ok(None) => IncomingJsonRpc::Invalid {
                    id: None,
                    error: JsonRpcError::new(
                        JsonRpcErrorCode::InvalidRequest,
                        "request `id` must not be null",
                    ),
                },
                Err(()) => IncomingJsonRpc::Invalid {
                    id: None,
                    error: JsonRpcError::new(
                        JsonRpcErrorCode::InvalidRequest,
                        "request `id` must be a string or unsigned integer",
                    ),
                },
            }
        } else {
            IncomingJsonRpc::Notification(JsonRpcNotification {
                jsonrpc: JSONRPC_VERSION.to_owned(),
                method,
                params,
            })
        }
    } else if has_id && (has_result ^ has_error) {
        let id_val = obj.remove("id").unwrap_or(Value::Null);
        if has_result {
            match parse_id_value(&id_val) {
                Ok(Some(id)) => IncomingJsonRpc::Response {
                    id,
                    result: Ok(obj.remove("result").unwrap_or(Value::Null)),
                },
                _ => IncomingJsonRpc::Invalid {
                    id: None,
                    error: JsonRpcError::new(
                        JsonRpcErrorCode::InvalidRequest,
                        "success response requires a non-null string or integer `id`",
                    ),
                },
            }
        } else {
            let err_val = obj.remove("error").unwrap_or(Value::Null);
            let parsed_err: JsonRpcError = match serde_json::from_value(err_val) {
                Ok(e) => e,
                Err(e) => {
                    return IncomingJsonRpc::Invalid {
                        id: best_effort_id,
                        error: JsonRpcError::new(
                            JsonRpcErrorCode::InvalidRequest,
                            format!("malformed `error` object: {e}"),
                        ),
                    };
                }
            };
            match parse_id_value(&id_val) {
                Ok(Some(id)) => IncomingJsonRpc::Response {
                    id,
                    result: Err(parsed_err),
                },
                Ok(None) => IncomingJsonRpc::UnmatchedErrorResponse(parsed_err),
                Err(()) => IncomingJsonRpc::Invalid {
                    id: None,
                    error: JsonRpcError::new(
                        JsonRpcErrorCode::InvalidRequest,
                        "error response `id` must be null, a string, or an unsigned integer",
                    ),
                },
            }
        }
    } else {
        IncomingJsonRpc::Invalid {
            id: best_effort_id,
            error: JsonRpcError::new(
                JsonRpcErrorCode::InvalidRequest,
                "malformed JSON-RPC 2.0 frame",
            ),
        }
    }
}

pub fn encode_success_ndjson(
    id: &JsonRpcId,
    result: &Value,
) -> Result<Vec<u8>, serde_json::Error> {
    #[derive(Serialize)]
    struct Out<'a> {
        jsonrpc: &'static str,
        id: &'a JsonRpcId,
        result: &'a Value,
    }
    let mut bytes = serde_json::to_vec(&Out {
        jsonrpc: JSONRPC_VERSION,
        id,
        result,
    })?;
    bytes.push(b'\n');
    Ok(bytes)
}

pub fn encode_error_ndjson(
    id: Option<&JsonRpcId>,
    error: &JsonRpcError,
) -> Result<Vec<u8>, serde_json::Error> {
    #[derive(Serialize)]
    struct Out<'a> {
        jsonrpc: &'static str,
        id: Option<&'a JsonRpcId>,
        error: &'a JsonRpcError,
    }
    let mut bytes = serde_json::to_vec(&Out {
        jsonrpc: JSONRPC_VERSION,
        id,
        error,
    })?;
    bytes.push(b'\n');
    Ok(bytes)
}

pub fn encode_request_ndjson(
    id: &JsonRpcId,
    method: &str,
    params: &Value,
) -> Result<Vec<u8>, serde_json::Error> {
    #[derive(Serialize)]
    struct Out<'a> {
        jsonrpc: &'static str,
        id: &'a JsonRpcId,
        method: &'a str,
        params: &'a Value,
    }
    let mut bytes = serde_json::to_vec(&Out {
        jsonrpc: JSONRPC_VERSION,
        id,
        method,
        params,
    })?;
    bytes.push(b'\n');
    Ok(bytes)
}

pub fn encode_notification_ndjson(
    method: &str,
    params: &Value,
) -> Result<Vec<u8>, serde_json::Error> {
    #[derive(Serialize)]
    struct Out<'a> {
        jsonrpc: &'static str,
        method: &'a str,
        params: &'a Value,
    }
    let mut bytes = serde_json::to_vec(&Out {
        jsonrpc: JSONRPC_VERSION,
        method,
        params,
    })?;
    bytes.push(b'\n');
    Ok(bytes)
}

pub fn encode_cancel_request_ndjson(
    id: &JsonRpcId,
    reason: &str,
    resolved_by: Option<&str>,
) -> Result<Vec<u8>, serde_json::Error> {
    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    struct CancelParams<'a> {
        id: &'a JsonRpcId,
        reason: &'a str,
        #[serde(skip_serializing_if = "Option::is_none")]
        resolved_by: Option<&'a str>,
    }
    #[derive(Serialize)]
    struct Out<'a> {
        jsonrpc: &'static str,
        method: &'static str,
        params: CancelParams<'a>,
    }
    let mut bytes = serde_json::to_vec(&Out {
        jsonrpc: JSONRPC_VERSION,
        method: "$/cancelRequest",
        params: CancelParams {
            id,
            reason,
            resolved_by,
        },
    })?;
    bytes.push(b'\n');
    Ok(bytes)
}

#[derive(Serialize)]
struct OutboundNotif<'a, P: Serialize> {
    jsonrpc: &'static str,
    method: &'static str,
    params: P,
    #[serde(skip)]
    _marker: std::marker::PhantomData<&'a ()>,
}

fn serialize_notif<P: Serialize>(
    method: &'static str,
    params: P,
) -> Result<Vec<u8>, serde_json::Error> {
    let mut bytes = serde_json::to_vec(&OutboundNotif {
        jsonrpc: JSONRPC_VERSION,
        method,
        params,
        _marker: std::marker::PhantomData,
    })?;
    bytes.push(b'\n');
    Ok(bytes)
}

/// Serializes an [`RpcEventFrame`] directly into a JSON-RPC 2.0 Notification NDJSON line.
///
/// Hot `TextDelta`, `ThinkingDelta`, and `ToolCallDelta` variants construct zero
/// intermediate `serde_json::Value` allocations.
pub fn encode_jsonrpc_event_ndjson(frame: &RpcEventFrame) -> Result<Vec<u8>, serde_json::Error> {
    let sid = frame.session_id.as_ref();
    let epoch = frame.epoch;
    let seq = frame.seq;

    match &frame.event {
        RpcStreamEvent::TextDelta {
            stream_id,
            content_index,
            delta,
        } => {
            #[derive(Serialize)]
            #[serde(rename_all = "camelCase")]
            struct P<'a> {
                session_id: &'a str,
                epoch: u64,
                seq: u64,
                stream_id: &'a str,
                content_index: usize,
                delta: &'a str,
            }
            serialize_notif(
                "stream/textDelta",
                P {
                    session_id: sid,
                    epoch,
                    seq,
                    stream_id: stream_id.as_ref(),
                    content_index: *content_index,
                    delta: delta.as_str(),
                },
            )
        }
        RpcStreamEvent::ThinkingDelta {
            stream_id,
            content_index,
            delta,
        } => {
            #[derive(Serialize)]
            #[serde(rename_all = "camelCase")]
            struct P<'a> {
                session_id: &'a str,
                epoch: u64,
                seq: u64,
                stream_id: &'a str,
                content_index: usize,
                delta: &'a str,
            }
            serialize_notif(
                "stream/thinkingDelta",
                P {
                    session_id: sid,
                    epoch,
                    seq,
                    stream_id: stream_id.as_ref(),
                    content_index: *content_index,
                    delta: delta.as_str(),
                },
            )
        }
        RpcStreamEvent::ToolCallDelta {
            stream_id,
            content_index,
            arguments_delta,
        } => {
            #[derive(Serialize)]
            #[serde(rename_all = "camelCase")]
            struct P<'a> {
                session_id: &'a str,
                epoch: u64,
                seq: u64,
                stream_id: &'a str,
                content_index: usize,
                arguments_delta: &'a str,
            }
            serialize_notif(
                "stream/toolCallDelta",
                P {
                    session_id: sid,
                    epoch,
                    seq,
                    stream_id: stream_id.as_ref(),
                    content_index: *content_index,
                    arguments_delta: arguments_delta.as_str(),
                },
            )
        }
        other => {
            let (method, mut body) = stream_event_method_and_body(other);
            if let Value::Object(ref mut map) = body {
                map.insert("sessionId".to_owned(), Value::String(sid.to_owned()));
                map.insert("epoch".to_owned(), json!(epoch));
                map.insert("seq".to_owned(), json!(seq));
            }
            encode_notification_ndjson(method, &body)
        }
    }
}

fn stream_event_method_and_body(event: &RpcStreamEvent) -> (&'static str, Value) {
    match event {
        RpcStreamEvent::TextDelta {
            stream_id,
            content_index,
            delta,
        } => (
            "stream/textDelta",
            json!({ "streamId": stream_id, "contentIndex": content_index, "delta": delta }),
        ),
        RpcStreamEvent::ThinkingDelta {
            stream_id,
            content_index,
            delta,
        } => (
            "stream/thinkingDelta",
            json!({ "streamId": stream_id, "contentIndex": content_index, "delta": delta }),
        ),
        RpcStreamEvent::ToolCallDelta {
            stream_id,
            content_index,
            arguments_delta,
        } => (
            "stream/toolCallDelta",
            json!({ "streamId": stream_id, "contentIndex": content_index, "argumentsDelta": arguments_delta }),
        ),
        RpcStreamEvent::StreamStart { stream_id } => {
            ("stream/start", json!({ "streamId": stream_id }))
        }
        RpcStreamEvent::TextStart {
            stream_id,
            content_index,
        } => (
            "stream/textStart",
            json!({ "streamId": stream_id, "contentIndex": content_index }),
        ),
        RpcStreamEvent::TextEnd {
            stream_id,
            content_index,
            content,
        } => (
            "stream/textEnd",
            json!({ "streamId": stream_id, "contentIndex": content_index, "content": content }),
        ),
        RpcStreamEvent::ThinkingStart {
            stream_id,
            content_index,
        } => (
            "stream/thinkingStart",
            json!({ "streamId": stream_id, "contentIndex": content_index }),
        ),
        RpcStreamEvent::ThinkingEnd {
            stream_id,
            content_index,
            content,
        } => (
            "stream/thinkingEnd",
            json!({ "streamId": stream_id, "contentIndex": content_index, "content": content }),
        ),
        RpcStreamEvent::ToolCallStart {
            stream_id,
            content_index,
            id,
            tool_name,
        } => (
            "stream/toolCallStart",
            json!({ "streamId": stream_id, "contentIndex": content_index, "id": id, "toolName": tool_name }),
        ),
        RpcStreamEvent::ToolCallEnd {
            stream_id,
            content_index,
            id,
            tool_name,
            arguments,
        } => (
            "stream/toolCallEnd",
            json!({ "streamId": stream_id, "contentIndex": content_index, "id": id, "toolName": tool_name, "arguments": arguments }),
        ),
        RpcStreamEvent::MessageStart { message } => {
            ("turn/messageStart", json!({ "message": message }))
        }
        RpcStreamEvent::MessageEnd { message } => {
            ("turn/messageEnd", json!({ "message": message }))
        }
        RpcStreamEvent::AgentStart {} => ("turn/agentStart", json!({})),
        RpcStreamEvent::AgentEnd {
            will_retry,
            message_count,
        } => (
            "turn/agentEnd",
            json!({ "willRetry": will_retry, "messageCount": message_count }),
        ),
        RpcStreamEvent::AgentSettled { aborted } => {
            ("turn/agentSettled", json!({ "aborted": aborted }))
        }
        RpcStreamEvent::TurnStart {} => ("turn/start", json!({})),
        RpcStreamEvent::TurnEnd {
            stop_reason,
            tool_result_count,
            message,
        } => {
            let mut m = json!({ "toolResultCount": tool_result_count });
            if let Some(sr) = stop_reason {
                m["stopReason"] = json!(sr);
            }
            if let Some(msg) = message {
                m["message"] = msg.clone();
            }
            ("turn/end", m)
        }
        RpcStreamEvent::ToolExecutionStart {
            tool_call_id,
            tool_name,
            args,
        } => (
            "tool/start",
            json!({ "toolCallId": tool_call_id, "toolName": tool_name, "args": args }),
        ),
        RpcStreamEvent::ToolExecutionUpdate {
            tool_call_id,
            tool_name,
            args,
            partial_result,
        } => (
            "tool/update",
            json!({ "toolCallId": tool_call_id, "toolName": tool_name, "args": args, "partialResult": partial_result }),
        ),
        RpcStreamEvent::ToolExecutionEnd {
            tool_call_id,
            tool_name,
            result,
            is_error,
            duration_ms,
        } => {
            let mut m = json!({
                "toolCallId": tool_call_id,
                "toolName": tool_name,
                "result": result,
                "isError": is_error,
            });
            if let Some(ms) = duration_ms {
                m["durationMs"] = json!(ms);
            }
            ("tool/end", m)
        }
        RpcStreamEvent::QueueUpdate {
            steering,
            follow_up,
        } => (
            "turn/queueUpdated",
            json!({ "steering": steering, "followUp": follow_up }),
        ),
        RpcStreamEvent::CompactionStart { reason } => {
            ("session/compactionStart", json!({ "reason": reason }))
        }
        RpcStreamEvent::CompactionEnd {
            reason,
            aborted,
            will_retry,
            estimated_tokens_after,
            error_message,
        } => {
            let mut m = json!({
                "reason": reason,
                "aborted": aborted,
                "willRetry": will_retry,
            });
            if let Some(t) = estimated_tokens_after {
                m["estimatedTokensAfter"] = json!(t);
            }
            if let Some(e) = error_message {
                m["errorMessage"] = json!(e);
            }
            ("session/compactionEnd", m)
        }
        RpcStreamEvent::AutoRetryStart {
            attempt,
            max_attempts,
            delay_ms,
            error_message,
        } => (
            "session/autoRetryStart",
            json!({
                "attempt": attempt,
                "maxAttempts": max_attempts,
                "delayMs": delay_ms,
                "errorMessage": error_message,
            }),
        ),
        RpcStreamEvent::AutoRetryEnd {
            success,
            attempt,
            final_error,
        } => {
            let mut m = json!({ "success": success, "attempt": attempt });
            if let Some(e) = final_error {
                m["finalError"] = json!(e);
            }
            ("session/autoRetryEnd", m)
        }
        RpcStreamEvent::SuspendRequested { reason } => {
            ("session/suspendRequested", json!({ "reason": reason }))
        }
        RpcStreamEvent::SessionSuspended { reason } => {
            ("session/suspended", json!({ "reason": reason }))
        }
        RpcStreamEvent::SessionInfoChanged { name } => (
            "session/infoChanged",
            match name {
                Some(n) => json!({ "name": n }),
                None => json!({}),
            },
        ),
        RpcStreamEvent::ThinkingLevelChanged { level } => (
            "session/thinkingLevelChanged",
            json!({ "level": level }),
        ),
        RpcStreamEvent::BashExecutionUpdate { id, delta } => {
            let mut m = json!({ "delta": delta });
            if let Some(id) = id {
                m["id"] = json!(id);
            }
            ("turn/bashDelta", m)
        }
        RpcStreamEvent::GenerationChanged { epoch, revision } => (
            "session/generationChanged",
            json!({ "generationEpoch": epoch, "revision": revision }),
        ),
        RpcStreamEvent::Notice { level, message } => (
            "ui/notify",
            json!({ "kind": "notice", "level": level, "message": message }),
        ),
        RpcStreamEvent::UiRequest {
            request_id,
            method,
            payload,
        } => {
            if method == "notification" {
                let mut m = payload.clone();
                if !m.is_object() {
                    m = json!({ "payload": payload });
                }
                ("ui/notify", m)
            } else {
                (
                    "ui/request",
                    json!({ "requestId": request_id, "dialogMethod": method, "payload": payload }),
                )
            }
        }
        RpcStreamEvent::PermissionRequest {
            request_id,
            tool_name,
            summary,
            payload,
        } => (
            "permission/request",
            json!({ "requestId": request_id, "toolName": tool_name, "summary": summary, "payload": payload }),
        ),
        RpcStreamEvent::ApprovalRequested { approval } => {
            ("session/approvalRequested", json!({ "approval": approval }))
        }
        RpcStreamEvent::ApprovalResolved { approval } => {
            ("session/approvalResolved", json!({ "approval": approval }))
        }
        RpcStreamEvent::RunStarted {
            claim_id,
            thread,
            reply_to_message_id,
        } => (
            "session/runStarted",
            json!({
                "claimId": claim_id,
                "thread": thread,
                "replyToMessageId": reply_to_message_id,
            }),
        ),
        RpcStreamEvent::RunFinished {
            claim_id,
            deferred_for_approval,
            error,
        } => (
            "session/runFinished",
            json!({
                "claimId": claim_id,
                "deferredForApproval": deferred_for_approval,
                "error": error,
            }),
        ),
        RpcStreamEvent::SnapshotResync { snapshot } => {
            ("session/snapshotResync", json!({ "snapshot": snapshot }))
        }
        RpcStreamEvent::ExtensionError {
            extension_path,
            event,
            error,
        } => (
            "session/extensionError",
            json!({ "extensionPath": extension_path, "event": event, "error": error }),
        ),
    }
}

/// Decodes a sequenced Server → Client [`JsonRpcNotification`] back into an [`RpcEventFrame`].
pub fn decode_jsonrpc_notification_to_event_frame(
    notif: &JsonRpcNotification,
) -> Result<Option<RpcEventFrame>, String> {
    let p = &notif.params;
    let Some(sid) = p.get("sessionId").and_then(Value::as_str) else {
        return Ok(None);
    };
    let epoch = p.get("epoch").and_then(Value::as_u64).unwrap_or(0);
    let seq = p.get("seq").and_then(Value::as_u64).unwrap_or(0);
    let str_field = |k: &str| p.get(k).and_then(Value::as_str).unwrap_or_default().to_owned();
    let arc_str = |k: &str| -> Arc<str> {
        Arc::from(p.get(k).and_then(Value::as_str).unwrap_or_default())
    };
    let usize_field = |k: &str| p.get(k).and_then(Value::as_u64).unwrap_or(0) as usize;

    let event = match notif.method.as_str() {
        "stream/textDelta" => RpcStreamEvent::TextDelta {
            stream_id: arc_str("streamId"),
            content_index: usize_field("contentIndex"),
            delta: str_field("delta"),
        },
        "stream/thinkingDelta" => RpcStreamEvent::ThinkingDelta {
            stream_id: arc_str("streamId"),
            content_index: usize_field("contentIndex"),
            delta: str_field("delta"),
        },
        "stream/toolCallDelta" => RpcStreamEvent::ToolCallDelta {
            stream_id: arc_str("streamId"),
            content_index: usize_field("contentIndex"),
            arguments_delta: str_field("argumentsDelta"),
        },
        "stream/start" => RpcStreamEvent::StreamStart {
            stream_id: arc_str("streamId"),
        },
        "stream/textStart" => RpcStreamEvent::TextStart {
            stream_id: arc_str("streamId"),
            content_index: usize_field("contentIndex"),
        },
        "stream/textEnd" => RpcStreamEvent::TextEnd {
            stream_id: arc_str("streamId"),
            content_index: usize_field("contentIndex"),
            content: str_field("content"),
        },
        "stream/thinkingStart" => RpcStreamEvent::ThinkingStart {
            stream_id: arc_str("streamId"),
            content_index: usize_field("contentIndex"),
        },
        "stream/thinkingEnd" => RpcStreamEvent::ThinkingEnd {
            stream_id: arc_str("streamId"),
            content_index: usize_field("contentIndex"),
            content: str_field("content"),
        },
        "stream/toolCallStart" => RpcStreamEvent::ToolCallStart {
            stream_id: arc_str("streamId"),
            content_index: usize_field("contentIndex"),
            id: str_field("id"),
            tool_name: str_field("toolName"),
        },
        "stream/toolCallEnd" => RpcStreamEvent::ToolCallEnd {
            stream_id: arc_str("streamId"),
            content_index: usize_field("contentIndex"),
            id: str_field("id"),
            tool_name: str_field("toolName"),
            arguments: p.get("arguments").cloned().unwrap_or(Value::Null),
        },
        "turn/messageStart" => RpcStreamEvent::MessageStart {
            message: p.get("message").cloned().unwrap_or(Value::Null),
        },
        "turn/messageEnd" => RpcStreamEvent::MessageEnd {
            message: p.get("message").cloned().unwrap_or(Value::Null),
        },
        "turn/agentStart" => RpcStreamEvent::AgentStart {},
        "turn/agentEnd" => RpcStreamEvent::AgentEnd {
            will_retry: p.get("willRetry").and_then(Value::as_bool).unwrap_or(false),
            message_count: usize_field("messageCount"),
        },
        "turn/agentSettled" => RpcStreamEvent::AgentSettled {
            aborted: p.get("aborted").and_then(Value::as_bool).unwrap_or(false),
        },
        "turn/start" => RpcStreamEvent::TurnStart {},
        "turn/end" => RpcStreamEvent::TurnEnd {
            stop_reason: p.get("stopReason").and_then(Value::as_str).map(str::to_owned),
            tool_result_count: usize_field("toolResultCount"),
            message: p.get("message").cloned(),
        },
        "tool/start" => RpcStreamEvent::ToolExecutionStart {
            tool_call_id: str_field("toolCallId"),
            tool_name: str_field("toolName"),
            args: p.get("args").cloned().unwrap_or(Value::Null),
        },
        "tool/update" => RpcStreamEvent::ToolExecutionUpdate {
            tool_call_id: str_field("toolCallId"),
            tool_name: str_field("toolName"),
            args: p.get("args").cloned().unwrap_or(Value::Null),
            partial_result: p.get("partialResult").cloned().unwrap_or(Value::Null),
        },
        "tool/end" => RpcStreamEvent::ToolExecutionEnd {
            tool_call_id: str_field("toolCallId"),
            tool_name: str_field("toolName"),
            result: p.get("result").cloned().unwrap_or(Value::Null),
            is_error: p.get("isError").and_then(Value::as_bool).unwrap_or(false),
            duration_ms: p.get("durationMs").and_then(Value::as_u64),
        },
        "turn/queueUpdated" => RpcStreamEvent::QueueUpdate {
            steering: serde_json::from_value(p.get("steering").cloned().unwrap_or_default())
                .unwrap_or_default(),
            follow_up: serde_json::from_value(p.get("followUp").cloned().unwrap_or_default())
                .unwrap_or_default(),
        },
        "session/compactionStart" => RpcStreamEvent::CompactionStart {
            reason: str_field("reason"),
        },
        "session/compactionEnd" => RpcStreamEvent::CompactionEnd {
            reason: str_field("reason"),
            aborted: p.get("aborted").and_then(Value::as_bool).unwrap_or(false),
            will_retry: p.get("willRetry").and_then(Value::as_bool).unwrap_or(false),
            estimated_tokens_after: p.get("estimatedTokensAfter").and_then(Value::as_u64),
            error_message: p
                .get("errorMessage")
                .and_then(Value::as_str)
                .map(str::to_owned),
        },
        "session/autoRetryStart" => RpcStreamEvent::AutoRetryStart {
            attempt: p.get("attempt").and_then(Value::as_u64).unwrap_or(0) as u32,
            max_attempts: p.get("maxAttempts").and_then(Value::as_u64).unwrap_or(0) as u32,
            delay_ms: p.get("delayMs").and_then(Value::as_u64).unwrap_or(0),
            error_message: str_field("errorMessage"),
        },
        "session/autoRetryEnd" => RpcStreamEvent::AutoRetryEnd {
            success: p.get("success").and_then(Value::as_bool).unwrap_or(false),
            attempt: p.get("attempt").and_then(Value::as_u64).unwrap_or(0) as u32,
            final_error: p
                .get("finalError")
                .and_then(Value::as_str)
                .map(str::to_owned),
        },
        "session/suspendRequested" => RpcStreamEvent::SuspendRequested {
            reason: str_field("reason"),
        },
        "session/suspended" => RpcStreamEvent::SessionSuspended {
            reason: str_field("reason"),
        },
        "session/infoChanged" => RpcStreamEvent::SessionInfoChanged {
            name: p.get("name").and_then(Value::as_str).map(str::to_owned),
        },
        "session/thinkingLevelChanged" => {
            let level: RpcThinkingLevel =
                serde_json::from_value(p.get("level").cloned().unwrap_or(json!("off")))
                    .map_err(|e| e.to_string())?;
            RpcStreamEvent::ThinkingLevelChanged { level }
        }
        "turn/bashDelta" => RpcStreamEvent::BashExecutionUpdate {
            id: p.get("id").and_then(Value::as_str).map(str::to_owned),
            delta: str_field("delta"),
        },
        "session/generationChanged" => RpcStreamEvent::GenerationChanged {
            epoch: p.get("generationEpoch").and_then(Value::as_u64).unwrap_or(epoch),
            revision: p.get("revision").and_then(Value::as_u64).unwrap_or(0),
        },
        "ui/notify" => {
            if p.get("kind").and_then(Value::as_str) == Some("notice") {
                RpcStreamEvent::Notice {
                    level: p
                        .get("level")
                        .and_then(Value::as_str)
                        .unwrap_or("info")
                        .to_owned(),
                    message: str_field("message"),
                }
            } else {
                RpcStreamEvent::UiRequest {
                    request_id: Arc::from("notify"),
                    method: "notification".to_owned(),
                    payload: p.clone(),
                }
            }
        }
        "session/approvalRequested" => RpcStreamEvent::ApprovalRequested {
            approval: p.get("approval").cloned().unwrap_or(Value::Null),
        },
        "session/approvalResolved" => RpcStreamEvent::ApprovalResolved {
            approval: p.get("approval").cloned().unwrap_or(Value::Null),
        },
        "session/runStarted" => RpcStreamEvent::RunStarted {
            claim_id: p.get("claimId").and_then(Value::as_str).map(str::to_owned),
            thread: p.get("thread").cloned(),
            reply_to_message_id: p
                .get("replyToMessageId")
                .and_then(Value::as_str)
                .map(str::to_owned),
        },
        "session/runFinished" => RpcStreamEvent::RunFinished {
            claim_id: p.get("claimId").and_then(Value::as_str).map(str::to_owned),
            deferred_for_approval: p
                .get("deferredForApproval")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            error: p.get("error").and_then(Value::as_str).map(str::to_owned),
        },
        "session/snapshotResync" => RpcStreamEvent::SnapshotResync {
            snapshot: p.get("snapshot").cloned().unwrap_or(Value::Null),
        },
        "session/extensionError" => RpcStreamEvent::ExtensionError {
            extension_path: str_field("extensionPath"),
            event: str_field("event"),
            error: str_field("error"),
        },
        _ => return Ok(None),
    };

    Ok(Some(RpcEventFrame {
        session_id: Arc::from(sid),
        epoch,
        seq,
        event,
    }))
}

fn map_command_type_for_method(method: &str) -> Option<&'static str> {
    match method {
        "session/create" => Some("create_session"),
        "session/subscribe" => Some("subscribe_session"),
        "session/unsubscribe" => Some("unsubscribe_session"),
        "session/releaseLease" => Some("release_session_lease"),
        "session/new" => Some("new_session"),
        "session/switch" | "session/open" => Some("switch_session"),
        "session/getState" => Some("get_state"),
        "session/setName" => Some("set_session_name"),
        "session/getMessages" => Some("get_messages"),
        "session/getEntries" => Some("get_entries"),
        "session/getRuns" => Some("get_runs"),
        "session/getStats" => Some("get_session_stats"),
        "session/getInspect" => Some("get_session_inspect"),
        "session/getCommands" => Some("get_commands"),
        "session/getLastAssistantText" => Some("get_last_assistant_text"),
        "session/exportHtml" => Some("export_html"),
        "session/compact" => Some("compact"),
        "session/setAutoCompaction" => Some("set_auto_compaction"),
        "session/setAutoRetry" => Some("set_auto_retry"),
        "session/abortRetry" => Some("abort_retry"),
        "session/resumeInterrupted" => Some("resume_interrupted"),
        "session/abandonInterrupted" => Some("abandon_interrupted"),
        "turn/prompt" => Some("prompt"),
        "turn/steer" => Some("steer"),
        "turn/followUp" => Some("follow_up"),
        "turn/abort" => Some("abort"),
        "turn/clearQueue" => Some("clear_queue"),
        "turn/setSteeringMode" => Some("set_steering_mode"),
        "turn/setFollowUpMode" => Some("set_follow_up_mode"),
        "turn/suspend" => Some("suspend"),
        "turn/continueSuspended" => Some("continue_suspended"),
        "turn/continueStopped" => Some("continue_stopped"),
        "turn/bash" => Some("bash"),
        "turn/abortBash" => Some("abort_bash"),
        "model/list" => Some("get_available_models"),
        "model/set" => Some("set_model"),
        "model/cycle" => Some("cycle_model"),
        "model/listThinkingLevels" => Some("get_available_thinking_levels"),
        "model/setThinkingLevel" => Some("set_thinking_level"),
        "model/cycleThinkingLevel" => Some("cycle_thinking_level"),
        "tree/get" => Some("get_tree"),
        "tree/navigate" => Some("navigate_tree"),
        "tree/fork" => Some("fork"),
        "tree/clone" => Some("clone"),
        "tree/getForkMessages" => Some("get_fork_messages"),
        "tree/setLabel" => Some("set_label"),
        "permission/getMode" => Some("get_permission_mode"),
        "permission/setMode" => Some("set_permission_mode"),
        "permission/getRules" => Some("get_permission_rules"),
        "permission/addRule" => Some("add_permission_rule"),
        "permission/removeRule" => Some("remove_permission_rule"),
        _ => None,
    }
}

pub type MappedRpcCommand = Option<(Option<Arc<str>>, RpcCommand)>;

/// Maps a JSON-RPC 2.0 `method` + `params` object onto [`RpcCommand`] when it corresponds
/// to a standard session/turn/model/tree/permission operation.
///
/// Returns `Ok(None)` for lifecycle, repository-query, `daemon/*`, or `workspace/*` methods.
pub fn map_jsonrpc_to_rpc_command(
    method: &str,
    params: &Value,
) -> Result<MappedRpcCommand, JsonRpcError> {
    let Some(cmd_type) = map_command_type_for_method(method) else {
        return Ok(None);
    };
    let mut obj = params.as_object().cloned().unwrap_or_default();
    let session_id = obj
        .remove("sessionId")
        .and_then(|v| v.as_str().filter(|s| !s.is_empty()).map(Arc::from));
    if method == "session/open"
        && !obj.contains_key("sessionPath")
        && let Some(loc) = obj.remove("locator")
    {
        obj.insert("sessionPath".to_owned(), loc);
    }
    if method == "session/subscribe"
        && !obj.contains_key("fromSeq")
        && let Some(seq) = obj.get("fromSeqExclusive").cloned()
    {
        obj.insert("fromSeq".to_owned(), seq);
    }
    obj.insert("type".to_owned(), Value::String(cmd_type.to_owned()));
    let cmd: RpcCommand = serde_json::from_value(Value::Object(obj)).map_err(|err| {
        JsonRpcError::new(
            JsonRpcErrorCode::InvalidParams,
            format!("invalid params for `{method}`: {err}"),
        )
    })?;
    Ok(Some((session_id, cmd)))
}

/// Converts a legacy [`crate::schema::RpcWireError`] into a [`JsonRpcError`].
pub fn wire_error_to_jsonrpc(err: crate::schema::RpcWireError) -> JsonRpcError {
    use crate::schema::RpcErrorCode;
    let kind = match err.code {
        RpcErrorCode::ParseError => JsonRpcErrorCode::ParseError,
        RpcErrorCode::InvalidCommand => JsonRpcErrorCode::InvalidParams,
        RpcErrorCode::UnknownCommand => JsonRpcErrorCode::MethodNotFound,
        RpcErrorCode::SessionNotFound => JsonRpcErrorCode::SessionNotFound,
        RpcErrorCode::SessionLeased => JsonRpcErrorCode::SessionLeased,
        RpcErrorCode::PermissionDenied => JsonRpcErrorCode::PermissionDenied,
        RpcErrorCode::Cancelled => JsonRpcErrorCode::RequestCancelled,
        RpcErrorCode::Busy => JsonRpcErrorCode::Busy,
        RpcErrorCode::Internal => JsonRpcErrorCode::InternalError,
    };
    let mut out = JsonRpcError::new(kind, err.message);
    if let Some(details) = err.details {
        out = out.with_details(details);
    }
    out
}

/// Unwraps [`crate::schema::RpcData`] into a clean JSON-RPC `result` value without Rust enum tags.
pub fn rpc_data_to_jsonrpc_result(data: crate::schema::RpcData) -> Value {
    use crate::schema::RpcData;
    match data {
        RpcData::Empty => json!({}),
        RpcData::Payload { value } => value,
        RpcData::Sessions { sessions } => json!({ "sessions": sessions }),
        RpcData::SessionCreated {
            session_id,
            epoch,
            seq,
        } => json!({
            "sessionId": session_id,
            "epoch": epoch,
            "seq": seq,
        }),
        RpcData::SessionSubscribed {
            session_id,
            epoch,
            seq,
            snapshot,
        } => json!({
            "mode": "snapshot",
            "sessionId": session_id,
            "epoch": epoch,
            "seq": seq,
            "snapshot": snapshot,
        }),
        RpcData::SessionLeaseReleased {
            session_id,
            cwd,
            worktree_path,
            branch,
            storage_key,
        } => json!({
            "sessionId": session_id,
            "cwd": cwd,
            "worktreePath": worktree_path,
            "branch": branch,
            "storageKey": storage_key,
        }),
    }
}

/// Parses a Client → Server JSON-RPC `result` object answering `permission/request`.
pub fn parse_permission_response_value(value: &Value) -> RpcPermissionDecision {
    if let Ok(typed) = serde_json::from_value::<RpcPermissionDecision>(value.clone()) {
        return typed;
    }
    match value.get("decision").and_then(Value::as_str) {
        Some("allow_once" | "allowOnce") => RpcPermissionDecision::AllowOnce,
        Some("allow_session" | "allowSession") => RpcPermissionDecision::AllowSession,
        Some("allow_always" | "allowAlways") => RpcPermissionDecision::AllowAlways {
            rule: value.get("rule").and_then(Value::as_str).map(str::to_owned),
        },
        Some("dismiss") => RpcPermissionDecision::Dismiss {
            reason: value.get("reason").and_then(Value::as_str).map(str::to_owned),
        },
        Some("revise") => RpcPermissionDecision::Revise {
            instruction: value
                .get("instruction")
                .or_else(|| value.get("reason"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
        },
        _ => RpcPermissionDecision::Deny {
            reason: value.get("reason").and_then(Value::as_str).map(str::to_owned),
        },
    }
}
