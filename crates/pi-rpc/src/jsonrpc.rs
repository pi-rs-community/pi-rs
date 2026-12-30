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
use serde_json::value::RawValue;
use serde_json::{Map, Value, json};

use crate::schema::{RpcCommand, RpcPermissionDecision};

mod command_map;
mod events;
mod schema_defs;
mod server_schema;

pub use events::{decode_jsonrpc_notification_to_event_frame, encode_jsonrpc_event_ndjson};
pub use schema_defs::{JsonRpcProtocolSchema, SchemaClientMethod};
pub use server_schema::{SchemaServerNotification, SchemaServerRequest};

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
    Number(i64),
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

impl From<i64> for JsonRpcId {
    fn from(value: i64) -> Self {
        Self::Number(value)
    }
}

impl From<i32> for JsonRpcId {
    fn from(value: i32) -> Self {
        Self::Number(i64::from(value))
    }
}

impl From<u32> for JsonRpcId {
    fn from(value: u32) -> Self {
        Self::Number(i64::from(value))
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

#[derive(Default)]
enum FieldSlot<'a> {
    #[default]
    Absent,
    Present(&'a RawValue),
}

impl<'de: 'a, 'a> Deserialize<'de> for FieldSlot<'a> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        <&'a RawValue>::deserialize(deserializer).map(Self::Present)
    }
}

#[derive(Default)]
enum OwnedFieldSlot {
    #[default]
    Absent,
    Present(Box<RawValue>),
}

impl<'de> Deserialize<'de> for OwnedFieldSlot {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        Box::<RawValue>::deserialize(deserializer).map(Self::Present)
    }
}

#[derive(Deserialize)]
struct RawJsonRpcEnvelope<'a> {
    #[serde(borrow, default)]
    jsonrpc: FieldSlot<'a>,
    #[serde(borrow, default)]
    id: FieldSlot<'a>,
    #[serde(borrow, default)]
    method: FieldSlot<'a>,
    #[serde(borrow, default)]
    params: FieldSlot<'a>,
    #[serde(borrow, default)]
    result: FieldSlot<'a>,
    #[serde(borrow, default)]
    error: FieldSlot<'a>,
}

#[derive(Deserialize)]
struct OwnedJsonRpcEnvelope {
    #[serde(default)]
    jsonrpc: OwnedFieldSlot,
    #[serde(default)]
    id: OwnedFieldSlot,
    #[serde(default)]
    method: OwnedFieldSlot,
    #[serde(default)]
    params: OwnedFieldSlot,
    #[serde(default)]
    result: OwnedFieldSlot,
    #[serde(default)]
    error: OwnedFieldSlot,
}

fn parse_raw_id(raw: &RawValue) -> Result<Option<JsonRpcId>, ()> {
    let text = raw.get().trim_ascii();
    if text == "null" {
        return Ok(None);
    }
    if text.starts_with('"') {
        let s: String = serde_json::from_str(text).map_err(|_| ())?;
        return Ok(Some(JsonRpcId::String(Arc::from(s))));
    }
    if let Ok(n) = serde_json::from_str::<i64>(text) {
        return Ok(Some(JsonRpcId::Number(n)));
    }
    Err(())
}

/// Parses a single NDJSON line or WebSocket text payload according to strict JSON-RPC 2.0 rules,
/// scanning top-level envelope fields via [`RawValue`] without constructing a full `Value` DOM
/// for malformed envelopes or notifications/requests prior to header validation.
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
    let Ok(text) = std::str::from_utf8(trimmed) else {
        return IncomingJsonRpc::Invalid {
            id: None,
            error: JsonRpcError::new(
                JsonRpcErrorCode::ParseError,
                "invalid UTF-8 in JSON-RPC frame",
            ),
        };
    };
    if !text.starts_with('{') {
        return match pi_core::json::deserialize_unbounded_str::<Value>(text) {
            Ok(_) => IncomingJsonRpc::Invalid {
                id: None,
                error: JsonRpcError::new(
                    JsonRpcErrorCode::InvalidRequest,
                    "JSON-RPC frame root must be a JSON object",
                ),
            },
            Err(err) => IncomingJsonRpc::Invalid {
                id: None,
                error: JsonRpcError::new(
                    JsonRpcErrorCode::ParseError,
                    format!("invalid JSON: {err}"),
                ),
            },
        };
    }

    // Fast borrowed RawValue path when zero escapes occur in field keys; owned RawValue fallback
    // when top-level keys contain unicode escapes (`\u0069d`, etc.) or deeply nested payloads.
    if let Ok(env) = serde_json::from_str::<RawJsonRpcEnvelope<'_>>(text) {
        return finish_parsed_envelope(
            match env.jsonrpc {
                FieldSlot::Present(r) => Some(r),
                FieldSlot::Absent => None,
            },
            match env.id {
                FieldSlot::Present(r) => Some(r),
                FieldSlot::Absent => None,
            },
            match env.method {
                FieldSlot::Present(r) => Some(r),
                FieldSlot::Absent => None,
            },
            match env.params {
                FieldSlot::Present(r) => Some(r),
                FieldSlot::Absent => None,
            },
            match env.result {
                FieldSlot::Present(r) => Some(r),
                FieldSlot::Absent => None,
            },
            match env.error {
                FieldSlot::Present(r) => Some(r),
                FieldSlot::Absent => None,
            },
        );
    }

    let env: OwnedJsonRpcEnvelope = match pi_core::json::deserialize_unbounded_str(text) {
        Ok(e) => e,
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
    finish_parsed_envelope(
        match env.jsonrpc {
            OwnedFieldSlot::Present(ref r) => Some(r.as_ref()),
            OwnedFieldSlot::Absent => None,
        },
        match env.id {
            OwnedFieldSlot::Present(ref r) => Some(r.as_ref()),
            OwnedFieldSlot::Absent => None,
        },
        match env.method {
            OwnedFieldSlot::Present(ref r) => Some(r.as_ref()),
            OwnedFieldSlot::Absent => None,
        },
        match env.params {
            OwnedFieldSlot::Present(ref r) => Some(r.as_ref()),
            OwnedFieldSlot::Absent => None,
        },
        match env.result {
            OwnedFieldSlot::Present(ref r) => Some(r.as_ref()),
            OwnedFieldSlot::Absent => None,
        },
        match env.error {
            OwnedFieldSlot::Present(ref r) => Some(r.as_ref()),
            OwnedFieldSlot::Absent => None,
        },
    )
}

fn finish_parsed_envelope(
    jsonrpc_raw: Option<&RawValue>,
    id_raw: Option<&RawValue>,
    method_raw: Option<&RawValue>,
    params_raw: Option<&RawValue>,
    result_raw: Option<&RawValue>,
    error_raw: Option<&RawValue>,
) -> IncomingJsonRpc {
    let best_effort_id = id_raw.and_then(|r| parse_raw_id(r).ok().flatten());

    let version_ok = jsonrpc_raw
        .and_then(|r| serde_json::from_str::<String>(r.get()).ok())
        .as_deref()
        == Some(JSONRPC_VERSION);
    if !version_ok {
        return IncomingJsonRpc::Invalid {
            id: best_effort_id,
            error: JsonRpcError::new(
                JsonRpcErrorCode::InvalidRequest,
                "missing or invalid `jsonrpc: \"2.0\"` version field",
            ),
        };
    }

    let has_method = method_raw.is_some();
    let has_id = id_raw.is_some();
    let has_result = result_raw.is_some();
    let has_error = error_raw.is_some();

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
        let Some(method) = method_raw
            .and_then(|r| serde_json::from_str::<String>(r.get()).ok())
            .filter(|s| !s.is_empty())
        else {
            return IncomingJsonRpc::Invalid {
                id: best_effort_id,
                error: JsonRpcError::new(
                    JsonRpcErrorCode::InvalidRequest,
                    "`method` must be a non-empty string",
                ),
            };
        };

        let params = match params_raw {
            None => Value::Object(Map::new()),
            Some(raw) if raw.get().trim_ascii() == "null" => Value::Object(Map::new()),
            Some(raw) => match pi_core::json::deserialize_unbounded_str::<Value>(raw.get()) {
                Ok(Value::Object(map)) => Value::Object(map),
                Ok(_) => {
                    return IncomingJsonRpc::Invalid {
                        id: best_effort_id,
                        error: JsonRpcError::new(
                            JsonRpcErrorCode::InvalidRequest,
                            "`params` must be a JSON object when provided",
                        ),
                    };
                }
                Err(err) => {
                    return IncomingJsonRpc::Invalid {
                        id: best_effort_id,
                        error: JsonRpcError::new(
                            JsonRpcErrorCode::ParseError,
                            format!("invalid `params` JSON: {err}"),
                        ),
                    };
                }
            },
        };

        if let Some(id_r) = id_raw {
            match parse_raw_id(id_r) {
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
                        "request `id` must be a string or integer",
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
        let id_r = id_raw.expect("checked has_id");
        if let Some(res_r) = result_raw {
            let result_val = match pi_core::json::deserialize_unbounded_str::<Value>(res_r.get()) {
                Ok(v) => v,
                Err(err) => {
                    return IncomingJsonRpc::Invalid {
                        id: best_effort_id,
                        error: JsonRpcError::new(
                            JsonRpcErrorCode::ParseError,
                            format!("invalid `result` JSON: {err}"),
                        ),
                    };
                }
            };
            match parse_raw_id(id_r) {
                Ok(Some(id)) => IncomingJsonRpc::Response {
                    id,
                    result: Ok(result_val),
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
            let err_r = error_raw.expect("checked has_error");
            let parsed_err: JsonRpcError =
                match pi_core::json::deserialize_unbounded_str(err_r.get()) {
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
            match parse_raw_id(id_r) {
                Ok(Some(id)) => IncomingJsonRpc::Response {
                    id,
                    result: Err(parsed_err),
                },
                Ok(None) => IncomingJsonRpc::UnmatchedErrorResponse(parsed_err),
                Err(()) => IncomingJsonRpc::Invalid {
                    id: None,
                    error: JsonRpcError::new(
                        JsonRpcErrorCode::InvalidRequest,
                        "error response `id` must be null, a string, or an integer",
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

pub fn encode_success_ndjson(id: &JsonRpcId, result: &Value) -> Result<Vec<u8>, serde_json::Error> {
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

pub type MappedRpcCommand = Option<(Option<Arc<str>>, RpcCommand)>;

/// Maps a JSON-RPC 2.0 `method` + `params` object onto [`RpcCommand`] via [`SchemaClientMethod`].
///
/// Returns `Ok(None)` for lifecycle, repository-query, `daemon/*`, or `workspace/*` methods.
pub fn map_jsonrpc_to_rpc_command(
    method: &str,
    params: &Value,
) -> Result<MappedRpcCommand, JsonRpcError> {
    SchemaClientMethod::parse_rpc_command(method, params)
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
///
/// Accepts either `"decision"` or `"action"` tags and rejects `"revise"` without a non-empty
/// trimmed `"instruction"` with [`JsonRpcErrorCode::InvalidParams`].
pub fn parse_permission_response_value(
    value: &Value,
) -> Result<RpcPermissionDecision, JsonRpcError> {
    let tag = value
        .get("decision")
        .or_else(|| value.get("action"))
        .and_then(Value::as_str);
    match tag {
        Some("allow_once" | "allowOnce") => Ok(RpcPermissionDecision::AllowOnce),
        Some("allow_session" | "allowSession") => Ok(RpcPermissionDecision::AllowSession),
        Some("allow_always" | "allowAlways") => Ok(RpcPermissionDecision::AllowAlways {
            rule: value.get("rule").and_then(Value::as_str).map(str::to_owned),
        }),
        Some("deny" | "reject") => Ok(RpcPermissionDecision::Deny {
            reason: value
                .get("reason")
                .and_then(Value::as_str)
                .map(str::to_owned),
        }),
        Some("dismiss") => Ok(RpcPermissionDecision::Dismiss {
            reason: value
                .get("reason")
                .and_then(Value::as_str)
                .map(str::to_owned),
        }),
        Some("revise") => {
            let instruction = value
                .get("instruction")
                .or_else(|| value.get("reason"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    JsonRpcError::new(
                        JsonRpcErrorCode::InvalidParams,
                        "`revise` permission response requires a non-empty `instruction`",
                    )
                })?;
            Ok(RpcPermissionDecision::Revise {
                instruction: instruction.to_owned(),
            })
        }
        Some(other) => Err(JsonRpcError::new(
            JsonRpcErrorCode::InvalidParams,
            format!("unknown permission decision `{other}`"),
        )),
        None => Err(JsonRpcError::new(
            JsonRpcErrorCode::InvalidParams,
            "permission response requires a `decision` or `action` string",
        )),
    }
}
