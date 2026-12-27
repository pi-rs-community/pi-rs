//! Isolated opt-in `--rpc-v1-compat` envelope translator for external `Pie` / `pi-code`
//! clients during the `pi-rpc` v2 cutover window.
//!
//! All in-repo callers (`pi-cli`, `pi attach`, daemon IPC, conformance tests) speak native
//! [`crate::schema::RpcWireEnvelope`] v2 directly. This module translates legacy flat
//! `{"type": "<cmd>", "id": ...}` frames into [`RpcRequest`] and projects [`RpcResponse`] /
//! [`RpcEventFrame`] back into v1 wire JSON objects when `--rpc-v1-compat` is requested.

use std::sync::Arc;

use serde_json::{Map, Value, json};

use crate::schema::{
    RpcCommand, RpcData, RpcErrorCode, RpcEventFrame, RpcRequest, RpcResponse, RpcStreamEvent,
    RpcWireError,
};

/// Selects native `pi-rpc` v2 framing or opt-in `--rpc-v1-compat` translation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RpcProtocolMode {
    #[default]
    V2,
    V1Compat,
}

/// Translates a legacy v1 flat JSON command frame (`{"type":"prompt","id":"1","message":"hi"}`)
/// into a strongly-typed v2 [`RpcRequest`].
pub fn v1_frame_to_v2_request(
    raw: &[u8],
    default_session_id: Option<&Arc<str>>,
) -> Result<RpcRequest, RpcWireError> {
    let mut value: Value = serde_json::from_slice(raw).map_err(|err| {
        RpcWireError::new(RpcErrorCode::ParseError, format!("invalid JSON: {err}"))
    })?;
    let Some(obj) = value.as_object_mut() else {
        return Err(RpcWireError::new(
            RpcErrorCode::ParseError,
            "RPC v1 frame root must be a JSON object",
        ));
    };

    let id: Arc<str> = match obj.remove("id") {
        Some(Value::String(s)) => Arc::from(s),
        Some(Value::Number(n)) => Arc::from(n.to_string()),
        Some(Value::Null) | None => Arc::from(""),
        Some(_) => {
            return Err(RpcWireError::new(
                RpcErrorCode::InvalidCommand,
                "RPC id must be a string, number, or null",
            ));
        }
    };
    let session_id = obj
        .remove("sessionId")
        .and_then(|v| v.as_str().map(Arc::from))
        .or_else(|| default_session_id.cloned());

    let command: RpcCommand =
        serde_json::from_value(Value::Object(std::mem::take(obj))).map_err(|err| {
            RpcWireError::new(
                RpcErrorCode::InvalidCommand,
                format!("invalid v1 command: {err}"),
            )
        })?;

    Ok(RpcRequest {
        id,
        session_id,
        command,
    })
}

/// Translates a v2 [`RpcResponse`] into a legacy v1 response object (`{"type":"response",...}`).
pub fn v2_response_to_v1_json(response: &RpcResponse, command_name: &str) -> Value {
    let mut map = Map::new();
    if !response.id.is_empty() {
        map.insert("id".to_owned(), Value::String(response.id.to_string()));
    }
    map.insert("type".to_owned(), Value::String("response".to_owned()));
    map.insert("command".to_owned(), Value::String(command_name.to_owned()));
    match &response.result {
        Ok(data) => {
            map.insert("success".to_owned(), Value::Bool(true));
            match data {
                RpcData::Empty => {}
                RpcData::Payload { value } => {
                    map.insert("data".to_owned(), value.clone());
                }
                other => {
                    if let Ok(val) = serde_json::to_value(other) {
                        map.insert("data".to_owned(), val);
                    }
                }
            }
        }
        Err(err) => {
            map.insert("success".to_owned(), Value::Bool(false));
            map.insert("error".to_owned(), Value::String(err.message.clone()));
        }
    }
    Value::Object(map)
}

/// Translates a v2 [`RpcEventFrame`] into a legacy v1 event JSON object.
pub fn v2_event_to_v1_json(frame: &RpcEventFrame) -> Value {
    match &frame.event {
        RpcStreamEvent::TextDelta {
            content_index,
            delta,
            ..
        } => json!({
            "type": "message_update",
            "assistantMessageEvent": {
                "type": "text_delta",
                "contentIndex": content_index,
                "delta": delta,
            }
        }),
        RpcStreamEvent::ThinkingDelta {
            content_index,
            delta,
            ..
        } => json!({
            "type": "message_update",
            "assistantMessageEvent": {
                "type": "thinking_delta",
                "contentIndex": content_index,
                "delta": delta,
            }
        }),
        RpcStreamEvent::ToolCallDelta {
            content_index,
            arguments_delta,
            ..
        } => json!({
            "type": "message_update",
            "assistantMessageEvent": {
                "type": "toolcall_delta",
                "contentIndex": content_index,
                "delta": arguments_delta,
            }
        }),
        RpcStreamEvent::Notice { level, message } => json!({
            "type": "extension_ui_request",
            "id": uuid::Uuid::now_v7().to_string(),
            "method": "notify",
            "message": message,
            "notifyType": level,
        }),
        other => serde_json::to_value(other).unwrap_or(Value::Null),
    }
}
