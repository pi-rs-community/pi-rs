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
    RpcCommand, RpcData, RpcErrorCode, RpcEventFrame, RpcPermissionDecision, RpcRequest,
    RpcResponse, RpcStreamEvent, RpcWireError,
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

    let session_id = obj
        .remove("sessionId")
        .and_then(|v| v.as_str().map(Arc::from))
        .or_else(|| default_session_id.cloned());

    let msg_type = obj.get("type").and_then(Value::as_str).unwrap_or("");
    if msg_type == "extension_ui_response" {
        let request_id: Arc<str> = obj
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(Arc::from)
            .ok_or_else(|| {
                RpcWireError::new(
                    RpcErrorCode::InvalidCommand,
                    "extension_ui_response requires a non-empty string id",
                )
            })?;
        return Ok(RpcRequest {
            id: Arc::clone(&request_id),
            session_id,
            command: RpcCommand::UiResponse {
                request_id,
                value: Value::Object(std::mem::take(obj)),
            },
        });
    }
    if msg_type == "permission_response" {
        let request_id: Arc<str> = obj
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(Arc::from)
            .ok_or_else(|| {
                RpcWireError::new(
                    RpcErrorCode::InvalidCommand,
                    "permission_response requires a non-empty string id",
                )
            })?;
        let decision = match obj.get("decision").and_then(Value::as_str) {
            Some("allow_once" | "allowOnce") => RpcPermissionDecision::AllowOnce,
            Some("allow_session" | "allowSession") => RpcPermissionDecision::AllowSession,
            Some("allow_always" | "allowAlways") => RpcPermissionDecision::AllowAlways {
                rule: obj
                    .get("rule")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned),
            },
            Some("dismiss") => RpcPermissionDecision::Dismiss {
                reason: obj
                    .get("reason")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned),
            },
            Some("revise") => RpcPermissionDecision::Revise {
                instruction: obj
                    .get("instruction")
                    .or_else(|| obj.get("reason"))
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
            },
            _ => RpcPermissionDecision::Deny {
                reason: obj
                    .get("reason")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned),
            },
        };
        return Ok(RpcRequest {
            id: Arc::clone(&request_id),
            session_id,
            command: RpcCommand::PermissionResponse {
                request_id,
                decision,
            },
        });
    }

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
        RpcStreamEvent::TextStart { content_index, .. } => json!({
            "type": "message_update",
            "assistantMessageEvent": {
                "type": "text_start",
                "contentIndex": content_index,
            }
        }),
        RpcStreamEvent::TextEnd {
            content_index,
            content,
            ..
        } => json!({
            "type": "message_update",
            "assistantMessageEvent": {
                "type": "text_end",
                "contentIndex": content_index,
                "content": content,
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
        RpcStreamEvent::ThinkingStart { content_index, .. } => json!({
            "type": "message_update",
            "assistantMessageEvent": {
                "type": "thinking_start",
                "contentIndex": content_index,
            }
        }),
        RpcStreamEvent::ThinkingEnd {
            content_index,
            content,
            ..
        } => json!({
            "type": "message_update",
            "assistantMessageEvent": {
                "type": "thinking_end",
                "contentIndex": content_index,
                "content": content,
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
        RpcStreamEvent::StreamStart { .. } => json!({
            "type": "message_update",
            "assistantMessageEvent": { "type": "start" }
        }),
        RpcStreamEvent::AgentStart {} => json!({ "type": "agent_start" }),
        RpcStreamEvent::AgentEnd { will_retry, .. } => json!({
            "type": "agent_end",
            "willRetry": will_retry,
        }),
        RpcStreamEvent::AgentSettled { aborted } => json!({
            "type": "agent_settled",
            "aborted": aborted,
        }),
        RpcStreamEvent::TurnStart {} => json!({ "type": "turn_start" }),
        RpcStreamEvent::TurnEnd {
            stop_reason,
            tool_result_count,
            message,
        } => {
            let mut obj = json!({
                "type": "turn_end",
                "toolResultCount": tool_result_count,
            });
            if let Some(reason) = stop_reason {
                obj["stopReason"] = json!(reason);
            }
            if let Some(msg) = message {
                obj["message"] = msg.clone();
            }
            obj
        }
        RpcStreamEvent::MessageStart { message } => json!({
            "type": "message_start",
            "message": message,
        }),
        RpcStreamEvent::MessageEnd { message } => json!({
            "type": "message_end",
            "message": message,
        }),
        RpcStreamEvent::ToolExecutionStart {
            tool_call_id,
            tool_name,
            args,
        } => json!({
            "type": "tool_execution_start",
            "toolCallId": tool_call_id,
            "toolName": tool_name,
            "args": args,
        }),
        RpcStreamEvent::ToolExecutionUpdate {
            tool_call_id,
            tool_name,
            args,
            partial_result,
        } => json!({
            "type": "tool_execution_update",
            "toolCallId": tool_call_id,
            "toolName": tool_name,
            "args": args,
            "partialResult": partial_result,
        }),
        RpcStreamEvent::ToolExecutionEnd {
            tool_call_id,
            tool_name,
            result,
            is_error,
            duration_ms,
        } => {
            let mut obj = json!({
                "type": "tool_execution_end",
                "toolCallId": tool_call_id,
                "toolName": tool_name,
                "result": result,
                "isError": is_error,
            });
            if let Some(ms) = duration_ms {
                obj["durationMs"] = json!(ms);
            }
            obj
        }
        RpcStreamEvent::CompactionStart { reason } => json!({
            "type": "compaction_start",
            "reason": reason,
        }),
        RpcStreamEvent::CompactionEnd {
            reason,
            aborted,
            will_retry,
            estimated_tokens_after,
            error_message,
        } => {
            let mut obj = json!({
                "type": "compaction_end",
                "reason": reason,
                "aborted": aborted,
                "willRetry": will_retry,
            });
            if let Some(tokens) = estimated_tokens_after {
                obj["estimatedTokensAfter"] = json!(tokens);
            }
            if let Some(err) = error_message {
                obj["errorMessage"] = json!(err);
            }
            obj
        }
        RpcStreamEvent::AutoRetryStart {
            attempt,
            max_attempts,
            delay_ms,
            error_message,
        } => json!({
            "type": "auto_retry_start",
            "attempt": attempt,
            "maxAttempts": max_attempts,
            "delayMs": delay_ms,
            "errorMessage": error_message,
        }),
        RpcStreamEvent::AutoRetryEnd {
            success,
            attempt,
            final_error,
        } => {
            let mut obj = json!({
                "type": "auto_retry_end",
                "success": success,
                "attempt": attempt,
            });
            if let Some(err) = final_error {
                obj["finalError"] = json!(err);
            }
            obj
        }
        RpcStreamEvent::QueueUpdate {
            steering,
            follow_up,
        } => json!({
            "type": "queue_update",
            "steering": steering,
            "followUp": follow_up,
        }),
        RpcStreamEvent::Notice { level, message } => json!({
            "type": "extension_ui_request",
            "id": uuid::Uuid::now_v7().to_string(),
            "method": "notify",
            "message": message,
            "notifyType": level,
        }),
        RpcStreamEvent::ExtensionError {
            extension_path,
            event,
            error,
        } => json!({
            "type": "extension_error",
            "extensionPath": extension_path,
            "event": event,
            "error": error,
        }),
        other => serde_json::to_value(other).unwrap_or(Value::Null),
    }
}
