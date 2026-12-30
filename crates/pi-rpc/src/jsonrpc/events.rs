//! Zero-DOM NDJSON event frame serialization and notification decoding for JSON-RPC 2.0.

use std::sync::Arc;

use serde::Serialize;
use serde_json::{Value, json};

use super::{JSONRPC_VERSION, JsonRpcNotification, encode_notification_ndjson};
use crate::schema::{RpcEventFrame, RpcStreamEvent, RpcThinkingLevel};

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
        RpcStreamEvent::ThinkingLevelChanged { level } => {
            ("session/thinkingLevelChanged", json!({ "level": level }))
        }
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
    let str_field = |k: &str| {
        p.get(k)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned()
    };
    let arc_str =
        |k: &str| -> Arc<str> { Arc::from(p.get(k).and_then(Value::as_str).unwrap_or_default()) };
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
            stop_reason: p
                .get("stopReason")
                .and_then(Value::as_str)
                .map(str::to_owned),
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
            epoch: p
                .get("generationEpoch")
                .and_then(Value::as_u64)
                .unwrap_or(epoch),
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
