use pi_channel_sdk::{
    ApprovalAction, ChannelPrincipal, ChannelRuntimeContext, ControlAction, ControlReply,
    ControlToastLevel, InboundKind, ThreadKey,
};
use serde_json::{Map, Value, json};

use super::admission::assemble_envelope;
use super::types::{FeishuCardAction, non_empty_trimmed, parse_timestamp_ms};
use super::{
    ADMIT_FAILED_TOAST, DEDUPLICATED_TOAST, EMPTY_REVISE_TOAST, FeishuInboundRouter,
    INVALID_CARD_TOAST, NON_OWNER_TOAST,
};
use crate::cards::{build_control_panel_card_json, build_locked_approval_card_json};
use crate::ws::WsDataDispatchOutcome;

impl FeishuInboundRouter {
    pub(super) async fn handle_card_action_trigger(
        &self,
        raw: &Value,
        runtime: &ChannelRuntimeContext,
    ) -> WsDataDispatchOutcome {
        let Some(event) = raw.get("event").and_then(Value::as_object) else {
            return WsDataDispatchOutcome::ok_with_data(toast_payload(
                "warning",
                INVALID_CARD_TOAST,
            ));
        };

        let Some(operator_open_id) = event
            .get("operator")
            .and_then(|op| op.get("open_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
        else {
            return WsDataDispatchOutcome::ok_with_data(toast_payload(
                "warning",
                INVALID_CARD_TOAST,
            ));
        };

        let Some(raw_action) = event.get("action") else {
            return WsDataDispatchOutcome::ok_with_data(toast_payload(
                "warning",
                INVALID_CARD_TOAST,
            ));
        };

        let Ok(card_action) = serde_json::from_value::<FeishuCardAction>(raw_action.clone()) else {
            return WsDataDispatchOutcome::ok_with_data(toast_payload(
                "warning",
                INVALID_CARD_TOAST,
            ));
        };

        let Some(action_value) = extract_action_value_object(card_action.value.as_ref()) else {
            return WsDataDispatchOutcome::ok_with_data(toast_payload(
                "warning",
                INVALID_CARD_TOAST,
            ));
        };

        let form_value = card_action.form_value.as_ref().and_then(Value::as_object);
        let context = event.get("context").and_then(Value::as_object);
        let open_chat_id = context
            .and_then(|ctx| ctx.get("open_chat_id"))
            .and_then(Value::as_str)
            .and_then(|s| non_empty_trimmed(Some(s)));
        let open_message_id = context
            .and_then(|ctx| ctx.get("open_message_id"))
            .and_then(Value::as_str)
            .and_then(|s| non_empty_trimmed(Some(s)))
            .map(str::to_owned);

        let dedupe_key = raw
            .get("header")
            .and_then(|h| h.get("event_id"))
            .and_then(Value::as_str)
            .and_then(|s| non_empty_trimmed(Some(s)))
            .or_else(|| {
                event
                    .get("token")
                    .and_then(Value::as_str)
                    .and_then(|s| non_empty_trimmed(Some(s)))
            })
            .map(str::to_owned);

        let received_at_ms = raw
            .get("header")
            .and_then(|h| h.get("create_time"))
            .and_then(Value::as_str)
            .and_then(|s| parse_timestamp_ms(Some(s)));

        let Some(kind) = action_value
            .get("kind")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|k| !k.is_empty())
        else {
            return WsDataDispatchOutcome::ok_with_data(toast_payload(
                "warning",
                INVALID_CARD_TOAST,
            ));
        };

        let Some(thread) =
            resolve_card_thread_key(&action_value, open_chat_id, &self.shared.options.channel_id)
        else {
            return WsDataDispatchOutcome::ok_with_data(toast_payload(
                "warning",
                INVALID_CARD_TOAST,
            ));
        };

        // Untrusted principal: PairingService in pi-daemon verifies Owner status authoritatively.
        let sender = ChannelPrincipal::new(operator_open_id.clone());

        match kind {
            "approval" => {
                let Some(approval_id) = action_value
                    .get("approval_id")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                else {
                    return WsDataDispatchOutcome::ok_with_data(toast_payload(
                        "warning",
                        INVALID_CARD_TOAST,
                    ));
                };

                let Some(decision_str) = action_value
                    .get("decision")
                    .and_then(Value::as_str)
                    .map(str::trim)
                else {
                    return WsDataDispatchOutcome::ok_with_data(toast_payload(
                        "warning",
                        INVALID_CARD_TOAST,
                    ));
                };

                let decision = match decision_str.to_ascii_lowercase().as_str() {
                    "approve" => ApprovalAction::Approve,
                    "approve_session" | "approve_for_session" => ApprovalAction::ApproveForSession,
                    "reject" => {
                        let reason = action_value
                            .get("reason")
                            .and_then(Value::as_str)
                            .and_then(|s| non_empty_trimmed(Some(s)))
                            .or_else(|| {
                                form_value
                                    .and_then(|fv| fv.get("reject_reason"))
                                    .and_then(Value::as_str)
                                    .and_then(|s| non_empty_trimmed(Some(s)))
                            })
                            .map(str::to_owned);
                        ApprovalAction::Reject { reason }
                    }
                    "revise" => {
                        let Some(instruction) = form_value
                            .and_then(|fv| fv.get("revise_instruction"))
                            .and_then(Value::as_str)
                            .and_then(|s| non_empty_trimmed(Some(s)))
                            .map(str::to_owned)
                        else {
                            return WsDataDispatchOutcome::ok_with_data(toast_payload(
                                "warning",
                                EMPTY_REVISE_TOAST,
                            ));
                        };
                        ApprovalAction::Revise { instruction }
                    }
                    _ => {
                        return WsDataDispatchOutcome::ok_with_data(toast_payload(
                            "warning",
                            INVALID_CARD_TOAST,
                        ));
                    }
                };

                let summary = action_value
                    .get("summary")
                    .or_else(|| action_value.get("title"))
                    .and_then(Value::as_str)
                    .and_then(|s| non_empty_trimmed(Some(s)));

                let envelope = assemble_envelope(
                    thread.clone(),
                    sender,
                    InboundKind::ApprovalDecision {
                        approval_id: approval_id.clone(),
                        decision: decision.clone(),
                        actor_id: operator_open_id.clone(),
                    },
                    dedupe_key,
                    open_message_id,
                    received_at_ms,
                );

                match runtime.admit(envelope).await {
                    Err(_) => WsDataDispatchOutcome::ok_with_data(toast_payload(
                        "warning",
                        ADMIT_FAILED_TOAST,
                    )),
                    Ok(receipt) if receipt.ignored => {
                        // Review Focus #2: non-owner click MUST return warning toast with NO `card` field.
                        WsDataDispatchOutcome::ok_with_data(toast_payload(
                            "warning",
                            NON_OWNER_TOAST,
                        ))
                    }
                    Ok(receipt) if receipt.deduplicated => WsDataDispatchOutcome::ok_with_data(
                        toast_payload("info", DEDUPLICATED_TOAST),
                    ),
                    Ok(_) => {
                        let toast_msg = match &decision {
                            ApprovalAction::Approve => "已批准执行",
                            ApprovalAction::ApproveForSession => "已批准并记住规则",
                            ApprovalAction::Reject { .. } => "已拒绝执行",
                            ApprovalAction::Revise { .. } => "已提交修改意见",
                        };
                        let locked_card = build_locked_approval_card_json(
                            &approval_id,
                            &decision,
                            &operator_open_id,
                            summary,
                        );
                        WsDataDispatchOutcome::ok_with_data(json!({
                            "toast": {
                                "type": "success",
                                "content": toast_msg,
                            },
                            "card": {
                                "type": "raw",
                                "data": locked_card,
                            }
                        }))
                    }
                }
            }
            "panel" => {
                let Some(action_id) = action_value
                    .get("action_id")
                    .and_then(Value::as_str)
                    .and_then(|s| non_empty_trimmed(Some(s)))
                    .map(str::to_owned)
                else {
                    return WsDataDispatchOutcome::ok_with_data(toast_payload(
                        "warning",
                        INVALID_CARD_TOAST,
                    ));
                };

                let value = card_action
                    .option
                    .as_deref()
                    .and_then(|s| non_empty_trimmed(Some(s)))
                    .map(str::to_owned)
                    .or_else(|| {
                        action_value
                            .get("value")
                            .and_then(Value::as_str)
                            .and_then(|s| non_empty_trimmed(Some(s)))
                            .map(str::to_owned)
                    });

                let envelope = assemble_envelope(
                    thread.clone(),
                    sender,
                    InboundKind::Control {
                        action: ControlAction::PanelAction { action_id, value },
                    },
                    dedupe_key,
                    open_message_id,
                    received_at_ms,
                );

                match runtime.admit(envelope).await {
                    Err(_) => WsDataDispatchOutcome::ok_with_data(toast_payload(
                        "warning",
                        ADMIT_FAILED_TOAST,
                    )),
                    Ok(receipt) if receipt.ignored => {
                        // Review Focus #2 & #3: non-owner click MUST return warning toast with NO `card` field.
                        WsDataDispatchOutcome::ok_with_data(toast_payload(
                            "warning",
                            NON_OWNER_TOAST,
                        ))
                    }
                    Ok(receipt) if receipt.deduplicated => WsDataDispatchOutcome::ok_with_data(
                        toast_payload("info", DEDUPLICATED_TOAST),
                    ),
                    Ok(receipt) => {
                        let data = match receipt.sync_reply {
                            Some(reply) => build_panel_callback_response(&thread, reply),
                            None => toast_payload("info", "已处理"),
                        };
                        WsDataDispatchOutcome::ok_with_data(data)
                    }
                }
            }
            "interrupt" => {
                let envelope = assemble_envelope(
                    thread,
                    sender,
                    InboundKind::Control {
                        action: ControlAction::Interrupt,
                    },
                    dedupe_key,
                    open_message_id,
                    received_at_ms,
                );

                match runtime.admit(envelope).await {
                    Err(_) => WsDataDispatchOutcome::ok_with_data(toast_payload(
                        "warning",
                        ADMIT_FAILED_TOAST,
                    )),
                    Ok(receipt) if receipt.ignored => WsDataDispatchOutcome::ok_with_data(
                        toast_payload("warning", NON_OWNER_TOAST),
                    ),
                    Ok(receipt) if receipt.deduplicated => WsDataDispatchOutcome::ok_with_data(
                        toast_payload("info", DEDUPLICATED_TOAST),
                    ),
                    Ok(_) => WsDataDispatchOutcome::ok_with_data(toast_payload(
                        "success",
                        "已发送中断指令",
                    )),
                }
            }
            _ => WsDataDispatchOutcome::ok_with_data(toast_payload("warning", INVALID_CARD_TOAST)),
        }
    }
}

fn extract_action_value_object(raw: Option<&Value>) -> Option<Map<String, Value>> {
    match raw? {
        Value::Object(map) => Some(map.clone()),
        Value::String(encoded) => {
            let parsed: Value = serde_json::from_str(encoded.trim()).ok()?;
            match parsed {
                Value::Object(map) => Some(map),
                _ => None,
            }
        }
        _ => None,
    }
}

pub(super) fn resolve_card_thread_key(
    action_value: &Map<String, Value>,
    open_chat_id: Option<&str>,
    default_channel_id: &str,
) -> Option<ThreadKey> {
    let canonical_channel_id = default_channel_id.trim();
    if let Some(provided_channel_id) = action_value
        .get("channel_id")
        .and_then(Value::as_str)
        .and_then(|s| non_empty_trimmed(Some(s)))
        && provided_channel_id != canonical_channel_id
    {
        return None;
    }
    let conversation_id = action_value
        .get("conversation_id")
        .and_then(Value::as_str)
        .and_then(|s| non_empty_trimmed(Some(s)))
        .or(open_chat_id)?;
    let thread_id = action_value
        .get("thread_id")
        .and_then(Value::as_str)
        .and_then(|s| non_empty_trimmed(Some(s)));

    Some(match thread_id {
        Some(tid) => ThreadKey::thread(canonical_channel_id, conversation_id, tid),
        None => ThreadKey::new(canonical_channel_id, conversation_id),
    })
}

pub(super) fn toast_payload(toast_type: &str, content: &str) -> Value {
    json!({
        "toast": {
            "type": toast_type,
            "content": content,
        }
    })
}

fn control_toast_type(level: ControlToastLevel) -> &'static str {
    match level {
        ControlToastLevel::Info => "info",
        ControlToastLevel::Success => "success",
        ControlToastLevel::Warning => "warning",
        ControlToastLevel::Error => "error",
    }
}

pub(super) fn build_panel_callback_response(thread: &ThreadKey, reply: ControlReply) -> Value {
    let mut response = Map::new();
    if let Some(toast) = reply.toast {
        let content = toast.message.trim();
        if !content.is_empty() {
            response.insert(
                "toast".to_owned(),
                json!({
                    "type": control_toast_type(toast.level),
                    "content": content,
                }),
            );
        }
    }
    if let Some(panel) = reply.updated_panel {
        response.insert(
            "card".to_owned(),
            json!({
                "type": "raw",
                "data": build_control_panel_card_json(thread, &panel),
            }),
        );
    }
    if response.is_empty() {
        let fallback = reply
            .fallback_markdown
            .as_deref()
            .and_then(|s| non_empty_trimmed(Some(s)))
            .unwrap_or("已处理");
        return toast_payload("info", fallback);
    }
    Value::Object(response)
}
