use pi_channel_sdk::{ApprovalAction, OutboundDelivery};
use serde_json::{Value, json};

use super::MAX_CARD_FIELD_CHARS;
use super::panel::{build_approval_callback_value, find_action_label, truncate_chars};

/// Builds a Schema 2.0 interactive approval card with Approve, Reject, and an embedded revise form.
pub(crate) fn build_approval_card_json(delivery: &OutboundDelivery, body_chunk: &str) -> Value {
    let approval_id = delivery
        .approval_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            delivery.actions.iter().find_map(|btn| {
                btn.approval_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })
        })
        .unwrap_or(delivery.delivery_id.as_str());

    let title = delivery
        .title
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("⚠️ 需要审批");

    let approve_label =
        find_action_label(&delivery.actions, |a| matches!(a, ApprovalAction::Approve))
            .unwrap_or("✅ 批准执行");
    let approve_session_label: Option<String> = find_action_label(&delivery.actions, |a| {
        matches!(a, ApprovalAction::ApproveForSession)
    })
    .map(|raw| {
        if let Some(rule) = raw.strip_prefix("Always Allow:") {
            let trimmed = rule.trim();
            if trimmed.is_empty() {
                "📌 记住规则".to_owned()
            } else {
                format!("📌 记住: {}", truncate_chars(trimmed, 24))
            }
        } else if raw.eq_ignore_ascii_case("Allow Tool (Session)") {
            "📌 记住规则".to_owned()
        } else {
            raw.to_owned()
        }
    });
    let reject_label = find_action_label(&delivery.actions, |a| {
        matches!(a, ApprovalAction::Reject { .. })
    })
    .unwrap_or("❌ 拒绝");

    let summary = delivery
        .title
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let approve_value =
        build_approval_callback_value(approval_id, "approve", &delivery.target, summary);
    let approve_session_value = approve_session_label.as_ref().map(|_| {
        build_approval_callback_value(approval_id, "approve_session", &delivery.target, summary)
    });
    let reject_value =
        build_approval_callback_value(approval_id, "reject", &delivery.target, summary);
    let revise_value =
        build_approval_callback_value(approval_id, "revise", &delivery.target, summary);

    let mut action_columns = vec![json!({
        "tag": "column",
        "width": "weighted",
        "weight": 1,
        "elements": [
            {
                "tag": "button",
                "name": "approve_btn",
                "type": "primary",
                "width": "fill",
                "text": {
                    "tag": "plain_text",
                    "content": approve_label
                },
                "behaviors": [
                    {
                        "type": "callback",
                        "value": approve_value
                    }
                ]
            }
        ]
    })];
    if let (Some(label), Some(value)) = (approve_session_label, approve_session_value) {
        action_columns.push(json!({
            "tag": "column",
            "width": "weighted",
            "weight": 1,
            "elements": [
                {
                    "tag": "button",
                    "name": "approve_session_btn",
                    "type": "default",
                    "width": "fill",
                    "text": {
                        "tag": "plain_text",
                        "content": label
                    },
                    "behaviors": [
                        {
                            "type": "callback",
                            "value": value
                        }
                    ]
                }
            ]
        }));
    }
    action_columns.push(json!({
        "tag": "column",
        "width": "weighted",
        "weight": 1,
        "elements": [
            {
                "tag": "button",
                "name": "reject_btn",
                "type": "danger",
                "width": "fill",
                "text": {
                    "tag": "plain_text",
                    "content": reject_label
                },
                "behaviors": [
                    {
                        "type": "callback",
                        "value": reject_value
                    }
                ]
            }
        ]
    }));

    json!({
        "schema": "2.0",
        "config": {
            "wide_screen_mode": true,
            "update_multi": true
        },
        "header": {
            "template": "orange",
            "title": {
                "tag": "plain_text",
                "content": truncate_chars(title, 160)
            }
        },
        "body": {
            "elements": [
                {
                    "tag": "markdown",
                    "content": body_chunk
                },
                {
                    "tag": "hr"
                },
                {
                    "tag": "column_set",
                    "flex_mode": "none",
                    "horizontal_spacing": "small",
                    "columns": action_columns
                },
                {
                    "tag": "form",
                    "name": "revise_form",
                    "direction": "vertical",
                    "elements": [
                        {
                            "tag": "input",
                            "name": "revise_instruction",
                            "width": "fill",
                            "required": true,
                            "placeholder": {
                                "tag": "plain_text",
                                "content": "输入修改意见（如：先跑 dry-run）…"
                            }
                        },
                        {
                            "tag": "button",
                            "name": "submit_revise",
                            "type": "default",
                            "form_action_type": "submit",
                            "text": {
                                "tag": "plain_text",
                                "content": "✏️ 提交修改意见"
                            },
                            "behaviors": [
                                {
                                    "type": "callback",
                                    "value": revise_value
                                }
                            ]
                        }
                    ]
                }
            ]
        }
    })
}

/// Builds a terminal Schema 2.0 Feishu approval card with zero interactive buttons/forms so
/// synchronous `card.action.trigger` callbacks immediately lock resolved approval cards.
pub(crate) fn build_locked_approval_card_json(
    approval_id: &str,
    action: &ApprovalAction,
    actor_id: &str,
    summary: Option<&str>,
) -> Value {
    let (template, header_title, status_line, extra_detail) = match action {
        ApprovalAction::Approve => ("green", "✅ 审批已批准", "已批准执行", None),
        ApprovalAction::ApproveForSession => (
            "green",
            "✅ 审批已批准（已记住规则）",
            "已批准执行，规则已保存至 settings.json",
            None,
        ),
        ApprovalAction::Reject { reason } => (
            "red",
            "❌ 审批已拒绝",
            "已拒绝执行",
            reason
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|r| format!("**拒绝原因：** {}", truncate_chars(r, MAX_CARD_FIELD_CHARS))),
        ),
        ApprovalAction::Revise { instruction } => (
            "blue",
            "✏️ 已提交修改意见",
            "已要求按修改意见重新规划",
            Some(format!(
                "**修改意见：** {}",
                truncate_chars(instruction.trim(), MAX_CARD_FIELD_CHARS)
            )),
        ),
    };

    let mut lines = Vec::new();
    lines.push(format!("**状态：** {status_line}"));
    lines.push(format!("**审批单号：** `{approval_id}`"));
    lines.push(format!("**操作人：** `{actor_id}`"));
    if let Some(summary) = summary.map(str::trim).filter(|s| !s.is_empty()) {
        lines.push(format!(
            "**摘要：** {}",
            truncate_chars(summary, MAX_CARD_FIELD_CHARS)
        ));
    }
    if let Some(detail) = extra_detail {
        lines.push(detail);
    }

    json!({
        "schema": "2.0",
        "config": {
            "wide_screen_mode": true,
            "update_multi": true
        },
        "header": {
            "template": template,
            "title": {
                "tag": "plain_text",
                "content": header_title
            }
        },
        "body": {
            "elements": [
                {
                    "tag": "markdown",
                    "content": lines.join("\n")
                }
            ]
        }
    })
}
