use pi_channel_sdk::{
    ApprovalAction, ControlPanel, ControlPanelButton, ControlPanelRow, OutboundActionButton,
    OutboundButtonStyle, OutboundLevel, RunProgressStage, ThreadKey,
};
use pi_contract::Presentation;
use serde_json::{Map, Value, json};

use super::MAX_CARD_MARKDOWN_BYTES;

/// Builds a Schema 2.0 interactive Feishu control panel card from channel-neutral [`ControlPanel`] IR.
pub(crate) fn build_control_panel_card_json(thread: &ThreadKey, panel: &ControlPanel) -> Value {
    let title = panel.title.trim();
    let title = if title.is_empty() {
        "🎛️ Pi 控制面板"
    } else {
        title
    };
    let badge = panel
        .badge
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());

    let (header_template, badge_color) = match badge {
        Some(b) if b.contains("熔断") => ("red", "red"),
        Some(b) if b.contains("告警") => ("orange", "orange"),
        Some(b) if b.contains("运行时") => ("wathet", "orange"),
        _ => ("blue", "blue"),
    };

    let mut header = Map::new();
    header.insert("template".to_owned(), json!(header_template));
    header.insert(
        "title".to_owned(),
        json!({
            "tag": "plain_text",
            "content": truncate_chars(title, 160),
        }),
    );
    if let Some(badge_text) = badge {
        header.insert(
            "text_tag_list".to_owned(),
            json!([
                {
                    "tag": "text_tag",
                    "text": {
                        "tag": "plain_text",
                        "content": truncate_chars(badge_text, 40),
                    },
                    "color": badge_color,
                }
            ]),
        );
    }

    let mut elements = Vec::new();
    let summary = panel.summary_markdown.trim();
    if !summary.is_empty() {
        elements.push(json!({
            "tag": "markdown",
            "content": truncate_utf8_bytes(summary, MAX_CARD_MARKDOWN_BYTES),
        }));
    } else if panel.rows.is_empty() {
        elements.push(json!({
            "tag": "markdown",
            "content": " ",
        }));
    }

    if !panel.rows.is_empty() && !elements.is_empty() {
        elements.push(json!({ "tag": "hr" }));
    }

    for row in &panel.rows {
        match row {
            ControlPanelRow::Buttons { label, buttons } => {
                if buttons.is_empty() {
                    continue;
                }
                if let Some(lbl) = label.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                    elements.push(json!({
                        "tag": "markdown",
                        "content": format!("**{}**", truncate_chars(lbl, 120)),
                    }));
                }
                for chunk in buttons.chunks(3) {
                    let columns: Vec<Value> = chunk
                        .iter()
                        .map(|btn| {
                            json!({
                                "tag": "column",
                                "width": "weighted",
                                "weight": 1,
                                "elements": [build_panel_button_json(thread, btn)],
                            })
                        })
                        .collect();
                    elements.push(json!({
                        "tag": "column_set",
                        "flex_mode": "bisect",
                        "horizontal_spacing": "small",
                        "columns": columns,
                    }));
                }
            }
            ControlPanelRow::Select {
                action_id,
                label,
                placeholder,
                selected_value,
                options,
            } => {
                if let Some(lbl) = label.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                    elements.push(json!({
                        "tag": "markdown",
                        "content": format!("**{}**", truncate_chars(lbl, 120)),
                    }));
                }
                if options.is_empty() {
                    elements.push(json!({
                        "tag": "markdown",
                        "content": format!("_{}（暂无可选项）_", truncate_chars(placeholder.trim(), 100)),
                    }));
                    continue;
                }
                let option_items: Vec<Value> = options
                    .iter()
                    .take(100)
                    .map(|opt| {
                        json!({
                            "text": {
                                "tag": "plain_text",
                                "content": truncate_chars(opt.label.trim(), 100),
                            },
                            "value": opt.value,
                        })
                    })
                    .collect();
                let mut select_obj = Map::new();
                select_obj.insert("tag".to_owned(), json!("select_static"));
                select_obj.insert("width".to_owned(), json!("fill"));
                select_obj.insert(
                    "placeholder".to_owned(),
                    json!({
                        "tag": "plain_text",
                        "content": truncate_chars(placeholder.trim(), 100),
                    }),
                );
                if let Some(selected) = selected_value
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    && options.iter().take(100).any(|opt| opt.value == selected)
                {
                    select_obj.insert("initial_option".to_owned(), json!(selected));
                }
                select_obj.insert("options".to_owned(), Value::Array(option_items));
                select_obj.insert(
                    "behaviors".to_owned(),
                    json!([
                        {
                            "type": "callback",
                            "value": build_panel_callback_value(action_id, None, thread),
                        }
                    ]),
                );
                elements.push(Value::Object(select_obj));
            }
        }
    }

    json!({
        "schema": "2.0",
        "config": {
            "wide_screen_mode": true,
            "update_multi": true,
        },
        "header": Value::Object(header),
        "body": {
            "elements": elements,
        },
    })
}

fn build_panel_button_json(thread: &ThreadKey, btn: &ControlPanelButton) -> Value {
    let btn_type = if btn.active {
        "primary"
    } else {
        match btn.style {
            OutboundButtonStyle::Primary => "primary",
            OutboundButtonStyle::Secondary => "default",
            OutboundButtonStyle::Danger => "danger",
        }
    };
    let raw_label = btn.label.trim();
    let display_label = if btn.active && !raw_label.starts_with("✓ ") {
        format!("✓ {}", truncate_chars(raw_label, 48))
    } else {
        truncate_chars(raw_label, 50)
    };
    let callback_value = build_panel_callback_value(&btn.action_id, btn.value.as_deref(), thread);
    json!({
        "tag": "button",
        "type": btn_type,
        "size": "small",
        "width": "fill",
        "text": {
            "tag": "plain_text",
            "content": display_label,
        },
        "behaviors": [
            {
                "type": "callback",
                "value": callback_value,
            }
        ],
    })
}

fn build_panel_callback_value(action_id: &str, value: Option<&str>, thread: &ThreadKey) -> Value {
    let mut map = Map::new();
    map.insert("kind".to_owned(), json!("panel"));
    map.insert("action_id".to_owned(), json!(action_id));
    if let Some(val) = value.map(str::trim).filter(|s| !s.is_empty()) {
        map.insert("value".to_owned(), json!(val));
    }
    insert_thread_fields(&mut map, thread);
    Value::Object(map)
}

pub(crate) fn is_terminal_progress_stage(stage: RunProgressStage) -> bool {
    matches!(
        stage,
        RunProgressStage::AwaitingApproval
            | RunProgressStage::Completed
            | RunProgressStage::Failed
            | RunProgressStage::Interrupted
    )
}

pub(super) fn progress_stage_header(stage: RunProgressStage) -> (&'static str, &'static str) {
    match stage {
        RunProgressStage::Starting => ("blue", "🚀 启动中…"),
        RunProgressStage::Thinking => ("blue", "🤔 思考中…"),
        RunProgressStage::StreamingResponse => ("blue", "✍️ 生成回复中…"),
        RunProgressStage::ExecutingTools => ("wathet", "🛠️ 执行工具中…"),
        RunProgressStage::AwaitingApproval => ("orange", "⏸ 等待审批"),
        RunProgressStage::Completed => ("green", "✅ 处理完成"),
        RunProgressStage::Failed => ("red", "❌ 运行失败"),
        RunProgressStage::Interrupted => ("grey", "⏹ 已中断"),
    }
}

pub(super) fn outbound_level_template(level: OutboundLevel) -> &'static str {
    match level {
        OutboundLevel::DirectReply | OutboundLevel::Progress => "blue",
        OutboundLevel::Urgent => "red",
        OutboundLevel::ApprovalRequest => "orange",
        OutboundLevel::Digest => "turquoise",
    }
}

pub(super) fn outbound_level_header(
    level: OutboundLevel,
    title: Option<&str>,
) -> Option<(&'static str, String)> {
    let trimmed = title.map(str::trim).filter(|s| !s.is_empty());
    let template = outbound_level_template(level);
    match (level, trimmed) {
        (_, Some(t)) => Some((template, truncate_chars(t, 160))),
        (OutboundLevel::DirectReply, None) => None,
        (OutboundLevel::Urgent, None) => Some((template, "🚨 重要告警".to_owned())),
        (OutboundLevel::ApprovalRequest, None) => Some((template, "⚠️ 需要审批".to_owned())),
        (OutboundLevel::Digest, None) => Some((template, "📋 摘要汇总".to_owned())),
        (OutboundLevel::Progress, None) => Some((template, "⏳ 执行进度".to_owned())),
    }
}

pub(super) fn build_approval_callback_value(
    approval_id: &str,
    decision: &str,
    thread: &ThreadKey,
    summary: Option<&str>,
) -> Value {
    let mut map = Map::new();
    map.insert("kind".to_owned(), json!("approval"));
    map.insert("approval_id".to_owned(), json!(approval_id));
    map.insert("decision".to_owned(), json!(decision));
    insert_thread_fields(&mut map, thread);
    if let Some(summary) = summary {
        map.insert("summary".to_owned(), json!(truncate_chars(summary, 200)));
    }
    Value::Object(map)
}

pub(super) fn build_interrupt_callback_value(thread: &ThreadKey) -> Value {
    let mut map = Map::new();
    map.insert("kind".to_owned(), json!("interrupt"));
    insert_thread_fields(&mut map, thread);
    Value::Object(map)
}

pub(super) fn insert_thread_fields(map: &mut Map<String, Value>, thread: &ThreadKey) {
    map.insert("channel_id".to_owned(), json!(thread.channel_id));
    map.insert("conversation_id".to_owned(), json!(thread.conversation_id));
    if let Some(ref thread_id) = thread.thread_id
        && !thread_id.trim().is_empty()
    {
        map.insert("thread_id".to_owned(), json!(thread_id));
    }
}

pub(super) fn find_action_label(
    actions: &[OutboundActionButton],
    pred: impl Fn(&ApprovalAction) -> bool,
) -> Option<&str> {
    actions.iter().find_map(|btn| {
        let action = btn.action.as_ref()?;
        pred(action)
            .then(|| btn.label.trim())
            .filter(|label| !label.is_empty())
    })
}

pub(super) fn format_tool_card_summary(card: &Presentation) -> Option<String> {
    let mut text = String::new();
    for span in &card.header.spans {
        text.push_str(&span.text);
    }
    let trimmed = text.trim();
    (!trimmed.is_empty()).then(|| truncate_chars(trimmed, 160))
}

pub(super) fn truncate_chars(raw: &str, max_chars: usize) -> String {
    let mut chars = raw.chars();
    let prefix: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{prefix}…")
    } else {
        prefix
    }
}

pub(super) fn truncate_utf8_bytes(raw: &str, max_bytes: usize) -> String {
    if raw.len() <= max_bytes {
        return raw.to_owned();
    }
    let ellipsis = "…";
    let budget = max_bytes.saturating_sub(ellipsis.len());
    let mut end = budget.min(raw.len());
    while end > 0 && !raw.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}{ellipsis}", &raw[..end])
}
