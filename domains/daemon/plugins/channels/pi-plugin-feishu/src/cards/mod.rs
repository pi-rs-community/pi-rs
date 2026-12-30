mod approval;
mod panel;

pub(crate) use approval::{build_approval_card_json, build_locked_approval_card_json};
pub(crate) use panel::{build_control_panel_card_json, is_terminal_progress_stage};

use pi_channel_sdk::{
    LiveProgressTarget, OutboundDelivery, OutboundLevel, RunProgressStage, RunProgressView,
};
use serde_json::{Map, Value, json};

use self::panel::{
    build_interrupt_callback_value, format_tool_card_summary, outbound_level_header,
    outbound_level_template, progress_stage_header, truncate_chars, truncate_utf8_bytes,
};

/// Safe per-card Markdown byte ceiling well below Feishu's 30KB card JSON payload limit.
pub(crate) const MAX_CARD_MARKDOWN_BYTES: usize = 28 * 1024;

/// Stable CardKit v1 element ID for the live progress status banner.
pub(crate) const PROGRESS_STATUS_ELEMENT_ID: &str = "progress_status";

/// Stable CardKit v1 element ID for the live streaming assistant preview body.
pub(crate) const ASSISTANT_BODY_ELEMENT_ID: &str = "assistant_body";

const MAX_CARD_FIELD_CHARS: usize = 2_000;
const MAX_PROGRESS_PREVIEW_BYTES: usize = 24 * 1024;
const MAX_PROGRESS_TOOL_LINES: usize = 5;

/// Uploaded outbound Feishu image ready to embed inside a Schema 2.0 card.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EmbeddedCardImage {
    pub img_key: String,
    pub alt: String,
}

/// Splits Markdown text into UTF-8 and fenced-code-block safe chunks, each `<= max_bytes`.
pub(crate) fn split_markdown_chunks(body: &str, max_bytes: usize) -> Vec<String> {
    pi_channel_sdk::kit::chunk_markdown_with_fences(body, max_bytes)
}

/// Builds a Schema 2.0 streaming (or terminal) live progress card for CardKit v1 / PATCH updates.
pub(crate) fn build_streaming_progress_card_json(
    target: &LiveProgressTarget,
    view: &RunProgressView,
    streaming_mode: bool,
) -> Value {
    let terminal = is_terminal_progress_stage(view.stage);
    let effective_streaming = streaming_mode && !terminal;
    let (template, stage_header_title) = progress_stage_header(view.stage);
    let header_title = if effective_streaming {
        "🤖 Pi 处理中…"
    } else {
        stage_header_title
    };

    let mut config = Map::new();
    config.insert("wide_screen_mode".to_owned(), json!(true));
    config.insert("update_multi".to_owned(), json!(true));
    config.insert("streaming_mode".to_owned(), json!(effective_streaming));
    if effective_streaming {
        config.insert(
            "streaming_config".to_owned(),
            json!({
                "print_frequency_ms": { "default": 50 },
                "print_step": { "default": 4 },
                "print_strategy": "fast"
            }),
        );
    }

    let mut elements = vec![
        json!({
            "tag": "markdown",
            "element_id": PROGRESS_STATUS_ELEMENT_ID,
            "content": format_progress_status_markdown(view),
        }),
        json!({
            "tag": "markdown",
            "element_id": ASSISTANT_BODY_ELEMENT_ID,
            "content": format_progress_body_markdown(view),
        }),
    ];

    if !terminal {
        elements.push(json!({ "tag": "hr" }));
        elements.push(json!({
            "tag": "button",
            "name": "interrupt_btn",
            "type": "danger",
            "size": "small",
            "text": {
                "tag": "plain_text",
                "content": "⏹ 中断"
            },
            "behaviors": [
                {
                    "type": "callback",
                    "value": build_interrupt_callback_value(&target.thread)
                }
            ]
        }));
    }

    json!({
        "schema": "2.0",
        "config": Value::Object(config),
        "header": {
            "template": template,
            "title": {
                "tag": "plain_text",
                "content": header_title
            }
        },
        "body": {
            "elements": elements
        }
    })
}

/// Formats the status Markdown for [`PROGRESS_STATUS_ELEMENT_ID`].
pub(crate) fn format_progress_status_markdown(view: &RunProgressView) -> String {
    let (_, stage_label) = progress_stage_header(view.stage);
    let mut lines = Vec::new();

    if let Some(headline) = view
        .headline
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        lines.push(format!(
            "**{stage_label}** · {}",
            truncate_chars(headline, 240)
        ));
    } else {
        lines.push(format!("**{stage_label}**"));
    }

    let mut meta = Vec::new();
    if view.elapsed_ms > 0 {
        let secs = view.elapsed_ms as f64 / 1_000.0;
        meta.push(format!("耗时 {secs:.1}s"));
    }
    if view.total_tokens > 0 {
        meta.push(format!("Tokens {}", view.total_tokens));
    }
    if !meta.is_empty() {
        lines.push(meta.join(" · "));
    }

    let recent_tools: Vec<String> = view
        .recent_tool_cards
        .iter()
        .rev()
        .take(MAX_PROGRESS_TOOL_LINES)
        .rev()
        .filter_map(format_tool_card_summary)
        .collect();
    if !recent_tools.is_empty() {
        for tool_line in recent_tools {
            lines.push(format!("- {tool_line}"));
        }
    }

    lines.join("\n")
}

/// Formats the assistant preview Markdown for [`ASSISTANT_BODY_ELEMENT_ID`].
pub(crate) fn format_progress_body_markdown(view: &RunProgressView) -> String {
    match view
        .assistant_preview
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(preview) => truncate_utf8_bytes(preview, MAX_PROGRESS_PREVIEW_BYTES),
        None => match view.stage {
            RunProgressStage::AwaitingApproval => "_等待审批确认后继续执行…_".to_owned(),
            RunProgressStage::Completed => "_已完成。_".to_owned(),
            RunProgressStage::Failed => "_运行出现错误。_".to_owned(),
            RunProgressStage::Interrupted => "_任务已中断。_".to_owned(),
            _ => "_正在处理中…_".to_owned(),
        },
    }
}

/// Builds a Schema 2.0 final reply / alert / digest card with optional embedded `img` elements.
pub(crate) fn build_final_reply_card_json(
    delivery: &OutboundDelivery,
    body_chunk: &str,
    images: &[EmbeddedCardImage],
) -> Value {
    let mut elements = Vec::with_capacity(1 + images.len() + 1);
    let content = if body_chunk.is_empty() && !images.is_empty() {
        " "
    } else {
        body_chunk
    };
    elements.push(json!({
        "tag": "markdown",
        "content": content
    }));

    for image in images {
        elements.push(json!({
            "tag": "img",
            "img_key": image.img_key,
            "alt": {
                "tag": "plain_text",
                "content": truncate_chars(image.alt.trim(), 120)
            },
            "scale_type": "fit_horizontal"
        }));
    }

    if let Some(workspace) = delivery
        .workspace
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        elements.push(json!({
            "tag": "markdown",
            "content": format!("`workspace: {}`", truncate_chars(workspace, 160))
        }));
    }

    let mut card = Map::new();
    card.insert("schema".to_owned(), json!("2.0"));
    card.insert(
        "config".to_owned(),
        json!({
            "wide_screen_mode": true,
            "update_multi": true
        }),
    );

    if let Some((template, header_title)) =
        outbound_level_header(delivery.level, delivery.title.as_deref())
    {
        card.insert(
            "header".to_owned(),
            json!({
                "template": template,
                "title": {
                    "tag": "plain_text",
                    "content": header_title
                }
            }),
        );
    }

    card.insert("body".to_owned(), json!({ "elements": elements }));
    Value::Object(card)
}

/// Builds a Schema 2.0 continuation card for overflow chunks (`part_index >= 2`).
pub(crate) fn build_continuation_card_json(
    level: OutboundLevel,
    title: Option<&str>,
    body_chunk: &str,
    part_index: usize,
    total_parts: usize,
) -> Value {
    let template = outbound_level_template(level);
    let header_title = match title.map(str::trim).filter(|s| !s.is_empty()) {
        Some(t) => format!("{} ({part_index}/{total_parts})", truncate_chars(t, 120)),
        None => format!("续上文 ({part_index}/{total_parts})"),
    };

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
                    "content": body_chunk
                }
            ]
        }
    })
}

#[cfg(test)]
#[path = "../../tests/unit/cards_tests.rs"]
mod tests;
