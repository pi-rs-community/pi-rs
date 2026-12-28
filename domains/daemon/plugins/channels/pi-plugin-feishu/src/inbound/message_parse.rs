use serde_json::Value;

use super::thread_card_text::extract_interactive_card_title_and_body;
use super::types::{FeishuMention, non_empty_trimmed};
use crate::media::{InboundResourceKind, InboundResourceSpec};

pub(crate) struct ParsedMessageContent {
    pub(crate) text: String,
    pub(crate) resources: Vec<InboundResourceSpec>,
    pub(crate) notes: Vec<String>,
}

pub(crate) fn parse_message_content(
    message_type: &str,
    raw_content: &str,
    mentions: &[FeishuMention],
    bot_open_id: Option<&str>,
) -> ParsedMessageContent {
    let msg_type = message_type.trim().to_ascii_lowercase();
    let parsed_json: Option<Value> = serde_json::from_str(raw_content).ok();

    match msg_type.as_str() {
        "text" => {
            let raw_text = parsed_json
                .as_ref()
                .and_then(|v| v.get("text"))
                .and_then(Value::as_str)
                .unwrap_or_default();
            let cleaned = strip_mention_placeholders(raw_text, mentions, bot_open_id);
            ParsedMessageContent {
                text: cleaned,
                resources: Vec::new(),
                notes: Vec::new(),
            }
        }
        "post" => {
            if let Some(ref value) = parsed_json {
                parse_post_content(value, mentions, bot_open_id)
            } else {
                ParsedMessageContent {
                    text: String::new(),
                    resources: Vec::new(),
                    notes: vec!["[Feishu post message could not be parsed]".to_owned()],
                }
            }
        }
        "image" => {
            let image_key = parsed_json
                .as_ref()
                .and_then(|v| v.get("image_key"))
                .and_then(Value::as_str)
                .and_then(|s| non_empty_trimmed(Some(s)))
                .map(str::to_owned);
            if let Some(key) = image_key {
                ParsedMessageContent {
                    text: String::new(),
                    resources: vec![InboundResourceSpec {
                        kind: InboundResourceKind::Image,
                        file_key: key,
                        file_name: None,
                    }],
                    notes: Vec::new(),
                }
            } else {
                ParsedMessageContent {
                    text: String::new(),
                    resources: Vec::new(),
                    notes: vec!["[Feishu image message missing image_key]".to_owned()],
                }
            }
        }
        "file" => {
            let file_key = parsed_json
                .as_ref()
                .and_then(|v| v.get("file_key"))
                .and_then(Value::as_str)
                .and_then(|s| non_empty_trimmed(Some(s)))
                .map(str::to_owned);
            let file_name = parsed_json
                .as_ref()
                .and_then(|v| v.get("file_name"))
                .and_then(Value::as_str)
                .and_then(|s| non_empty_trimmed(Some(s)))
                .map(str::to_owned);
            if let Some(key) = file_key {
                ParsedMessageContent {
                    text: String::new(),
                    resources: vec![InboundResourceSpec {
                        kind: InboundResourceKind::File,
                        file_key: key,
                        file_name,
                    }],
                    notes: Vec::new(),
                }
            } else {
                ParsedMessageContent {
                    text: String::new(),
                    resources: Vec::new(),
                    notes: vec!["[Feishu file message missing file_key]".to_owned()],
                }
            }
        }
        "merge_forward" => ParsedMessageContent {
            text: String::new(),
            resources: Vec::new(),
            notes: vec![
                "[Feishu merge_forward message skipped: merged forward download is not supported]"
                    .to_owned(),
            ],
        },
        "emoticon" | "sticker" => ParsedMessageContent {
            text: String::new(),
            resources: Vec::new(),
            notes: vec![
                "[Feishu emoticon message skipped: sticker/emoticon download is not supported]"
                    .to_owned(),
            ],
        },
        other => ParsedMessageContent {
            text: String::new(),
            resources: Vec::new(),
            notes: vec![format!(
                "[Feishu `{other}` message skipped: unsupported message type]"
            )],
        },
    }
}

pub(super) fn extract_observed_signal_content(
    message_type: &str,
    raw_content: &str,
    mentions: &[FeishuMention],
    bot_open_id: Option<&str>,
) -> Option<(Option<String>, String)> {
    let msg_type = message_type.trim().to_ascii_lowercase();
    match msg_type.as_str() {
        "text" => {
            let parsed_json: Value = serde_json::from_str(raw_content).ok()?;
            let raw_text = parsed_json.get("text").and_then(Value::as_str)?;
            let cleaned = strip_mention_placeholders(raw_text, mentions, bot_open_id);
            (!cleaned.is_empty()).then_some((None, cleaned))
        }
        "post" => {
            let parsed_json: Value = serde_json::from_str(raw_content).ok()?;
            let (title, paragraphs, _) = parse_post_parts(&parsed_json, mentions, bot_open_id);
            let body = paragraphs.join("\n").trim().to_owned();
            if title.is_none() && body.is_empty() {
                None
            } else {
                Some((title, body))
            }
        }
        "interactive" => extract_interactive_card_title_and_body(raw_content),
        _ => None,
    }
}

fn parse_post_parts(
    value: &Value,
    mentions: &[FeishuMention],
    bot_open_id: Option<&str>,
) -> (Option<String>, Vec<String>, Vec<InboundResourceSpec>) {
    let post_body = select_post_body(value);
    let title = post_body
        .get("title")
        .and_then(Value::as_str)
        .and_then(|s| non_empty_trimmed(Some(s)))
        .map(|raw_title| strip_mention_placeholders(raw_title, mentions, bot_open_id))
        .filter(|cleaned| !cleaned.is_empty());

    let mut paragraphs = Vec::new();
    let mut resources = Vec::new();
    if let Some(content_rows) = post_body.get("content").and_then(Value::as_array) {
        for row in content_rows {
            let mut row_text = String::new();
            extract_post_node(row, mentions, bot_open_id, &mut row_text, &mut resources);
            let trimmed_row = row_text.trim();
            if !trimmed_row.is_empty() {
                paragraphs.push(trimmed_row.to_owned());
            }
        }
    }
    (title, paragraphs, resources)
}

fn parse_post_content(
    value: &Value,
    mentions: &[FeishuMention],
    bot_open_id: Option<&str>,
) -> ParsedMessageContent {
    let (title, body_paragraphs, resources) = parse_post_parts(value, mentions, bot_open_id);
    let mut paragraphs = Vec::with_capacity(body_paragraphs.len() + usize::from(title.is_some()));
    if let Some(title) = title {
        paragraphs.push(title);
    }
    paragraphs.extend(body_paragraphs);

    ParsedMessageContent {
        text: paragraphs.join("\n"),
        resources,
        notes: Vec::new(),
    }
}

fn select_post_body(value: &Value) -> &Value {
    if value.get("content").and_then(Value::as_array).is_some() {
        return value;
    }
    if let Some(obj) = value.as_object() {
        for locale in ["zh_cn", "en_us", "ja_jp"] {
            if let Some(localized) = obj.get(locale)
                && localized.get("content").and_then(Value::as_array).is_some()
            {
                return localized;
            }
        }
        for candidate in obj.values() {
            if candidate.get("content").and_then(Value::as_array).is_some() {
                return candidate;
            }
        }
    }
    value
}

fn extract_post_node(
    node: &Value,
    mentions: &[FeishuMention],
    bot_open_id: Option<&str>,
    out_text: &mut String,
    out_resources: &mut Vec<InboundResourceSpec>,
) {
    match node {
        Value::Array(items) => {
            for item in items {
                extract_post_node(item, mentions, bot_open_id, out_text, out_resources);
            }
        }
        Value::Object(map) => {
            let tag = map
                .get("tag")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .trim()
                .to_ascii_lowercase();
            match tag.as_str() {
                "text" | "md" => {
                    if let Some(raw) = map.get("text").and_then(Value::as_str) {
                        let cleaned = strip_mention_placeholders_inline(raw, mentions, bot_open_id);
                        out_text.push_str(&cleaned);
                    }
                }
                "a" => {
                    let link_text = map
                        .get("text")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .unwrap_or_default();
                    let href = map
                        .get("href")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .unwrap_or_default();
                    if !link_text.is_empty() && !href.is_empty() && link_text != href {
                        out_text.push_str(&format!("{link_text} ({href})"));
                    } else if !link_text.is_empty() {
                        out_text.push_str(link_text);
                    } else if !href.is_empty() {
                        out_text.push_str(href);
                    }
                }
                "at" => {
                    let at_id = map
                        .get("user_id")
                        .or_else(|| map.get("open_id"))
                        .and_then(Value::as_str)
                        .and_then(|s| non_empty_trimmed(Some(s)));
                    let matched_mention = at_id.and_then(|id| {
                        mentions
                            .iter()
                            .find(|mention| non_empty_trimmed(mention.key.as_deref()) == Some(id))
                    });
                    let resolved_open_id = matched_mention
                        .and_then(|mention| mention.id.as_ref())
                        .and_then(|ids| non_empty_trimmed(ids.open_id.as_deref()))
                        .or(at_id);
                    let is_bot = bot_open_id.is_some() && resolved_open_id == bot_open_id;
                    if !is_bot
                        && let Some(name) = map
                            .get("user_name")
                            .and_then(Value::as_str)
                            .and_then(|s| non_empty_trimmed(Some(s)))
                            .or_else(|| {
                                matched_mention
                                    .and_then(|mention| non_empty_trimmed(mention.name.as_deref()))
                            })
                    {
                        out_text.push('@');
                        out_text.push_str(name);
                    }
                }
                "img" => {
                    if let Some(key) = map
                        .get("image_key")
                        .and_then(Value::as_str)
                        .and_then(|s| non_empty_trimmed(Some(s)))
                    {
                        out_resources.push(InboundResourceSpec {
                            kind: InboundResourceKind::Image,
                            file_key: key.to_owned(),
                            file_name: None,
                        });
                    }
                }
                "media" => {
                    if let Some(key) = map
                        .get("file_key")
                        .and_then(Value::as_str)
                        .and_then(|s| non_empty_trimmed(Some(s)))
                    {
                        out_resources.push(InboundResourceSpec {
                            kind: InboundResourceKind::File,
                            file_key: key.to_owned(),
                            file_name: None,
                        });
                    }
                }
                "code_block" => {
                    if let Some(code) = map.get("text").and_then(Value::as_str) {
                        let lang = map
                            .get("language")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .unwrap_or_default();
                        if !out_text.is_empty() && !out_text.ends_with('\n') {
                            out_text.push('\n');
                        }
                        out_text.push_str(&format!("```{lang}\n{code}\n```"));
                    }
                }
                "hr" => {
                    if !out_text.is_empty() && !out_text.ends_with('\n') {
                        out_text.push('\n');
                    }
                    out_text.push_str("---");
                }
                _ => {
                    if let Some(nested) = map.get("content").or_else(|| map.get("elements")) {
                        extract_post_node(nested, mentions, bot_open_id, out_text, out_resources);
                    }
                }
            }
        }
        _ => {}
    }
}

pub(super) fn strip_mention_placeholders(
    raw: &str,
    mentions: &[FeishuMention],
    bot_open_id: Option<&str>,
) -> String {
    strip_mention_placeholders_inline(raw, mentions, bot_open_id)
        .trim()
        .to_owned()
}

fn strip_mention_placeholders_inline(
    raw: &str,
    mentions: &[FeishuMention],
    bot_open_id: Option<&str>,
) -> String {
    // Sort by key length descending so `@_user_10` is replaced before `@_user_1`.
    let mut ordered: Vec<&FeishuMention> = mentions.iter().collect();
    ordered.sort_by(|a, b| {
        let len_a = a.key.as_deref().map(str::trim).map_or(0, str::len);
        let len_b = b.key.as_deref().map(str::trim).map_or(0, str::len);
        len_b.cmp(&len_a)
    });

    let mut text = raw.to_owned();
    for mention in ordered {
        let Some(key) = non_empty_trimmed(mention.key.as_deref()) else {
            continue;
        };
        let mention_open_id = mention
            .id
            .as_ref()
            .and_then(|ids| non_empty_trimmed(ids.open_id.as_deref()));
        let is_bot = bot_open_id.is_some() && mention_open_id == bot_open_id;
        if is_bot {
            text = text.replace(key, "");
        } else if let Some(name) = non_empty_trimmed(mention.name.as_deref()) {
            text = text.replace(key, &format!("@{name}"));
        } else {
            text = text.replace(key, "");
        }
    }
    text
}

pub(super) fn mentions_include_open_id(mentions: &[FeishuMention], bot_open_id: &str) -> bool {
    mentions.iter().any(|mention| {
        mention
            .id
            .as_ref()
            .and_then(|ids| non_empty_trimmed(ids.open_id.as_deref()))
            .is_some_and(|open_id| open_id == bot_open_id)
    })
}
