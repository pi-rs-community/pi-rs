use serde_json::Value;

use crate::inbound::non_empty_trimmed;

/// Extracts `(title, body)` from a Feishu `interactive` card content JSON payload,
/// supporting both Schema 2.0 (`header.title` + `body.elements`) and Schema 1.0 / legacy
/// simplified cards (`title` + `elements`).
pub(crate) fn extract_interactive_card_title_and_body(
    raw_content: &str,
) -> Option<(Option<String>, String)> {
    let parsed: Value = serde_json::from_str(raw_content).ok()?;

    let title = parsed
        .get("header")
        .and_then(|h| h.get("title"))
        .and_then(|t| {
            non_empty_trimmed(t.get("content").and_then(Value::as_str))
                .or_else(|| non_empty_trimmed(t.as_str()))
                .or_else(|| non_empty_trimmed(t.get("text").and_then(Value::as_str)))
                .or_else(|| {
                    select_i18n_string(t.get("i18n")).and_then(|s| non_empty_trimmed(Some(s)))
                })
        })
        .or_else(|| non_empty_trimmed(parsed.get("title").and_then(Value::as_str)))
        .map(str::to_owned);

    let mut body_parts = Vec::new();
    if let Some(elements) = parsed
        .get("body")
        .and_then(|b| b.get("elements"))
        .or_else(|| parsed.get("elements"))
        .or_else(|| select_i18n_value(parsed.get("i18n_elements")))
    {
        collect_card_text(elements, &mut body_parts);
    }

    let body = body_parts.join("\n").trim().to_owned();
    if title.is_none() && body.is_empty() {
        return None;
    }
    Some((title, body))
}

pub(super) fn extract_interactive_card_text(raw_content: &str) -> Option<String> {
    let (title, body) = extract_interactive_card_title_and_body(raw_content)?;
    match (title, body.is_empty()) {
        (Some(title), true) => Some(title),
        (Some(title), false) => Some(format!("{title}\n{body}")),
        (None, false) => Some(body),
        (None, true) => None,
    }
}

fn select_i18n_value(raw: Option<&Value>) -> Option<&Value> {
    let obj = raw?.as_object()?;
    for locale in ["zh_cn", "en_us", "ja_jp"] {
        if let Some(val) = obj.get(locale) {
            return Some(val);
        }
    }
    obj.values().next()
}

fn select_i18n_string(raw: Option<&Value>) -> Option<&str> {
    let obj = raw?.as_object()?;
    for locale in ["zh_cn", "en_us", "ja_jp"] {
        if let Some(text) = obj
            .get(locale)
            .and_then(Value::as_str)
            .and_then(|s| non_empty_trimmed(Some(s)))
        {
            return Some(text);
        }
    }
    obj.values()
        .filter_map(Value::as_str)
        .find_map(|s| non_empty_trimmed(Some(s)))
}

fn is_simplified_inline_row(items: &[Value]) -> bool {
    !items.is_empty()
        && items.iter().all(|item| {
            item.as_object()
                .and_then(|map| map.get("tag"))
                .and_then(Value::as_str)
                .map(str::trim)
                .is_some_and(|tag| matches!(tag, "text" | "a" | "at"))
        })
}

fn format_card_link(map: &serde_json::Map<String, Value>) -> Option<String> {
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
        Some(format!("{link_text} ({href})"))
    } else if !link_text.is_empty() {
        Some(link_text.to_owned())
    } else if !href.is_empty() {
        Some(href.to_owned())
    } else {
        None
    }
}

fn collect_card_text(node: &Value, out: &mut Vec<String>) {
    match node {
        Value::Array(items) => {
            if is_simplified_inline_row(items) {
                let mut row = String::new();
                for item in items {
                    let Some(map) = item.as_object() else {
                        continue;
                    };
                    let tag = map
                        .get("tag")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .trim();
                    match tag {
                        "text" => {
                            if let Some(text) = map.get("text").and_then(Value::as_str) {
                                row.push_str(text);
                            }
                        }
                        "a" => {
                            if let Some(link) = format_card_link(map) {
                                row.push_str(&link);
                            }
                        }
                        "at" => {
                            if let Some(name) = map
                                .get("user_name")
                                .or_else(|| map.get("name"))
                                .and_then(Value::as_str)
                                .and_then(|s| non_empty_trimmed(Some(s)))
                            {
                                row.push('@');
                                row.push_str(name);
                            }
                        }
                        _ => {}
                    }
                }
                let trimmed = row.trim();
                if !trimmed.is_empty() {
                    out.push(trimmed.to_owned());
                }
            } else {
                for item in items {
                    collect_card_text(item, out);
                }
            }
        }
        Value::Object(map) => {
            let tag = map
                .get("tag")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .trim();
            match tag {
                "markdown" | "lark_md" | "plain_text" => {
                    if let Some(content) = map
                        .get("content")
                        .or_else(|| map.get("text"))
                        .and_then(Value::as_str)
                        .and_then(|s| non_empty_trimmed(Some(s)))
                    {
                        out.push(content.to_owned());
                    }
                }
                "text" => {
                    if let Some(text) = map
                        .get("text")
                        .and_then(Value::as_str)
                        .and_then(|s| non_empty_trimmed(Some(s)))
                    {
                        out.push(text.to_owned());
                    }
                }
                "a" => {
                    if let Some(link) = format_card_link(map) {
                        out.push(link);
                    }
                }
                "at" => {
                    if let Some(name) = map
                        .get("user_name")
                        .or_else(|| map.get("name"))
                        .and_then(Value::as_str)
                        .and_then(|s| non_empty_trimmed(Some(s)))
                    {
                        out.push(format!("@{name}"));
                    }
                }
                "div" => {
                    if let Some(text_obj) = map.get("text") {
                        collect_card_text(text_obj, out);
                    }
                    if let Some(fields) = map.get("fields").and_then(Value::as_array) {
                        for field in fields {
                            if let Some(text_obj) = field.get("text") {
                                collect_card_text(text_obj, out);
                            } else {
                                collect_card_text(field, out);
                            }
                        }
                    }
                }
                _ => {
                    if let Some(children) = map.get("elements").or_else(|| map.get("columns")) {
                        collect_card_text(children, out);
                    }
                }
            }
        }
        _ => {}
    }
}
