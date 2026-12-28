use super::thread_card_text::extract_interactive_card_text;
#[cfg(test)]
pub(crate) use super::thread_card_text::extract_interactive_card_title_and_body;

use pi_channel_sdk::{ChannelDeliveryError, ChannelPrincipal, ThreadContextMessage, ThreadKey};
use pi_contract::AbortSignal;
use reqwest::Method;
use serde::Deserialize;
use serde_json::Value;
use url::Url;

use crate::auth::FeishuAuthClient;
use crate::inbound::{
    FeishuMention, FeishuUserIds, non_empty_trimmed, parse_message_content, parse_timestamp_ms,
};
use crate::members::ChatMemberNameCache;

const FEISHU_MAX_PAGE_SIZE: usize = 50;
const MAX_CONTEXT_PAGES: usize = 10;

/// Fetches recent Feishu messages for `thread` via `GET /open-apis/im/v1/messages`,
/// returning up to `limit` non-deleted messages ordered oldest-to-newest.
#[cfg(test)]
pub(crate) async fn fetch_thread_context(
    auth: &FeishuAuthClient,
    thread: &ThreadKey,
    limit: usize,
    signal: AbortSignal,
) -> Result<Vec<ThreadContextMessage>, ChannelDeliveryError> {
    let members = ChatMemberNameCache::new();
    fetch_thread_context_with_members(auth, &members, thread, limit, signal).await
}

/// Fetches recent Feishu messages for `thread`, enriching sender display names via `members`
/// and falling back to preceding same-chat history when an `om_*` anchor is a standalone
/// top-level message with zero replies.
pub(crate) async fn fetch_thread_context_with_members(
    auth: &FeishuAuthClient,
    members: &ChatMemberNameCache,
    thread: &ThreadKey,
    limit: usize,
    signal: AbortSignal,
) -> Result<Vec<ThreadContextMessage>, ChannelDeliveryError> {
    if signal.is_aborted() {
        return Err(ChannelDeliveryError::Aborted);
    }
    if limit == 0 {
        return Ok(Vec::new());
    }

    let (container_id_type, container_id, filter_root_id) =
        match non_empty_trimmed(thread.thread_id.as_deref()) {
            Some(tid) if tid.starts_with("omt_") => ("thread", tid, None),
            Some(tid) => ("chat", thread.conversation_id.trim(), Some(tid)),
            None => ("chat", thread.conversation_id.trim(), None),
        };

    if container_id.is_empty() {
        return Err(ChannelDeliveryError::permanent(
            "Feishu thread context request missing non-empty conversation/container id",
        ));
    }

    let chat_id_for_members = non_empty_trimmed(Some(thread.conversation_id.as_str()));
    let bot_open_id = auth.cached_bot_open_id().await;
    let page_size = if filter_root_id.is_some() {
        FEISHU_MAX_PAGE_SIZE
    } else {
        limit.clamp(1, FEISHU_MAX_PAGE_SIZE)
    };

    let mut collected = Vec::with_capacity(limit.min(FEISHU_MAX_PAGE_SIZE));
    let mut chat_history: Vec<ThreadContextMessage> = Vec::new();
    let mut standalone_anchor_idx: Option<usize> = None;
    let mut page_token: Option<String> = None;

    for _ in 0..MAX_CONTEXT_PAGES {
        if signal.is_aborted() {
            return Err(ChannelDeliveryError::Aborted);
        }

        let mut url = Url::parse(&auth.api_url("/open-apis/im/v1/messages")).map_err(|err| {
            ChannelDeliveryError::permanent(format!("invalid Feishu messages URL: {err}"))
        })?;
        {
            let mut pairs = url.query_pairs_mut();
            pairs.append_pair("container_id_type", container_id_type);
            pairs.append_pair("container_id", container_id);
            pairs.append_pair("sort_type", "ByCreateTimeDesc");
            pairs.append_pair("page_size", &page_size.to_string());
            if let Some(ref token) = page_token {
                pairs.append_pair("page_token", token);
            }
        }

        let payload = auth
            .request_json(Method::GET, url, None, Some(&signal))
            .await
            .map_err(|err| err.to_delivery_error())?;

        let Some(data) = payload.get("data") else {
            break;
        };
        let has_more = data
            .get("has_more")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let next_token = data
            .get("page_token")
            .and_then(Value::as_str)
            .and_then(|s| non_empty_trimmed(Some(s)))
            .map(str::to_owned);

        let items = data
            .get("items")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();

        for raw_item in items {
            let Ok(item) = serde_json::from_value::<ImHistoryItem>(raw_item) else {
                continue;
            };
            if item.deleted {
                continue;
            }
            let Some(message_id) = non_empty_trimmed(Some(&item.message_id)).map(str::to_owned)
            else {
                continue;
            };

            if let Some(chat_id) = chat_id_for_members
                && !item.mentions.is_empty()
            {
                let harvested: Vec<FeishuMention> = item
                    .mentions
                    .iter()
                    .map(|m| FeishuMention {
                        key: m.key.clone(),
                        id: m.id.as_ref().and_then(extract_mention_open_id).map(|oid| {
                            FeishuUserIds {
                                open_id: Some(oid),
                                ..FeishuUserIds::default()
                            }
                        }),
                        name: m.name.clone(),
                    })
                    .collect();
                members.record_mentions(chat_id, &harvested);
            }

            let Some(text) = extract_history_item_text(&item, bot_open_id.as_deref()) else {
                continue;
            };

            let sender_id = item
                .sender
                .as_ref()
                .and_then(|s| non_empty_trimmed(s.id.as_deref()))
                .or_else(|| {
                    item.sender
                        .as_ref()
                        .and_then(|s| non_empty_trimmed(s.sender_type.as_deref()))
                })
                .unwrap_or("unknown");

            let timestamp_ms = parse_history_timestamp(item.create_time.as_ref());
            let built_msg = ThreadContextMessage {
                external_message_id: message_id.clone(),
                sender: ChannelPrincipal::new(sender_id),
                text,
                timestamp_ms,
            };

            if let Some(root_filter) = filter_root_id {
                if container_id_type == "chat" {
                    let history_idx = chat_history.len();
                    chat_history.push(built_msg.clone());
                    if message_id == root_filter
                        && non_empty_trimmed(item.root_id.as_deref()).is_none()
                        && non_empty_trimmed(item.parent_id.as_deref()).is_none()
                    {
                        standalone_anchor_idx = Some(history_idx);
                    }
                }
                let matches_thread = message_id == root_filter
                    || non_empty_trimmed(item.root_id.as_deref()) == Some(root_filter)
                    || non_empty_trimmed(item.parent_id.as_deref()) == Some(root_filter);
                if !matches_thread {
                    continue;
                }
            }

            collected.push(built_msg);

            if collected.len() >= limit {
                break;
            }
        }

        let standalone_fallback_satisfied = standalone_anchor_idx.is_some_and(|anchor_idx| {
            collected.len() == 1
                && filter_root_id.is_some_and(|root| collected[0].external_message_id == root)
                && chat_history.len().saturating_sub(anchor_idx) >= limit
        });

        if collected.len() >= limit
            || standalone_fallback_satisfied
            || !has_more
            || next_token.is_none()
        {
            break;
        }
        page_token = next_token;
    }

    if let (Some(root_filter), Some(anchor_idx)) = (filter_root_id, standalone_anchor_idx)
        && collected.len() == 1
        && collected[0].external_message_id == root_filter
    {
        let end_idx = anchor_idx.saturating_add(limit).min(chat_history.len());
        collected = chat_history[anchor_idx..end_idx].to_vec();
    }

    if let Some(chat_id) = chat_id_for_members
        && !collected.is_empty()
    {
        let now = std::time::Instant::now();
        let has_unresolved_open_id = collected.iter().any(|msg| {
            msg.sender.external_user_id.starts_with("ou_")
                && members
                    .lookup_fresh_cached(chat_id, &msg.sender.external_user_id, now)
                    .is_none()
        });
        if has_unresolved_open_id {
            members
                .warm_chat_members(auth, chat_id, Some(&signal))
                .await;
        }
        for msg in &mut collected {
            if let Some(name) = members.lookup_cached(chat_id, &msg.sender.external_user_id) {
                msg.sender.display_name = Some(name);
            }
        }
    }

    // `ByCreateTimeDesc` yields newest first; reverse into chronological oldest-to-newest order.
    collected.reverse();
    Ok(collected)
}

fn extract_history_item_text(item: &ImHistoryItem, bot_open_id: Option<&str>) -> Option<String> {
    let raw_content = item
        .body
        .as_ref()
        .and_then(|b| b.content.as_deref())
        .unwrap_or_default();
    let msg_type = item.msg_type.trim().to_ascii_lowercase();

    match msg_type.as_str() {
        "text" | "post" => {
            let mentions: Vec<FeishuMention> =
                item.mentions
                    .iter()
                    .map(|m| FeishuMention {
                        key: m.key.clone(),
                        id: m.id.as_ref().and_then(extract_mention_open_id).map(|oid| {
                            FeishuUserIds {
                                open_id: Some(oid),
                                ..FeishuUserIds::default()
                            }
                        }),
                        name: m.name.clone(),
                    })
                    .collect();
            let parsed = parse_message_content(&msg_type, raw_content, &mentions, bot_open_id);
            let trimmed = parsed.text.trim();
            if !trimmed.is_empty() {
                Some(trimmed.to_owned())
            } else if !parsed.resources.is_empty() {
                Some(format!("[{} attachment(s)]", parsed.resources.len()))
            } else {
                None
            }
        }
        "interactive" => extract_interactive_card_text(raw_content),
        "image" => Some("[image]".to_owned()),
        "file" => {
            let file_name = serde_json::from_str::<Value>(raw_content)
                .ok()
                .and_then(|v| {
                    v.get("file_name")
                        .and_then(Value::as_str)
                        .and_then(|s| non_empty_trimmed(Some(s)))
                        .map(str::to_owned)
                });
            Some(match file_name {
                Some(name) => format!("[file: {name}]"),
                None => "[file]".to_owned(),
            })
        }
        _ => None,
    }
}

fn extract_mention_open_id(raw: &Value) -> Option<String> {
    match raw {
        Value::String(s) => non_empty_trimmed(Some(s)).map(str::to_owned),
        Value::Object(map) => map
            .get("open_id")
            .and_then(Value::as_str)
            .and_then(|s| non_empty_trimmed(Some(s)))
            .map(str::to_owned),
        _ => None,
    }
}

fn parse_history_timestamp(raw: Option<&Value>) -> Option<i64> {
    match raw? {
        Value::String(s) => parse_timestamp_ms(Some(s)),
        Value::Number(n) => n.as_i64(),
        _ => None,
    }
}

#[derive(Debug, Deserialize)]
struct ImHistoryItem {
    message_id: String,
    #[serde(default)]
    root_id: Option<String>,
    #[serde(default)]
    parent_id: Option<String>,
    #[serde(default)]
    msg_type: String,
    #[serde(default)]
    create_time: Option<Value>,
    #[serde(default)]
    deleted: bool,
    #[serde(default)]
    sender: Option<ImHistorySender>,
    #[serde(default)]
    body: Option<ImHistoryBody>,
    #[serde(default)]
    mentions: Vec<ImHistoryMention>,
}

#[derive(Debug, Deserialize)]
struct ImHistorySender {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    sender_type: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ImHistoryBody {
    #[serde(default)]
    content: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ImHistoryMention {
    #[serde(default)]
    key: Option<String>,
    #[serde(default)]
    id: Option<Value>,
    #[serde(default)]
    name: Option<String>,
}

#[cfg(test)]
#[path = "../../tests/unit/thread_context_tests.rs"]
mod tests;
