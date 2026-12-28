use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pi_channel_sdk::{ChannelDeliveryError, ChannelLogLevel, ThreadKey};
use pi_contract::AbortSignal;
use reqwest::Method;
use serde_json::{Value, json};
use tokio::sync::Mutex as AsyncMutex;
use url::Url;
use uuid::Uuid;

use super::{
    ActiveCardMode, CARDKIT_PERMISSION_CODES, FeishuOutbound, MAX_CACHED_THREAD_SLOTS,
    MessageDestination, PATCH_MIN_THROTTLE_MS, REPLY_IN_THREAD_UNSUPPORTED_CODES,
    STREAMING_CLOSE_TIMEOUT, ThreadProgressSlot,
};
use crate::FeishuCardMode;
use crate::auth::{FeishuApiError, FeishuAuthClient};

impl FeishuOutbound {
    pub(super) async fn cardkit_create_card(
        &self,
        card_json: &Value,
        signal: &AbortSignal,
    ) -> Result<String, FeishuApiError> {
        let url = build_api_url(&self.shared.auth, &["open-apis", "cardkit", "v1", "cards"])?;
        let data_str = serde_json::to_string(card_json)
            .map_err(|err| FeishuApiError::Decode(err.to_string()))?;
        let body = json!({
            "type": "card_json",
            "data": data_str,
        });
        let payload = self
            .shared
            .auth
            .request_json(Method::POST, url, Some(&body), Some(signal))
            .await?;
        payload
            .get("data")
            .and_then(|d| d.get("card_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| {
                FeishuApiError::Decode(
                    "Feishu POST /cardkit/v1/cards response missing non-empty data.card_id"
                        .to_owned(),
                )
            })
    }

    pub(super) async fn cardkit_update_element_content(
        &self,
        card_id: &str,
        element_id: &str,
        content: &str,
        sequence: i32,
        signal: &AbortSignal,
    ) -> Result<(), FeishuApiError> {
        let url = build_api_url(
            &self.shared.auth,
            &[
                "open-apis",
                "cardkit",
                "v1",
                "cards",
                card_id,
                "elements",
                element_id,
                "content",
            ],
        )?;
        let body = json!({
            "content": content,
            "sequence": sequence,
            "uuid": Uuid::now_v7().to_string(),
        });
        let _ = self
            .shared
            .auth
            .request_json(Method::PUT, url, Some(&body), Some(signal))
            .await?;
        Ok(())
    }

    pub(super) async fn cardkit_replace_card(
        &self,
        card_id: &str,
        card_json: &Value,
        sequence: i32,
        signal: &AbortSignal,
    ) -> Result<(), FeishuApiError> {
        let url = build_api_url(
            &self.shared.auth,
            &["open-apis", "cardkit", "v1", "cards", card_id],
        )?;
        let data_str = serde_json::to_string(card_json)
            .map_err(|err| FeishuApiError::Decode(err.to_string()))?;
        let body = json!({
            "card": {
                "type": "card_json",
                "data": data_str,
            },
            "sequence": sequence,
            "uuid": Uuid::now_v7().to_string(),
        });
        let _ = self
            .shared
            .auth
            .request_json(Method::PUT, url, Some(&body), Some(signal))
            .await?;
        Ok(())
    }

    /// Closes `streaming_mode: false` on a CardKit card using a bounded uncancelled timeout
    /// so terminal cleanup cannot be silently skipped mid-shutdown.
    pub(super) async fn cardkit_close_streaming_mode_guaranteed(
        &self,
        card_id: &str,
        sequence: i32,
    ) -> Result<(), FeishuApiError> {
        self.cardkit_close_streaming_mode_with_timeout(card_id, sequence, STREAMING_CLOSE_TIMEOUT)
            .await
    }

    pub(super) async fn cardkit_close_streaming_mode_with_timeout(
        &self,
        card_id: &str,
        sequence: i32,
        timeout: Duration,
    ) -> Result<(), FeishuApiError> {
        let url = build_api_url(
            &self.shared.auth,
            &["open-apis", "cardkit", "v1", "cards", card_id, "settings"],
        )?;
        let settings_str = json!({
            "config": {
                "streaming_mode": false,
                "update_multi": true
            }
        })
        .to_string();
        let body = json!({
            "settings": settings_str,
            "sequence": sequence,
            "uuid": Uuid::now_v7().to_string(),
        });

        match tokio::time::timeout(
            timeout,
            self.shared
                .auth
                .request_json(Method::PATCH, url, Some(&body), None),
        )
        .await
        {
            Ok(res) => res.map(|_| ()),
            Err(_) => Err(FeishuApiError::Http {
                status: Some(408),
                message: "timed out closing CardKit streaming_mode".to_owned(),
                retry_after_ms: None,
            }),
        }
    }

    pub(super) async fn send_im_message(
        &self,
        dest: &MessageDestination<'_>,
        msg_type: &str,
        content: &str,
        signal: &AbortSignal,
    ) -> Result<String, FeishuApiError> {
        let payload = match *dest {
            MessageDestination::ReplyInThread(root_msg_id) => {
                let url = build_api_url(
                    &self.shared.auth,
                    &["open-apis", "im", "v1", "messages", root_msg_id, "reply"],
                )?;
                let body = json!({
                    "msg_type": msg_type,
                    "content": content,
                    "reply_in_thread": true,
                    "uuid": Uuid::now_v7().to_string(),
                });
                match self
                    .shared
                    .auth
                    .request_json(Method::POST, url.clone(), Some(&body), Some(signal))
                    .await
                {
                    Ok(payload) => payload,
                    Err(err)
                        if err.api_code().is_some_and(|code| {
                            REPLY_IN_THREAD_UNSUPPORTED_CODES.contains(&code)
                        }) =>
                    {
                        self.log_event(
                            ChannelLogLevel::Warn,
                            &format!(
                                "reply_in_thread unsupported (code={:?}) for message_id={root_msg_id}; retrying with reply_in_thread=false",
                                err.api_code(),
                            ),
                        );
                        let fallback_body = json!({
                            "msg_type": msg_type,
                            "content": content,
                            "reply_in_thread": false,
                            "uuid": Uuid::now_v7().to_string(),
                        });
                        self.shared
                            .auth
                            .request_json(Method::POST, url, Some(&fallback_body), Some(signal))
                            .await?
                    }
                    Err(err) => return Err(err),
                }
            }
            MessageDestination::Chat(chat_id) => {
                let mut url =
                    build_api_url(&self.shared.auth, &["open-apis", "im", "v1", "messages"])?;
                url.query_pairs_mut()
                    .append_pair("receive_id_type", "chat_id");
                let body = json!({
                    "receive_id": chat_id,
                    "msg_type": msg_type,
                    "content": content,
                    "uuid": Uuid::now_v7().to_string(),
                });
                self.shared
                    .auth
                    .request_json(Method::POST, url, Some(&body), Some(signal))
                    .await?
            }
        };

        payload
            .get("data")
            .and_then(|d| d.get("message_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| {
                FeishuApiError::Decode(
                    "Feishu im/v1/messages response missing non-empty data.message_id".to_owned(),
                )
            })
    }

    pub(super) async fn patch_im_message_card(
        &self,
        message_id: &str,
        card_json: &Value,
        signal: &AbortSignal,
    ) -> Result<(), FeishuApiError> {
        let url = build_api_url(
            &self.shared.auth,
            &["open-apis", "im", "v1", "messages", message_id],
        )?;
        let content = serde_json::to_string(card_json)
            .map_err(|err| FeishuApiError::Decode(err.to_string()))?;
        let body = json!({ "content": content });
        let _ = self
            .shared
            .auth
            .request_json(Method::PATCH, url, Some(&body), Some(signal))
            .await?;
        Ok(())
    }

    pub(super) fn should_use_patch_mode(&self) -> bool {
        match self.shared.options.card_mode {
            FeishuCardMode::Patch => true,
            FeishuCardMode::CardKit => false,
            FeishuCardMode::Auto => self.shared.fallback_to_patch.load(Ordering::Acquire),
        }
    }

    pub(super) fn effective_throttle(&self, mode: ActiveCardMode) -> Duration {
        let configured_ms = self.shared.options.throttle_ms;
        if configured_ms == 0 {
            return Duration::ZERO;
        }
        match mode {
            ActiveCardMode::CardKit => Duration::from_millis(configured_ms),
            ActiveCardMode::Patch => {
                Duration::from_millis(configured_ms.max(PATCH_MIN_THROTTLE_MS))
            }
        }
    }

    pub(super) fn thread_slot(&self, thread: &ThreadKey) -> Arc<AsyncMutex<ThreadProgressSlot>> {
        let mut guard = self
            .shared
            .thread_slots
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        Arc::clone(
            guard
                .entry(thread.clone())
                .or_insert_with(|| Arc::new(AsyncMutex::new(ThreadProgressSlot::default()))),
        )
    }

    pub(super) fn prune_idle_slots_if_needed(&self) {
        let completed_ttl = self.completed_slot_reuse_ttl();
        let mut guard = self
            .shared
            .thread_slots
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if guard.len() <= MAX_CACHED_THREAD_SLOTS {
            return;
        }
        guard.retain(|_, slot_arc| {
            if Arc::strong_count(slot_arc) > 1 {
                return true;
            }
            slot_arc
                .try_lock()
                .map(|slot| {
                    slot.active.as_ref().is_some_and(|active| {
                        !(active.streaming_closed && active.is_expired_completed(completed_ttl))
                    })
                })
                .unwrap_or(true)
        });
    }
}

pub(super) fn resolve_destination<'a>(
    thread: &'a ThreadKey,
    explicit_reply_to: Option<&'a str>,
) -> MessageDestination<'a> {
    if let Some(tid) = thread
        .thread_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !tid.starts_with("omt_") {
            return MessageDestination::ReplyInThread(tid);
        }
        if let Some(mid) = explicit_reply_to.map(str::trim).filter(|s| !s.is_empty()) {
            return MessageDestination::ReplyInThread(mid);
        }
    }
    MessageDestination::Chat(thread.conversation_id.trim())
}

pub(super) fn is_cardkit_permission_error(err: &FeishuApiError) -> bool {
    if err.is_token_invalid() || err.is_rate_limited() {
        return false;
    }
    if err.http_status() == Some(403) {
        return true;
    }
    if let Some(code) = err.api_code()
        && CARDKIT_PERMISSION_CODES.contains(&code)
    {
        return true;
    }
    if let FeishuApiError::Api { msg, .. } = err {
        let lower = msg.to_ascii_lowercase();
        if lower.contains("cardkit:card:write") {
            return true;
        }
    }
    false
}

fn build_api_url(auth: &FeishuAuthClient, segments: &[&str]) -> Result<Url, FeishuApiError> {
    let mut url = Url::parse(auth.base_url())
        .map_err(|err| FeishuApiError::Config(format!("invalid Feishu base URL: {err}")))?;
    {
        let mut path = url
            .path_segments_mut()
            .map_err(|_| FeishuApiError::Config("Feishu base URL cannot be a base".to_owned()))?;
        path.pop_if_empty();
        for seg in segments {
            path.push(seg);
        }
    }
    Ok(url)
}

pub(super) fn serialize_card_json(card: &Value) -> Result<String, ChannelDeliveryError> {
    serde_json::to_string(card).map_err(|err| {
        ChannelDeliveryError::permanent(format!("failed to serialize card JSON: {err}"))
    })
}

pub(super) fn current_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_millis()).ok())
        .unwrap_or(0)
}
