use pi_channel_sdk::ChannelPrincipal;
use serde::Deserialize;
use serde_json::Value;

pub(crate) fn non_empty_trimmed(raw: Option<&str>) -> Option<&str> {
    raw.map(str::trim).filter(|value| !value.is_empty())
}

pub(crate) fn parse_timestamp_ms(raw: Option<&str>) -> Option<i64> {
    non_empty_trimmed(raw)?.parse::<i64>().ok()
}

pub(super) fn is_six_digit_code(value: &str) -> bool {
    value.len() == 6 && value.bytes().all(|b| b.is_ascii_digit())
}

#[derive(Debug, Deserialize)]
pub(super) struct FeishuCardAction {
    #[serde(default)]
    pub(super) value: Option<Value>,
    #[serde(default)]
    pub(super) form_value: Option<Value>,
    #[serde(default)]
    pub(super) option: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct ImMessageReceiveEnvelope {
    #[serde(default)]
    pub(super) header: Option<FeishuEventHeader>,
    pub(super) event: ImMessageReceiveEvent,
}

#[derive(Debug, Deserialize)]
pub(super) struct FeishuEventHeader {
    #[serde(default)]
    pub(super) event_id: Option<String>,
    #[serde(default)]
    pub(super) create_time: Option<String>,
}

pub(super) struct SenderIdentity {
    pub(super) is_bot: bool,
    pub(super) open_id: Option<String>,
    pub(super) app_id: Option<String>,
    pub(super) sender_id_app_id: Option<String>,
    pub(super) user_id: Option<String>,
}

impl SenderIdentity {
    pub(super) fn is_own_app_id(&self, own_app_id: &str) -> bool {
        let trimmed = own_app_id.trim();
        !trimmed.is_empty()
            && (self.app_id.as_deref() == Some(trimmed)
                || self.sender_id_app_id.as_deref() == Some(trimmed))
    }

    pub(super) fn observed_sender_ids(&self) -> Vec<String> {
        let mut ids = Vec::new();
        for candidate in [&self.open_id, &self.app_id, &self.user_id]
            .into_iter()
            .flatten()
        {
            if !ids.iter().any(|existing| existing == candidate) {
                ids.push(candidate.clone());
            }
        }
        ids
    }

    pub(super) fn principal(&self) -> Option<ChannelPrincipal> {
        let primary = self
            .open_id
            .clone()
            .or_else(|| self.app_id.clone())
            .or_else(|| self.user_id.clone())?;
        Some(ChannelPrincipal::new(primary))
    }
}

pub(super) fn extract_sender_identity(sender: &FeishuEventSender) -> SenderIdentity {
    let sender_type = non_empty_trimmed(sender.sender_type.as_deref()).map(str::to_ascii_lowercase);
    let open_id = sender
        .sender_id
        .as_ref()
        .and_then(|ids| non_empty_trimmed(ids.open_id.as_deref()))
        .map(str::to_owned);
    let user_id = sender
        .sender_id
        .as_ref()
        .and_then(|ids| non_empty_trimmed(ids.user_id.as_deref()))
        .map(str::to_owned);
    let sender_id_app_id = sender
        .sender_id
        .as_ref()
        .and_then(|ids| non_empty_trimmed(ids.app_id.as_deref()))
        .map(str::to_owned);
    let app_id = non_empty_trimmed(sender.app_id.as_deref())
        .map(str::to_owned)
        .or_else(|| sender_id_app_id.clone());
    // Infer bot-capability when `sender_type == "app"`, `app_id` is present, or `sender_type` is
    // missing/unknown (anything other than explicit `"user"`) so malformed payloads fail closed.
    let is_bot = sender_type.as_deref() == Some("app")
        || app_id.is_some()
        || sender_type.as_deref() != Some("user");

    SenderIdentity {
        is_bot,
        open_id,
        app_id,
        sender_id_app_id,
        user_id,
    }
}

#[derive(Debug, Deserialize)]
pub(super) struct ImMessageReceiveEvent {
    pub(super) sender: FeishuEventSender,
    pub(super) message: FeishuMessage,
}

#[derive(Debug, Deserialize)]
pub(super) struct FeishuEventSender {
    #[serde(default)]
    pub(super) sender_id: Option<FeishuUserIds>,
    #[serde(default)]
    pub(super) sender_type: Option<String>,
    #[serde(default)]
    pub(super) app_id: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct FeishuUserIds {
    #[serde(default)]
    pub(crate) open_id: Option<String>,
    #[serde(default)]
    pub(crate) user_id: Option<String>,
    #[serde(default)]
    #[allow(dead_code)]
    pub(crate) union_id: Option<String>,
    #[serde(default)]
    pub(crate) app_id: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct FeishuMessage {
    pub(super) message_id: String,
    #[serde(default)]
    pub(super) root_id: Option<String>,
    #[serde(default)]
    pub(super) create_time: Option<String>,
    pub(super) chat_id: String,
    pub(super) chat_type: String,
    pub(super) message_type: String,
    #[serde(default)]
    pub(super) content: Option<String>,
    #[serde(default)]
    pub(super) mentions: Vec<FeishuMention>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct FeishuMention {
    #[serde(default)]
    pub(crate) key: Option<String>,
    #[serde(default)]
    pub(crate) id: Option<FeishuUserIds>,
    #[serde(default)]
    pub(crate) name: Option<String>,
}
