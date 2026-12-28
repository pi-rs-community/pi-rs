//! Stable, implementation-independent values shared by Pi session storage and
//! session lifecycle plugins.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use serde::de::DeserializeOwned;
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::value::RawValue;

use crate::json::parse_raw_value;
use crate::{CustomMessage, CustomMessageContent, Message, ModelId, ProviderId, Usage};

#[derive(Debug, thiserror::Error)]
pub enum SessionWireError {
    #[error("invalid session payload: {0}")]
    InvalidPayload(String),
}

fn invalid_json_payload(error: impl fmt::Display) -> SessionWireError {
    SessionWireError::InvalidPayload(error.to_string())
}

fn parse_session_raw(bytes: &[u8]) -> Result<Arc<RawValue>, SessionWireError> {
    parse_raw_value(bytes).map_err(invalid_json_payload)
}

fn deserialize_raw<T: DeserializeOwned>(raw: &RawValue) -> Result<T, SessionWireError> {
    let mut de = serde_json::Deserializer::from_str(raw.get());
    de.disable_recursion_limit();
    let value = T::deserialize(&mut de).map_err(invalid_json_payload)?;
    de.end().map_err(invalid_json_payload)?;
    Ok(value)
}

fn serialize_raw<T: ?Sized + Serialize>(value: &T) -> Result<Arc<RawValue>, SessionWireError> {
    let bytes = serde_json::to_vec(value).map_err(invalid_json_payload)?;
    parse_session_raw(&bytes)
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ForkPosition {
    #[default]
    Before,
    At,
}

pub type UnknownWireFields = BTreeMap<Box<str>, Box<RawValue>>;

#[derive(Debug, Clone)]
pub struct AgentMessage(Arc<AgentMessageKind>);

#[derive(Debug)]
enum AgentMessageKind {
    Standard {
        message: Message,
        unknown_fields: Option<Box<UnknownWireFields>>,
        user_string_content: bool,
        js_integer_zero_cost: bool,
    },
    Custom {
        role: Box<str>,
        raw: Arc<RawValue>,
    },
}

#[derive(Deserialize)]
struct MessageHead {
    role: String,
}

fn is_known_standard_message_key(role: &str, key: &str, value: &RawValue) -> bool {
    if key == "role" {
        return true;
    }
    match role {
        "system" => matches!(
            key,
            "content" | "sections" | "toolsAdded" | "toolsRemoved" | "timestamp"
        ),
        "user" => match key {
            "content" | "timestamp" | "displayText" => true,
            "piRs" => pi_rs_contains_only_display_text(value),
            _ => false,
        },
        "assistant" => matches!(
            key,
            "durationMs"
                | "ttftMs"
                | "thinkingLevel"
                | "providerThinkingLevel"
                | "content"
                | "api"
                | "provider"
                | "model"
                | "responseModel"
                | "responseId"
                | "diagnostics"
                | "usage"
                | "stopReason"
                | "errorMessage"
                | "deferred"
                | "rawStopReason"
                | "endTurn"
                | "timestamp"
        ),
        "toolResult" => matches!(
            key,
            "durationMs"
                | "toolCallId"
                | "toolName"
                | "content"
                | "details"
                | "usage"
                | "addedToolNames"
                | "isError"
                | "timestamp"
        ),
        _ => false,
    }
}

fn pi_rs_contains_only_display_text(raw: &RawValue) -> bool {
    struct PiRsKeyCheckVisitor;

    impl<'de> serde::de::Visitor<'de> for PiRsKeyCheckVisitor {
        type Value = bool;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a piRs JSON object")
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> Result<Self::Value, A::Error> {
            while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                let _: &'de RawValue = map.next_value()?;
                if key.as_ref() != "displayText" {
                    return Ok(false);
                }
            }
            Ok(true)
        }
    }

    let mut de = serde_json::Deserializer::from_str(raw.get());
    de.disable_recursion_limit();
    serde::de::Deserializer::deserialize_map(&mut de, PiRsKeyCheckVisitor)
        .is_ok_and(|only_display| only_display && de.end().is_ok())
}

const RAW_CONTENT_EXTENSION_SENTINEL: &str = "$pi_raw_content";

fn content_blocks_have_unknown_keys(raw: &RawValue) -> bool {
    struct BlockCheck(bool);
    impl<'de> Deserialize<'de> for BlockCheck {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct BlockVisitor;
            impl<'de> serde::de::Visitor<'de> for BlockVisitor {
                type Value = BlockCheck;
                fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    f.write_str("a content block object")
                }
                fn visit_map<A: serde::de::MapAccess<'de>>(
                    self,
                    mut map: A,
                ) -> Result<Self::Value, A::Error> {
                    let mut has_unknown = false;
                    while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                        let _: &'de RawValue = map.next_value()?;
                        if !matches!(
                            key.as_ref(),
                            "type"
                                | "text"
                                | "textSignature"
                                | "phase"
                                | "thinking"
                                | "thinkingSignature"
                                | "redacted"
                                | "data"
                                | "mimeType"
                                | "id"
                                | "name"
                                | "arguments"
                                | "thoughtSignature"
                                | "namespace"
                        ) {
                            has_unknown = true;
                        }
                    }
                    Ok(BlockCheck(has_unknown))
                }
            }
            deserializer.deserialize_map(BlockVisitor)
        }
    }

    if !raw.get().trim_start().starts_with('[') {
        return false;
    }
    let mut de = serde_json::Deserializer::from_str(raw.get());
    de.disable_recursion_limit();
    Vec::<BlockCheck>::deserialize(&mut de).is_ok_and(|blocks| blocks.into_iter().any(|b| b.0))
}

fn extract_unknown_standard_fields(
    role: &str,
    raw: &RawValue,
) -> Result<(Option<Box<UnknownWireFields>>, bool, bool), SessionWireError> {
    struct UnknownFieldsVisitor<'a>(&'a str);

    impl<'de> serde::de::Visitor<'de> for UnknownFieldsVisitor<'_> {
        type Value = (Option<Box<UnknownWireFields>>, bool, bool);

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a message JSON object")
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> Result<Self::Value, A::Error> {
            let mut extra: Option<Box<UnknownWireFields>> = None;
            let mut user_string_content = false;
            let mut js_integer_zero_cost = false;
            while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                let value: &'de RawValue = map.next_value()?;
                if key.as_ref() == "content" {
                    if self.0 == "user" && value.get().trim_start().starts_with('"') {
                        user_string_content = true;
                    } else if content_blocks_have_unknown_keys(value) {
                        extra
                            .get_or_insert_with(|| Box::new(BTreeMap::new()))
                            .insert(RAW_CONTENT_EXTENSION_SENTINEL.into(), value.to_owned());
                    }
                } else if key.as_ref() == "usage" && !value.get().contains("0.0") {
                    js_integer_zero_cost = true;
                } else if !is_known_standard_message_key(self.0, key.as_ref(), value) {
                    extra
                        .get_or_insert_with(|| Box::new(BTreeMap::new()))
                        .insert(key.into_owned().into_boxed_str(), value.to_owned());
                }
            }
            Ok((extra, user_string_content, js_integer_zero_cost))
        }
    }

    let mut de = serde_json::Deserializer::from_str(raw.get());
    de.disable_recursion_limit();
    let fields = serde::de::Deserializer::deserialize_map(&mut de, UnknownFieldsVisitor(role))
        .map_err(invalid_json_payload)?;
    de.end().map_err(invalid_json_payload)?;
    Ok(fields)
}

impl AgentMessage {
    pub fn from_message(message: Message) -> Result<Self, SessionWireError> {
        match message {
            message @ Message::Custom(_) => Self::custom(serialize_raw(&message)?),
            message => Ok(Self(Arc::new(AgentMessageKind::Standard {
                message,
                unknown_fields: None,
                user_string_content: false,
                js_integer_zero_cost: false,
            }))),
        }
    }

    pub fn from_message_with_unknown_fields(
        message: Message,
        unknown_fields: Option<Box<UnknownWireFields>>,
    ) -> Result<Self, SessionWireError> {
        let unknown_fields = unknown_fields.filter(|fields| !fields.is_empty());
        match message {
            message @ Message::Custom(_) if unknown_fields.is_none() => {
                Self::custom(serialize_raw(&message)?)
            }
            message @ Message::Custom(_) => {
                let mut buf = Vec::new();
                let mut ser = serde_json::Serializer::new(&mut buf);
                let mut map = ser.serialize_map(None).map_err(invalid_json_payload)?;
                message
                    .serialize_fields(&mut map)
                    .map_err(invalid_json_payload)?;
                if let Some(extra) = &unknown_fields {
                    for (key, val) in extra.iter() {
                        map.serialize_entry(key.as_ref(), val.as_ref())
                            .map_err(invalid_json_payload)?;
                    }
                }
                map.end().map_err(invalid_json_payload)?;
                Self::custom(parse_session_raw(&buf)?)
            }
            message => Ok(Self(Arc::new(AgentMessageKind::Standard {
                message,
                unknown_fields,
                user_string_content: false,
                js_integer_zero_cost: false,
            }))),
        }
    }

    fn from_standard_raw(role: &str, raw: &RawValue) -> Result<Self, SessionWireError> {
        let message =
            Message::deserialize_raw_with_role(role, raw).map_err(invalid_json_payload)?;
        let (unknown_fields, user_string_content, js_integer_zero_cost) =
            extract_unknown_standard_fields(role, raw)?;
        Ok(Self(Arc::new(AgentMessageKind::Standard {
            message,
            unknown_fields,
            user_string_content,
            js_integer_zero_cost,
        })))
    }

    pub fn custom(raw: Arc<RawValue>) -> Result<Self, SessionWireError> {
        let owned = Arc::clone(&raw);
        Self::from_raw_value(raw.as_ref(), Some(owned))
    }

    fn from_raw_value(
        raw: &RawValue,
        owned: Option<Arc<RawValue>>,
    ) -> Result<Self, SessionWireError> {
        if let Some(role) = Message::peek_standard_role(raw.get())
            && role != "custom"
        {
            return Self::from_standard_raw(role, raw);
        }
        let MessageHead { role } = deserialize_raw(raw)?;
        if matches!(
            role.as_str(),
            "system" | "user" | "assistant" | "toolResult"
        ) {
            Self::from_standard_raw(role.as_str(), raw)
        } else {
            let owned_raw = match owned {
                Some(arc) => arc,
                None => Arc::from(raw.to_owned()),
            };
            Ok(Self(Arc::new(AgentMessageKind::Custom {
                role: role.into_boxed_str(),
                raw: owned_raw,
            })))
        }
    }

    #[doc(hidden)]
    pub fn from_shared_raw_json(
        source: Arc<[u8]>,
        range: Range<usize>,
    ) -> Result<Self, SessionWireError> {
        let bytes = source
            .get(range)
            .ok_or_else(|| SessionWireError::InvalidPayload("invalid shared JSON range".into()))?;
        let text = std::str::from_utf8(bytes).map_err(invalid_json_payload)?;
        let mut de = serde_json::Deserializer::from_str(text);
        de.disable_recursion_limit();
        let borrowed: &RawValue =
            Deserialize::deserialize(&mut de).map_err(invalid_json_payload)?;
        de.end().map_err(invalid_json_payload)?;
        Self::from_raw_value(borrowed, None)
    }

    pub fn role(&self) -> &str {
        match self.0.as_ref() {
            AgentMessageKind::Standard { message, .. } => match message {
                Message::System(_) => "system",
                Message::User(_) => "user",
                Message::Assistant(_) => "assistant",
                Message::ToolResult(_) => "toolResult",
                Message::Custom(_) => "custom",
            },
            AgentMessageKind::Custom { role, .. } => role,
        }
    }

    pub fn as_standard(&self) -> Option<&Message> {
        match self.0.as_ref() {
            AgentMessageKind::Standard { message, .. } => Some(message),
            AgentMessageKind::Custom { .. } => None,
        }
    }

    pub fn as_custom(&self) -> Option<&Arc<RawValue>> {
        match self.0.as_ref() {
            AgentMessageKind::Custom { raw, .. } => Some(raw),
            AgentMessageKind::Standard { .. } => None,
        }
    }

    pub fn unknown_fields(&self) -> Option<&UnknownWireFields> {
        match self.0.as_ref() {
            AgentMessageKind::Standard { unknown_fields, .. } => unknown_fields.as_deref(),
            AgentMessageKind::Custom { .. } => None,
        }
    }

    pub fn has_raw_backing(&self) -> bool {
        matches!(self.0.as_ref(), AgentMessageKind::Custom { .. })
    }

    #[doc(hidden)]
    pub fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    pub fn with_display_text(
        message: Message,
        display_text: impl Into<String>,
    ) -> Result<Self, SessionWireError> {
        let Message::User(user) = message else {
            return Err(SessionWireError::InvalidPayload(
                "display text can only annotate a user message".into(),
            ));
        };
        let mut updated = (*user).clone();
        updated.display_text = Some(display_text.into().into_boxed_str());
        Ok(Self(Arc::new(AgentMessageKind::Standard {
            message: Message::user(updated),
            unknown_fields: None,
            user_string_content: false,
            js_integer_zero_cost: false,
        })))
    }

    pub fn display_text(&self) -> Option<&str> {
        match self.as_standard() {
            Some(Message::User(user)) => user.display_text.as_deref(),
            _ => None,
        }
    }
}

impl PartialEq for AgentMessage {
    fn eq(&self, other: &Self) -> bool {
        match (self.0.as_ref(), other.0.as_ref()) {
            (
                AgentMessageKind::Standard {
                    message: left_msg,
                    unknown_fields: left_extra,
                    ..
                },
                AgentMessageKind::Standard {
                    message: right_msg,
                    unknown_fields: right_extra,
                    ..
                },
            ) => left_msg == right_msg && unknown_fields_eq(left_extra, right_extra),
            (
                AgentMessageKind::Custom { raw: left, .. },
                AgentMessageKind::Custom { raw: right, .. },
            ) => left.get() == right.get(),
            _ => false,
        }
    }
}

fn unknown_fields_eq(
    left: &Option<Box<UnknownWireFields>>,
    right: &Option<Box<UnknownWireFields>>,
) -> bool {
    match (left, right) {
        (None, None) => true,
        (Some(l), Some(r)) => {
            l.len() == r.len()
                && l.iter()
                    .zip(r.iter())
                    .all(|((lk, lv), (rk, rv))| lk == rk && lv.get() == rv.get())
        }
        _ => false,
    }
}

impl Serialize for AgentMessage {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0.as_ref() {
            AgentMessageKind::Standard {
                message,
                unknown_fields: None,
                user_string_content: false,
                js_integer_zero_cost: false,
            } => message.serialize(serializer),
            AgentMessageKind::Standard {
                message,
                unknown_fields,
                user_string_content,
                js_integer_zero_cost,
            } => {
                let mut map = serializer.serialize_map(None)?;
                let content_override = unknown_fields
                    .as_ref()
                    .and_then(|extra| extra.get(RAW_CONTENT_EXTENSION_SENTINEL).map(Box::as_ref));
                message.serialize_fields_with_wire_flags(
                    &mut map,
                    content_override,
                    *user_string_content,
                    *js_integer_zero_cost,
                )?;
                if let Some(extra) = unknown_fields {
                    for (key, value) in extra.iter() {
                        if key.as_ref() != RAW_CONTENT_EXTENSION_SENTINEL {
                            map.serialize_entry(key.as_ref(), value.as_ref())?;
                        }
                    }
                }
                map.end()
            }
            AgentMessageKind::Custom { raw, .. } => raw.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for AgentMessage {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = Box::<RawValue>::deserialize(deserializer)?;
        Self::from_raw_value(&raw, None).map_err(serde::de::Error::custom)
    }
}

type RawObjectMember = (Box<str>, Box<RawValue>);

fn collect_raw_object_members(raw: &RawValue) -> Result<Vec<RawObjectMember>, SessionWireError> {
    struct MembersVisitor;

    impl<'de> serde::de::Visitor<'de> for MembersVisitor {
        type Value = Vec<RawObjectMember>;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a session JSON object")
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> Result<Self::Value, A::Error> {
            let mut members = Vec::new();
            while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                let value: &'de RawValue = map.next_value()?;
                members.push((key.into_owned().into_boxed_str(), value.to_owned()));
            }
            Ok(members)
        }
    }

    let mut de = serde_json::Deserializer::from_str(raw.get());
    de.disable_recursion_limit();
    let members = serde::de::Deserializer::deserialize_map(&mut de, MembersVisitor)
        .map_err(invalid_json_payload)?;
    de.end().map_err(invalid_json_payload)?;
    Ok(members)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageEntry {
    pub message: AgentMessage,
    #[serde(default, skip_serializing_if = "is_false")]
    pub terminate: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelChangeEntry {
    pub provider: ProviderId,
    pub model_id: ModelId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThinkingLevelEntry {
    pub thinking_level: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActiveToolsEntry {
    pub active_tool_names: Vec<String>,
}

/// A complete, validated system-message snapshot, retaining wire extensions such
/// as tool declarations rather than reducing the checkpoint to rendered text.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(transparent)]
pub struct SystemMessageSnapshot(AgentMessage);

impl SystemMessageSnapshot {
    pub fn new(message: AgentMessage) -> Result<Self, SessionWireError> {
        if message.role() != "system" {
            return Err(SessionWireError::InvalidPayload(
                "compaction systemMessage must have the system role".into(),
            ));
        }
        Ok(Self(message))
    }

    pub fn as_message(&self) -> &AgentMessage {
        &self.0
    }

    pub fn timestamp_ms(&self) -> Option<i64> {
        match self.0.as_standard() {
            Some(Message::System(message)) => Some(message.timestamp_ms),
            _ => None,
        }
    }

    /// Bind a newly appended checkpoint snapshot to its authoritative entry time.
    /// Existing replayed records are not rewritten.
    pub fn with_timestamp(&self, timestamp_ms: i64) -> Result<Self, SessionWireError> {
        let AgentMessageKind::Standard {
            message: Message::System(system),
            unknown_fields,
            ..
        } = self.0.0.as_ref()
        else {
            return Err(SessionWireError::InvalidPayload(
                "compaction systemMessage must have the system role".into(),
            ));
        };
        let mut updated = system.as_ref().clone();
        updated.timestamp_ms = timestamp_ms;
        Self::new(AgentMessage::from_message_with_unknown_fields(
            Message::system(updated),
            unknown_fields.clone(),
        )?)
    }
}

impl<'de> Deserialize<'de> for SystemMessageSnapshot {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::new(AgentMessage::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionEntry {
    /// Exact source cut boundary, which may have no model-visible messages.
    /// Older v4 checkpoints infer a boundary from retained snapshots instead.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_kept_entry_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_hook: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_message: Option<SystemMessageSnapshot>,
    pub summary: String,
    #[serde(default)]
    pub retained_tail: Vec<AgentMessage>,
    /// Original journal IDs for retained snapshots; absent in older v4 checkpoints.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub retained_entry_ids: Vec<Option<String>>,
    pub tokens_before: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<Arc<RawValue>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<Usage>,
}

impl PartialEq for CompactionEntry {
    fn eq(&self, other: &Self) -> bool {
        self.first_kept_entry_id == other.first_kept_entry_id
            && self.from_hook == other.from_hook
            && self.system_message == other.system_message
            && self.summary == other.summary
            && self.retained_tail == other.retained_tail
            && self.retained_entry_ids == other.retained_entry_ids
            && self.tokens_before == other.tokens_before
            && option_document_eq(&self.details, &other.details)
            && self.usage == other.usage
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BranchSummaryEntry {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_hook: Option<bool>,
    pub from_id: String,
    pub summary: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<Arc<RawValue>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<Usage>,
}

impl PartialEq for BranchSummaryEntry {
    fn eq(&self, other: &Self) -> bool {
        self.from_hook == other.from_hook
            && self.from_id == other.from_id
            && self.summary == other.summary
            && option_document_eq(&self.details, &other.details)
            && self.usage == other.usage
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CustomEntry {
    pub custom_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Arc<RawValue>>,
}

impl PartialEq for CustomEntry {
    fn eq(&self, other: &Self) -> bool {
        self.custom_type == other.custom_type && option_document_eq(&self.data, &other.data)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CustomMessageEntry {
    pub custom_type: String,
    #[serde(default)]
    pub content: CustomMessageContent,
    #[serde(default)]
    pub display: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<Arc<RawValue>>,
}

impl PartialEq for CustomMessageEntry {
    fn eq(&self, other: &Self) -> bool {
        self.custom_type == other.custom_type
            && self.content == other.content
            && self.display == other.display
            && option_document_eq(&self.details, &other.details)
    }
}

impl CustomMessageEntry {
    pub fn to_message(&self, timestamp_ms: i64) -> Message {
        Message::custom(CustomMessage {
            custom_type: self.custom_type.clone(),
            content: self.content.clone(),
            display: self.display,
            details: self.details.clone(),
            timestamp_ms,
        })
    }
}

/// An append-only, branch-local change to a message's provider-visible content.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContextEditEntry {
    pub target_id: String,
    #[serde(deserialize_with = "super::required_nullable::deserialize")]
    pub replacement: Option<ContextEditReplacement>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ContextEditReplacement {
    pub content: CustomMessageContent,
}

impl ContextEditEntry {
    /// Apply content only, retaining role, usage, signatures and unknown wire fields.
    pub fn apply(&self, message: &AgentMessage) -> Result<Option<AgentMessage>, SessionWireError> {
        let Some(replacement) = self.replacement.as_ref() else {
            return Ok(None);
        };
        match message.0.as_ref() {
            AgentMessageKind::Standard {
                message: std_msg,
                unknown_fields,
                js_integer_zero_cost,
                ..
            } => {
                let replacement_is_text =
                    matches!(replacement.content, CustomMessageContent::Text(_));
                let blocks = replacement.content.to_blocks();
                let updated = match std_msg {
                    Message::System(msg) => {
                        let mut next = (**msg).clone();
                        next.content = blocks;
                        Message::system(next)
                    }
                    Message::User(msg) => {
                        let mut next = (**msg).clone();
                        next.content = blocks;
                        Message::user(next)
                    }
                    Message::Assistant(msg) => {
                        let mut next = (**msg).clone();
                        next.content = blocks;
                        Message::assistant(next)
                    }
                    Message::ToolResult(msg) => {
                        let mut next = (**msg).clone();
                        next.content = blocks;
                        Message::tool_result(next)
                    }
                    Message::Custom(msg) => {
                        let mut next = (**msg).clone();
                        next.content = replacement.content.clone();
                        Message::custom(next)
                    }
                };
                let mut cleaned_extra = unknown_fields.clone();
                if let Some(extra) = &mut cleaned_extra {
                    extra.remove(RAW_CONTENT_EXTENSION_SENTINEL);
                }
                let cleaned_extra = cleaned_extra.filter(|fields| !fields.is_empty());
                if matches!(updated, Message::Custom(_)) {
                    AgentMessage::from_message_with_unknown_fields(updated, cleaned_extra).map(Some)
                } else {
                    let next_user_string_content =
                        matches!(updated, Message::User(_)) && replacement_is_text;
                    Ok(Some(AgentMessage(Arc::new(AgentMessageKind::Standard {
                        message: updated,
                        unknown_fields: cleaned_extra,
                        user_string_content: next_user_string_content,
                        js_integer_zero_cost: *js_integer_zero_cost,
                    }))))
                }
            }
            AgentMessageKind::Custom { raw, .. } => {
                let members = collect_raw_object_members(raw)?;
                let occurrences = members
                    .iter()
                    .filter(|(name, _)| name.as_ref() == "content")
                    .count();
                if occurrences > 1 {
                    return Err(SessionWireError::InvalidPayload(
                        "duplicate session object member: content".into(),
                    ));
                }
                let mut buf = Vec::with_capacity(raw.get().len());
                let mut ser = serde_json::Serializer::new(&mut buf);
                let mut map = ser.serialize_map(None).map_err(invalid_json_payload)?;
                let mut emitted = false;
                for (name, value) in &members {
                    if name.as_ref() == "content" {
                        map.serialize_entry("content", &replacement.content)
                            .map_err(invalid_json_payload)?;
                        emitted = true;
                    } else {
                        map.serialize_entry(name.as_ref(), value.as_ref())
                            .map_err(invalid_json_payload)?;
                    }
                }
                if !emitted {
                    map.serialize_entry("content", &replacement.content)
                        .map_err(invalid_json_payload)?;
                }
                map.end().map_err(invalid_json_payload)?;
                AgentMessage::custom(parse_session_raw(&buf)?).map(Some)
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SessionEntry {
    Message(MessageEntry),
    CustomMessage(Box<CustomMessageEntry>),
    ModelChange(ModelChangeEntry),
    ThinkingLevelChange(ThinkingLevelEntry),
    ActiveToolsChange(ActiveToolsEntry),
    Compaction(Box<CompactionEntry>),
    BranchSummary(Box<BranchSummaryEntry>),
    Custom(CustomEntry),
    ContextEdit(Box<ContextEditEntry>),
}

fn decode_session_entry(raw: &RawValue) -> Result<SessionEntry, SessionWireError> {
    #[derive(Deserialize)]
    struct EntryHead {
        #[serde(rename = "type")]
        entry_type: SessionEntryType,
    }

    let head: EntryHead = deserialize_raw(raw)?;
    match head.entry_type {
        SessionEntryType::Message => deserialize_raw(raw).map(SessionEntry::Message),
        SessionEntryType::CustomMessage => {
            deserialize_raw(raw).map(|entry| SessionEntry::CustomMessage(Box::new(entry)))
        }
        SessionEntryType::ModelChange => deserialize_raw(raw).map(SessionEntry::ModelChange),
        SessionEntryType::ThinkingLevelChange => {
            deserialize_raw(raw).map(SessionEntry::ThinkingLevelChange)
        }
        SessionEntryType::ActiveToolsChange => {
            deserialize_raw(raw).map(SessionEntry::ActiveToolsChange)
        }
        SessionEntryType::Compaction => {
            deserialize_raw(raw).map(|entry| SessionEntry::Compaction(Box::new(entry)))
        }
        SessionEntryType::BranchSummary => {
            deserialize_raw(raw).map(|entry| SessionEntry::BranchSummary(Box::new(entry)))
        }
        SessionEntryType::Custom => deserialize_raw(raw).map(SessionEntry::Custom),
        SessionEntryType::ContextEdit => {
            deserialize_raw(raw).map(|entry| SessionEntry::ContextEdit(Box::new(entry)))
        }
    }
}

impl<'de> Deserialize<'de> for SessionEntry {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = Arc::<RawValue>::deserialize(deserializer)?;
        decode_session_entry(&raw).map_err(serde::de::Error::custom)
    }
}

impl SessionEntry {
    pub fn message(message: impl Into<AgentMessage>) -> Self {
        Self::Message(MessageEntry {
            message: message.into(),
            terminate: false,
        })
    }

    pub fn custom_message(message: CustomMessage) -> Self {
        Self::CustomMessage(Box::new(CustomMessageEntry {
            custom_type: message.custom_type,
            content: message.content,
            display: message.display,
            details: message.details,
        }))
    }

    pub fn compaction(entry: CompactionEntry) -> Self {
        Self::Compaction(Box::new(entry))
    }

    pub fn branch_summary(entry: BranchSummaryEntry) -> Self {
        Self::BranchSummary(Box::new(entry))
    }

    pub fn context_edit(entry: ContextEditEntry) -> Self {
        Self::ContextEdit(Box::new(entry))
    }

    pub fn clone_custom_message(message: &CustomMessage) -> Self {
        Self::custom_message(message.clone())
    }

    pub fn entry_type(&self) -> SessionEntryType {
        match self {
            Self::Message(_) => SessionEntryType::Message,
            Self::CustomMessage(_) => SessionEntryType::CustomMessage,
            Self::ModelChange(_) => SessionEntryType::ModelChange,
            Self::ThinkingLevelChange(_) => SessionEntryType::ThinkingLevelChange,
            Self::ActiveToolsChange(_) => SessionEntryType::ActiveToolsChange,
            Self::Compaction(_) => SessionEntryType::Compaction,
            Self::BranchSummary(_) => SessionEntryType::BranchSummary,
            Self::Custom(_) => SessionEntryType::Custom,
            Self::ContextEdit(_) => SessionEntryType::ContextEdit,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionEntryType {
    Message,
    CustomMessage,
    ModelChange,
    ThinkingLevelChange,
    ActiveToolsChange,
    Compaction,
    BranchSummary,
    Custom,
    ContextEdit,
}

pub type SharedSessionEntry = Arc<SessionEntry>;
pub type SharedSessionRecord = Arc<SessionRecord>;

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProvisionedEntry {
    pub id: String,
    #[serde(flatten)]
    pub entry: SharedSessionEntry,
}

impl<'de> Deserialize<'de> for ProvisionedEntry {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Head {
            id: String,
        }

        let raw = Arc::<RawValue>::deserialize(deserializer)?;
        let head: Head = deserialize_raw(&raw).map_err(serde::de::Error::custom)?;
        let entry = decode_session_entry(&raw).map_err(serde::de::Error::custom)?;
        Ok(Self {
            id: head.id,
            entry: Arc::new(entry),
        })
    }
}

#[derive(Debug)]
pub struct SessionRecord {
    pub id: String,
    pub seq: u64,
    pub parent_id: Option<String>,
    pub timestamp_ms: i64,
    pub entry: SharedSessionEntry,
    /// Exact authoritative Pi v4 physical entry record when replayed or committed.
    #[doc(hidden)]
    pub raw: Option<Arc<RawValue>>,
}

impl<'de> Deserialize<'de> for SessionRecord {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Fields {
            id: String,
            seq: u64,
            #[serde(deserialize_with = "super::required_nullable::deserialize")]
            parent_id: Option<String>,
            #[serde(rename = "timestamp", with = "super::iso_timestamp_ms")]
            timestamp_ms: i64,
        }

        let raw = Arc::<RawValue>::deserialize(deserializer)?;
        let fields: Fields = deserialize_raw(&raw).map_err(serde::de::Error::custom)?;
        let entry = decode_session_entry(&raw).map_err(serde::de::Error::custom)?;
        Ok(Self {
            id: fields.id,
            seq: fields.seq,
            parent_id: fields.parent_id,
            timestamp_ms: fields.timestamp_ms,
            entry: Arc::new(entry),
            raw: None,
        })
    }
}

struct TimestampField(i64);

impl Serialize for TimestampField {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        super::iso_timestamp_ms::serialize(&self.0, serializer)
    }
}

fn is_known_entry_emitted_key(entry: &SessionEntry, key: &str) -> bool {
    match entry {
        SessionEntry::Message(value) => key == "message" || (value.terminate && key == "terminate"),
        SessionEntry::CustomMessage(value) => {
            matches!(key, "customType" | "content" | "display")
                || (value.details.is_some() && key == "details")
        }
        SessionEntry::ModelChange(_) => matches!(key, "provider" | "modelId"),
        SessionEntry::ThinkingLevelChange(_) => key == "thinkingLevel",
        SessionEntry::ActiveToolsChange(_) => key == "activeToolNames",
        SessionEntry::Compaction(value) => {
            matches!(key, "summary" | "retainedTail" | "tokensBefore")
                || (value.first_kept_entry_id.is_some() && key == "firstKeptEntryId")
                || (value.from_hook.is_some() && key == "fromHook")
                || (value.system_message.is_some() && key == "systemMessage")
                || (!value.retained_entry_ids.is_empty() && key == "retainedEntryIds")
                || (value.details.is_some() && key == "details")
                || (value.usage.is_some() && key == "usage")
        }
        SessionEntry::BranchSummary(value) => {
            matches!(key, "fromId" | "summary")
                || (value.from_hook.is_some() && key == "fromHook")
                || (value.details.is_some() && key == "details")
                || (value.usage.is_some() && key == "usage")
        }
        SessionEntry::Custom(value) => {
            key == "customType" || (value.data.is_some() && key == "data")
        }
        SessionEntry::ContextEdit(_) => matches!(key, "targetId" | "replacement"),
    }
}

fn serialize_entry_fields<M: SerializeMap>(
    entry: &SessionEntry,
    map: &mut M,
) -> Result<(), M::Error> {
    match entry {
        SessionEntry::Message(value) => {
            map.serialize_entry("type", "message")?;
            map.serialize_entry("message", &value.message)?;
            if value.terminate {
                map.serialize_entry("terminate", &true)?;
            }
        }
        SessionEntry::CustomMessage(value) => {
            map.serialize_entry("type", "custom_message")?;
            map.serialize_entry("customType", &value.custom_type)?;
            map.serialize_entry("content", &value.content)?;
            map.serialize_entry("display", &value.display)?;
            if let Some(details) = &value.details {
                map.serialize_entry("details", details.as_ref())?;
            }
        }
        SessionEntry::ModelChange(value) => {
            map.serialize_entry("type", "model_change")?;
            map.serialize_entry("provider", &value.provider)?;
            map.serialize_entry("modelId", &value.model_id)?;
        }
        SessionEntry::ThinkingLevelChange(value) => {
            map.serialize_entry("type", "thinking_level_change")?;
            map.serialize_entry("thinkingLevel", &value.thinking_level)?;
        }
        SessionEntry::ActiveToolsChange(value) => {
            map.serialize_entry("type", "active_tools_change")?;
            map.serialize_entry("activeToolNames", &value.active_tool_names)?;
        }
        SessionEntry::Compaction(value) => {
            map.serialize_entry("type", "compaction")?;
            if let Some(first_kept_entry_id) = &value.first_kept_entry_id {
                map.serialize_entry("firstKeptEntryId", first_kept_entry_id)?;
            }
            if let Some(from_hook) = &value.from_hook {
                map.serialize_entry("fromHook", from_hook)?;
            }
            if let Some(system_message) = &value.system_message {
                map.serialize_entry("systemMessage", system_message)?;
            }
            map.serialize_entry("summary", &value.summary)?;
            map.serialize_entry("retainedTail", &value.retained_tail)?;
            if !value.retained_entry_ids.is_empty() {
                map.serialize_entry("retainedEntryIds", &value.retained_entry_ids)?;
            }
            map.serialize_entry("tokensBefore", &value.tokens_before)?;
            if let Some(details) = &value.details {
                map.serialize_entry("details", details.as_ref())?;
            }
            if let Some(usage) = &value.usage {
                map.serialize_entry("usage", usage)?;
            }
        }
        SessionEntry::BranchSummary(value) => {
            map.serialize_entry("type", "branch_summary")?;
            if let Some(from_hook) = &value.from_hook {
                map.serialize_entry("fromHook", from_hook)?;
            }
            map.serialize_entry("fromId", &value.from_id)?;
            map.serialize_entry("summary", &value.summary)?;
            if let Some(details) = &value.details {
                map.serialize_entry("details", details.as_ref())?;
            }
            if let Some(usage) = &value.usage {
                map.serialize_entry("usage", usage)?;
            }
        }
        SessionEntry::Custom(value) => {
            map.serialize_entry("type", "custom")?;
            map.serialize_entry("customType", &value.custom_type)?;
            if let Some(data) = &value.data {
                map.serialize_entry("data", data.as_ref())?;
            }
        }
        SessionEntry::ContextEdit(value) => {
            map.serialize_entry("type", "context_edit")?;
            map.serialize_entry("targetId", &value.target_id)?;
            map.serialize_entry("replacement", &value.replacement)?;
        }
    }
    Ok(())
}

/// Returns `true` when `raw` contains any top-level JSON member that would not
/// already be emitted by standard [`SessionRecord`] / [`SessionEntry`] fields.
#[doc(hidden)]
pub fn raw_has_unknown_entry_keys(
    raw: &RawValue,
    entry: &SessionEntry,
) -> Result<bool, SessionWireError> {
    struct KeyStr<'de>(Cow<'de, str>);

    impl<'de> Deserialize<'de> for KeyStr<'de> {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            struct KeyVisitor;
            impl<'de> serde::de::Visitor<'de> for KeyVisitor {
                type Value = KeyStr<'de>;
                fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                    formatter.write_str("a JSON object key")
                }
                fn visit_borrowed_str<E: serde::de::Error>(
                    self,
                    value: &'de str,
                ) -> Result<Self::Value, E> {
                    Ok(KeyStr(Cow::Borrowed(value)))
                }
                fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                    Ok(KeyStr(Cow::Owned(value.to_owned())))
                }
                fn visit_string<E: serde::de::Error>(
                    self,
                    value: String,
                ) -> Result<Self::Value, E> {
                    Ok(KeyStr(Cow::Owned(value)))
                }
            }
            deserializer.deserialize_str(KeyVisitor)
        }
    }

    struct UnknownKeyVisitor<'a>(&'a SessionEntry);

    impl<'de> serde::de::Visitor<'de> for UnknownKeyVisitor<'_> {
        type Value = bool;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("a JSON object")
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> Result<Self::Value, A::Error> {
            let mut has_unknown = false;
            while let Some(key) = map.next_key::<KeyStr<'de>>()? {
                let _ = map.next_value::<serde::de::IgnoredAny>()?;
                if !has_unknown {
                    let name = key.0.as_ref();
                    if !matches!(
                        name,
                        "kind" | "lane" | "id" | "seq" | "parentId" | "timestamp" | "type"
                    ) && !is_known_entry_emitted_key(self.0, name)
                    {
                        has_unknown = true;
                    }
                }
            }
            Ok(has_unknown)
        }
    }

    let mut de = serde_json::Deserializer::from_str(raw.get());
    de.disable_recursion_limit();
    let has_unknown = serde::de::Deserializer::deserialize_map(&mut de, UnknownKeyVisitor(entry))
        .map_err(invalid_json_payload)?;
    de.end().map_err(invalid_json_payload)?;
    Ok(has_unknown)
}

impl SessionRecord {
    /// Streams this record's JSON object members directly into `map` without
    /// intermediate serialization, reparsing, or `#[serde(flatten)]` buffering.
    #[doc(hidden)]
    pub fn serialize_record_fields<M: SerializeMap>(&self, map: &mut M) -> Result<(), M::Error> {
        if let Some(raw) = &self.raw {
            let unknown = collect_raw_object_members(raw).map_err(serde::ser::Error::custom)?;
            for (name, value) in unknown {
                let name = name.as_ref();
                if matches!(
                    name,
                    "kind" | "lane" | "id" | "seq" | "parentId" | "timestamp" | "type"
                ) || is_known_entry_emitted_key(self.entry.as_ref(), name)
                {
                    continue;
                }
                map.serialize_entry(name, value.as_ref())?;
            }
        }
        map.serialize_entry("id", &self.id)?;
        map.serialize_entry("seq", &self.seq)?;
        map.serialize_entry("parentId", &self.parent_id)?;
        map.serialize_entry("timestamp", &TimestampField(self.timestamp_ms))?;
        serialize_entry_fields(self.entry.as_ref(), map)
    }
}

impl Serialize for SessionRecord {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        self.serialize_record_fields(&mut map)?;
        map.end()
    }
}

impl PartialEq for SessionRecord {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
            && self.seq == other.seq
            && self.parent_id == other.parent_id
            && self.timestamp_ms == other.timestamp_ms
            && self.entry == other.entry
    }
}

/// Model-visible messages paired with their original journal entry.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProjectedSessionEntry {
    pub source_entry: SharedSessionRecord,
    pub messages: Vec<AgentMessage>,
}

impl SessionRecord {
    pub fn provisioned(&self) -> ProvisionedEntry {
        ProvisionedEntry {
            id: self.id.clone(),
            entry: Arc::clone(&self.entry),
        }
    }

    #[doc(hidden)]
    pub fn raw_document(&self) -> Option<&Arc<RawValue>> {
        self.raw.as_ref()
    }

    #[doc(hidden)]
    pub fn with_raw_document(&self, raw: Arc<RawValue>) -> Self {
        Self {
            id: self.id.clone(),
            seq: self.seq,
            parent_id: self.parent_id.clone(),
            timestamp_ms: self.timestamp_ms,
            entry: Arc::clone(&self.entry),
            raw: Some(raw),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CompactionReason {
    Manual,
    Threshold,
    Overflow,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionSettings {
    pub enabled: bool,
    pub reserve_tokens: u64,
    pub keep_recent_tokens: u64,
}

impl Default for CompactionSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            reserve_tokens: 16_384,
            keep_recent_tokens: 20_000,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FileOperations {
    pub read: HashSet<String>,
    pub written: HashSet<String>,
    pub edited: HashSet<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CompactionPreparation {
    /// Source entry selected by the cut algorithm, independently of visible retention.
    pub first_kept_entry_id: Option<String>,
    pub messages_to_summarize: Vec<AgentMessage>,
    pub turn_prefix_messages: Vec<AgentMessage>,
    pub retained_tail: Vec<AgentMessage>,
    pub is_split_turn: bool,
    pub tokens_before: u64,
    pub previous_summary: Option<String>,
    pub file_ops: FileOperations,
    pub settings: CompactionSettings,
}

fn is_false(value: &bool) -> bool {
    !value
}

fn option_document_eq(left: &Option<Arc<RawValue>>, right: &Option<Arc<RawValue>>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => left.get() == right.get(),
        (None, None) => true,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replayed_standard_message_retains_no_duplicate_raw_json_and_preserves_unknown_keys() {
        let std_msg: AgentMessage =
            serde_json::from_str(r#"{"role":"user","content":"hello"}"#).unwrap();
        assert!(std_msg.unknown_fields().is_none());
        assert!(!std_msg.has_raw_backing());

        let ext_msg: AgentMessage = serde_json::from_str(
            r#"{"role":"user","content":"hi","timestamp":7,"piRs":{"displayText":"shown"},"vendorX":42}"#,
        )
        .unwrap();
        assert_eq!(ext_msg.display_text(), Some("shown"));
        let Some(Message::User(user)) = ext_msg.as_standard() else {
            panic!("expected user message");
        };
        assert_eq!(user.display_text.as_deref(), Some("shown"));
        assert_eq!(ext_msg.unknown_fields().map(|m| m.len()), Some(1));
        assert!(!ext_msg.has_raw_backing());

        let roundtrip = serde_json::to_value(&ext_msg).unwrap();
        assert_eq!(roundtrip["vendorX"], 42);
        assert_eq!(roundtrip["piRs"]["displayText"], "shown");
    }
}
