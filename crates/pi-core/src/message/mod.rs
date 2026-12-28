use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use crate::session::UnknownWireFields;
use crate::{ModelId, ProviderId, StopReason, ToolCallId, Usage, UsageCost};

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "role", rename_all = "camelCase")]
pub enum Message {
    System(Arc<SystemMessage>),
    User(Arc<UserMessage>),
    Assistant(Arc<AssistantMessage>),
    ToolResult(Arc<ToolResultMessage>),
    Custom(Arc<CustomMessage>),
}

impl<'de> Deserialize<'de> for Message {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = Arc::<RawValue>::deserialize(deserializer)?;
        if let Some(role) = Self::peek_standard_role(raw.get()) {
            return Self::deserialize_raw_with_role(role, raw.as_ref())
                .map_err(serde::de::Error::custom);
        }
        #[derive(Deserialize)]
        struct Head {
            role: String,
        }
        let Head { role } = deserialize_raw(raw.as_ref()).map_err(serde::de::Error::custom)?;
        Self::deserialize_raw_with_role(role.as_str(), raw.as_ref())
            .map_err(serde::de::Error::custom)
    }
}

impl Message {
    pub(crate) fn peek_standard_role(json: &str) -> Option<&'static str> {
        let rest = json.trim_start().as_bytes().strip_prefix(br#"{"role":""#)?;
        for (prefix, role) in [
            (b"user\"".as_slice(), "user"),
            (b"assistant\"".as_slice(), "assistant"),
            (b"toolResult\"".as_slice(), "toolResult"),
            (b"system\"".as_slice(), "system"),
            (b"custom\"".as_slice(), "custom"),
        ] {
            if let Some(after) = rest.strip_prefix(prefix)
                && matches!(
                    after.first(),
                    Some(b',' | b'}' | b' ' | b'\t' | b'\r' | b'\n')
                )
            {
                return Some(role);
            }
        }
        None
    }

    pub(crate) fn deserialize_raw_with_role(
        role: &str,
        raw: &RawValue,
    ) -> Result<Self, serde_json::Error> {
        match role {
            "system" => deserialize_raw(raw).map(Self::system),
            "user" => deserialize_raw(raw).map(Self::user),
            "assistant" => deserialize_raw(raw).map(Self::assistant),
            "toolResult" => deserialize_raw(raw).map(Self::tool_result),
            "custom" => deserialize_raw(raw).map(Self::custom),
            _ => Err(serde_json::Error::io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "unsupported message role",
            ))),
        }
    }

    /// Single-pass deserialization for standard session wire messages (`user`, `assistant`,
    /// `toolResult`, `system`) that simultaneously collects any unknown top-level keys,
    /// detects unknown content-block keys (capturing the raw `content` slice only on the
    /// rare slow path when an unknown block key is actually encountered), and records
    /// JS-compatible wire fidelity flags (`user_string_content`, `js_integer_zero_cost`).
    pub(crate) fn deserialize_standard_wire(
        role: &str,
        raw: &RawValue,
        raw_content_sentinel: &str,
    ) -> Result<StandardWireDecoded, serde_json::Error> {
        let mut de = serde_json::Deserializer::from_str(raw.get());
        de.disable_recursion_limit();
        let mut decoded = match role {
            "user" => serde::de::Deserializer::deserialize_map(&mut de, StandardUserWireVisitor)?,
            "assistant" => {
                serde::de::Deserializer::deserialize_map(&mut de, StandardAssistantWireVisitor)?
            }
            "toolResult" => {
                serde::de::Deserializer::deserialize_map(&mut de, StandardToolResultWireVisitor)?
            }
            "system" => {
                serde::de::Deserializer::deserialize_map(&mut de, StandardSystemWireVisitor)?
            }
            _ => {
                return Err(serde_json::Error::io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "unsupported standard message role",
                )));
            }
        };
        de.end()?;
        if decoded.content_has_unknown_keys
            && let Some(raw_content) = extract_raw_content_field(raw)?
        {
            decoded
                .unknown_fields
                .get_or_insert_with(|| Box::new(UnknownWireFields::new()))
                .insert(raw_content_sentinel.into(), raw_content);
        }
        Ok(decoded)
    }

    pub fn system(message: SystemMessage) -> Self {
        Self::System(Arc::new(message))
    }

    pub fn user(message: UserMessage) -> Self {
        Self::User(Arc::new(message))
    }

    pub fn assistant(message: AssistantMessage) -> Self {
        Self::Assistant(Arc::new(message))
    }

    pub fn tool_result(message: ToolResultMessage) -> Self {
        Self::ToolResult(Arc::new(message))
    }

    pub fn custom(message: CustomMessage) -> Self {
        Self::Custom(Arc::new(message))
    }

    pub fn is_assistant(&self) -> bool {
        matches!(self, Self::Assistant(_))
    }

    /// Projects an agent-level extension message into the provider message
    /// vocabulary. Custom messages intentionally remain distinct in agent
    /// state, lifecycle events, and session storage until this seam.
    pub fn into_provider_message(self) -> Self {
        match self {
            Self::Custom(message) => {
                let (content, timestamp_ms) = match Arc::try_unwrap(message) {
                    Ok(message) => (message.content.into_blocks(), message.timestamp_ms),
                    Err(message) => (message.content.to_blocks(), message.timestamp_ms),
                };
                Self::user(UserMessage {
                    content,
                    timestamp_ms,
                    display_text: None,
                })
            }
            message => message,
        }
    }

    pub(crate) fn serialize_fields<M: serde::ser::SerializeMap>(
        &self,
        map: &mut M,
    ) -> Result<(), M::Error> {
        self.serialize_fields_with_content_override(map, None)
    }

    pub(crate) fn serialize_fields_with_content_override<M: serde::ser::SerializeMap>(
        &self,
        map: &mut M,
        raw_content: Option<&RawValue>,
    ) -> Result<(), M::Error> {
        self.serialize_fields_with_wire_flags(map, raw_content, false, false)
    }

    pub(crate) fn serialize_fields_with_wire_flags<M: serde::ser::SerializeMap>(
        &self,
        map: &mut M,
        raw_content: Option<&RawValue>,
        user_string_content: bool,
        js_integer_zero_cost: bool,
    ) -> Result<(), M::Error> {
        struct SystemContent<'a>(&'a [ContentBlock]);
        impl Serialize for SystemContent<'_> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serialize_system_content(self.0, serializer)
            }
        }

        struct OrderedSections<'a>(&'a Vec<(String, Option<String>)>);
        impl Serialize for OrderedSections<'_> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                crate::serde_support::ordered_sections::serialize(self.0, serializer)
            }
        }

        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct PiRsDisplay<'a> {
            display_text: &'a str,
        }

        struct JsNumber(f64);
        impl Serialize for JsNumber {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                if self.0 == 0.0 {
                    serializer.serialize_u64(0)
                } else {
                    serializer.serialize_f64(self.0)
                }
            }
        }

        struct JsCompatibleUsage<'a>(&'a Usage, bool);
        impl Serialize for JsCompatibleUsage<'_> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                if !self.1 {
                    return self.0.serialize(serializer);
                }
                #[derive(Serialize)]
                #[serde(rename_all = "camelCase")]
                struct JsUsageCost {
                    #[serde(skip_serializing_if = "Option::is_none")]
                    total_from_provider: Option<bool>,
                    input: JsNumber,
                    output: JsNumber,
                    cache_read: JsNumber,
                    cache_write: JsNumber,
                    total: JsNumber,
                }
                #[derive(Serialize)]
                #[serde(rename_all = "camelCase")]
                struct JsUsage<'u> {
                    input: u64,
                    output: u64,
                    cache_read: u64,
                    cache_write: u64,
                    #[serde(skip_serializing_if = "Option::is_none")]
                    cache_write_1h: &'u Option<u64>,
                    #[serde(skip_serializing_if = "Option::is_none")]
                    reasoning: &'u Option<u64>,
                    #[serde(skip_serializing_if = "Option::is_none")]
                    image_output: &'u Option<u64>,
                    total_tokens: u64,
                    cost: JsUsageCost,
                }
                let u = self.0;
                JsUsage {
                    input: u.input,
                    output: u.output,
                    cache_read: u.cache_read,
                    cache_write: u.cache_write,
                    cache_write_1h: &u.cache_write_1h,
                    reasoning: &u.reasoning,
                    image_output: &u.image_output,
                    total_tokens: u.total_tokens,
                    cost: JsUsageCost {
                        total_from_provider: u.cost.total_from_provider,
                        input: JsNumber(u.cost.input),
                        output: JsNumber(u.cost.output),
                        cache_read: JsNumber(u.cost.cache_read),
                        cache_write: JsNumber(u.cost.cache_write),
                        total: JsNumber(u.cost.total),
                    },
                }
                .serialize(serializer)
            }
        }

        match self {
            Self::System(msg) => {
                map.serialize_entry("role", "system")?;
                if let Some(raw) = raw_content {
                    map.serialize_entry("content", raw)?;
                } else {
                    map.serialize_entry("content", &SystemContent(&msg.content))?;
                }
                if !msg.sections.is_empty() {
                    map.serialize_entry("sections", &OrderedSections(&msg.sections))?;
                }
                if let Some(tools_added) = &msg.tools_added {
                    map.serialize_entry("toolsAdded", tools_added)?;
                }
                if let Some(tools_removed) = &msg.tools_removed {
                    map.serialize_entry("toolsRemoved", tools_removed)?;
                }
                map.serialize_entry("timestamp", &msg.timestamp_ms)?;
            }
            Self::User(msg) => {
                map.serialize_entry("role", "user")?;
                if let Some(raw) = raw_content {
                    map.serialize_entry("content", raw)?;
                } else if user_string_content
                    && let [ContentBlock::Text(text)] = msg.content.as_slice()
                    && text.text_signature.is_none()
                    && text.phase.is_none()
                {
                    map.serialize_entry("content", &text.text)?;
                } else {
                    map.serialize_entry("content", &msg.content)?;
                }
                map.serialize_entry("timestamp", &msg.timestamp_ms)?;
                if let Some(display_text) = msg.display_text.as_deref() {
                    map.serialize_entry("piRs", &PiRsDisplay { display_text })?;
                }
            }
            Self::Assistant(msg) => {
                map.serialize_entry("role", "assistant")?;
                if let Some(duration_ms) = &msg.duration_ms {
                    map.serialize_entry("durationMs", duration_ms)?;
                }
                if let Some(ttft_ms) = &msg.ttft_ms {
                    map.serialize_entry("ttftMs", ttft_ms)?;
                }
                if let Some(thinking_level) = &msg.thinking_level {
                    map.serialize_entry("thinkingLevel", thinking_level)?;
                }
                if let Some(provider_thinking_level) = &msg.provider_thinking_level {
                    map.serialize_entry("providerThinkingLevel", provider_thinking_level)?;
                }
                if let Some(raw) = raw_content {
                    map.serialize_entry("content", raw)?;
                } else {
                    map.serialize_entry("content", &msg.content)?;
                }
                map.serialize_entry("api", &msg.api)?;
                map.serialize_entry("provider", &msg.provider)?;
                map.serialize_entry("model", &msg.model)?;
                if let Some(response_model) = &msg.response_model {
                    map.serialize_entry("responseModel", response_model)?;
                }
                if let Some(response_id) = &msg.response_id {
                    map.serialize_entry("responseId", response_id)?;
                }
                if let Some(diagnostics) = &msg.diagnostics {
                    map.serialize_entry("diagnostics", diagnostics)?;
                }
                map.serialize_entry(
                    "usage",
                    &JsCompatibleUsage(&msg.usage, js_integer_zero_cost),
                )?;
                map.serialize_entry("stopReason", &msg.stop_reason)?;
                if let Some(error_message) = &msg.error_message {
                    map.serialize_entry("errorMessage", error_message)?;
                }
                if let Some(deferred) = &msg.deferred {
                    map.serialize_entry("deferred", deferred)?;
                }
                if let Some(raw_stop_reason) = &msg.raw_stop_reason {
                    map.serialize_entry("rawStopReason", raw_stop_reason)?;
                }
                if let Some(end_turn) = &msg.end_turn {
                    map.serialize_entry("endTurn", end_turn)?;
                }
                map.serialize_entry("timestamp", &msg.timestamp_ms)?;
            }
            Self::ToolResult(msg) => {
                map.serialize_entry("role", "toolResult")?;
                if let Some(duration_ms) = &msg.duration_ms {
                    map.serialize_entry("durationMs", duration_ms)?;
                }
                map.serialize_entry("toolCallId", &msg.tool_call_id)?;
                map.serialize_entry("toolName", &msg.tool_name)?;
                if let Some(raw) = raw_content {
                    map.serialize_entry("content", raw)?;
                } else {
                    map.serialize_entry("content", &msg.content)?;
                }
                if let Some(details) = &msg.details {
                    map.serialize_entry("details", details)?;
                }
                if let Some(usage) = &msg.usage {
                    map.serialize_entry("usage", usage)?;
                }
                if let Some(added_tool_names) = &msg.added_tool_names {
                    map.serialize_entry("addedToolNames", added_tool_names)?;
                }
                map.serialize_entry("isError", &msg.is_error)?;
                map.serialize_entry("timestamp", &msg.timestamp_ms)?;
            }
            Self::Custom(msg) => {
                map.serialize_entry("role", "custom")?;
                map.serialize_entry("customType", &msg.custom_type)?;
                if let Some(raw) = raw_content {
                    map.serialize_entry("content", raw)?;
                } else {
                    map.serialize_entry("content", &msg.content)?;
                }
                map.serialize_entry("display", &msg.display)?;
                if let Some(details) = &msg.details {
                    map.serialize_entry("details", details)?;
                }
                map.serialize_entry("timestamp", &msg.timestamp_ms)?;
            }
        }
        Ok(())
    }
}

/// Instructions at a point in the transcript. Sections retain insertion order;
/// `None` removes a previously declared section. This is not user content.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SystemMessage {
    #[serde(
        deserialize_with = "deserialize_user_content",
        serialize_with = "serialize_system_content"
    )]
    pub content: Vec<ContentBlock>,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        with = "crate::serde_support::ordered_sections"
    )]
    pub sections: Vec<(String, Option<String>)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tools_added: Option<Vec<crate::ToolDeclaration>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tools_removed: Option<Vec<crate::ToolReference>>,
    #[serde(rename = "timestamp")]
    pub timestamp_ms: i64,
}

impl SystemMessage {
    pub fn text(text: impl Into<String>, timestamp_ms: i64) -> Self {
        Self {
            content: vec![ContentBlock::Text(TextContent::new(text))],
            sections: Vec::new(),
            tools_added: None,
            tools_removed: None,
            timestamp_ms,
        }
    }

    /// Replay tool deltas in insertion order, with removal before addition.
    pub fn current_tools<'a>(
        messages: impl IntoIterator<Item = &'a Message>,
    ) -> Vec<crate::ToolDeclaration> {
        let mut tools: Vec<crate::ToolDeclaration> = Vec::new();
        for message in messages {
            let Message::System(message) = message else {
                continue;
            };
            for removed in message.tools_removed.iter().flatten() {
                tools.retain(|tool| tool.name != removed.name);
            }
            for added in message.tools_added.iter().flatten() {
                if let Some(existing) = tools.iter_mut().find(|tool| tool.name == added.name) {
                    *existing = added.clone();
                } else {
                    tools.push(added.clone());
                }
            }
        }
        tools
    }

    pub fn render(&self) -> String {
        std::iter::once(self.instruction_text())
            .chain(self.sections.iter().filter_map(|(_, text)| text.clone()))
            .filter(|text| !text.is_empty())
            .collect::<Vec<_>>()
            .join("\n\n")
    }

    /// Resolve append-only instruction text and ordered section replacements.
    pub fn fold(base: &str, messages: &[Message]) -> String {
        let mut content = vec![base.to_owned()];
        let mut sections: Vec<(String, String)> = Vec::new();
        for message in messages {
            let Message::System(message) = message else {
                continue;
            };
            content.push(message.instruction_text());
            for (name, value) in &message.sections {
                if let Some(index) = sections.iter().position(|(key, _)| key == name) {
                    if let Some(value) = value {
                        sections[index].1.clone_from(value);
                    } else {
                        sections.remove(index);
                    }
                } else if let Some(value) = value {
                    sections.push((name.clone(), value.clone()));
                }
            }
        }
        content.extend(sections.into_iter().map(|(_, value)| value));
        content
            .into_iter()
            .filter(|text| !text.is_empty())
            .collect::<Vec<_>>()
            .join("\n\n")
    }

    pub fn instruction_text(&self) -> String {
        self.content
            .iter()
            .filter_map(|block| match block {
                ContentBlock::Text(text) => Some(text.text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n")
    }
}

fn serialize_system_content<S: serde::Serializer>(
    content: &[ContentBlock],
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match content {
        [] => serializer.serialize_str(""),
        [ContentBlock::Text(text)] if text.text_signature.is_none() && text.phase.is_none() => {
            serializer.serialize_str(&text.text)
        }
        blocks => blocks.serialize(serializer),
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct UserMessage {
    pub content: Vec<ContentBlock>,
    pub timestamp_ms: i64,
    pub display_text: Option<Box<str>>,
}

impl UserMessage {
    pub fn text(text: impl Into<String>, timestamp_ms: i64) -> Self {
        Self {
            content: vec![ContentBlock::Text(TextContent::new(text))],
            timestamp_ms,
            display_text: None,
        }
    }

    pub fn with_display_text(mut self, display_text: impl Into<Box<str>>) -> Self {
        self.display_text = Some(display_text.into());
        self
    }
}

impl Serialize for UserMessage {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;

        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct PiRsDisplay<'a> {
            display_text: &'a str,
        }

        let len = 2 + usize::from(self.display_text.is_some());
        let mut map = serializer.serialize_map(Some(len))?;
        map.serialize_entry("content", &self.content)?;
        map.serialize_entry("timestamp", &self.timestamp_ms)?;
        if let Some(display_text) = self.display_text.as_deref() {
            map.serialize_entry("piRs", &PiRsDisplay { display_text })?;
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for UserMessage {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use std::borrow::Cow;

        struct UserContentField(Vec<ContentBlock>);
        impl<'de> Deserialize<'de> for UserContentField {
            fn deserialize<D2: serde::Deserializer<'de>>(d: D2) -> Result<Self, D2::Error> {
                deserialize_user_content(d).map(Self)
            }
        }

        struct PiRsField(Option<Box<str>>);
        impl<'de> Deserialize<'de> for PiRsField {
            fn deserialize<D2: serde::Deserializer<'de>>(d: D2) -> Result<Self, D2::Error> {
                struct PiRsVisitor;
                impl<'de> serde::de::Visitor<'de> for PiRsVisitor {
                    type Value = PiRsField;
                    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                        f.write_str("any JSON value")
                    }
                    fn visit_map<A: serde::de::MapAccess<'de>>(
                        self,
                        mut map: A,
                    ) -> Result<Self::Value, A::Error> {
                        let mut display_text: Option<Box<str>> = None;
                        while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                            if key.as_ref() == "displayText" {
                                if let Ok(value) = map.next_value::<Option<String>>() {
                                    display_text = value.map(String::into_boxed_str);
                                }
                            } else {
                                let _ = map.next_value::<serde::de::IgnoredAny>()?;
                            }
                        }
                        Ok(PiRsField(display_text))
                    }
                    fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<Self::Value, E> {
                        Ok(PiRsField(None))
                    }
                    fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<Self::Value, E> {
                        Ok(PiRsField(None))
                    }
                    fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<Self::Value, E> {
                        Ok(PiRsField(None))
                    }
                    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<Self::Value, E> {
                        Ok(PiRsField(None))
                    }
                    fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<Self::Value, E> {
                        Ok(PiRsField(None))
                    }
                    fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
                        Ok(PiRsField(None))
                    }
                    fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
                        Ok(PiRsField(None))
                    }
                    fn visit_seq<A: serde::de::SeqAccess<'de>>(
                        self,
                        mut seq: A,
                    ) -> Result<Self::Value, A::Error> {
                        while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                        Ok(PiRsField(None))
                    }
                }
                d.deserialize_any(PiRsVisitor)
            }
        }

        struct UserMessageVisitor;
        impl<'de> serde::de::Visitor<'de> for UserMessageVisitor {
            type Value = UserMessage;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a user message object")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut content: Option<Vec<ContentBlock>> = None;
                let mut timestamp_ms: Option<i64> = None;
                let mut display_text: Option<Box<str>> = None;

                while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                    match key.as_ref() {
                        "content" => {
                            if content.is_some() {
                                return Err(serde::de::Error::duplicate_field("content"));
                            }
                            content = Some(map.next_value::<UserContentField>()?.0);
                        }
                        "timestamp" => {
                            if timestamp_ms.is_some() {
                                return Err(serde::de::Error::duplicate_field("timestamp"));
                            }
                            timestamp_ms = Some(map.next_value()?);
                        }
                        "displayText" => {
                            display_text = map
                                .next_value::<Option<String>>()?
                                .map(String::into_boxed_str);
                        }
                        "piRs" => {
                            if let Some(found) = map.next_value::<PiRsField>()?.0 {
                                display_text = Some(found);
                            }
                        }
                        _ => {
                            let _ = map.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }

                Ok(UserMessage {
                    content: content.ok_or_else(|| serde::de::Error::missing_field("content"))?,
                    timestamp_ms: timestamp_ms.unwrap_or(0),
                    display_text,
                })
            }
        }

        deserializer.deserialize_map(UserMessageVisitor)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub enum CustomMessageContent {
    Text(String),
    Blocks(Vec<ContentBlock>),
}

impl<'de> Deserialize<'de> for CustomMessageContent {
    /// Streams strings and block arrays directly. An untagged derive would buffer the
    /// input first, and buffered content cannot carry the raw blocks `ContentBlock` reads.
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = CustomMessageContent;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a string or an array of content blocks")
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                Ok(CustomMessageContent::Text(value.to_string()))
            }

            fn visit_string<E: serde::de::Error>(self, value: String) -> Result<Self::Value, E> {
                Ok(CustomMessageContent::Text(value))
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                let mut blocks = Vec::new();
                while let Some(block) = seq.next_element()? {
                    blocks.push(block);
                }
                Ok(CustomMessageContent::Blocks(blocks))
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

impl Default for CustomMessageContent {
    fn default() -> Self {
        Self::Blocks(Vec::new())
    }
}

impl CustomMessageContent {
    pub fn into_blocks(self) -> Vec<ContentBlock> {
        match self {
            Self::Text(text) => vec![ContentBlock::Text(TextContent::new(text))],
            Self::Blocks(blocks) => blocks,
        }
    }

    pub fn to_blocks(&self) -> Vec<ContentBlock> {
        match self {
            Self::Text(text) => vec![ContentBlock::Text(TextContent::new(text.clone()))],
            Self::Blocks(blocks) => blocks.clone(),
        }
    }
}

/// Extension-supplied custom message fields before the host assigns time.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CustomMessageInput {
    pub custom_type: String,
    #[serde(default)]
    pub content: CustomMessageContent,
    #[serde(default)]
    pub display: bool,
    pub details: Option<Arc<RawValue>>,
}

impl PartialEq for CustomMessageInput {
    fn eq(&self, other: &Self) -> bool {
        self.custom_type == other.custom_type
            && self.content == other.content
            && self.display == other.display
            && option_document_eq(&self.details, &other.details)
    }
}

impl CustomMessageInput {
    pub fn into_message(self, timestamp_ms: i64) -> CustomMessage {
        CustomMessage {
            custom_type: self.custom_type,
            content: self.content,
            display: self.display,
            details: self.details,
            timestamp_ms,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CustomMessage {
    pub custom_type: String,
    #[serde(default)]
    pub content: CustomMessageContent,
    #[serde(default)]
    pub display: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<Arc<RawValue>>,
    #[serde(rename = "timestamp")]
    pub timestamp_ms: i64,
}

impl PartialEq for CustomMessage {
    fn eq(&self, other: &Self) -> bool {
        self.custom_type == other.custom_type
            && self.content == other.content
            && self.display == other.display
            && option_document_eq(&self.details, &other.details)
            && self.timestamp_ms == other.timestamp_ms
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AssistantMessage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttft_ms: Option<u64>,
    /// Requested Pi level, independent of the provider-specific mapped level.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_level: Option<crate::ThinkingLevel>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_thinking_level: Option<String>,
    pub content: Vec<ContentBlock>,
    pub api: String,
    pub provider: ProviderId,
    pub model: ModelId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response_model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub diagnostics: Option<Vec<Arc<RawValue>>>,
    pub usage: Usage,
    pub stop_reason: StopReason,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deferred: Option<Box<DeferredHandle>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub raw_stop_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end_turn: Option<bool>,
    #[serde(rename = "timestamp")]
    pub timestamp_ms: i64,
}

impl PartialEq for AssistantMessage {
    fn eq(&self, other: &Self) -> bool {
        self.duration_ms == other.duration_ms
            && self.ttft_ms == other.ttft_ms
            && self.thinking_level == other.thinking_level
            && self.provider_thinking_level == other.provider_thinking_level
            && self.content == other.content
            && self.api == other.api
            && self.provider == other.provider
            && self.model == other.model
            && self.response_model == other.response_model
            && self.response_id == other.response_id
            && option_document_vec_eq(&self.diagnostics, &other.diagnostics)
            && self.usage == other.usage
            && self.stop_reason == other.stop_reason
            && self.error_message == other.error_message
            && self.deferred == other.deferred
            && self.raw_stop_reason == other.raw_stop_reason
            && self.end_turn == other.end_turn
            && self.timestamp_ms == other.timestamp_ms
    }
}

impl AssistantMessage {
    pub fn tool_calls(&self) -> Vec<ToolCall> {
        self.content
            .iter()
            .filter_map(|block| match block {
                ContentBlock::ToolCall(call) => Some((**call).clone()),
                _ => None,
            })
            .collect()
    }

    /// Populates normalized semantic [`TextPhase`] values on assistant text
    /// blocks that do not already carry an explicit phase.
    ///
    /// - Explicit provider phase embedded in `text_signature` (e.g. OpenAI
    ///   Responses API `{"v":1,"id":"...","phase":"commentary"|"final_answer"}`)
    ///   takes precedence.
    /// - Remaining text blocks in messages containing tool calls or ending with
    ///   [`StopReason::ToolUse`] are marked [`TextPhase::Commentary`].
    /// - Remaining text blocks in normally completed messages without tool
    ///   calls ([`StopReason::Stop`] / [`StopReason::Length`]) are marked
    ///   [`TextPhase::FinalAnswer`].
    ///
    /// Returns `true` if any text block's `phase` was updated.
    pub fn normalize_text_phases(&mut self) -> bool {
        let has_tool_call = self
            .content
            .iter()
            .any(|block| matches!(block, ContentBlock::ToolCall(_)));
        let fallback_phase = if has_tool_call || self.stop_reason == StopReason::ToolUse {
            Some(TextPhase::Commentary)
        } else if matches!(self.stop_reason, StopReason::Stop | StopReason::Length) {
            Some(TextPhase::FinalAnswer)
        } else {
            None
        };

        let mut changed = false;
        for block in &mut self.content {
            let ContentBlock::Text(text) = block else {
                continue;
            };
            if text.phase.is_some() {
                continue;
            }
            let resolved = text
                .text_signature
                .as_deref()
                .and_then(TextPhase::from_text_signature)
                .or(fallback_phase);
            if resolved.is_some() {
                text.phase = resolved;
                changed = true;
            }
        }
        changed
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeferredHandle {
    pub provider: ProviderId,
    pub model_id: ModelId,
    pub api: String,
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub poll_after_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Arc<RawValue>>,
}

impl PartialEq for DeferredHandle {
    fn eq(&self, other: &Self) -> bool {
        self.provider == other.provider
            && self.model_id == other.model_id
            && self.api == other.api
            && self.id == other.id
            && self.expires_at == other.expires_at
            && self.poll_after_ms == other.poll_after_ms
            && option_document_eq(&self.data, &other.data)
    }
}

impl Eq for DeferredHandle {}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolResultMessage {
    /// Execution time, absent when the tool was rejected before execution.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    pub tool_call_id: ToolCallId,
    pub tool_name: String,
    pub content: Vec<ContentBlock>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub details: Option<Arc<RawValue>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<Box<Usage>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub added_tool_names: Option<Vec<String>>,
    pub is_error: bool,
    #[serde(rename = "timestamp")]
    pub timestamp_ms: i64,
}

impl PartialEq for ToolResultMessage {
    fn eq(&self, other: &Self) -> bool {
        self.duration_ms == other.duration_ms
            && self.tool_call_id == other.tool_call_id
            && self.tool_name == other.tool_name
            && self.content == other.content
            && option_document_eq(&self.details, &other.details)
            && self.usage == other.usage
            && self.added_tool_names == other.added_tool_names
            && self.is_error == other.is_error
            && self.timestamp_ms == other.timestamp_ms
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum ContentBlock {
    Text(TextContent),
    Thinking(ThinkingContent),
    Image(ImageContent),
    ToolCall(Box<ToolCall>),
}

impl ContentBlock {
    pub fn tool_call(call: ToolCall) -> Self {
        Self::ToolCall(Box::new(call))
    }
}

impl<'de> Deserialize<'de> for ContentBlock {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut ignored = false;
        serde::de::DeserializeSeed::deserialize(ContentBlockSeed(&mut ignored), deserializer)
    }
}

struct WireKeyStr<'de>(std::borrow::Cow<'de, str>);

impl<'de> Deserialize<'de> for WireKeyStr<'de> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct KeyVisitor;
        impl<'de> serde::de::Visitor<'de> for KeyVisitor {
            type Value = WireKeyStr<'de>;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON object key")
            }
            fn visit_borrowed_str<E: serde::de::Error>(
                self,
                value: &'de str,
            ) -> Result<Self::Value, E> {
                Ok(WireKeyStr(std::borrow::Cow::Borrowed(value)))
            }
            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                Ok(WireKeyStr(std::borrow::Cow::Owned(value.to_owned())))
            }
            fn visit_string<E: serde::de::Error>(self, value: String) -> Result<Self::Value, E> {
                Ok(WireKeyStr(std::borrow::Cow::Owned(value)))
            }
        }
        deserializer.deserialize_str(KeyVisitor)
    }
}

struct ContentBlockSeed<'a>(&'a mut bool);

impl<'de> serde::de::DeserializeSeed<'de> for ContentBlockSeed<'_> {
    type Value = ContentBlock;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        #[derive(Clone, Copy, PartialEq, Eq)]
        enum BlockKind {
            Text,
            Thinking,
            Image,
            ToolCall,
        }

        struct ContentBlockVisitor<'a>(&'a mut bool);

        impl<'de> serde::de::Visitor<'de> for ContentBlockVisitor<'_> {
            type Value = ContentBlock;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a content block object")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut kind: Option<BlockKind> = None;
                let mut text: Option<String> = None;
                let mut text_signature: Option<Option<String>> = None;
                let mut phase: Option<Option<TextPhase>> = None;
                let mut thinking: Option<String> = None;
                let mut thinking_signature: Option<Option<String>> = None;
                let mut redacted: Option<Option<bool>> = None;
                let mut data: Option<String> = None;
                let mut mime_type: Option<String> = None;
                let mut id: Option<ToolCallId> = None;
                let mut name: Option<String> = None;
                let mut arguments: Option<Arc<RawValue>> = None;
                let mut thought_signature: Option<Option<String>> = None;
                let mut namespace: Option<Option<String>> = None;

                while let Some(key) = map.next_key::<WireKeyStr<'de>>()? {
                    match key.0.as_ref() {
                        "type" => {
                            if kind.is_some() {
                                return Err(serde::de::Error::duplicate_field("type"));
                            }
                            let tag = map.next_value::<WireKeyStr<'de>>()?;
                            kind = Some(match tag.0.as_ref() {
                                "text" => BlockKind::Text,
                                "thinking" => BlockKind::Thinking,
                                "image" => BlockKind::Image,
                                "toolCall" => BlockKind::ToolCall,
                                _ => {
                                    return Err(serde::de::Error::custom(
                                        "unsupported content block type",
                                    ));
                                }
                            });
                        }
                        "text" if matches!(kind, None | Some(BlockKind::Text)) => {
                            if text.is_some() {
                                return Err(serde::de::Error::duplicate_field("text"));
                            }
                            text = Some(map.next_value()?);
                        }
                        "textSignature" if matches!(kind, None | Some(BlockKind::Text)) => {
                            if text_signature.is_some() {
                                return Err(serde::de::Error::duplicate_field("textSignature"));
                            }
                            text_signature = Some(map.next_value()?);
                        }
                        "phase" if matches!(kind, None | Some(BlockKind::Text)) => {
                            if phase.is_some() {
                                return Err(serde::de::Error::duplicate_field("phase"));
                            }
                            phase = Some(map.next_value()?);
                        }
                        "thinking" if matches!(kind, None | Some(BlockKind::Thinking)) => {
                            if thinking.is_some() {
                                return Err(serde::de::Error::duplicate_field("thinking"));
                            }
                            thinking = Some(map.next_value()?);
                        }
                        "thinkingSignature" if matches!(kind, None | Some(BlockKind::Thinking)) => {
                            if thinking_signature.is_some() {
                                return Err(serde::de::Error::duplicate_field("thinkingSignature"));
                            }
                            thinking_signature = Some(map.next_value()?);
                        }
                        "redacted" if matches!(kind, None | Some(BlockKind::Thinking)) => {
                            if redacted.is_some() {
                                return Err(serde::de::Error::duplicate_field("redacted"));
                            }
                            redacted = Some(map.next_value()?);
                        }
                        "data" if matches!(kind, None | Some(BlockKind::Image)) => {
                            if data.is_some() {
                                return Err(serde::de::Error::duplicate_field("data"));
                            }
                            data = Some(map.next_value()?);
                        }
                        "mimeType" if matches!(kind, None | Some(BlockKind::Image)) => {
                            if mime_type.is_some() {
                                return Err(serde::de::Error::duplicate_field("mimeType"));
                            }
                            mime_type = Some(map.next_value()?);
                        }
                        "id" if matches!(kind, None | Some(BlockKind::ToolCall)) => {
                            if id.is_some() {
                                return Err(serde::de::Error::duplicate_field("id"));
                            }
                            id = Some(map.next_value()?);
                        }
                        "name" if matches!(kind, None | Some(BlockKind::ToolCall)) => {
                            if name.is_some() {
                                return Err(serde::de::Error::duplicate_field("name"));
                            }
                            name = Some(map.next_value()?);
                        }
                        "arguments" if matches!(kind, None | Some(BlockKind::ToolCall)) => {
                            if arguments.is_some() {
                                return Err(serde::de::Error::duplicate_field("arguments"));
                            }
                            arguments = Some(map.next_value()?);
                        }
                        "thoughtSignature" if matches!(kind, None | Some(BlockKind::ToolCall)) => {
                            if thought_signature.is_some() {
                                return Err(serde::de::Error::duplicate_field("thoughtSignature"));
                            }
                            thought_signature = Some(map.next_value()?);
                        }
                        "namespace" if matches!(kind, None | Some(BlockKind::ToolCall)) => {
                            if namespace.is_some() {
                                return Err(serde::de::Error::duplicate_field("namespace"));
                            }
                            namespace = Some(map.next_value()?);
                        }
                        _ => {
                            *self.0 = true;
                            let _ = map.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }

                match kind.ok_or_else(|| serde::de::Error::missing_field("type"))? {
                    BlockKind::Text => Ok(ContentBlock::Text(TextContent {
                        text: text.ok_or_else(|| serde::de::Error::missing_field("text"))?,
                        text_signature: text_signature.flatten(),
                        phase: phase.flatten(),
                    })),
                    BlockKind::Thinking => Ok(ContentBlock::Thinking(ThinkingContent {
                        thinking: thinking
                            .ok_or_else(|| serde::de::Error::missing_field("thinking"))?,
                        thinking_signature: thinking_signature.flatten(),
                        redacted: redacted.flatten(),
                    })),
                    BlockKind::Image => Ok(ContentBlock::Image(ImageContent {
                        data: data.ok_or_else(|| serde::de::Error::missing_field("data"))?,
                        mime_type: mime_type
                            .ok_or_else(|| serde::de::Error::missing_field("mimeType"))?,
                    })),
                    BlockKind::ToolCall => Ok(ContentBlock::ToolCall(Box::new(ToolCall {
                        id: id.ok_or_else(|| serde::de::Error::missing_field("id"))?,
                        name: name.ok_or_else(|| serde::de::Error::missing_field("name"))?,
                        arguments: arguments
                            .ok_or_else(|| serde::de::Error::missing_field("arguments"))?,
                        thought_signature: thought_signature.flatten(),
                        namespace: namespace.flatten(),
                    }))),
                }
            }
        }

        deserializer.deserialize_map(ContentBlockVisitor(self.0))
    }
}

pub(crate) struct StandardWireDecoded {
    pub(crate) message: Message,
    pub(crate) unknown_fields: Option<Box<UnknownWireFields>>,
    pub(crate) user_string_content: bool,
    pub(crate) js_integer_zero_cost: bool,
    content_has_unknown_keys: bool,
}

struct ContentBlocksTrackSeed<'a>(&'a mut bool);

impl<'de> serde::de::DeserializeSeed<'de> for ContentBlocksTrackSeed<'_> {
    type Value = Vec<ContentBlock>;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        struct SeqVisitor<'a>(&'a mut bool);
        impl<'de> serde::de::Visitor<'de> for SeqVisitor<'_> {
            type Value = Vec<ContentBlock>;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an array of content blocks")
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                let mut blocks = Vec::with_capacity(seq.size_hint().unwrap_or(1));
                while let Some(block) = seq.next_element_seed(ContentBlockSeed(self.0))? {
                    blocks.push(block);
                }
                Ok(blocks)
            }
        }
        deserializer.deserialize_seq(SeqVisitor(self.0))
    }
}

struct UserContentTrackSeed<'a> {
    user_string_content: &'a mut bool,
    content_has_unknown_keys: &'a mut bool,
}

impl<'de> serde::de::DeserializeSeed<'de> for UserContentTrackSeed<'_> {
    type Value = Vec<ContentBlock>;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        struct Visitor<'a> {
            user_string_content: &'a mut bool,
            content_has_unknown_keys: &'a mut bool,
        }
        impl<'de> serde::de::Visitor<'de> for Visitor<'_> {
            type Value = Vec<ContentBlock>;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("message text or content blocks")
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
                *self.user_string_content = true;
                Ok(vec![ContentBlock::Text(TextContent::new(v))])
            }
            fn visit_string<E: serde::de::Error>(self, v: String) -> Result<Self::Value, E> {
                *self.user_string_content = true;
                Ok(vec![ContentBlock::Text(TextContent::new(v))])
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                let mut values = Vec::with_capacity(seq.size_hint().unwrap_or(1));
                while let Some(value) =
                    seq.next_element_seed(ContentBlockSeed(self.content_has_unknown_keys))?
                {
                    values.push(value);
                }
                Ok(values)
            }
        }
        deserializer.deserialize_any(Visitor {
            user_string_content: self.user_string_content,
            content_has_unknown_keys: self.content_has_unknown_keys,
        })
    }
}

fn parse_pi_rs_wire(raw: &RawValue) -> (Option<Box<str>>, bool) {
    struct PiRsWireVisitor;
    impl<'de> serde::de::Visitor<'de> for PiRsWireVisitor {
        type Value = (Option<Box<str>>, bool);
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a piRs JSON object")
        }
        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> Result<Self::Value, A::Error> {
            let mut display_text: Option<Box<str>> = None;
            let mut has_extra = false;
            while let Some(key) = map.next_key::<WireKeyStr<'de>>()? {
                if key.0.as_ref() == "displayText" {
                    if let Ok(value) = map.next_value::<Option<String>>() {
                        display_text = value.map(String::into_boxed_str);
                    }
                } else {
                    has_extra = true;
                    let _ = map.next_value::<serde::de::IgnoredAny>()?;
                }
            }
            Ok((display_text, has_extra))
        }
    }
    let mut de = serde_json::Deserializer::from_str(raw.get());
    de.disable_recursion_limit();
    match serde::de::Deserializer::deserialize_map(&mut de, PiRsWireVisitor) {
        Ok(result) if de.end().is_ok() => result,
        _ => (None, true),
    }
}

struct CostF64TrackSeed<'a>(&'a mut bool);

impl<'de> serde::de::DeserializeSeed<'de> for CostF64TrackSeed<'_> {
    type Value = f64;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        struct NumVisitor<'a>(&'a mut bool);
        impl<'de> serde::de::Visitor<'de> for NumVisitor<'_> {
            type Value = f64;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a cost number")
            }
            fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Self::Value, E> {
                Ok(v as f64)
            }
            fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
                Ok(v as f64)
            }
            fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<Self::Value, E> {
                if v == 0.0 {
                    *self.0 = true;
                }
                Ok(v)
            }
        }
        deserializer.deserialize_any(NumVisitor(self.0))
    }
}

struct UsageCostTrackSeed<'a>(&'a mut bool);

impl<'de> serde::de::DeserializeSeed<'de> for UsageCostTrackSeed<'_> {
    type Value = UsageCost;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        struct Visitor<'a>(&'a mut bool);
        impl<'de> serde::de::Visitor<'de> for Visitor<'_> {
            type Value = UsageCost;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a UsageCost object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut total_from_provider: Option<Option<bool>> = None;
                let mut input: Option<f64> = None;
                let mut output: Option<f64> = None;
                let mut cache_read: Option<f64> = None;
                let mut cache_write: Option<f64> = None;
                let mut total: Option<f64> = None;
                while let Some(key) = map.next_key::<WireKeyStr<'de>>()? {
                    match key.0.as_ref() {
                        "totalFromProvider" => {
                            if total_from_provider.is_some() {
                                return Err(serde::de::Error::duplicate_field("totalFromProvider"));
                            }
                            total_from_provider = Some(map.next_value()?);
                        }
                        "input" => {
                            if input.is_some() {
                                return Err(serde::de::Error::duplicate_field("input"));
                            }
                            input = Some(map.next_value_seed(CostF64TrackSeed(self.0))?);
                        }
                        "output" => {
                            if output.is_some() {
                                return Err(serde::de::Error::duplicate_field("output"));
                            }
                            output = Some(map.next_value_seed(CostF64TrackSeed(self.0))?);
                        }
                        "cacheRead" => {
                            if cache_read.is_some() {
                                return Err(serde::de::Error::duplicate_field("cacheRead"));
                            }
                            cache_read = Some(map.next_value_seed(CostF64TrackSeed(self.0))?);
                        }
                        "cacheWrite" => {
                            if cache_write.is_some() {
                                return Err(serde::de::Error::duplicate_field("cacheWrite"));
                            }
                            cache_write = Some(map.next_value_seed(CostF64TrackSeed(self.0))?);
                        }
                        "total" => {
                            if total.is_some() {
                                return Err(serde::de::Error::duplicate_field("total"));
                            }
                            total = Some(map.next_value_seed(CostF64TrackSeed(self.0))?);
                        }
                        _ => {
                            let _ = map.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(UsageCost {
                    total_from_provider: total_from_provider.flatten(),
                    input: input.ok_or_else(|| serde::de::Error::missing_field("input"))?,
                    output: output.ok_or_else(|| serde::de::Error::missing_field("output"))?,
                    cache_read: cache_read
                        .ok_or_else(|| serde::de::Error::missing_field("cacheRead"))?,
                    cache_write: cache_write
                        .ok_or_else(|| serde::de::Error::missing_field("cacheWrite"))?,
                    total: total.ok_or_else(|| serde::de::Error::missing_field("total"))?,
                })
            }
        }
        deserializer.deserialize_map(Visitor(self.0))
    }
}

struct UsageTrackSeed<'a>(&'a mut bool);

impl<'de> serde::de::DeserializeSeed<'de> for UsageTrackSeed<'_> {
    type Value = Usage;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        struct Visitor<'a>(&'a mut bool);
        impl<'de> serde::de::Visitor<'de> for Visitor<'_> {
            type Value = Usage;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a Usage object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut input: Option<u64> = None;
                let mut output: Option<u64> = None;
                let mut cache_read: Option<u64> = None;
                let mut cache_write: Option<u64> = None;
                let mut cache_write_1h: Option<Option<u64>> = None;
                let mut reasoning: Option<Option<u64>> = None;
                let mut image_output: Option<Option<u64>> = None;
                let mut total_tokens: Option<u64> = None;
                let mut cost: Option<UsageCost> = None;
                while let Some(key) = map.next_key::<WireKeyStr<'de>>()? {
                    match key.0.as_ref() {
                        "input" => {
                            if input.is_some() {
                                return Err(serde::de::Error::duplicate_field("input"));
                            }
                            input = Some(map.next_value()?);
                        }
                        "output" => {
                            if output.is_some() {
                                return Err(serde::de::Error::duplicate_field("output"));
                            }
                            output = Some(map.next_value()?);
                        }
                        "cacheRead" => {
                            if cache_read.is_some() {
                                return Err(serde::de::Error::duplicate_field("cacheRead"));
                            }
                            cache_read = Some(map.next_value()?);
                        }
                        "cacheWrite" => {
                            if cache_write.is_some() {
                                return Err(serde::de::Error::duplicate_field("cacheWrite"));
                            }
                            cache_write = Some(map.next_value()?);
                        }
                        "cacheWrite1h" => {
                            if cache_write_1h.is_some() {
                                return Err(serde::de::Error::duplicate_field("cacheWrite1h"));
                            }
                            cache_write_1h = Some(map.next_value()?);
                        }
                        "reasoning" => {
                            if reasoning.is_some() {
                                return Err(serde::de::Error::duplicate_field("reasoning"));
                            }
                            reasoning = Some(map.next_value()?);
                        }
                        "imageOutput" => {
                            if image_output.is_some() {
                                return Err(serde::de::Error::duplicate_field("imageOutput"));
                            }
                            image_output = Some(map.next_value()?);
                        }
                        "totalTokens" => {
                            if total_tokens.is_some() {
                                return Err(serde::de::Error::duplicate_field("totalTokens"));
                            }
                            total_tokens = Some(map.next_value()?);
                        }
                        "cost" => {
                            if cost.is_some() {
                                return Err(serde::de::Error::duplicate_field("cost"));
                            }
                            cost = Some(map.next_value_seed(UsageCostTrackSeed(self.0))?);
                        }
                        _ => {
                            let _ = map.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(Usage {
                    input: input.ok_or_else(|| serde::de::Error::missing_field("input"))?,
                    output: output.ok_or_else(|| serde::de::Error::missing_field("output"))?,
                    cache_read: cache_read
                        .ok_or_else(|| serde::de::Error::missing_field("cacheRead"))?,
                    cache_write: cache_write
                        .ok_or_else(|| serde::de::Error::missing_field("cacheWrite"))?,
                    cache_write_1h: cache_write_1h.flatten(),
                    reasoning: reasoning.flatten(),
                    image_output: image_output.flatten(),
                    total_tokens: total_tokens
                        .ok_or_else(|| serde::de::Error::missing_field("totalTokens"))?,
                    cost: cost.unwrap_or_default(),
                })
            }
        }
        deserializer.deserialize_map(Visitor(self.0))
    }
}

struct OrderedSectionsField(Vec<(String, Option<String>)>);

impl<'de> Deserialize<'de> for OrderedSectionsField {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        crate::serde_support::ordered_sections::deserialize(deserializer).map(Self)
    }
}

struct StandardUserWireVisitor;

impl<'de> serde::de::Visitor<'de> for StandardUserWireVisitor {
    type Value = StandardWireDecoded;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a user message object")
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut content: Option<Vec<ContentBlock>> = None;
        let mut timestamp_ms: Option<i64> = None;
        let mut display_text: Option<Box<str>> = None;
        let mut unknown_fields: Option<Box<UnknownWireFields>> = None;
        let mut user_string_content = false;
        let mut content_has_unknown_keys = false;

        while let Some(key) = map.next_key::<WireKeyStr<'de>>()? {
            match key.0.as_ref() {
                "role" => {
                    let _ = map.next_value::<serde::de::IgnoredAny>()?;
                }
                "content" => {
                    if content.is_some() {
                        return Err(serde::de::Error::duplicate_field("content"));
                    }
                    content = Some(map.next_value_seed(UserContentTrackSeed {
                        user_string_content: &mut user_string_content,
                        content_has_unknown_keys: &mut content_has_unknown_keys,
                    })?);
                }
                "timestamp" => {
                    if timestamp_ms.is_some() {
                        return Err(serde::de::Error::duplicate_field("timestamp"));
                    }
                    timestamp_ms = Some(map.next_value()?);
                }
                "displayText" => {
                    display_text = map
                        .next_value::<Option<String>>()?
                        .map(String::into_boxed_str);
                }
                "piRs" => {
                    let raw_pi_rs: &'de RawValue = map.next_value()?;
                    let (found_display, has_extra) = parse_pi_rs_wire(raw_pi_rs);
                    if let Some(found) = found_display {
                        display_text = Some(found);
                    }
                    if has_extra {
                        unknown_fields
                            .get_or_insert_with(|| Box::new(UnknownWireFields::new()))
                            .insert("piRs".into(), raw_pi_rs.to_owned());
                    }
                }
                _ => {
                    let value: &'de RawValue = map.next_value()?;
                    unknown_fields
                        .get_or_insert_with(|| Box::new(UnknownWireFields::new()))
                        .insert(key.0.into_owned().into_boxed_str(), value.to_owned());
                }
            }
        }

        Ok(StandardWireDecoded {
            message: Message::user(UserMessage {
                content: content.ok_or_else(|| serde::de::Error::missing_field("content"))?,
                timestamp_ms: timestamp_ms.unwrap_or(0),
                display_text,
            }),
            unknown_fields,
            user_string_content,
            js_integer_zero_cost: false,
            content_has_unknown_keys,
        })
    }
}

struct StandardAssistantWireVisitor;

impl<'de> serde::de::Visitor<'de> for StandardAssistantWireVisitor {
    type Value = StandardWireDecoded;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("an assistant message object")
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut duration_ms: Option<Option<u64>> = None;
        let mut ttft_ms: Option<Option<u64>> = None;
        let mut thinking_level: Option<Option<crate::ThinkingLevel>> = None;
        let mut provider_thinking_level: Option<Option<String>> = None;
        let mut content: Option<Vec<ContentBlock>> = None;
        let mut api: Option<String> = None;
        let mut provider: Option<ProviderId> = None;
        let mut model: Option<ModelId> = None;
        let mut response_model: Option<Option<String>> = None;
        let mut response_id: Option<Option<String>> = None;
        let mut diagnostics: Option<Option<Vec<Arc<RawValue>>>> = None;
        let mut usage: Option<Usage> = None;
        let mut stop_reason: Option<StopReason> = None;
        let mut error_message: Option<Option<String>> = None;
        let mut deferred: Option<Option<Box<DeferredHandle>>> = None;
        let mut raw_stop_reason: Option<Option<String>> = None;
        let mut end_turn: Option<Option<bool>> = None;
        let mut timestamp_ms: Option<i64> = None;
        let mut unknown_fields: Option<Box<UnknownWireFields>> = None;
        let mut content_has_unknown_keys = false;
        let mut saw_float_zero_cost = false;

        while let Some(key) = map.next_key::<WireKeyStr<'de>>()? {
            match key.0.as_ref() {
                "role" => {
                    let _ = map.next_value::<serde::de::IgnoredAny>()?;
                }
                "durationMs" => {
                    if duration_ms.is_some() {
                        return Err(serde::de::Error::duplicate_field("durationMs"));
                    }
                    duration_ms = Some(map.next_value()?);
                }
                "ttftMs" => {
                    if ttft_ms.is_some() {
                        return Err(serde::de::Error::duplicate_field("ttftMs"));
                    }
                    ttft_ms = Some(map.next_value()?);
                }
                "thinkingLevel" => {
                    if thinking_level.is_some() {
                        return Err(serde::de::Error::duplicate_field("thinkingLevel"));
                    }
                    thinking_level = Some(map.next_value()?);
                }
                "providerThinkingLevel" => {
                    if provider_thinking_level.is_some() {
                        return Err(serde::de::Error::duplicate_field("providerThinkingLevel"));
                    }
                    provider_thinking_level = Some(map.next_value()?);
                }
                "content" => {
                    if content.is_some() {
                        return Err(serde::de::Error::duplicate_field("content"));
                    }
                    content = Some(
                        map.next_value_seed(ContentBlocksTrackSeed(&mut content_has_unknown_keys))?,
                    );
                }
                "api" => {
                    if api.is_some() {
                        return Err(serde::de::Error::duplicate_field("api"));
                    }
                    api = Some(map.next_value()?);
                }
                "provider" => {
                    if provider.is_some() {
                        return Err(serde::de::Error::duplicate_field("provider"));
                    }
                    provider = Some(map.next_value()?);
                }
                "model" => {
                    if model.is_some() {
                        return Err(serde::de::Error::duplicate_field("model"));
                    }
                    model = Some(map.next_value()?);
                }
                "responseModel" => {
                    if response_model.is_some() {
                        return Err(serde::de::Error::duplicate_field("responseModel"));
                    }
                    response_model = Some(map.next_value()?);
                }
                "responseId" => {
                    if response_id.is_some() {
                        return Err(serde::de::Error::duplicate_field("responseId"));
                    }
                    response_id = Some(map.next_value()?);
                }
                "diagnostics" => {
                    if diagnostics.is_some() {
                        return Err(serde::de::Error::duplicate_field("diagnostics"));
                    }
                    diagnostics = Some(map.next_value()?);
                }
                "usage" => {
                    if usage.is_some() {
                        return Err(serde::de::Error::duplicate_field("usage"));
                    }
                    usage = Some(map.next_value_seed(UsageTrackSeed(&mut saw_float_zero_cost))?);
                }
                "stopReason" => {
                    if stop_reason.is_some() {
                        return Err(serde::de::Error::duplicate_field("stopReason"));
                    }
                    stop_reason = Some(map.next_value()?);
                }
                "errorMessage" => {
                    if error_message.is_some() {
                        return Err(serde::de::Error::duplicate_field("errorMessage"));
                    }
                    error_message = Some(map.next_value()?);
                }
                "deferred" => {
                    if deferred.is_some() {
                        return Err(serde::de::Error::duplicate_field("deferred"));
                    }
                    deferred = Some(map.next_value()?);
                }
                "rawStopReason" => {
                    if raw_stop_reason.is_some() {
                        return Err(serde::de::Error::duplicate_field("rawStopReason"));
                    }
                    raw_stop_reason = Some(map.next_value()?);
                }
                "endTurn" => {
                    if end_turn.is_some() {
                        return Err(serde::de::Error::duplicate_field("endTurn"));
                    }
                    end_turn = Some(map.next_value()?);
                }
                "timestamp" => {
                    if timestamp_ms.is_some() {
                        return Err(serde::de::Error::duplicate_field("timestamp"));
                    }
                    timestamp_ms = Some(map.next_value()?);
                }
                _ => {
                    let value: &'de RawValue = map.next_value()?;
                    unknown_fields
                        .get_or_insert_with(|| Box::new(UnknownWireFields::new()))
                        .insert(key.0.into_owned().into_boxed_str(), value.to_owned());
                }
            }
        }

        let has_usage = usage.is_some();
        Ok(StandardWireDecoded {
            message: Message::assistant(AssistantMessage {
                duration_ms: duration_ms.flatten(),
                ttft_ms: ttft_ms.flatten(),
                thinking_level: thinking_level.flatten(),
                provider_thinking_level: provider_thinking_level.flatten(),
                content: content.ok_or_else(|| serde::de::Error::missing_field("content"))?,
                api: api.ok_or_else(|| serde::de::Error::missing_field("api"))?,
                provider: provider.ok_or_else(|| serde::de::Error::missing_field("provider"))?,
                model: model.ok_or_else(|| serde::de::Error::missing_field("model"))?,
                response_model: response_model.flatten(),
                response_id: response_id.flatten(),
                diagnostics: diagnostics.flatten(),
                usage: usage.ok_or_else(|| serde::de::Error::missing_field("usage"))?,
                stop_reason: stop_reason
                    .ok_or_else(|| serde::de::Error::missing_field("stopReason"))?,
                error_message: error_message.flatten(),
                deferred: deferred.flatten(),
                raw_stop_reason: raw_stop_reason.flatten(),
                end_turn: end_turn.flatten(),
                timestamp_ms: timestamp_ms
                    .ok_or_else(|| serde::de::Error::missing_field("timestamp"))?,
            }),
            unknown_fields,
            user_string_content: false,
            js_integer_zero_cost: has_usage && !saw_float_zero_cost,
            content_has_unknown_keys,
        })
    }
}

struct StandardToolResultWireVisitor;

impl<'de> serde::de::Visitor<'de> for StandardToolResultWireVisitor {
    type Value = StandardWireDecoded;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a toolResult message object")
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut duration_ms: Option<Option<u64>> = None;
        let mut tool_call_id: Option<ToolCallId> = None;
        let mut tool_name: Option<String> = None;
        let mut content: Option<Vec<ContentBlock>> = None;
        let mut details: Option<Option<Arc<RawValue>>> = None;
        let mut usage: Option<Option<Box<Usage>>> = None;
        let mut added_tool_names: Option<Option<Vec<String>>> = None;
        let mut is_error: Option<bool> = None;
        let mut timestamp_ms: Option<i64> = None;
        let mut unknown_fields: Option<Box<UnknownWireFields>> = None;
        let mut content_has_unknown_keys = false;

        while let Some(key) = map.next_key::<WireKeyStr<'de>>()? {
            match key.0.as_ref() {
                "role" => {
                    let _ = map.next_value::<serde::de::IgnoredAny>()?;
                }
                "durationMs" => {
                    if duration_ms.is_some() {
                        return Err(serde::de::Error::duplicate_field("durationMs"));
                    }
                    duration_ms = Some(map.next_value()?);
                }
                "toolCallId" => {
                    if tool_call_id.is_some() {
                        return Err(serde::de::Error::duplicate_field("toolCallId"));
                    }
                    tool_call_id = Some(map.next_value()?);
                }
                "toolName" => {
                    if tool_name.is_some() {
                        return Err(serde::de::Error::duplicate_field("toolName"));
                    }
                    tool_name = Some(map.next_value()?);
                }
                "content" => {
                    if content.is_some() {
                        return Err(serde::de::Error::duplicate_field("content"));
                    }
                    content = Some(
                        map.next_value_seed(ContentBlocksTrackSeed(&mut content_has_unknown_keys))?,
                    );
                }
                "details" => {
                    if details.is_some() {
                        return Err(serde::de::Error::duplicate_field("details"));
                    }
                    details = Some(map.next_value()?);
                }
                "usage" => {
                    if usage.is_some() {
                        return Err(serde::de::Error::duplicate_field("usage"));
                    }
                    usage = Some(map.next_value()?);
                }
                "addedToolNames" => {
                    if added_tool_names.is_some() {
                        return Err(serde::de::Error::duplicate_field("addedToolNames"));
                    }
                    added_tool_names = Some(map.next_value()?);
                }
                "isError" => {
                    if is_error.is_some() {
                        return Err(serde::de::Error::duplicate_field("isError"));
                    }
                    is_error = Some(map.next_value()?);
                }
                "timestamp" => {
                    if timestamp_ms.is_some() {
                        return Err(serde::de::Error::duplicate_field("timestamp"));
                    }
                    timestamp_ms = Some(map.next_value()?);
                }
                _ => {
                    let value: &'de RawValue = map.next_value()?;
                    unknown_fields
                        .get_or_insert_with(|| Box::new(UnknownWireFields::new()))
                        .insert(key.0.into_owned().into_boxed_str(), value.to_owned());
                }
            }
        }

        Ok(StandardWireDecoded {
            message: Message::tool_result(ToolResultMessage {
                duration_ms: duration_ms.flatten(),
                tool_call_id: tool_call_id
                    .ok_or_else(|| serde::de::Error::missing_field("toolCallId"))?,
                tool_name: tool_name.ok_or_else(|| serde::de::Error::missing_field("toolName"))?,
                content: content.ok_or_else(|| serde::de::Error::missing_field("content"))?,
                details: details.flatten(),
                usage: usage.flatten(),
                added_tool_names: added_tool_names.flatten(),
                is_error: is_error.ok_or_else(|| serde::de::Error::missing_field("isError"))?,
                timestamp_ms: timestamp_ms
                    .ok_or_else(|| serde::de::Error::missing_field("timestamp"))?,
            }),
            unknown_fields,
            user_string_content: false,
            js_integer_zero_cost: false,
            content_has_unknown_keys,
        })
    }
}

struct StandardSystemWireVisitor;

impl<'de> serde::de::Visitor<'de> for StandardSystemWireVisitor {
    type Value = StandardWireDecoded;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a system message object")
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut content: Option<Vec<ContentBlock>> = None;
        let mut sections: Option<Vec<(String, Option<String>)>> = None;
        let mut tools_added: Option<Option<Vec<crate::ToolDeclaration>>> = None;
        let mut tools_removed: Option<Option<Vec<crate::ToolReference>>> = None;
        let mut timestamp_ms: Option<i64> = None;
        let mut unknown_fields: Option<Box<UnknownWireFields>> = None;
        let mut ignored_string_content = false;
        let mut content_has_unknown_keys = false;

        while let Some(key) = map.next_key::<WireKeyStr<'de>>()? {
            match key.0.as_ref() {
                "role" => {
                    let _ = map.next_value::<serde::de::IgnoredAny>()?;
                }
                "content" => {
                    if content.is_some() {
                        return Err(serde::de::Error::duplicate_field("content"));
                    }
                    content = Some(map.next_value_seed(UserContentTrackSeed {
                        user_string_content: &mut ignored_string_content,
                        content_has_unknown_keys: &mut content_has_unknown_keys,
                    })?);
                }
                "sections" => {
                    if sections.is_some() {
                        return Err(serde::de::Error::duplicate_field("sections"));
                    }
                    sections = Some(map.next_value::<OrderedSectionsField>()?.0);
                }
                "toolsAdded" => {
                    if tools_added.is_some() {
                        return Err(serde::de::Error::duplicate_field("toolsAdded"));
                    }
                    tools_added = Some(map.next_value()?);
                }
                "toolsRemoved" => {
                    if tools_removed.is_some() {
                        return Err(serde::de::Error::duplicate_field("toolsRemoved"));
                    }
                    tools_removed = Some(map.next_value()?);
                }
                "timestamp" => {
                    if timestamp_ms.is_some() {
                        return Err(serde::de::Error::duplicate_field("timestamp"));
                    }
                    timestamp_ms = Some(map.next_value()?);
                }
                _ => {
                    let value: &'de RawValue = map.next_value()?;
                    unknown_fields
                        .get_or_insert_with(|| Box::new(UnknownWireFields::new()))
                        .insert(key.0.into_owned().into_boxed_str(), value.to_owned());
                }
            }
        }

        Ok(StandardWireDecoded {
            message: Message::system(SystemMessage {
                content: content.ok_or_else(|| serde::de::Error::missing_field("content"))?,
                sections: sections.unwrap_or_default(),
                tools_added: tools_added.flatten(),
                tools_removed: tools_removed.flatten(),
                timestamp_ms: timestamp_ms
                    .ok_or_else(|| serde::de::Error::missing_field("timestamp"))?,
            }),
            unknown_fields,
            user_string_content: false,
            js_integer_zero_cost: false,
            content_has_unknown_keys,
        })
    }
}

fn extract_raw_content_field(raw: &RawValue) -> Result<Option<Box<RawValue>>, serde_json::Error> {
    struct ContentFieldVisitor;
    impl<'de> serde::de::Visitor<'de> for ContentFieldVisitor {
        type Value = Option<Box<RawValue>>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a message JSON object")
        }
        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> Result<Self::Value, A::Error> {
            let mut found = None;
            while let Some(key) = map.next_key::<WireKeyStr<'de>>()? {
                if key.0.as_ref() == "content" {
                    let value: &'de RawValue = map.next_value()?;
                    found = Some(value.to_owned());
                } else {
                    let _ = map.next_value::<serde::de::IgnoredAny>()?;
                }
            }
            Ok(found)
        }
    }
    let mut de = serde_json::Deserializer::from_str(raw.get());
    de.disable_recursion_limit();
    let result = serde::de::Deserializer::deserialize_map(&mut de, ContentFieldVisitor)?;
    de.end()?;
    Ok(result)
}

/// Semantic phase of an assistant text block: interim pre-tool commentary vs.
/// a completed user-facing final answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TextPhase {
    Commentary,
    FinalAnswer,
}

impl TextPhase {
    /// Extracts a semantic phase embedded inside a Responses API JSON
    /// `textSignature` (e.g. `{"v":1,"id":"msg_1","phase":"commentary"}`).
    pub fn from_text_signature(signature: &str) -> Option<Self> {
        let trimmed = signature.trim();
        if !trimmed.starts_with('{') || !trimmed.contains("phase") {
            return None;
        }
        #[derive(Deserialize)]
        struct SignaturePhase<'a> {
            #[serde(default)]
            phase: Option<&'a str>,
        }
        let parsed: SignaturePhase<'_> = serde_json::from_str(trimmed).ok()?;
        match parsed.phase? {
            "commentary" => Some(Self::Commentary),
            "final_answer" => Some(Self::FinalAnswer),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TextContent {
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text_signature: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<TextPhase>,
}

impl TextContent {
    pub fn new(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            text_signature: None,
            phase: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThinkingContent {
    pub thinking: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thinking_signature: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub redacted: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImageContent {
    pub data: String,
    pub mime_type: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolCall {
    pub id: ToolCallId,
    pub name: String,
    pub arguments: Arc<RawValue>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thought_signature: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
}

impl ToolCall {
    pub fn new(
        id: impl Into<ToolCallId>,
        name: impl Into<String>,
        arguments: Arc<RawValue>,
    ) -> Self {
        Self {
            id: id.into(),
            name: name.into(),
            arguments,
            thought_signature: None,
            namespace: None,
        }
    }
}

impl PartialEq for ToolCall {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
            && self.name == other.name
            && self.arguments.get() == other.arguments.get()
            && self.thought_signature == other.thought_signature
            && self.namespace == other.namespace
    }
}

fn option_document_eq(left: &Option<Arc<RawValue>>, right: &Option<Arc<RawValue>>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => left.get() == right.get(),
        (None, None) => true,
        _ => false,
    }
}

fn option_document_vec_eq(
    left: &Option<Vec<Arc<RawValue>>>,
    right: &Option<Vec<Arc<RawValue>>>,
) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => {
            left.len() == right.len()
                && left
                    .iter()
                    .zip(right)
                    .all(|(left, right)| left.get() == right.get())
        }
        (None, None) => true,
        _ => false,
    }
}

fn deserialize_user_content<'de, D>(deserializer: D) -> Result<Vec<ContentBlock>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct Visitor;
    impl<'de> serde::de::Visitor<'de> for Visitor {
        type Value = Vec<ContentBlock>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("message text or content blocks")
        }
        fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
            Ok(vec![ContentBlock::Text(TextContent::new(v))])
        }
        fn visit_string<E: serde::de::Error>(self, v: String) -> Result<Self::Value, E> {
            Ok(vec![ContentBlock::Text(TextContent::new(v))])
        }
        fn visit_seq<A: serde::de::SeqAccess<'de>>(
            self,
            mut seq: A,
        ) -> Result<Self::Value, A::Error> {
            let mut values = Vec::new();
            while let Some(value) = seq.next_element()? {
                values.push(value);
            }
            Ok(values)
        }
    }
    deserializer.deserialize_any(Visitor)
}

fn deserialize_raw<T: serde::de::DeserializeOwned>(raw: &RawValue) -> Result<T, serde_json::Error> {
    let mut de = serde_json::Deserializer::from_str(raw.get());
    de.disable_recursion_limit();
    let value = T::deserialize(&mut de)?;
    de.end()?;
    Ok(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn image_and_redacted_thinking_have_current_pi_wire_shapes() {
        let image = ContentBlock::Image(ImageContent {
            data: "YWJj".to_string(),
            mime_type: "image/png".to_string(),
        });
        assert_eq!(
            serde_json::to_value(image).unwrap(),
            serde_json::json!({"type":"image","data":"YWJj","mimeType":"image/png"})
        );
        let redacted = ContentBlock::Thinking(ThinkingContent {
            thinking: String::new(),
            thinking_signature: Some("opaque".to_string()),
            redacted: Some(true),
        });
        assert_eq!(
            serde_json::to_value(redacted).unwrap(),
            serde_json::json!({
                "type":"thinking",
                "thinking":"",
                "thinkingSignature":"opaque",
                "redacted":true
            })
        );
    }

    #[test]
    fn text_phase_round_trips_and_normalizes_assistant_blocks() {
        let plain = ContentBlock::Text(TextContent::new("plain"));
        assert_eq!(
            serde_json::to_value(&plain).unwrap(),
            serde_json::json!({"type":"text","text":"plain"})
        );
        let decoded_plain: ContentBlock =
            serde_json::from_value(serde_json::json!({"type":"text","text":"plain"})).unwrap();
        assert_eq!(decoded_plain, plain);

        let commentary = ContentBlock::Text(TextContent {
            text: "Checking files".to_string(),
            text_signature: Some(r#"{"v":1,"id":"msg_1","phase":"commentary"}"#.to_string()),
            phase: Some(TextPhase::Commentary),
        });
        let wire = serde_json::to_value(&commentary).unwrap();
        assert_eq!(wire["phase"], "commentary");
        let round_trip: ContentBlock = serde_json::from_value(wire).unwrap();
        assert_eq!(round_trip, commentary);

        // Normalize mixed signature + stopReason blocks without clobbering explicit phases.
        let mut assistant = AssistantMessage {
            duration_ms: None,
            ttft_ms: None,
            thinking_level: None,
            provider_thinking_level: None,
            content: vec![
                ContentBlock::Text(TextContent {
                    text: "Step note".to_string(),
                    text_signature: Some(
                        r#"{"v":1,"id":"msg_1","phase":"commentary"}"#.to_string(),
                    ),
                    phase: None,
                }),
                ContentBlock::Text(TextContent::new("Done.")),
            ],
            api: "openai-responses".to_string(),
            provider: ProviderId::new("openai"),
            model: ModelId::new("gpt-5"),
            response_model: None,
            response_id: None,
            diagnostics: None,
            usage: Usage::default(),
            stop_reason: StopReason::Stop,
            error_message: None,
            deferred: None,
            raw_stop_reason: None,
            end_turn: None,
            timestamp_ms: 1,
        };
        assert!(assistant.normalize_text_phases());
        assert!(matches!(
            &assistant.content[0],
            ContentBlock::Text(TextContent {
                phase: Some(TextPhase::Commentary),
                ..
            })
        ));
        assert!(matches!(
            &assistant.content[1],
            ContentBlock::Text(TextContent {
                phase: Some(TextPhase::FinalAnswer),
                ..
            })
        ));
        // Idempotent second call
        assert!(!assistant.normalize_text_phases());

        // Assistant message with tool call + buggy StopReason::Stop still marks commentary.
        let mut buggy_tool_msg = assistant.clone();
        buggy_tool_msg.content = vec![
            ContentBlock::Text(TextContent::new("Inspecting")),
            ContentBlock::tool_call(ToolCall {
                id: ToolCallId::new("call_1"),
                name: "read".to_string(),
                arguments: crate::json::parse_raw_value(b"{}").unwrap(),
                thought_signature: None,
                namespace: None,
            }),
        ];
        assert!(buggy_tool_msg.normalize_text_phases());
        assert!(matches!(
            &buggy_tool_msg.content[0],
            ContentBlock::Text(TextContent {
                phase: Some(TextPhase::Commentary),
                ..
            })
        ));
    }

    #[test]
    fn assistant_message_ttft_ms_round_trips_and_defaults_none_for_legacy_json() {
        let mut assistant = AssistantMessage {
            duration_ms: Some(6_900),
            ttft_ms: None,
            thinking_level: None,
            provider_thinking_level: None,
            content: vec![ContentBlock::Text(TextContent::new("hello"))],
            api: "openai-responses".to_string(),
            provider: ProviderId::new("openai"),
            model: ModelId::new("gpt-5"),
            response_model: None,
            response_id: None,
            diagnostics: None,
            usage: Usage::default(),
            stop_reason: StopReason::Stop,
            error_message: None,
            deferred: None,
            raw_stop_reason: None,
            end_turn: None,
            timestamp_ms: 42,
        };

        let legacy_wire = serde_json::to_value(&assistant).unwrap();
        assert!(legacy_wire.get("ttftMs").is_none());
        let parsed_legacy: AssistantMessage = serde_json::from_value(legacy_wire).unwrap();
        assert_eq!(parsed_legacy.ttft_ms, None);
        assert_eq!(parsed_legacy, assistant);

        assistant.ttft_ms = Some(778);
        let timed_wire = serde_json::to_value(&assistant).unwrap();
        assert_eq!(timed_wire["ttftMs"], 778);
        let parsed_timed: AssistantMessage = serde_json::from_value(timed_wire).unwrap();
        assert_eq!(parsed_timed.ttft_ms, Some(778));
        assert_eq!(parsed_timed, assistant);
        assert_ne!(parsed_timed, parsed_legacy);
    }
}
