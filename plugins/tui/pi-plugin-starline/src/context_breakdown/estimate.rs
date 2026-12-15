//! Zero-DOM streaming token estimators for system prompts, tool schemas, and session entries.

use std::borrow::Cow;
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

use pi_core::ToolSpec;
use serde::de::{Deserialize, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde_json::value::RawValue;

const MCP_NAMESPACE: &str = "mcp__";

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct PromptTokenSplit {
    pub(super) system: u64,
    pub(super) memory: u64,
    pub(super) skills: u64,
}

fn estimate_bytes_tokens(bytes: usize) -> u64 {
    u64::try_from(bytes.div_ceil(4)).unwrap_or(u64::MAX)
}

fn is_memory_tag(name: &str) -> bool {
    matches!(
        name,
        "project_context"
            | "project_instructions"
            | "memory"
            | "memories"
            | "pi_memory"
            | "memory-context"
            | "local_memory"
            | "claude_memory"
    )
}

fn is_skills_tag(name: &str) -> bool {
    matches!(name, "skills" | "available_skills")
}

/// Scans top-level XML-style prompt sections (`<name>...</name>`) and attributes
/// `<skills>`/`<available_skills>` to `skills`, memory/project-context tags to `memory`,
/// and everything else to `system`.
pub(super) fn split_prompt_tokens(prompt: &str) -> PromptTokenSplit {
    let mut split = PromptTokenSplit::default();
    if prompt.is_empty() {
        return split;
    }

    let bytes = prompt.as_bytes();
    let mut cursor = 0usize;
    let mut system_bytes = 0usize;

    while cursor < bytes.len() {
        let Some(rel_open) = prompt[cursor..].find('<') else {
            system_bytes = system_bytes.saturating_add(bytes.len() - cursor);
            break;
        };
        let open_pos = cursor + rel_open;
        system_bytes = system_bytes.saturating_add(open_pos - cursor);

        if let Some((tag_name, open_end)) = parse_opening_tag(&prompt[open_pos..])
            && (is_skills_tag(tag_name) || is_memory_tag(tag_name))
        {
            let close_tag = format!("</{tag_name}>");
            if let Some(rel_close) = prompt[open_pos + open_end..].find(&close_tag) {
                let block_end = open_pos + open_end + rel_close + close_tag.len();
                let block_len = block_end - open_pos;
                if is_skills_tag(tag_name) {
                    split.skills = split
                        .skills
                        .saturating_add(estimate_bytes_tokens(block_len));
                } else {
                    split.memory = split
                        .memory
                        .saturating_add(estimate_bytes_tokens(block_len));
                }
                cursor = block_end;
                continue;
            }
        }

        // Not a recognized attributed tag; keep `<` as system text and advance.
        system_bytes = system_bytes.saturating_add(1);
        cursor = open_pos + 1;
    }

    split.system = estimate_bytes_tokens(system_bytes);
    split
}

/// Parses `<tag_name>` or `<tag_name attr="...">` at the start of `slice`.
fn parse_opening_tag(slice: &str) -> Option<(&str, usize)> {
    let rest = slice.strip_prefix('<')?;
    let mut name_end = 0usize;
    for (idx, ch) in rest.char_indices() {
        let valid = if idx == 0 {
            ch.is_ascii_lowercase()
        } else {
            ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_' || ch == '-'
        };
        if valid {
            name_end = idx + ch.len_utf8();
        } else {
            break;
        }
    }
    if name_end == 0 {
        return None;
    }
    let tag_name = &rest[..name_end];
    let after_name = &rest[name_end..];
    if after_name.starts_with('>') {
        return Some((tag_name, 1 + name_end + 1));
    }
    if after_name.starts_with(char::is_whitespace)
        && let Some(gt) = after_name.find('>')
        && !after_name[..gt].contains('\n')
    {
        return Some((tag_name, 1 + name_end + gt + 1));
    }
    None
}

/// Exact UTF-8 byte length that `serde_json::to_string(s)` would emit, with zero allocations.
fn json_escaped_len(s: &str) -> usize {
    let mut len = 2usize; // surrounding quotes
    for b in s.bytes() {
        len = len.saturating_add(match b {
            b'"' | b'\\' | b'\x08' | b'\x0c' | b'\n' | b'\r' | b'\t' => 2,
            0x00..=0x1f => 6, // \u00XX
            _ => 1,
        });
    }
    len
}

pub(super) fn estimate_tools_tokens(all_tools: &[ToolSpec], active_tools: &[String]) -> (u64, u64) {
    if all_tools.is_empty() || active_tools.is_empty() {
        return (0, 0);
    }
    let active: HashSet<&str> = active_tools.iter().map(String::as_str).collect();
    let mut system_tools = 0u64;
    let mut mcp_tools = 0u64;
    for tool in all_tools {
        if !active.contains(tool.name.as_str()) {
            continue;
        }
        let schema_bytes = b"{\"name\":,\"description\":,\"parameters\":}".len()
            + json_escaped_len(&tool.name)
            + json_escaped_len(&tool.description)
            + tool.parameters.get().len();
        let tokens = estimate_bytes_tokens(schema_bytes);
        if tool.name.starts_with(MCP_NAMESPACE) {
            mcp_tools = mcp_tools.saturating_add(tokens);
        } else {
            system_tools = system_tools.saturating_add(tokens);
        }
    }
    (system_tools, mcp_tools)
}

pub(super) fn estimate_entries_tokens(entries: &[Arc<RawValue>]) -> u64 {
    let mut total_bytes = 0usize;
    for raw in entries {
        if let Ok(RawEntryBytes(bytes)) = serde_json::from_str::<RawEntryBytes>(raw.get()) {
            total_bytes = total_bytes.saturating_add(bytes);
        }
    }
    estimate_bytes_tokens(total_bytes)
}

/// Emits no-op `serde::de::Visitor` arms for unexpected JSON value types so streaming
/// estimation tolerates arbitrary schemas without allocating a `serde_json::Value` DOM.
macro_rules! ignore_json_values {
    ($default:expr; $($kind:ident),+ $(,)?) => {
        fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> { Ok($default) }
        fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> { Ok($default) }
        fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> { Ok($default) }
        fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> { Ok($default) }
        fn visit_unit<E>(self) -> Result<Self::Value, E> { Ok($default) }
        fn visit_none<E>(self) -> Result<Self::Value, E> { Ok($default) }
        $(ignore_json_values!(@extra $kind, $default);)+
    };
    (@extra str, $default:expr) => {
        fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> { Ok($default) }
    };
    (@extra seq, $default:expr) => {
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            while seq.next_element::<IgnoredAny>()?.is_some() {}
            Ok($default)
        }
    };
    (@extra map, $default:expr) => {
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
            Ok($default)
        }
    };
}

/// Zero-DOM streaming visitor that counts only the UTF-8 byte length of any JSON string.
struct StrByteLen(usize);

impl<'de> Deserialize<'de> for StrByteLen {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct StrLenVisitor;

        impl<'de> Visitor<'de> for StrLenVisitor {
            type Value = StrByteLen;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("any JSON value")
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
                Ok(StrByteLen(v.len()))
            }

            fn visit_borrowed_str<E>(self, v: &'de str) -> Result<Self::Value, E> {
                Ok(StrByteLen(v.len()))
            }

            fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
                Ok(StrByteLen(v.len()))
            }

            ignore_json_values!(StrByteLen(0); seq, map);
        }

        deserializer.deserialize_any(StrLenVisitor)
    }
}

/// Optional string discriminator that tolerates unexpected JSON value types without failing.
struct OptTag<'de>(Option<Cow<'de, str>>);

impl<'de> Deserialize<'de> for OptTag<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct OptTagVisitor;

        impl<'de> Visitor<'de> for OptTagVisitor {
            type Value = OptTag<'de>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("any JSON value")
            }

            fn visit_borrowed_str<E>(self, v: &'de str) -> Result<Self::Value, E> {
                Ok(OptTag(Some(Cow::Borrowed(v))))
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
                Ok(OptTag(Some(Cow::Owned(v.to_string()))))
            }

            fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
                Ok(OptTag(Some(Cow::Owned(v))))
            }

            ignore_json_values!(OptTag(None); seq, map);
        }

        deserializer.deserialize_any(OptTagVisitor)
    }
}

struct RawBlockBytes(usize);

impl<'de> Deserialize<'de> for RawBlockBytes {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct BlockVisitor;

        impl<'de> Visitor<'de> for BlockVisitor {
            type Value = RawBlockBytes;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a content block object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut kind: Option<Cow<'de, str>> = None;
                let mut text_len = 0usize;
                let mut thinking_len = 0usize;
                let mut name_len = 0usize;
                let mut args_len = 0usize;

                while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                    match key.as_ref() {
                        "type" => kind = map.next_value::<OptTag<'de>>()?.0,
                        "text" => text_len = map.next_value::<StrByteLen>()?.0,
                        "thinking" => thinking_len = map.next_value::<StrByteLen>()?.0,
                        "name" => name_len = map.next_value::<StrByteLen>()?.0,
                        "arguments" => {
                            let raw: &'de RawValue = map.next_value()?;
                            args_len = raw.get().len();
                        }
                        _ => {
                            let _ = map.next_value::<IgnoredAny>()?;
                        }
                    }
                }

                let bytes = match kind.as_deref().unwrap_or_default() {
                    "text" => text_len,
                    "thinking" => thinking_len,
                    "image" => 4_800,
                    "toolCall" | "tool_call" => name_len.saturating_add(args_len),
                    _ => 0,
                };
                Ok(RawBlockBytes(bytes))
            }

            ignore_json_values!(RawBlockBytes(0); str, seq);
        }

        deserializer.deserialize_any(BlockVisitor)
    }
}

struct RawContentBytes(usize);

impl<'de> Deserialize<'de> for RawContentBytes {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ContentVisitor;

        impl<'de> Visitor<'de> for ContentVisitor {
            type Value = RawContentBytes;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("message content string or array")
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
                Ok(RawContentBytes(v.len()))
            }

            fn visit_borrowed_str<E>(self, v: &'de str) -> Result<Self::Value, E> {
                Ok(RawContentBytes(v.len()))
            }

            fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
                Ok(RawContentBytes(v.len()))
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut total = 0usize;
                while let Some(RawBlockBytes(bytes)) = seq.next_element::<RawBlockBytes>()? {
                    total = total.saturating_add(bytes);
                }
                Ok(RawContentBytes(total))
            }

            ignore_json_values!(RawContentBytes(0); map);
        }

        deserializer.deserialize_any(ContentVisitor)
    }
}

struct RawMessageBytes(usize);

impl<'de> Deserialize<'de> for RawMessageBytes {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct MessageVisitor;

        impl<'de> Visitor<'de> for MessageVisitor {
            type Value = RawMessageBytes;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a message object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut content_len = 0usize;
                while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                    if key.as_ref() == "content" {
                        content_len = map.next_value::<RawContentBytes>()?.0;
                    } else {
                        let _ = map.next_value::<IgnoredAny>()?;
                    }
                }
                Ok(RawMessageBytes(content_len))
            }

            ignore_json_values!(RawMessageBytes(0); str, seq);
        }

        deserializer.deserialize_any(MessageVisitor)
    }
}

struct RawEntryBytes(usize);

impl<'de> Deserialize<'de> for RawEntryBytes {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct EntryVisitor;

        impl<'de> Visitor<'de> for EntryVisitor {
            type Value = RawEntryBytes;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a session context entry object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut kind: Option<Cow<'de, str>> = None;
                let mut message_bytes = 0usize;
                let mut content_bytes = 0usize;
                let mut summary_bytes = 0usize;

                while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                    match key.as_ref() {
                        "type" => kind = map.next_value::<OptTag<'de>>()?.0,
                        "message" => message_bytes = map.next_value::<RawMessageBytes>()?.0,
                        "content" => content_bytes = map.next_value::<RawContentBytes>()?.0,
                        "summary" => summary_bytes = map.next_value::<StrByteLen>()?.0,
                        _ => {
                            let _ = map.next_value::<IgnoredAny>()?;
                        }
                    }
                }

                let bytes = match kind.as_deref().unwrap_or_default() {
                    "message" => message_bytes,
                    "custom_message" => content_bytes,
                    "compaction" | "branch_summary" => summary_bytes,
                    _ => 0,
                };
                Ok(RawEntryBytes(bytes))
            }

            ignore_json_values!(RawEntryBytes(0); str, seq);
        }

        deserializer.deserialize_any(EntryVisitor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw_json(s: &str) -> Arc<RawValue> {
        Arc::from(RawValue::from_string(s.to_string()).expect("valid raw json"))
    }

    #[test]
    fn json_escaped_len_matches_serde_json_across_ascii_and_unicode() {
        let all_ascii: String = (0u8..=0x7f).map(char::from).collect();
        let samples = [
            "",
            "plain ascii",
            "quotes \" and backslash \\ and\nnewline\r\t\x08\x0c\x00\x1f\x7f",
            "中文和 emoji 🚀 / slash <tag>",
            all_ascii.as_str(),
        ];
        for sample in samples {
            let expected = serde_json::to_string(sample).unwrap().len();
            assert_eq!(
                json_escaped_len(sample),
                expected,
                "mismatch for {sample:?}"
            );
        }
    }

    #[test]
    fn streaming_entries_estimator_handles_all_entry_and_block_variants() {
        let entries = vec![
            // String content with escaped characters
            raw_json(r#"{"type":"message","message":{"content":"hello\nworld"}}"#),
            // Array content with text, thinking, image (huge base64 skipped), toolCall (reversed key order)
            raw_json(
                r#"{"type":"message","message":{"content":[
                    {"text":"abcd","type":"text"},
                    {"type":"thinking","thinking":"12345678"},
                    {"type":"image","data":"AAAA...huge_base64..."},
                    {"arguments":{"path":"src/lib.rs"},"name":"read","type":"toolCall"},
                    {"type":"unknown","extra":[1,2,3]}
                ]}}"#,
            ),
            // custom_message
            raw_json(r#"{"type":"custom_message","content":"1234"}"#),
            // compaction & branch_summary
            raw_json(r#"{"type":"compaction","summary":"12345678"}"#),
            raw_json(r#"{"type":"branch_summary","summary":"1234"}"#),
            // non-object / malformed fields gracefully ignored
            raw_json(r#"{"type":"message","message":{"content":123}}"#),
            raw_json(r#"42"#),
        ];

        let expected_bytes = "hello\nworld".len()
            + "abcd".len()
            + "12345678".len()
            + 4_800
            + "read".len()
            + r#"{"path":"src/lib.rs"}"#.len()
            + "1234".len()
            + "12345678".len()
            + "1234".len();
        assert_eq!(
            estimate_entries_tokens(&entries),
            estimate_bytes_tokens(expected_bytes)
        );
    }
}
