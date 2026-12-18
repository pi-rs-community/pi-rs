//! Pi RPC input frame codec.

use std::fmt::{Display, Formatter};
use std::io::BufRead;
use std::sync::Arc;

use pi_core::json::{JsonError, JsonKind, parse_raw_value};
use serde::Deserializer;
use serde::de::{IgnoredAny, MapAccess, Visitor};
use serde_json::value::RawValue;

#[derive(Clone, Debug)]
pub(crate) struct RpcFrame(Arc<RawValue>);

impl RpcFrame {
    pub(crate) fn as_bytes(&self) -> &[u8] {
        self.0.get().as_bytes()
    }
}

#[derive(Clone, Debug)]
pub(crate) enum RpcRequestId {
    String(Arc<RawValue>),
    Number(Arc<RawValue>),
}

impl RpcRequestId {
    pub(crate) fn as_bytes(&self) -> &[u8] {
        match self {
            Self::String(value) | Self::Number(value) => value.get().as_bytes(),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct DecodedRpcFrame {
    frame: RpcFrame,
    command_type: String,
    id: Option<RpcRequestId>,
}

impl DecodedRpcFrame {
    pub(crate) fn frame(&self) -> &RpcFrame {
        &self.frame
    }

    pub(crate) fn command_type(&self) -> &str {
        &self.command_type
    }

    pub(crate) fn id(&self) -> Option<&RpcRequestId> {
        self.id.as_ref()
    }
}

#[derive(Debug)]
pub(crate) enum RawRpcError {
    Json(JsonError),
    InvalidFrameRoot {
        actual: JsonKind,
    },
    MissingType,
    InvalidId,
    MissingCommandField {
        command: &'static str,
        field: &'static str,
    },
    InvalidCommandField {
        command: &'static str,
        field: &'static str,
    },
    Serialization(String),
}

impl From<JsonError> for RawRpcError {
    fn from(error: JsonError) -> Self {
        Self::Json(error)
    }
}

impl Display for RawRpcError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Json(error) => Display::fmt(error, formatter),
            Self::InvalidFrameRoot { actual } => write!(
                formatter,
                "RPC frame root must be an object, got {actual:?}"
            ),
            Self::MissingType => formatter.write_str("RPC frame is missing string type"),
            Self::InvalidId => {
                formatter.write_str("RPC id must be a string, number, null, or absent")
            }
            Self::MissingCommandField { command, field } => {
                write!(formatter, "RPC {command} command is missing {field}")
            }
            Self::InvalidCommandField { command, field } => {
                write!(formatter, "RPC {command}.{field} has invalid type")
            }
            Self::Serialization(error) => formatter.write_str(error),
        }
    }
}

impl std::error::Error for RawRpcError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Json(error) => Some(error),
            _ => None,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct RawRpcCodec;

impl RawRpcCodec {
    pub(crate) const fn standard() -> Self {
        Self
    }

    fn decode_raw(&self, raw: Arc<RawValue>) -> Result<DecodedRpcFrame, RawRpcError> {
        if raw_kind(&raw) != JsonKind::Object {
            return Err(RawRpcError::InvalidFrameRoot {
                actual: raw_kind(&raw),
            });
        }
        let head = deserialize_head(&raw)
            .map_err(|error| RawRpcError::Serialization(error.to_string()))?;
        let command_type = head
            .frame_type
            .as_ref()
            .ok_or(RawRpcError::MissingType)
            .and_then(|value| decode_string(value).map_err(|_| RawRpcError::MissingType))?;
        let id = match head.id {
            None => None,
            Some(value) => match raw_kind(&value) {
                JsonKind::Null => None,
                JsonKind::String => Some(RpcRequestId::String(value)),
                JsonKind::Number => Some(RpcRequestId::Number(value)),
                _ => return Err(RawRpcError::InvalidId),
            },
        };
        if command_type == "prompt" {
            let _message = head
                .message
                .as_ref()
                .ok_or(RawRpcError::MissingCommandField {
                    command: "prompt",
                    field: "message",
                })
                .and_then(|value| {
                    decode_string(value).map_err(|_| RawRpcError::InvalidCommandField {
                        command: "prompt",
                        field: "message",
                    })
                })?;
            if let Some(value) = head.streaming_behavior.as_ref() {
                decode_string(value).map_err(|_| RawRpcError::InvalidCommandField {
                    command: "prompt",
                    field: "streamingBehavior",
                })?;
            }
        }
        Ok(DecodedRpcFrame {
            frame: RpcFrame(raw),
            command_type,
            id,
        })
    }
}

#[derive(Default)]
struct RpcHead {
    frame_type: Option<Arc<RawValue>>,
    id: Option<Arc<RawValue>>,
    message: Option<Arc<RawValue>>,
    streaming_behavior: Option<Arc<RawValue>>,
}

fn deserialize_head(raw: &RawValue) -> Result<RpcHead, serde_json::Error> {
    struct HeadVisitor;
    impl<'de> Visitor<'de> for HeadVisitor {
        type Value = RpcHead;
        fn expecting(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("an RPC object")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut head = RpcHead::default();
            while let Some(name) = map.next_key::<String>()? {
                match name.as_str() {
                    "type" => head.frame_type = Some(map.next_value()?),
                    "id" => head.id = Some(map.next_value()?),
                    "message" => head.message = Some(map.next_value()?),
                    "streamingBehavior" => head.streaming_behavior = Some(map.next_value()?),
                    _ => {
                        map.next_value::<IgnoredAny>()?;
                    }
                }
            }
            Ok(head)
        }
    }
    let mut deserializer = serde_json::Deserializer::from_str(raw.get());
    deserializer.disable_recursion_limit();
    let head = deserializer.deserialize_map(HeadVisitor)?;
    deserializer.end()?;
    Ok(head)
}

pub(crate) struct RawRpcReader {
    codec: RawRpcCodec,
}

impl RawRpcReader {
    pub(crate) const fn new(codec: RawRpcCodec) -> Self {
        Self { codec }
    }

    pub(crate) fn next<R: BufRead>(
        &mut self,
        reader: &mut R,
    ) -> Result<Option<DecodedRpcFrame>, RawRpcError> {
        let mut line = Vec::new();
        if reader
            .read_until(b'\n', &mut line)
            .map_err(|error| RawRpcError::Serialization(error.to_string()))?
            == 0
        {
            return Ok(None);
        }
        if line.last() == Some(&b'\n') {
            line.pop();
        }
        if line.last() == Some(&b'\r') {
            line.pop();
        }
        self.codec.decode_raw(parse_raw_value(&line)?).map(Some)
    }
}

fn decode_string(document: &RawValue) -> Result<String, serde_json::Error> {
    serde_json::from_str(document.get())
}

fn raw_kind(document: &RawValue) -> JsonKind {
    match document.get().as_bytes().first().copied() {
        Some(b'{') => JsonKind::Object,
        Some(b'[') => JsonKind::Array,
        Some(b'"') => JsonKind::String,
        Some(b't' | b'f') => JsonKind::Bool,
        Some(b'n') => JsonKind::Null,
        _ => JsonKind::Number,
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::*;

    #[test]
    fn input_splits_only_lf_accepts_crlf_and_preserves_string_and_number_ids() {
        let codec = RawRpcCodec::standard();
        let input = concat!(
            "{\"type\":\"prompt\",\"id\":\"req\\u002d1\",\"message\":\"left",
            "\u{2028}",
            "right\",\"images\":[{\"future\":{\"dup\":1,\"dup\":2},\"n\":1e+02}]}\r\n",
            " {\"type\":\"future_command\",\"id\":1e+02,\"payload\":{\"x\":1,\"x\":2}} "
        );
        let mut reader = RawRpcReader::new(codec);
        let mut source = Cursor::new(input.as_bytes());

        let prompt = reader.next(&mut source).unwrap().unwrap();
        assert_eq!(prompt.command_type(), "prompt");
        assert_eq!(prompt.id().unwrap().as_bytes(), br#""req\u002d1""#);

        let unknown = reader.next(&mut source).unwrap().unwrap();
        assert_eq!(unknown.command_type(), "future_command");
        assert_eq!(unknown.id().unwrap().as_bytes(), b"1e+02");
        assert_eq!(
            unknown.frame().as_bytes(),
            br#"{"type":"future_command","id":1e+02,"payload":{"x":1,"x":2}}"#
        );
        assert!(reader.next(&mut source).unwrap().is_none());
    }

    #[test]
    fn duplicate_shallow_heads_use_the_last_value_without_touching_unknown_payloads() {
        let codec = RawRpcCodec::standard();
        let mut reader = RawRpcReader::new(codec);
        let mut source = Cursor::new(
            br#"{"type":"ignored","type":"future","id":"first","id":2e+01,"payload":{"dup":1,"dup":2}}"#,
        );
        let frame = reader.next(&mut source).unwrap().unwrap();
        assert_eq!(frame.command_type(), "future");
        assert_eq!(frame.id().unwrap().as_bytes(), b"2e+01");
        assert_eq!(
            frame.frame().as_bytes(),
            br#"{"type":"ignored","type":"future","id":"first","id":2e+01,"payload":{"dup":1,"dup":2}}"#
        );
    }

    #[test]
    fn reader_rejects_trailing_garbage_on_a_frame_line() {
        let codec = RawRpcCodec::standard();
        let mut reader = RawRpcReader::new(codec);
        let mut source = Cursor::new(b"{\"type\":\"get_state\"}xx\n");
        assert!(reader.next(&mut source).is_err());
    }
}
