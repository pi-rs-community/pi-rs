use std::sync::{Arc, OnceLock};

use serde::Deserialize;
use serde_json::error::Category;
use serde_json::value::RawValue;

use super::{JsonError, JsonErrorKind, JsonSyntaxCode};

/// The JSON kind at the root of a validated raw value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JsonKind {
    Null,
    Bool,
    Number,
    String,
    Array,
    Object,
}

/// Returns a zero-allocation static `"{}"` raw JSON object singleton.
pub fn empty_raw_object() -> &'static Arc<RawValue> {
    static EMPTY: OnceLock<Arc<RawValue>> = OnceLock::new();
    EMPTY.get_or_init(|| {
        Arc::from(RawValue::from_string("{}".to_string()).expect("static empty JSON object"))
    })
}

/// Returns the root kind of a validated raw value.
pub fn raw_value_kind(value: &RawValue) -> JsonKind {
    match value.get().as_bytes().first() {
        Some(b'{') => JsonKind::Object,
        Some(b'[') => JsonKind::Array,
        Some(b'"') => JsonKind::String,
        Some(b't' | b'f') => JsonKind::Bool,
        Some(b'n') => JsonKind::Null,
        Some(_) => JsonKind::Number,
        None => unreachable!("RawValue cannot be empty"),
    }
}

pub fn deserialize_unbounded_slice<'de, T: Deserialize<'de>>(
    input: &'de [u8],
) -> Result<T, serde_json::Error> {
    let mut deserializer = serde_json::Deserializer::from_slice(input);
    deserializer.disable_recursion_limit();
    let value = T::deserialize(serde_stacker::Deserializer::new(&mut deserializer))?;
    deserializer.end()?;
    Ok(value)
}

pub fn deserialize_unbounded_str<'de, T: Deserialize<'de>>(
    input: &'de str,
) -> Result<T, serde_json::Error> {
    let mut deserializer = serde_json::Deserializer::from_str(input);
    deserializer.disable_recursion_limit();
    let value = T::deserialize(serde_stacker::Deserializer::new(&mut deserializer))?;
    deserializer.end()?;
    Ok(value)
}

pub fn deserialize_map_unbounded_str<'de, V: serde::de::Visitor<'de>>(
    input: &'de str,
    visitor: V,
) -> Result<V::Value, serde_json::Error> {
    let mut deserializer = serde_json::Deserializer::from_str(input);
    deserializer.disable_recursion_limit();
    let value = serde::de::Deserializer::deserialize_map(
        serde_stacker::Deserializer::new(&mut deserializer),
        visitor,
    )?;
    deserializer.end()?;
    Ok(value)
}

pub fn deserialize_seq_unbounded_str<'de, V: serde::de::Visitor<'de>>(
    input: &'de str,
    visitor: V,
) -> Result<V::Value, serde_json::Error> {
    let mut deserializer = serde_json::Deserializer::from_str(input);
    deserializer.disable_recursion_limit();
    let value = serde::de::Deserializer::deserialize_seq(
        serde_stacker::Deserializer::new(&mut deserializer),
        visitor,
    )?;
    deserializer.end()?;
    Ok(value)
}

/// Iteratively drops an arbitrarily deep [`serde_json::Value`] without
/// recursing on the calling thread's stack.
pub fn drop_json_value(root: serde_json::Value) {
    let mut stack = vec![root];
    while let Some(value) = stack.pop() {
        match value {
            serde_json::Value::Array(children) => stack.extend(children),
            serde_json::Value::Object(map) => {
                stack.extend(map.into_iter().map(|(_, child)| child));
            }
            _ => {}
        }
    }
}

/// Serializes a [`serde_json::Value`] to UTF-8 JSON bytes iteratively without
/// recursing on the calling thread's stack.
pub fn serialize_json_value_to_vec(root: &serde_json::Value) -> Result<Vec<u8>, serde_json::Error> {
    enum Step<'a> {
        Value(&'a serde_json::Value),
        ArrayNext {
            iter: std::slice::Iter<'a, serde_json::Value>,
            first: bool,
        },
        ObjectNext {
            iter: serde_json::map::Iter<'a>,
            first: bool,
        },
    }

    let mut out = Vec::new();
    let mut stack = vec![Step::Value(root)];

    while let Some(step) = stack.pop() {
        match step {
            Step::Value(value) => match value {
                serde_json::Value::Null => out.extend_from_slice(b"null"),
                serde_json::Value::Bool(true) => out.extend_from_slice(b"true"),
                serde_json::Value::Bool(false) => out.extend_from_slice(b"false"),
                serde_json::Value::Number(number) => serde_json::to_writer(&mut out, number)?,
                serde_json::Value::String(text) => serde_json::to_writer(&mut out, text)?,
                serde_json::Value::Array(items) => {
                    if items.is_empty() {
                        out.extend_from_slice(b"[]");
                    } else {
                        out.push(b'[');
                        stack.push(Step::ArrayNext {
                            iter: items.iter(),
                            first: true,
                        });
                    }
                }
                serde_json::Value::Object(map) => {
                    if map.is_empty() {
                        out.extend_from_slice(b"{}");
                    } else {
                        out.push(b'{');
                        stack.push(Step::ObjectNext {
                            iter: map.iter(),
                            first: true,
                        });
                    }
                }
            },
            Step::ArrayNext { mut iter, first } => match iter.next() {
                Some(item) => {
                    if !first {
                        out.push(b',');
                    }
                    stack.push(Step::ArrayNext { iter, first: false });
                    stack.push(Step::Value(item));
                }
                None => out.push(b']'),
            },
            Step::ObjectNext { mut iter, first } => match iter.next() {
                Some((key, item)) => {
                    if !first {
                        out.push(b',');
                    }
                    serde_json::to_writer(&mut out, key)?;
                    out.push(b':');
                    stack.push(Step::ObjectNext { iter, first: false });
                    stack.push(Step::Value(item));
                }
                None => out.push(b'}'),
            },
        }
    }

    Ok(out)
}

/// RAII wrapper around [`serde_json::Value`] that drops arbitrarily deep JSON
/// trees iteratively on [`Drop`] and supports non-recursive serialization.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StackSafeValue(pub serde_json::Value);

impl StackSafeValue {
    pub const fn new(value: serde_json::Value) -> Self {
        Self(value)
    }

    /// Extracts the inner [`serde_json::Value`] without running iterative drop.
    pub fn into_inner(mut self) -> serde_json::Value {
        std::mem::take(&mut self.0)
    }

    /// Serializes this value to UTF-8 JSON bytes iteratively without call-stack recursion.
    pub fn to_vec(&self) -> Result<Vec<u8>, serde_json::Error> {
        serialize_json_value_to_vec(&self.0)
    }

    /// Converts this value into a validated [`Arc<RawValue>`] without call-stack recursion.
    pub fn to_arc_raw_value(&self) -> Result<Arc<RawValue>, JsonError> {
        let bytes = self.to_vec().map_err(map_error)?;
        parse_raw_value(&bytes)
    }
}

impl std::ops::Deref for StackSafeValue {
    type Target = serde_json::Value;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for StackSafeValue {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl From<serde_json::Value> for StackSafeValue {
    fn from(value: serde_json::Value) -> Self {
        Self(value)
    }
}

impl<'de> Deserialize<'de> for StackSafeValue {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        serde_json::Value::deserialize(deserializer).map(Self)
    }
}

impl Drop for StackSafeValue {
    fn drop(&mut self) {
        drop_json_value(std::mem::take(&mut self.0));
    }
}

pub fn parse_raw_value(input: &[u8]) -> Result<Arc<RawValue>, JsonError> {
    if let Err(error) = std::str::from_utf8(input) {
        return Err(JsonError::new(
            JsonErrorKind::InvalidUtf8,
            u64::try_from(error.valid_up_to()).ok(),
        ));
    }
    let mut deserializer = serde_json::Deserializer::from_slice(input);
    deserializer.disable_recursion_limit();
    let raw = Arc::<RawValue>::deserialize(serde_stacker::Deserializer::new(&mut deserializer))
        .map_err(map_error)?;
    deserializer
        .end()
        .map_err(|_| JsonError::new(JsonErrorKind::Syntax(JsonSyntaxCode::TrailingData), None))?;
    Ok(raw)
}

fn map_error(error: serde_json::Error) -> JsonError {
    let code = match error.classify() {
        Category::Eof => JsonSyntaxCode::UnexpectedEof,
        Category::Io | Category::Syntax | Category::Data => JsonSyntaxCode::UnexpectedToken,
    };
    JsonError::new(JsonErrorKind::Syntax(code), None)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn nested_array_bytes(depth: usize) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(depth * 2 + 1);
        bytes.extend(std::iter::repeat_n(b'[', depth));
        bytes.push(b'0');
        bytes.extend(std::iter::repeat_n(b']', depth));
        bytes
    }

    #[test]
    fn parses_20k_and_100k_deep_nested_json_on_2mib_stack_without_overflow() {
        std::thread::Builder::new()
            .name("json-stacker-deep".into())
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let raw_100k = nested_array_bytes(100_000);
                let parsed_100k =
                    parse_raw_value(&raw_100k).expect("100,000-deep raw JSON must parse");
                assert_eq!(parsed_100k.get().len(), raw_100k.len());

                let deep_20k = nested_array_bytes(20_000);
                let deep_20k_str = std::str::from_utf8(&deep_20k).unwrap();
                let parsed_20k =
                    parse_raw_value(&deep_20k).expect("20,000-deep raw JSON must parse");
                assert_eq!(parsed_20k.get().len(), deep_20k.len());

                let value_slice: serde_json::Value = deserialize_unbounded_slice(&deep_20k)
                    .expect("20,000-deep Value slice must parse on 2 MiB stack");
                assert!(value_slice.is_array());
                drop_json_value(value_slice);

                let value_str: StackSafeValue = deserialize_unbounded_str(deep_20k_str)
                    .expect("20,000-deep StackSafeValue str must parse on 2 MiB stack");
                assert!(value_str.is_array());
                let reencoded = value_str
                    .to_arc_raw_value()
                    .expect("20,000-deep StackSafeValue must serialize iteratively");
                assert_eq!(reencoded.get(), deep_20k_str);
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn rejects_invalid_utf8_syntax_and_trailing_data() {
        let invalid_utf8 = parse_raw_value(&[b'"', 0xff, b'"']).unwrap_err();
        assert_eq!(invalid_utf8.kind, JsonErrorKind::InvalidUtf8);

        let eof_err = parse_raw_value(b"[[[").unwrap_err();
        assert_eq!(
            eof_err.kind,
            JsonErrorKind::Syntax(JsonSyntaxCode::UnexpectedEof)
        );
        assert!(deserialize_unbounded_slice::<serde_json::Value>(b"[[[").is_err());

        let trailing_err = parse_raw_value(b"{} trailing").unwrap_err();
        assert_eq!(
            trailing_err.kind,
            JsonErrorKind::Syntax(JsonSyntaxCode::TrailingData)
        );
        assert!(deserialize_unbounded_str::<serde_json::Value>("{} trailing").is_err());
    }
}
