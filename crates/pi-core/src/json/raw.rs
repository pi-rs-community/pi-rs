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

                let value_str: serde_json::Value = deserialize_unbounded_str(deep_20k_str)
                    .expect("20,000-deep Value str must parse on 2 MiB stack");
                assert!(value_str.is_array());
                drop_json_value(value_str);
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
