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

pub const MAX_JSON_DEPTH: usize = 2048;

fn check_json_depth(input: &[u8]) -> Result<(), usize> {
    let mut depth = 0usize;
    let mut in_string = false;
    let mut escaped = false;

    for (offset, &byte) in input.iter().enumerate() {
        if in_string {
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                in_string = false;
            }
            continue;
        }

        match byte {
            b'"' => in_string = true,
            b'[' | b'{' => {
                depth += 1;
                if depth > MAX_JSON_DEPTH {
                    return Err(offset);
                }
            }
            b']' | b'}' => {
                depth = depth.saturating_sub(1);
            }
            _ => {}
        }
    }
    Ok(())
}

fn ensure_json_depth(input: &[u8]) -> Result<(), serde_json::Error> {
    if let Err(offset) = check_json_depth(input) {
        return Err(serde::de::Error::custom(format!(
            "JSON nesting depth exceeds maximum of {MAX_JSON_DEPTH} at byte {offset}"
        )));
    }
    Ok(())
}

pub fn deserialize_unbounded_slice<'de, T: Deserialize<'de>>(
    input: &'de [u8],
) -> Result<T, serde_json::Error> {
    ensure_json_depth(input)?;
    let mut deserializer = serde_json::Deserializer::from_slice(input);
    deserializer.disable_recursion_limit();
    let value = T::deserialize(serde_stacker::Deserializer::new(&mut deserializer))?;
    deserializer.end()?;
    Ok(value)
}

pub fn deserialize_unbounded_str<'de, T: Deserialize<'de>>(
    input: &'de str,
) -> Result<T, serde_json::Error> {
    ensure_json_depth(input.as_bytes())?;
    let mut deserializer = serde_json::Deserializer::from_str(input);
    deserializer.disable_recursion_limit();
    let value = T::deserialize(serde_stacker::Deserializer::new(&mut deserializer))?;
    deserializer.end()?;
    Ok(value)
}

pub(crate) fn deserialize_map_unbounded_str<'de, V: serde::de::Visitor<'de>>(
    input: &'de str,
    visitor: V,
) -> Result<V::Value, serde_json::Error> {
    ensure_json_depth(input.as_bytes())?;
    let mut deserializer = serde_json::Deserializer::from_str(input);
    deserializer.disable_recursion_limit();
    let value = serde::de::Deserializer::deserialize_map(
        serde_stacker::Deserializer::new(&mut deserializer),
        visitor,
    )?;
    deserializer.end()?;
    Ok(value)
}

pub fn parse_raw_value(input: &[u8]) -> Result<Arc<RawValue>, JsonError> {
    if let Err(error) = std::str::from_utf8(input) {
        return Err(JsonError::new(
            JsonErrorKind::InvalidUtf8,
            u64::try_from(error.valid_up_to()).ok(),
        ));
    }
    if let Err(offset) = check_json_depth(input) {
        return Err(JsonError::new(
            JsonErrorKind::Syntax(JsonSyntaxCode::UnexpectedToken),
            u64::try_from(offset).ok(),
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
    fn rejects_nested_arrays_beyond_max_depth_on_2mib_stack() {
        std::thread::Builder::new()
            .name("json-depth-cap".into())
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let too_deep = nested_array_bytes(2_500);
                let too_deep_str = std::str::from_utf8(&too_deep).unwrap();
                assert!(
                    parse_raw_value(&too_deep).is_err(),
                    "2,500-deep array must be rejected by MAX_JSON_DEPTH"
                );
                assert!(
                    deserialize_unbounded_slice::<serde_json::Value>(&too_deep).is_err(),
                    "2,500-deep slice must be rejected before overflowing worker stack"
                );
                assert!(
                    deserialize_unbounded_str::<serde_json::Value>(too_deep_str).is_err(),
                    "2,500-deep str must be rejected before overflowing worker stack"
                );

                let boundary_exceeded = nested_array_bytes(MAX_JSON_DEPTH + 1);
                assert!(parse_raw_value(&boundary_exceeded).is_err());
                assert!(
                    deserialize_unbounded_slice::<serde::de::IgnoredAny>(&boundary_exceeded)
                        .is_err()
                );
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn parses_1024_deep_nested_arrays_on_2mib_stack() {
        std::thread::Builder::new()
            .name("json-stacker-1024".into())
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let valid = nested_array_bytes(1_024);
                let valid_str = std::str::from_utf8(&valid).unwrap();
                let raw = parse_raw_value(&valid).expect("1,024-deep raw JSON must parse");
                assert_eq!(raw.get().len(), valid.len());

                let value: serde_json::Value = deserialize_unbounded_slice(&valid)
                    .expect("1,024-deep Value slice must parse on 2 MiB stack");
                assert!(value.is_array());

                let from_str_value: serde_json::Value = deserialize_unbounded_str(valid_str)
                    .expect("1,024-deep Value str must parse on 2 MiB stack");
                assert!(from_str_value.is_array());

                let at_cap = nested_array_bytes(MAX_JSON_DEPTH);
                assert!(parse_raw_value(&at_cap).is_ok());
                assert!(deserialize_unbounded_slice::<serde::de::IgnoredAny>(&at_cap).is_ok());
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn brackets_in_strings_and_flat_siblings_do_not_trip_depth_cap() {
        let mut string_payload = String::from("\"escaped \\\" \\\\ ");
        string_payload.extend(std::iter::repeat_n('[', 3_000));
        string_payload.extend(std::iter::repeat_n('{', 3_000));
        string_payload.push('"');
        assert!(parse_raw_value(string_payload.as_bytes()).is_ok());
        let decoded: String = deserialize_unbounded_str(&string_payload).unwrap();
        assert!(decoded.contains("[[[["));

        let mut siblings = String::from("[");
        for idx in 0..3_000 {
            if idx > 0 {
                siblings.push(',');
            }
            siblings.push_str("{}");
        }
        siblings.push(']');
        assert!(parse_raw_value(siblings.as_bytes()).is_ok());
        let arr: Vec<serde_json::Value> = deserialize_unbounded_str(&siblings).unwrap();
        assert_eq!(arr.len(), 3_000);
    }
}
