//! Pi's model-facing MCP CallToolResult envelope and nested schema references.
use serde::ser::SerializeMap;
use serde::{Serialize, Serializer};
use serde_json::Value;
use serde_json::value::RawValue;
use std::sync::Arc;
use std::sync::OnceLock;

use pi_core::json::{StackSafeValue, parse_raw_value};

pub(super) fn result_schema_raw(structured: Option<&Arc<RawValue>>) -> Arc<RawValue> {
    struct Properties<'a> {
        structured: Option<&'a RawValue>,
    }
    impl Serialize for Properties<'_> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let mut map = serializer.serialize_map(Some(3))?;
            map.serialize_entry("content", content_schema())?;
            match self.structured {
                Some(structured) => map.serialize_entry("structuredContent", structured)?,
                None => map.serialize_entry("structuredContent", empty_schema())?,
            }
            map.serialize_entry("isError", boolean_schema())?;
            map.end()
        }
    }
    struct Envelope<'a> {
        structured: Option<&'a RawValue>,
    }
    impl Serialize for Envelope<'_> {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let mut map = serializer.serialize_map(Some(4))?;
            map.serialize_entry("type", "object")?;
            map.serialize_entry(
                "properties",
                &Properties {
                    structured: self.structured,
                },
            )?;
            map.serialize_entry("required", &["content"])?;
            map.serialize_entry("additionalProperties", &true)?;
            map.end()
        }
    }
    let structured = structured.map(|structured| {
        let mut value: StackSafeValue = pi_core::json::deserialize_unbounded_str(structured.get())
            .expect("MCP structured result schema is valid JSON");
        relocate_in_place(&mut value);
        value
            .to_arc_raw_value()
            .expect("relocated MCP structured result schema is valid JSON")
    });
    let bytes = serde_json::to_vec(&Envelope {
        structured: structured.as_deref(),
    })
    .expect("MCP result schema serializes");
    parse_raw_value(&bytes).expect("MCP result schema is valid JSON")
}

fn content_schema() -> &'static RawValue {
    static VALUE: OnceLock<Box<RawValue>> = OnceLock::new();
    VALUE
        .get_or_init(|| {
            RawValue::from_string(r#"{"type":"array","items":{"type":"object","properties":{"type":{"enum":["text","image","audio","resource_link","resource"]},"text":{"type":"string"},"data":{"type":"string"},"mimeType":{"type":"string"}},"required":["type"],"additionalProperties":true}}"#.to_owned())
                .expect("static MCP content schema is valid")
        })
        .as_ref()
}

fn empty_schema() -> &'static RawValue {
    static VALUE: OnceLock<Box<RawValue>> = OnceLock::new();
    VALUE
        .get_or_init(|| RawValue::from_string("{}".to_owned()).expect("empty object is valid"))
        .as_ref()
}

fn boolean_schema() -> &'static RawValue {
    static VALUE: OnceLock<Box<RawValue>> = OnceLock::new();
    VALUE
        .get_or_init(|| {
            RawValue::from_string(r#"{"type":"boolean"}"#.to_owned())
                .expect("static boolean schema is valid")
        })
        .as_ref()
}

fn relocate_in_place(root: &mut Value) {
    let mut stack = vec![root];
    while let Some(current) = stack.pop() {
        match current {
            Value::Array(items) => {
                stack.extend(items.iter_mut());
            }
            Value::Object(values) => {
                for (key, value) in values.iter_mut() {
                    if key == "$ref"
                        && let Some(reference) = value.as_str()
                        && (reference == "#" || reference.starts_with("#/"))
                    {
                        *value = Value::String(format!(
                            "#/properties/structuredContent{}",
                            &reference[1..]
                        ));
                    } else if matches!(key.as_str(), "const" | "enum" | "default" | "examples") {
                        // Data can contain keys named $ref; those are not schema references.
                    } else if matches!(
                        key.as_str(),
                        "properties"
                            | "patternProperties"
                            | "dependentSchemas"
                            | "dependencies"
                            | "$defs"
                            | "definitions"
                    ) {
                        if let Value::Object(map) = value {
                            stack.extend(map.values_mut());
                        } else {
                            stack.push(value);
                        }
                    } else {
                        stack.push(value);
                    }
                }
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn raw(value: &Value) -> Arc<RawValue> {
        parse_raw_value(&serde_json::to_vec(value).unwrap()).unwrap()
    }

    fn schema(structured: Option<Value>) -> Value {
        let structured = structured.as_ref().map(raw);
        serde_json::from_str(result_schema_raw(structured.as_ref()).get()).unwrap()
    }

    #[test]
    fn envelope_matches_the_typescript_oracle() {
        let cases: Value =
            serde_json::from_str(include_str!("../../tests/fixtures/output-schemas.json")).unwrap();
        for case in cases.as_array().unwrap() {
            let input = (!case["schema"].is_null()).then(|| case["schema"].clone());
            assert_eq!(schema(input), case["expected"]);
        }
    }

    #[test]
    fn wraps_remote_output_and_relocates_only_schema_references() {
        let wrapped = schema(Some(json!({
            "$defs":{"Item":{"type":"string"}},
            "properties":{"$ref":{"$ref":"#/$defs/Item"},"self":{"$ref":"#"}},
            "const":{"$ref":"#/literal"}, "examples":[{"$ref":"#/literal"}],
            "anyOf":[{"$ref":"https://example.test/schema"}]
        })));
        assert_eq!(wrapped["required"], json!(["content"]));
        let inner = &wrapped["properties"]["structuredContent"];
        assert_eq!(
            inner["properties"]["$ref"]["$ref"],
            "#/properties/structuredContent/$defs/Item"
        );
        assert_eq!(
            inner["properties"]["self"]["$ref"],
            "#/properties/structuredContent"
        );
        assert_eq!(inner["const"]["$ref"], "#/literal");
        assert_eq!(inner["examples"][0]["$ref"], "#/literal");
        assert_eq!(inner["anyOf"][0]["$ref"], "https://example.test/schema");
        assert_eq!(schema(None)["properties"]["structuredContent"], json!({}));
    }

    #[test]
    fn relocates_25k_deep_output_schema_on_2mib_stack() {
        std::thread::Builder::new()
            .name("mcp-schema-25k".into())
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let depth = 25_000;
                let mut schema_text = String::with_capacity(depth * 2 + 48);
                schema_text.extend(std::iter::repeat_n('[', depth));
                schema_text.push_str(r##"{"$ref":"#/$defs/Leaf"}"##);
                schema_text.extend(std::iter::repeat_n(']', depth));
                let input = parse_raw_value(schema_text.as_bytes()).unwrap();

                let relocated = result_schema_raw(Some(&input));
                assert!(
                    relocated
                        .get()
                        .contains(r##""$ref":"#/properties/structuredContent/$defs/Leaf""##)
                );
            })
            .unwrap()
            .join()
            .unwrap();
    }
}
