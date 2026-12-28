use std::sync::Arc;

use crate::{ContentBlock, Usage};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolSchemaStrict {
    Prefer,
    Require,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum GrammarFormat {
    #[serde(rename = "openai_lark")]
    OpenAiLark,
    #[serde(rename = "openai_regex")]
    OpenAiRegex,
}

/// Requested provider-side argument sampling, independent of execution validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConstrainedSampling {
    Disabled,
    JsonSchema {
        strict: ToolSchemaStrict,
    },
    Grammar {
        variants: std::collections::BTreeMap<GrammarFormat, String>,
    },
}

impl Serialize for ConstrainedSampling {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Disabled => false.serialize(serializer),
            Self::JsonSchema { strict } => {
                serde_json::json!({"type":"json_schema","strict":strict}).serialize(serializer)
            }
            Self::Grammar { variants } => {
                serde_json::json!({"type":"grammar","variants":variants}).serialize(serializer)
            }
        }
    }
}

impl<'de> Deserialize<'de> for ConstrainedSampling {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(tag = "type", rename_all = "snake_case")]
        enum Config {
            JsonSchema {
                strict: ToolSchemaStrict,
            },
            Grammar {
                variants: std::collections::BTreeMap<GrammarFormat, String>,
            },
        }
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Wire {
            Disabled(bool),
            Config(Config),
        }
        match Wire::deserialize(deserializer)? {
            Wire::Disabled(false) => Ok(Self::Disabled),
            Wire::Disabled(true) => Err(serde::de::Error::custom(
                "constrained sampling boolean must be false",
            )),
            Wire::Config(Config::JsonSchema { strict }) => Ok(Self::JsonSchema { strict }),
            Wire::Config(Config::Grammar { variants }) => Ok(Self::Grammar { variants }),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolReplay {
    #[default]
    Never,
    Safe,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ToolExecutionMode {
    Sequential,
    #[default]
    Parallel,
}

#[derive(Debug, Clone)]
pub struct ToolSpec {
    pub name: String,
    pub label: String,
    pub description: String,
    pub parameters: Arc<RawValue>,
    pub output_schema: Option<Arc<RawValue>>,
    pub constrained_sampling: Option<ConstrainedSampling>,
    pub execution_mode: ToolExecutionMode,
    pub prompt_snippet: Option<String>,
    pub prompt_guidelines: Vec<String>,
}

/// A model-visible tool definition carried by the transcript. Executable and
/// presentation-only metadata intentionally stays on `ToolSpec`.
impl PartialEq for ToolSpec {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
            && self.label == other.label
            && self.description == other.description
            && self.parameters.get() == other.parameters.get()
            && option_document_eq(&self.output_schema, &other.output_schema)
            && self.constrained_sampling == other.constrained_sampling
            && self.execution_mode == other.execution_mode
            && self.prompt_snippet == other.prompt_snippet
            && self.prompt_guidelines == other.prompt_guidelines
    }
}

#[derive(Debug, Clone)]
pub struct ToolDeclaration {
    pub name: String,
    pub description: String,
    pub parameters: Arc<RawValue>,
    pub constrained_sampling: Option<ConstrainedSampling>,
    pub unknown_fields: Option<Box<std::collections::BTreeMap<Box<str>, Box<RawValue>>>>,
}

impl Serialize for ToolDeclaration {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;

        let extra_len = self.unknown_fields.as_ref().map_or(0, |extra| extra.len());
        let len = 3 + usize::from(self.constrained_sampling.is_some()) + extra_len;
        let mut map = serializer.serialize_map(Some(len))?;
        map.serialize_entry("name", &self.name)?;
        map.serialize_entry("description", &self.description)?;
        map.serialize_entry("parameters", &self.parameters)?;
        if let Some(constrained_sampling) = &self.constrained_sampling {
            map.serialize_entry("constrainedSampling", constrained_sampling)?;
        }
        if let Some(extra) = &self.unknown_fields {
            for (key, value) in extra.iter() {
                map.serialize_entry(key.as_ref(), value.as_ref())?;
            }
        }
        map.end()
    }
}

impl<'de> Deserialize<'de> for ToolDeclaration {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use std::borrow::Cow;
        use std::collections::BTreeMap;

        struct ToolDeclarationVisitor;
        impl<'de> serde::de::Visitor<'de> for ToolDeclarationVisitor {
            type Value = ToolDeclaration;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a tool declaration object")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut name: Option<String> = None;
                let mut description: Option<String> = None;
                let mut parameters: Option<Arc<RawValue>> = None;
                let mut constrained_sampling: Option<Option<ConstrainedSampling>> = None;
                let mut unknown_fields: Option<Box<BTreeMap<Box<str>, Box<RawValue>>>> = None;

                while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                    match key.as_ref() {
                        "name" => {
                            if name.is_some() {
                                return Err(serde::de::Error::duplicate_field("name"));
                            }
                            name = Some(map.next_value()?);
                        }
                        "description" => {
                            if description.is_some() {
                                return Err(serde::de::Error::duplicate_field("description"));
                            }
                            description = Some(map.next_value()?);
                        }
                        "parameters" => {
                            if parameters.is_some() {
                                return Err(serde::de::Error::duplicate_field("parameters"));
                            }
                            parameters = Some(map.next_value()?);
                        }
                        "constrainedSampling" => {
                            if constrained_sampling.is_some() {
                                return Err(serde::de::Error::duplicate_field(
                                    "constrainedSampling",
                                ));
                            }
                            constrained_sampling = Some(map.next_value()?);
                        }
                        _ => {
                            let value: Box<RawValue> = map.next_value()?;
                            unknown_fields
                                .get_or_insert_with(|| Box::new(BTreeMap::new()))
                                .insert(key.into_owned().into_boxed_str(), value);
                        }
                    }
                }

                Ok(ToolDeclaration {
                    name: name.ok_or_else(|| serde::de::Error::missing_field("name"))?,
                    description: description
                        .ok_or_else(|| serde::de::Error::missing_field("description"))?,
                    parameters: parameters
                        .ok_or_else(|| serde::de::Error::missing_field("parameters"))?,
                    constrained_sampling: constrained_sampling.flatten(),
                    unknown_fields,
                })
            }
        }

        deserializer.deserialize_map(ToolDeclarationVisitor)
    }
}

impl PartialEq for ToolDeclaration {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
            && self.description == other.description
            && self.parameters.get() == other.parameters.get()
            && self.constrained_sampling == other.constrained_sampling
            && match (&self.unknown_fields, &other.unknown_fields) {
                (None, None) => true,
                (Some(left), Some(right)) => {
                    left.len() == right.len()
                        && left
                            .iter()
                            .zip(right.iter())
                            .all(|((lk, lv), (rk, rv))| lk == rk && lv.get() == rv.get())
                }
                _ => false,
            }
    }
}

impl From<&ToolSpec> for ToolDeclaration {
    fn from(spec: &ToolSpec) -> Self {
        Self {
            name: spec.name.clone(),
            description: spec.description.clone(),
            parameters: spec.parameters.clone(),
            constrained_sampling: spec.constrained_sampling.clone(),
            unknown_fields: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolReference {
    pub name: String,
}

#[derive(Debug, Clone)]
pub struct ToolResult {
    pub content: Vec<ContentBlock>,
    pub structured_content: Option<Arc<RawValue>>,
    pub details: Option<Arc<RawValue>>,
    pub usage: Option<Box<Usage>>,
    pub added_tool_names: Option<Vec<String>>,
    pub is_error: bool,
    pub terminate: bool,
}

impl PartialEq for ToolResult {
    fn eq(&self, other: &Self) -> bool {
        self.content == other.content
            && option_document_eq(&self.structured_content, &other.structured_content)
            && option_document_eq(&self.details, &other.details)
            && self.usage == other.usage
            && self.added_tool_names == other.added_tool_names
            && self.is_error == other.is_error
            && self.terminate == other.terminate
    }
}

impl ToolResult {
    pub fn text(text: impl Into<String>) -> Self {
        Self {
            content: vec![ContentBlock::Text(crate::TextContent::new(text))],
            structured_content: None,
            details: None,
            usage: None,
            added_tool_names: None,
            is_error: false,
            terminate: false,
        }
    }

    pub fn error(text: impl Into<String>) -> Self {
        Self {
            is_error: true,
            ..Self::text(text)
        }
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolUpdate {
    pub content: Vec<ContentBlock>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Arc<RawValue>>,
}

impl PartialEq for ToolUpdate {
    fn eq(&self, other: &Self) -> bool {
        self.content == other.content && option_document_eq(&self.details, &other.details)
    }
}

fn option_document_eq(left: &Option<Arc<RawValue>>, right: &Option<Arc<RawValue>>) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => left.get() == right.get(),
        (None, None) => true,
        _ => false,
    }
}

#[cfg(test)]
mod raw_contract_tests {
    use super::*;
    use crate::json::parse_raw_value;

    fn document(raw: &str) -> Arc<RawValue> {
        parse_raw_value(raw.as_bytes()).unwrap()
    }

    #[test]
    fn tool_contracts_retain_canonical_raw_documents() {
        let parameters = document(r#"{"type":"object","future":[[[0]]]}"#);
        let spec = ToolSpec {
            name: "raw".into(),
            label: "Raw".into(),
            description: "raw contract".into(),
            parameters: parameters.clone(),
            output_schema: None,
            constrained_sampling: None,
            execution_mode: ToolExecutionMode::Parallel,
            prompt_snippet: None,
            prompt_guidelines: Vec::new(),
        };
        assert!(Arc::ptr_eq(&spec.parameters, &parameters));

        let details = document(r#"{"vendor":{"deep":[[[1]]]}}"#);
        let result = ToolResult {
            content: Vec::new(),
            structured_content: None,
            details: Some(details.clone()),
            usage: None,
            added_tool_names: None,
            is_error: false,
            terminate: false,
        };
        assert!(Arc::ptr_eq(result.details.as_ref().unwrap(), &details));
    }

    #[test]
    fn tool_contract_equality_uses_exact_raw_values() {
        let left = ToolDeclaration {
            name: "raw".into(),
            description: "raw contract".into(),
            parameters: document(r#"{"a":1,"b":2}"#),
            constrained_sampling: None,
            unknown_fields: None,
        };
        let right = ToolDeclaration {
            name: "raw".into(),
            description: "raw contract".into(),
            parameters: document(r#"{ "b" : 2, "a" : 1 }"#),
            constrained_sampling: None,
            unknown_fields: None,
        };

        assert_ne!(left, right);
    }
}
