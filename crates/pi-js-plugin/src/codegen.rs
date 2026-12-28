//! Rust-owned `schemars` -> TypeScript protocol generator for `packages/pi/src/protocol/generated.d.ts`.

use schemars::{JsonSchema, schema_for};
use serde_json::{Map, Value};

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub enum HostModeSchema {
    Tui,
    Print,
    Json,
    Rpc,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub enum InvocationKindSchema {
    Tool,
    ToolPrepareArguments,
    Command,
    AgentHook,
    ProviderHook,
    ProviderStream,
    ProviderRefreshModels,
    #[serde(rename = "providerOAuth")]
    ProviderOAuth,
    SessionHook,
    UserBash,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub enum ToolExecutionModeSchema {
    Parallel,
    Sequential,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub enum ResourceDiscoverReasonSchema {
    Startup,
    Reload,
}

#[derive(JsonSchema)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
#[allow(dead_code)]
pub enum McpServerMutationSchema {
    Register {
        extension_path: String,
        name: String,
        config: Map<String, Value>,
    },
    Unregister {
        extension_path: String,
        name: String,
    },
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct ProjectTrustRequestSchema {
    pub agent_dir: String,
    pub cwd: String,
    pub extension_paths: Vec<String>,
    pub mode: HostModeSchema,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct ProjectTrustErrorSchema {
    pub path: String,
    pub message: String,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct ProjectTrustOutcomeSchema {
    pub decision: Option<String>,
    pub remember: bool,
    pub errors: Vec<ProjectTrustErrorSchema>,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct GenerationRequestSchema {
    pub project_trusted: bool,
    pub agent_dir: String,
    pub extension_paths: Vec<String>,
    pub output_pad: u8,
    pub show_images: bool,
    pub mode: HostModeSchema,
    pub cwd: String,
    pub workspace: Option<Value>,
    pub flag_values: Map<String, Value>,
    pub mcp_server_mutations: Vec<McpServerMutationSchema>,
    pub mcp_servers_changed: bool,
    pub reason: ResourceDiscoverReasonSchema,
    pub offline: bool,
    pub settings: Map<String, Value>,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct HookBatchCallbackSchema {
    pub callback_id: String,
    pub context: Map<String, Value>,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct InvocationSchema {
    pub invocation_id: String,
    pub generation_id: String,
    pub callback_id: String,
    pub kind: InvocationKindSchema,
    pub payload: Map<String, Value>,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct HookBatchInvocationSchema {
    pub invocation_id: String,
    pub generation_id: String,
    pub hook: String,
    pub callbacks: Vec<HookBatchCallbackSchema>,
    pub event: Map<String, Value>,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct ContextHookBatchInvocationSchema {
    pub invocation_id: String,
    pub generation_id: String,
    pub callbacks: Vec<HookBatchCallbackSchema>,
    pub messages: Vec<Map<String, Value>>,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct StreamHookBatchInvocationSchema {
    pub invocation_id: String,
    pub generation_id: String,
    pub callbacks: Vec<HookBatchCallbackSchema>,
    pub stream_id: String,
    pub initial_message: Option<Map<String, Value>>,
    pub update: Map<String, Value>,
}

#[derive(JsonSchema)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
#[allow(dead_code)]
pub enum HostOperationSchema {
    PrepareGeneration {
        request: GenerationRequestSchema,
    },
    EvaluateProjectTrust {
        request: ProjectTrustRequestSchema,
    },
    SnapshotHooks {
        generation_id: String,
        hook: String,
    },
    Invoke {
        invocation: InvocationSchema,
    },
    InvokeHookBatch {
        invocation: HookBatchInvocationSchema,
    },
    InvokeContextHookBatch {
        invocation: ContextHookBatchInvocationSchema,
    },
    InvokeStreamHookBatch {
        invocation: StreamHookBatchInvocationSchema,
    },
    ReleaseStream {
        generation_id: String,
        stream_id: String,
    },
    Cancel {
        invocation_id: String,
    },
    RetireGeneration {
        generation_id: String,
    },
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct HookManifestSchema {
    pub name: String,
    pub callback_id: String,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct ToolNamespaceSchema {
    pub name: String,
    pub aliases: Option<Vec<String>>,
    pub description: Option<String>,
    pub instructions: Option<String>,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct ToolManifestSchema {
    pub callback_id: String,
    pub prepare_callback_id: Option<String>,
    pub name: String,
    pub label: String,
    pub description: String,
    pub parameters: Map<String, Value>,
    pub prompt_snippet: Option<String>,
    pub prompt_guidelines: Vec<String>,
    pub namespace: Option<ToolNamespaceSchema>,
    pub execution_mode: ToolExecutionModeSchema,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct CommandSourceInfoSchema {
    pub path: String,
    pub source: String,
    pub scope: String,
    pub origin: String,
    pub base_dir: Option<String>,
    pub changelog_path: Option<String>,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct CommandManifestSchema {
    pub callback_id: String,
    pub name: String,
    pub invocation_name: String,
    pub description: String,
    pub argument_hint: Option<String>,
    pub source_info: Option<CommandSourceInfoSchema>,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct ProviderOAuthManifestSchema {
    pub display_name: Option<String>,
    pub login_callback_id: Option<String>,
    pub refresh_token_callback_id: Option<String>,
    pub get_api_key_callback_id: Option<String>,
    pub modify_models_callback_id: Option<String>,
    pub is_subscription: Option<bool>,
    pub uses_callback_server: Option<bool>,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct ProviderRegistrationManifestSchema {
    pub plugin_id: String,
    pub path: String,
    pub name: String,
    pub config: Map<String, Value>,
    pub stream_simple_callback_id: Option<String>,
    pub refresh_models_callback_id: Option<String>,
    pub oauth: Option<ProviderOAuthManifestSchema>,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct McpServerRegistrationManifestSchema {
    pub plugin_id: String,
    pub path: String,
    pub name: String,
    pub config: Map<String, Value>,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct AgentPluginManifestSchema {
    pub id: String,
    pub tools: Vec<ToolManifestSchema>,
    pub commands: Vec<CommandManifestSchema>,
    pub hooks: Vec<HookManifestSchema>,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct ProviderPluginManifestSchema {
    pub id: String,
    pub hooks: Vec<HookManifestSchema>,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct SessionPluginManifestSchema {
    pub id: String,
    pub hooks: Vec<HookManifestSchema>,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct ExtensionDiagnosticSchema {
    pub plugin_id: String,
    pub path: String,
    pub feature: String,
    pub status: String,
    pub message: String,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct DiscoveredResourcesSchema {
    pub skill_paths: Vec<String>,
    pub prompt_paths: Vec<String>,
    pub theme_paths: Vec<String>,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct GenerationManifestSchema {
    pub generation_id: String,
    pub dynamic_hooks: bool,
    pub active_hook_mask: Option<u64>,
    pub agent_plugins: Vec<AgentPluginManifestSchema>,
    pub provider_plugins: Vec<ProviderPluginManifestSchema>,
    pub provider_registrations: Vec<ProviderRegistrationManifestSchema>,
    pub mcp_server_registrations: Vec<McpServerRegistrationManifestSchema>,
    pub session_plugins: Vec<SessionPluginManifestSchema>,
    pub discovered_resources: DiscoveredResourcesSchema,
    pub diagnostics: Vec<ExtensionDiagnosticSchema>,
}

#[derive(JsonSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
struct ProtocolRoot {
    host_operation: HostOperationSchema,
    generation_manifest: GenerationManifestSchema,
    project_trust_outcome: ProjectTrustOutcomeSchema,
}

/// Renders deterministic TypeScript protocol declarations from Rust `schemars` schemas.
pub fn render_js_protocol_typescript() -> String {
    let root_value = serde_json::to_value(schema_for!(ProtocolRoot)).expect("serialize schema");
    let mut out = String::new();
    out.push_str(
        "// @generated by `crates/pi-js-plugin/src/codegen.rs` from Rust `schemars` definitions.\n",
    );
    out.push_str("// Do not edit by hand. Regenerate with `PI_JS_UPDATE_SCHEMA=1 cargo test -p pi-js-plugin --test protocol_codegen`.\n\n");

    let defs = root_value
        .get("$defs")
        .and_then(Value::as_object)
        .expect("schemars $defs");
    let mut names: Vec<&String> = defs.keys().collect();
    names.sort();
    for name in names {
        let ts_name = name.strip_suffix("Schema").unwrap_or(name);
        let rendered = render_schema(&defs[name], 0);
        out.push_str(&format!("export type {ts_name} = {rendered};\n\n"));
    }
    out
}

fn render_schema(schema: &Value, indent: usize) -> String {
    if let Some(reference) = schema.get("$ref").and_then(Value::as_str) {
        let raw = reference.rsplit('/').next().unwrap_or("unknown");
        return raw.strip_suffix("Schema").unwrap_or(raw).to_string();
    }
    if let Some(const_val) = schema.get("const") {
        return serde_json::to_string(const_val).unwrap_or_else(|_| "unknown".to_string());
    }
    if let Some(enum_vals) = schema.get("enum").and_then(Value::as_array) {
        let parts: Vec<String> = enum_vals
            .iter()
            .map(|v| serde_json::to_string(v).unwrap_or_else(|_| "unknown".to_string()))
            .collect();
        return parts.join(" | ");
    }
    if let Some(one_of) = schema
        .get("oneOf")
        .or_else(|| schema.get("anyOf"))
        .and_then(Value::as_array)
    {
        let parts: Vec<String> = one_of.iter().map(|s| render_schema(s, indent)).collect();
        return parts.join(" | ");
    }
    if let Some(ty) = schema.get("type") {
        if let Some(arr) = ty.as_array() {
            let parts: Vec<String> = arr
                .iter()
                .filter_map(Value::as_str)
                .map(|t| match t {
                    "null" => "null".to_string(),
                    "string" => "string".to_string(),
                    "boolean" => "boolean".to_string(),
                    "integer" | "number" => "number".to_string(),
                    "array" => render_array(schema, indent),
                    "object" => render_object(schema, indent),
                    _ => "unknown".to_string(),
                })
                .collect();
            return parts.join(" | ");
        }
        if let Some(t) = ty.as_str() {
            return match t {
                "null" => "null".to_string(),
                "string" => "string".to_string(),
                "boolean" => "boolean".to_string(),
                "integer" | "number" => "number".to_string(),
                "array" => render_array(schema, indent),
                "object" => render_object(schema, indent),
                _ => "unknown".to_string(),
            };
        }
    }
    if schema.get("properties").is_some() {
        return render_object(schema, indent);
    }
    "unknown".to_string()
}

fn render_array(schema: &Value, indent: usize) -> String {
    match schema.get("items") {
        Some(items) => {
            let inner = render_schema(items, indent);
            if inner.contains(" | ") {
                format!("({inner})[]")
            } else {
                format!("{inner}[]")
            }
        }
        None => "unknown[]".to_string(),
    }
}

fn render_object(schema: &Value, indent: usize) -> String {
    let Some(props) = schema.get("properties").and_then(Value::as_object) else {
        return "Record<string, unknown>".to_string();
    };
    let required: std::collections::HashSet<&str> = schema
        .get("required")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    let pad = "  ".repeat(indent + 1);
    let close_pad = "  ".repeat(indent);
    let mut keys: Vec<&String> = props.keys().collect();
    keys.sort();
    let mut lines = Vec::with_capacity(keys.len());
    for key in keys {
        let mut field_ts = render_schema(&props[key], indent + 1);
        let is_nullable = field_ts.contains(" | null") || field_ts.starts_with("null | ");
        let is_req = required.contains(key.as_str()) && !is_nullable;
        if is_nullable {
            field_ts = field_ts.replace(" | null", "").replace("null | ", "");
        }
        let opt = if is_req { "" } else { "?" };
        lines.push(format!("{pad}{key}{opt}: {field_ts};"));
    }
    format!("{{\n{}\n{close_pad}}}", lines.join("\n"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manifest::{
        JsGenerationRequest, JsHookBatchInvocation, JsInvocation, JsInvocationKind,
        JsProjectTrustDecision, JsProjectTrustOutcome, JsProjectTrustRequest,
    };
    use pi_contract::PresentationMode;
    use std::collections::BTreeSet;

    fn schema_property_keys<T: JsonSchema>() -> BTreeSet<String> {
        let root = serde_json::to_value(schema_for!(T)).unwrap();
        root.get("properties")
            .and_then(Value::as_object)
            .map(|m| m.keys().cloned().collect())
            .unwrap_or_default()
    }

    fn serialized_keys<T: serde::Serialize>(val: &T) -> BTreeSet<String> {
        serde_json::to_value(val)
            .unwrap()
            .as_object()
            .map(|m| m.keys().cloned().collect())
            .unwrap_or_default()
    }

    #[test]
    fn live_wire_structs_conform_to_codegen_schemas() {
        let trust_req = JsProjectTrustRequest {
            agent_dir: "/tmp/agent".into(),
            cwd: "/tmp/cwd".into(),
            extension_paths: vec!["ext.ts".into()],
            mode: PresentationMode::Tui,
        };
        let schema_keys = schema_property_keys::<ProjectTrustRequestSchema>();
        assert_eq!(serialized_keys(&trust_req), schema_keys);

        let trust_out = JsProjectTrustOutcome {
            decision: Some(JsProjectTrustDecision::Yes),
            remember: true,
            errors: Vec::new(),
        };
        let out_schema_keys = schema_property_keys::<ProjectTrustOutcomeSchema>();
        for key in serialized_keys(&trust_out) {
            assert!(
                out_schema_keys.contains(&key),
                "JsProjectTrustOutcome field `{key}` missing from ProjectTrustOutcomeSchema"
            );
        }

        let gen_req = JsGenerationRequest {
            project_trusted: true,
            agent_dir: "/tmp/agent".into(),
            extension_paths: vec![],
            output_pad: 0,
            show_images: false,
            mode: PresentationMode::Tui,
            cwd: "/tmp/cwd".into(),
            workspace: None,
            flag_values: Default::default(),
            mcp_server_mutations: vec![],
            mcp_servers_changed: false,
            reason: crate::manifest::JsResourceDiscoverReason::Startup,
            offline: false,
            settings: Default::default(),
        };
        let gen_schema_keys = schema_property_keys::<GenerationRequestSchema>();
        for key in serialized_keys(&gen_req) {
            assert!(
                gen_schema_keys.contains(&key),
                "JsGenerationRequest field `{key}` missing from GenerationRequestSchema"
            );
        }

        let inv = JsInvocation {
            invocation_id: "i1".into(),
            generation_id: "g1".into(),
            callback_id: "c1".into(),
            kind: JsInvocationKind::Tool,
            payload: Default::default(),
        };
        assert_eq!(
            serialized_keys(&inv),
            schema_property_keys::<InvocationSchema>()
        );

        let batch = JsHookBatchInvocation {
            invocation_id: "i2".into(),
            generation_id: "g1".into(),
            hook: "context".into(),
            callbacks: vec![],
            event: serde_json::json!({}),
        };
        assert_eq!(
            serialized_keys(&batch),
            schema_property_keys::<HookBatchInvocationSchema>()
        );
    }
}
