//! Additive-evolution-safe JSON wire envelopes crossing Stable C-ABI v1.
//!
//! Every request/response type intentionally omits `deny_unknown_fields` and provides
//! sensible `#[serde(default)]` defaults so plugins compiled against older or newer
//! minor protocol revisions interoperate without recompilation.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

#[cfg(feature = "provider-abi")]
use pi_core::ModelId;
use pi_core::{
    AssistantMessage, ConstrainedSampling, ContentBlock, ContextCategory, Environment,
    ImageContent, Message, ModelSpec, PromptContribution, ProviderId, ThinkingLevel, ToolCall,
    ToolCallId, ToolExecutionMode, ToolReplay, ToolResult, ToolResultMessage, ToolSpec, Usage,
};
use pi_plugin::{
    BoundaryResult, BoundaryState, CommandOutcome, CommandSpec, InputSource,
    InputStreamingBehavior, NoticeLevel, PluginContextError, PresentationMode, SessionIdentity,
    SessionShutdownReason, SessionStartReason, SessionSwitchReason, ToolDiscovery, ToolExposure,
    ToolNamespace, ToolOrigin, ToolSecurityProfile, UiCommand, UiCompletion, UiDialogRequest,
    UiDialogResponse, UiNotification, UiSurfaceEvent, UiSurfaceFrame, UiSurfaceSnapshot,
    UserBashResult,
};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

/// Round-trips deserialization through `serde_json::Value` -> JSON string -> `serde_json::from_str`
/// so types embedding `serde_json::value::RawValue` (e.g., `Message`, `AssistantMessage`,
/// `ToolCall`, `ToolResultMessage`, `StreamEvent`, `ProviderRequestWire`) decode cleanly even
/// inside `#[serde(tag = "...")]` internally-tagged enums (where serde buffers fields into
/// `serde::__private::de::Content`, which cannot deserialize `RawValue`).
mod serde_via_json_value {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S, T>(value: &T, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
        T: Serialize,
    {
        value.serialize(serializer)
    }

    pub fn deserialize<'de, D, T>(deserializer: D) -> Result<T, D::Error>
    where
        D: Deserializer<'de>,
        T: for<'a> Deserialize<'a>,
    {
        let val = serde_json::Value::deserialize(deserializer)?;
        let json = serde_json::to_string(&val).map_err(serde::de::Error::custom)?;
        serde_json::from_str(&json).map_err(serde::de::Error::custom)
    }
}

// ---- Environment serialization ----

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct PrepareEnvelope {
    pub env: BTreeMap<String, serde_json::Value>,
}

pub fn env_to_map(env: &Environment) -> BTreeMap<String, serde_json::Value> {
    let mut map = BTreeMap::new();
    for (key, raw) in env.metadata_entries() {
        if let Ok(value) = serde_json::from_str::<serde_json::Value>(raw.get()) {
            map.insert(key.to_string(), value);
        }
    }
    map
}

pub fn map_to_env(map: &BTreeMap<String, serde_json::Value>) -> Environment {
    if map.is_empty() {
        return Environment::empty();
    }
    let mut builder = Environment::builder();
    for (key, value) in map {
        if let Ok(next) = builder.metadata(key, value) {
            builder = next;
        } else {
            return Environment::empty();
        }
    }
    builder.build()
}

// ---- Describe envelopes ----

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ToolSpecWire {
    pub name: String,
    pub label: String,
    pub description: String,
    pub parameters: serde_json::Value,
    pub output_schema: Option<serde_json::Value>,
    pub constrained_sampling: Option<ConstrainedSampling>,
    pub execution_mode: ToolExecutionMode,
    pub prompt_snippet: Option<String>,
    pub prompt_guidelines: Vec<String>,
}

impl Default for ToolSpecWire {
    fn default() -> Self {
        Self {
            name: String::new(),
            label: String::new(),
            description: String::new(),
            parameters: serde_json::json!({"type": "object"}),
            output_schema: None,
            constrained_sampling: None,
            execution_mode: ToolExecutionMode::Parallel,
            prompt_snippet: None,
            prompt_guidelines: Vec::new(),
        }
    }
}

impl From<&ToolSpec> for ToolSpecWire {
    fn from(spec: &ToolSpec) -> Self {
        Self {
            name: spec.name.clone(),
            label: spec.label.clone(),
            description: spec.description.clone(),
            parameters: serde_json::from_str(spec.parameters.get())
                .unwrap_or_else(|_| serde_json::json!({"type": "object"})),
            output_schema: spec
                .output_schema
                .as_deref()
                .and_then(|raw| serde_json::from_str(raw.get()).ok()),
            constrained_sampling: spec.constrained_sampling.clone(),
            execution_mode: spec.execution_mode,
            prompt_snippet: spec.prompt_snippet.clone(),
            prompt_guidelines: spec.prompt_guidelines.clone(),
        }
    }
}

impl ToolSpecWire {
    pub fn into_tool_spec(self) -> ToolSpec {
        let parameters = serde_json::value::to_raw_value(&self.parameters)
            .map(Arc::from)
            .unwrap_or_else(|_| {
                pi_core::json::parse_raw_value(br#"{"type":"object"}"#).expect("valid raw object")
            });
        let output_schema = self
            .output_schema
            .and_then(|v| serde_json::value::to_raw_value(&v).ok())
            .map(Arc::from);
        ToolSpec {
            name: self.name,
            label: self.label,
            description: self.description,
            parameters,
            output_schema,
            constrained_sampling: self.constrained_sampling,
            execution_mode: self.execution_mode,
            prompt_snippet: self.prompt_snippet,
            prompt_guidelines: self.prompt_guidelines,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ToolDiscoveryWire {
    pub origin: String,
    pub exposure: String,
    pub namespace: Option<ToolNamespace>,
}

impl From<&ToolDiscovery> for ToolDiscoveryWire {
    fn from(d: &ToolDiscovery) -> Self {
        Self {
            origin: match d.origin {
                ToolOrigin::Local => "local".to_string(),
                ToolOrigin::Mcp => "mcp".to_string(),
            },
            exposure: match d.exposure {
                ToolExposure::Direct => "direct".to_string(),
                ToolExposure::Deferred => "deferred".to_string(),
            },
            namespace: d.namespace.clone(),
        }
    }
}

impl ToolDiscoveryWire {
    pub fn into_discovery(self) -> ToolDiscovery {
        ToolDiscovery {
            origin: match self.origin.as_str() {
                "mcp" => ToolOrigin::Mcp,
                _ => ToolOrigin::Local,
            },
            exposure: match self.exposure.as_str() {
                "deferred" => ToolExposure::Deferred,
                _ => ToolExposure::Direct,
            },
            namespace: self.namespace,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ToolDescriptorWire {
    pub spec: ToolSpecWire,
    pub discovery: ToolDiscoveryWire,
    pub replay: ToolReplay,
    pub model_only: bool,
    pub reaches_tools: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct CommandSpecWire {
    pub name: String,
    pub description: String,
    pub argument_hint: Option<String>,
}

impl From<CommandSpec> for CommandSpecWire {
    fn from(spec: CommandSpec) -> Self {
        Self {
            name: spec.name,
            description: spec.description,
            argument_hint: spec.argument_hint,
        }
    }
}

impl From<CommandSpecWire> for CommandSpec {
    fn from(wire: CommandSpecWire) -> Self {
        Self {
            name: wire.name,
            description: wire.description,
            argument_hint: wire.argument_hint,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct CommandDescriptorWire {
    pub spec: CommandSpecWire,
    pub completions: Vec<UiCompletion>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct PluginDescribeWire {
    pub id: String,
    pub agent_hook_bits: u32,
    pub session_hook_bits: u16,
    pub tools: Vec<ToolDescriptorWire>,
    pub commands: Vec<CommandDescriptorWire>,
}

// ---- Tool & Command results ----

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ToolResultWire {
    pub content: Vec<ContentBlock>,
    pub structured_content: Option<serde_json::Value>,
    pub details: Option<serde_json::Value>,
    pub usage: Option<Usage>,
    pub added_tool_names: Option<Vec<String>>,
    pub is_error: bool,
    pub terminate: bool,
}

impl From<&ToolResult> for ToolResultWire {
    fn from(result: &ToolResult) -> Self {
        Self {
            content: result.content.clone(),
            structured_content: result
                .structured_content
                .as_deref()
                .and_then(|r| serde_json::from_str(r.get()).ok()),
            details: result
                .details
                .as_deref()
                .and_then(|r| serde_json::from_str(r.get()).ok()),
            usage: result.usage.as_deref().cloned(),
            added_tool_names: result.added_tool_names.clone(),
            is_error: result.is_error,
            terminate: result.terminate,
        }
    }
}

impl ToolResultWire {
    pub fn into_tool_result(self) -> ToolResult {
        ToolResult {
            content: self.content,
            structured_content: self
                .structured_content
                .and_then(|v| serde_json::value::to_raw_value(&v).ok())
                .map(Arc::from),
            details: self
                .details
                .and_then(|v| serde_json::value::to_raw_value(&v).ok())
                .map(Arc::from),
            usage: self.usage.map(Box::new),
            added_tool_names: self.added_tool_names,
            is_error: self.is_error,
            terminate: self.terminate,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum CommandOutcomeWire {
    Handled,
    TransformInput { text: String },
}

impl From<CommandOutcome> for CommandOutcomeWire {
    fn from(value: CommandOutcome) -> Self {
        match value {
            CommandOutcome::Handled => Self::Handled,
            CommandOutcome::TransformInput(text) => Self::TransformInput { text },
        }
    }
}

impl From<CommandOutcomeWire> for CommandOutcome {
    fn from(value: CommandOutcomeWire) -> Self {
        match value {
            CommandOutcomeWire::Handled => Self::Handled,
            CommandOutcomeWire::TransformInput { text } => Self::TransformInput(text),
        }
    }
}

// ---- Hook payloads & patches ----

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct SessionIdentityWire {
    pub id: String,
    pub path: PathBuf,
    pub parent_session_id: Option<String>,
}

impl From<&SessionIdentity> for SessionIdentityWire {
    fn from(value: &SessionIdentity) -> Self {
        Self {
            id: value.id.clone(),
            path: value.path.clone(),
            parent_session_id: value.parent_session_id.clone(),
        }
    }
}

impl From<SessionIdentityWire> for SessionIdentity {
    fn from(value: SessionIdentityWire) -> Self {
        Self {
            id: value.id,
            path: value.path,
            parent_session_id: value.parent_session_id,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SessionStartReasonWire {
    #[default]
    Startup,
    Reload,
    New,
    Resume,
    Fork,
}

impl From<SessionStartReason> for SessionStartReasonWire {
    fn from(v: SessionStartReason) -> Self {
        match v {
            SessionStartReason::Startup => Self::Startup,
            SessionStartReason::Reload => Self::Reload,
            SessionStartReason::New => Self::New,
            SessionStartReason::Resume => Self::Resume,
            SessionStartReason::Fork => Self::Fork,
        }
    }
}

impl From<SessionStartReasonWire> for SessionStartReason {
    fn from(v: SessionStartReasonWire) -> Self {
        match v {
            SessionStartReasonWire::Startup => Self::Startup,
            SessionStartReasonWire::Reload => Self::Reload,
            SessionStartReasonWire::New => Self::New,
            SessionStartReasonWire::Resume => Self::Resume,
            SessionStartReasonWire::Fork => Self::Fork,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SessionSwitchReasonWire {
    #[default]
    New,
    Resume,
}

impl From<SessionSwitchReason> for SessionSwitchReasonWire {
    fn from(v: SessionSwitchReason) -> Self {
        match v {
            SessionSwitchReason::New => Self::New,
            SessionSwitchReason::Resume => Self::Resume,
        }
    }
}

impl From<SessionSwitchReasonWire> for SessionSwitchReason {
    fn from(v: SessionSwitchReasonWire) -> Self {
        match v {
            SessionSwitchReasonWire::New => Self::New,
            SessionSwitchReasonWire::Resume => Self::Resume,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SessionShutdownReasonWire {
    #[default]
    Quit,
    Reload,
    New,
    Resume,
    Fork,
}

impl From<SessionShutdownReason> for SessionShutdownReasonWire {
    fn from(v: SessionShutdownReason) -> Self {
        match v {
            SessionShutdownReason::Quit => Self::Quit,
            SessionShutdownReason::Reload => Self::Reload,
            SessionShutdownReason::New => Self::New,
            SessionShutdownReason::Resume => Self::Resume,
            SessionShutdownReason::Fork => Self::Fork,
        }
    }
}

impl From<SessionShutdownReasonWire> for SessionShutdownReason {
    fn from(v: SessionShutdownReasonWire) -> Self {
        match v {
            SessionShutdownReasonWire::Quit => Self::Quit,
            SessionShutdownReasonWire::Reload => Self::Reload,
            SessionShutdownReasonWire::New => Self::New,
            SessionShutdownReasonWire::Resume => Self::Resume,
            SessionShutdownReasonWire::Fork => Self::Fork,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptContributionWire {
    pub category: ContextCategory,
    pub name: String,
    pub text: String,
}

impl From<PromptContribution> for PromptContributionWire {
    fn from(v: PromptContribution) -> Self {
        Self {
            category: v.category,
            name: v.name,
            text: v.text,
        }
    }
}

impl From<PromptContributionWire> for PromptContribution {
    fn from(v: PromptContributionWire) -> Self {
        Self {
            category: v.category,
            name: v.name,
            text: v.text,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct BeforeAgentStartPatchWire {
    pub prompt_contributions: Vec<PromptContributionWire>,
    pub system_prompt: Option<String>,
    pub messages: Vec<Message>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum InputPatchWire {
    Continue,
    Transform {
        text: String,
        #[serde(default)]
        images: Option<Vec<ImageContent>>,
    },
    Handled,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct MessageEndPatchWire {
    pub message: Option<Message>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ContextPatchWire {
    pub messages: Option<Vec<Message>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ToolCallBlockWire {
    pub reason: String,
    pub terminate: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ToolCallPatchWire {
    pub arguments: Option<serde_json::Value>,
    pub block: Option<ToolCallBlockWire>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ToolResultPatchWire {
    pub content: Option<Vec<ContentBlock>>,
    pub structured_content: Option<serde_json::Value>,
    pub details: Option<serde_json::Value>,
    pub usage: Option<Usage>,
    pub added_tool_names: Option<Vec<String>>,
    pub is_error: Option<bool>,
    pub terminate: Option<bool>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct SessionBeforeSwitchResultWire {
    pub cancel: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct SessionBeforeForkResultWire {
    pub cancel: bool,
    pub skip_conversation_restore: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", rename_all_fields = "camelCase")]
pub enum PluginInvokeOp {
    ToolExecute {
        tool_name: String,
        #[serde(default)]
        tool_call_id: String,
        #[serde(default = "default_json_object")]
        args: serde_json::Value,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        #[serde(default)]
        run_id: Option<String>,
    },
    ToolPrepareArguments {
        tool_name: String,
        #[serde(default = "default_json_object")]
        args: serde_json::Value,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
    },
    ToolValidateArguments {
        tool_name: String,
        #[serde(default = "default_json_object")]
        args: serde_json::Value,
    },
    ToolSecurityProfile {
        tool_name: String,
        #[serde(default = "default_json_object")]
        args: serde_json::Value,
    },
    ToolPermissionProfile {
        tool_name: String,
        #[serde(default = "default_json_object")]
        args: serde_json::Value,
    },
    CommandExecute {
        command_name: String,
        #[serde(default)]
        arguments: String,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
    },
    HookInput {
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        #[serde(default)]
        text: String,
        #[serde(default)]
        images: Option<Vec<ImageContent>>,
        #[serde(default = "default_input_source")]
        source: InputSource,
        #[serde(default)]
        streaming_behavior: Option<InputStreamingBehavior>,
    },
    HookBeforeAgentStart {
        #[serde(default)]
        run_id: String,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        #[serde(default)]
        system_prompt: String,
        #[serde(default, with = "serde_via_json_value")]
        input_messages: Vec<Message>,
        #[serde(default)]
        active_tools: Vec<String>,
        #[serde(default)]
        provider_id: String,
        #[serde(default)]
        model_id: String,
    },
    HookAgentStart {
        #[serde(default)]
        run_id: String,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
    },
    HookAgentEnd {
        #[serde(default)]
        run_id: String,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        #[serde(default, with = "serde_via_json_value")]
        messages: Vec<Message>,
    },
    HookAgentSettled {
        #[serde(default)]
        run_id: String,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        #[serde(default)]
        aborted: bool,
    },
    HookTurnStart {
        #[serde(default)]
        run_id: String,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        #[serde(default)]
        turn_index: u64,
        #[serde(default)]
        timestamp_ms: i64,
    },
    HookTurnEnd {
        #[serde(default)]
        run_id: String,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        #[serde(default)]
        boundary: Option<BoundaryState>,
        #[serde(default)]
        message_entry_id: Option<String>,
        #[serde(default)]
        tool_result_entry_ids: Vec<String>,
        #[serde(default)]
        turn_index: u64,
        #[serde(with = "serde_via_json_value")]
        message: Box<AssistantMessage>,
        #[serde(default, with = "serde_via_json_value")]
        tool_results: Vec<ToolResultMessage>,
    },
    HookAgentBeforeSettle {
        #[serde(default)]
        run_id: String,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        boundary: Box<BoundaryState>,
    },
    HookMessageStart {
        #[serde(default)]
        run_id: String,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        #[serde(with = "serde_via_json_value")]
        message: Box<Message>,
    },
    HookMessageEnd {
        #[serde(default)]
        run_id: String,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        #[serde(with = "serde_via_json_value")]
        message: Box<Message>,
    },
    HookToolExecutionStart {
        #[serde(default)]
        run_id: String,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        tool_call_id: ToolCallId,
        tool_name: String,
        #[serde(default = "default_json_object")]
        args: serde_json::Value,
    },
    HookToolExecutionUpdate {
        #[serde(default)]
        run_id: String,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        tool_call_id: ToolCallId,
        tool_name: String,
        #[serde(default = "default_json_object")]
        args: serde_json::Value,
        partial_result: ToolResultWire,
    },
    HookToolExecutionEnd {
        #[serde(default)]
        run_id: String,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        #[serde(default)]
        duration_ms: Option<u64>,
        tool_call_id: ToolCallId,
        tool_name: String,
        result: ToolResultWire,
        #[serde(default)]
        is_error: bool,
    },
    HookContext {
        #[serde(default)]
        run_id: String,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        #[serde(default, with = "serde_via_json_value")]
        messages: Vec<Message>,
    },
    HookToolCall {
        #[serde(default)]
        run_id: String,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        #[serde(with = "serde_via_json_value")]
        assistant_message: Box<AssistantMessage>,
        #[serde(with = "serde_via_json_value")]
        tool_call: ToolCall,
        #[serde(default = "default_json_object")]
        validated_args: serde_json::Value,
        #[serde(default)]
        parent_tool_call_id: Option<ToolCallId>,
    },
    HookToolResult {
        #[serde(default)]
        run_id: String,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        #[serde(with = "serde_via_json_value")]
        assistant_message: Box<AssistantMessage>,
        #[serde(with = "serde_via_json_value")]
        tool_call: ToolCall,
        #[serde(default = "default_json_object")]
        validated_args: serde_json::Value,
        result: Box<ToolResultWire>,
        #[serde(default)]
        interrupted: bool,
        #[serde(default)]
        parent_tool_call_id: Option<ToolCallId>,
    },
    HookSessionStart {
        #[serde(default)]
        generation: u64,
        #[serde(default)]
        identity: SessionIdentityWire,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        #[serde(default)]
        reason: SessionStartReasonWire,
        #[serde(default)]
        previous_session_file: Option<PathBuf>,
    },
    HookSessionInfoChanged {
        #[serde(default)]
        generation: u64,
        #[serde(default)]
        identity: SessionIdentityWire,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        #[serde(default)]
        name: Option<String>,
    },
    HookModelSelect {
        #[serde(default)]
        generation: u64,
        #[serde(default)]
        identity: SessionIdentityWire,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        model: Box<ModelSpec>,
        #[serde(default)]
        previous_model: Option<Box<ModelSpec>>,
        source: pi_plugin::ModelSelectSource,
    },
    HookThinkingLevelSelect {
        #[serde(default)]
        generation: u64,
        #[serde(default)]
        identity: SessionIdentityWire,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        level: ThinkingLevel,
        previous_level: ThinkingLevel,
    },
    HookUserBash {
        #[serde(default)]
        generation: u64,
        #[serde(default)]
        identity: SessionIdentityWire,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        command: String,
        #[serde(default)]
        exclude_from_context: bool,
        #[serde(default)]
        cwd: Option<PathBuf>,
    },
    HookSessionBeforeSwitch {
        #[serde(default)]
        generation: u64,
        #[serde(default)]
        identity: SessionIdentityWire,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        #[serde(default)]
        reason: SessionSwitchReasonWire,
        #[serde(default)]
        target_session_file: Option<PathBuf>,
    },
    HookSessionBeforeFork {
        #[serde(default)]
        generation: u64,
        #[serde(default)]
        identity: SessionIdentityWire,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        entry_id: String,
        position: pi_plugin::SessionForkPosition,
    },
    HookSessionShutdown {
        #[serde(default)]
        generation: u64,
        #[serde(default)]
        identity: SessionIdentityWire,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        #[serde(default)]
        reason: SessionShutdownReasonWire,
        #[serde(default)]
        target_session_file: Option<PathBuf>,
    },
}

fn default_json_object() -> serde_json::Value {
    serde_json::json!({})
}

fn default_input_source() -> InputSource {
    InputSource::Interactive
}

pub fn json_value_to_raw(value: &serde_json::Value) -> Arc<RawValue> {
    serde_json::value::to_raw_value(value)
        .map(Arc::from)
        .unwrap_or_else(|_| pi_core::json::parse_raw_value(b"{}").expect("valid empty raw object"))
}

// ---- Provider wire types ----

#[cfg(feature = "provider-abi")]
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ProviderDescriptorWire {
    pub id: String,
    pub name: String,
    pub available: bool,
    pub supports_deferred: bool,
}

#[cfg(feature = "provider-abi")]
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ProviderDescribeWire {
    pub id: String,
    pub providers: Vec<ProviderDescriptorWire>,
    pub models: Vec<ModelSpec>,
    pub typed_models: Vec<pi_core::AnyModelSpec>,
}

#[cfg(feature = "provider-abi")]
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CacheRetentionWire {
    #[default]
    None,
    Short,
    Long,
}

#[cfg(feature = "provider-abi")]
impl From<pi_provider_core::CacheRetention> for CacheRetentionWire {
    fn from(v: pi_provider_core::CacheRetention) -> Self {
        match v {
            pi_provider_core::CacheRetention::None => Self::None,
            pi_provider_core::CacheRetention::Short => Self::Short,
            pi_provider_core::CacheRetention::Long => Self::Long,
        }
    }
}

#[cfg(feature = "provider-abi")]
impl From<CacheRetentionWire> for pi_provider_core::CacheRetention {
    fn from(v: CacheRetentionWire) -> Self {
        match v {
            CacheRetentionWire::None => Self::None,
            CacheRetentionWire::Short => Self::Short,
            CacheRetentionWire::Long => Self::Long,
        }
    }
}

#[cfg(feature = "provider-abi")]
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ProviderRequestWire {
    pub model: String,
    pub model_spec: Option<ModelSpec>,
    pub system_prompt: String,
    pub messages: Vec<Message>,
    pub tools: Vec<ToolSpecWire>,
    pub thinking_level: ThinkingLevel,
    pub thinking_budgets: Option<pi_core::ThinkingBudgets>,
    pub max_output_tokens: Option<u64>,
    pub cache_retention: Option<CacheRetentionWire>,
    pub headers: BTreeMap<String, String>,
    pub sampling_params: BTreeMap<String, serde_json::Value>,
    pub session_id: Option<String>,
    pub service_tier: Option<String>,
    pub thinking_display: Option<String>,
    pub metadata_user_id: Option<String>,
    pub deferred: bool,
}

#[cfg(feature = "provider-abi")]
impl From<&pi_provider_core::ProviderRequest> for ProviderRequestWire {
    fn from(req: &pi_provider_core::ProviderRequest) -> Self {
        Self {
            model: req.model.to_string(),
            model_spec: req.model_spec.clone(),
            system_prompt: req.system_prompt.clone(),
            messages: req.messages.clone(),
            tools: req.tools.iter().map(ToolSpecWire::from).collect(),
            thinking_level: req.thinking_level,
            thinking_budgets: req.thinking_budgets,
            max_output_tokens: req.max_output_tokens,
            cache_retention: req.cache_retention.map(CacheRetentionWire::from),
            headers: req.headers.clone(),
            sampling_params: req
                .sampling_params
                .iter()
                .filter_map(|(k, v)| {
                    serde_json::from_str(v.get())
                        .ok()
                        .map(|val| (k.clone(), val))
                })
                .collect(),
            session_id: req.session_id.clone(),
            service_tier: req.service_tier.clone(),
            thinking_display: req.thinking_display.clone(),
            metadata_user_id: req.metadata_user_id.clone(),
            deferred: req.deferred,
        }
    }
}

#[cfg(feature = "provider-abi")]
impl ProviderRequestWire {
    pub fn into_request(self) -> pi_provider_core::ProviderRequest {
        pi_provider_core::ProviderRequest {
            model: ModelId::new(self.model),
            model_spec: self.model_spec,
            system_prompt: self.system_prompt,
            messages: self.messages,
            tools: self
                .tools
                .into_iter()
                .map(ToolSpecWire::into_tool_spec)
                .collect(),
            thinking_level: self.thinking_level,
            thinking_budgets: self.thinking_budgets,
            max_output_tokens: self.max_output_tokens,
            cache_retention: self.cache_retention.map(Into::into),
            headers: self.headers,
            sampling_params: self
                .sampling_params
                .into_iter()
                .filter_map(|(k, v)| {
                    serde_json::value::to_raw_value(&v)
                        .ok()
                        .map(|raw| (k, Arc::from(raw)))
                })
                .collect(),
            session_id: self.session_id,
            service_tier: self.service_tier,
            thinking_display: self.thinking_display,
            metadata_user_id: self.metadata_user_id,
            deferred: self.deferred,
        }
    }
}

#[cfg(feature = "provider-abi")]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum ProviderErrorWire {
    Aborted,
    Protocol { message: String },
    Failure { message: String },
}

#[cfg(feature = "provider-abi")]
impl From<&pi_provider_core::ProviderError> for ProviderErrorWire {
    fn from(err: &pi_provider_core::ProviderError) -> Self {
        match err {
            pi_provider_core::ProviderError::Aborted => Self::Aborted,
            pi_provider_core::ProviderError::Protocol(msg) => Self::Protocol {
                message: msg.clone(),
            },
            pi_provider_core::ProviderError::Failure(msg) => Self::Failure {
                message: msg.clone(),
            },
        }
    }
}

#[cfg(feature = "provider-abi")]
impl From<ProviderErrorWire> for pi_provider_core::ProviderError {
    fn from(wire: ProviderErrorWire) -> Self {
        match wire {
            ProviderErrorWire::Aborted => Self::Aborted,
            ProviderErrorWire::Protocol { message } => Self::Protocol(message),
            ProviderErrorWire::Failure { message } => Self::Failure(message),
        }
    }
}

#[cfg(feature = "provider-abi")]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum ProviderStreamChunkWire {
    Event {
        #[serde(with = "serde_via_json_value")]
        event: pi_core::StreamEvent,
    },
    Error {
        error: ProviderErrorWire,
    },
}

#[cfg(feature = "provider-abi")]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", rename_all_fields = "camelCase")]
pub enum ProviderInvokeOp {
    ProviderStream {
        provider_id: String,
        #[serde(with = "serde_via_json_value")]
        request: Box<ProviderRequestWire>,
        #[serde(default)]
        generation: u64,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
    },
    BeforeProviderRequest {
        #[serde(default)]
        generation: u64,
        provider_id: String,
        model_id: String,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        payload: serde_json::Value,
    },
    BeforeProviderHeaders {
        #[serde(default)]
        generation: u64,
        provider_id: String,
        model_id: String,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        #[serde(default)]
        headers: BTreeMap<String, Option<String>>,
    },
    AfterProviderResponse {
        #[serde(default)]
        generation: u64,
        provider_id: String,
        model_id: String,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
        status: u16,
        #[serde(default)]
        headers: BTreeMap<String, String>,
    },
}

// ---- Channel wire types ----

#[cfg(feature = "channel-abi")]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum InboxAdmitErrorWire {
    Rejected { message: String },
    Storage { message: String },
}

#[cfg(feature = "channel-abi")]
impl From<&pi_channel_sdk::InboxAdmitError> for InboxAdmitErrorWire {
    fn from(err: &pi_channel_sdk::InboxAdmitError) -> Self {
        match err {
            pi_channel_sdk::InboxAdmitError::Rejected(message) => Self::Rejected {
                message: message.clone(),
            },
            pi_channel_sdk::InboxAdmitError::Storage(message) => Self::Storage {
                message: message.clone(),
            },
        }
    }
}

#[cfg(feature = "channel-abi")]
impl From<InboxAdmitErrorWire> for pi_channel_sdk::InboxAdmitError {
    fn from(wire: InboxAdmitErrorWire) -> Self {
        match wire {
            InboxAdmitErrorWire::Rejected { message } => Self::Rejected(message),
            InboxAdmitErrorWire::Storage { message } => Self::Storage(message),
        }
    }
}

#[cfg(feature = "channel-abi")]
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ChannelDescribeWire {
    pub id: String,
    pub channel_id: String,
    pub capabilities: pi_channel_sdk::ChannelCapabilities,
}

#[cfg(feature = "channel-abi")]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", rename_all_fields = "camelCase")]
pub enum ChannelInvokeOp {
    ChannelStart {
        #[serde(default)]
        plugin_id: String,
        #[serde(default)]
        channel_id: String,
        #[serde(default)]
        generation: u64,
        #[serde(default)]
        env: BTreeMap<String, serde_json::Value>,
    },
    ChannelDeliver {
        item: pi_channel_sdk::OutboundDelivery,
    },
    ChannelUpdateLiveProgress {
        target: pi_channel_sdk::LiveProgressTarget,
        snapshot: pi_channel_sdk::RunProgressView,
    },
    ChannelReadThreadContext {
        thread: pi_channel_sdk::ThreadKey,
        limit: usize,
    },
    ChannelDoctorProbe,
    ChannelSecretValuesToRedact,
    ChannelWatchConversations,
    ChannelMergeWatchConversations {
        #[serde(default)]
        conversations: Vec<String>,
    },
}

// ---- Host callback wire types (HostVTableV1) ----

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", rename_all_fields = "camelCase")]
pub enum HostCallSyncOp {
    UiMode,
    UiHasUi,
    UiHasConfirm,
    UiNotify {
        level: NoticeLevel,
        message: String,
    },
    UiNotification {
        notification: UiNotification,
    },
    UiSurfaceSnapshot,
    UiCommand {
        owner: String,
        command: UiCommand,
    },
    #[cfg(feature = "channel-abi")]
    ChannelLog {
        level: pi_channel_sdk::ChannelLogLevel,
        component: String,
        message: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", rename_all_fields = "camelCase")]
pub enum HostCallAsyncOp {
    UiSurfaceExchange {
        frame: UiSurfaceFrame,
    },
    UiDialog {
        request: UiDialogRequest,
        #[serde(default)]
        timeout_ms: Option<u64>,
    },
    UiConfirm {
        title: String,
        message: String,
    },
    #[cfg(feature = "channel-abi")]
    ChannelAdmit {
        envelope: Box<pi_channel_sdk::InboundEnvelope>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum HostContextErrorWire {
    Retired,
    Unbound,
    Unavailable { message: String },
    Invalid { message: String },
    Failed { message: String },
}

impl From<&PluginContextError> for HostContextErrorWire {
    fn from(err: &PluginContextError) -> Self {
        match err {
            PluginContextError::Retired => Self::Retired,
            PluginContextError::Unbound => Self::Unbound,
            PluginContextError::CommandOnly(op) => Self::Unavailable {
                message: format!("{op} is only available in a plugin command context"),
            },
            PluginContextError::Unavailable(m) => Self::Unavailable { message: m.clone() },
            PluginContextError::Invalid(m) => Self::Invalid { message: m.clone() },
            PluginContextError::Failed(m) => Self::Failed { message: m.clone() },
        }
    }
}

impl From<HostContextErrorWire> for PluginContextError {
    fn from(wire: HostContextErrorWire) -> Self {
        match wire {
            HostContextErrorWire::Retired => Self::Retired,
            HostContextErrorWire::Unbound => Self::Unbound,
            HostContextErrorWire::Unavailable { message } => Self::Unavailable(message),
            HostContextErrorWire::Invalid { message } => Self::Invalid(message),
            HostContextErrorWire::Failed { message } => Self::Failed(message),
        }
    }
}

#[allow(dead_code)]
pub fn _wire_type_assertions() {
    let _: Option<BoundaryResult> = None;
    let _: Option<UserBashResult> = None;
    let _: Option<ToolSecurityProfile> = None;
    let _: Option<PresentationMode> = None;
    let _: Option<UiSurfaceSnapshot> = None;
    let _: Option<UiSurfaceEvent> = None;
    let _: Option<UiDialogResponse> = None;
    let _: Option<ProviderId> = None;
}
