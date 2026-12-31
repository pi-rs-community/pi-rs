#![forbid(unsafe_code)]

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::stream;
use pi_core::time::unix_timestamp_ms as now_ms;
use pi_core::{
    AbortSignal, ContentMetadata, DeferredHandle, ModelId, ModelSpec, PluginId, ProviderId,
    ResponseMetadata, ResponseMetadataPatch, StopReason, StreamEvent, ToolCall, ToolCallId,
    ToolExecutionMode, ToolResult, ToolSpec, Usage,
};
use pi_plugin::{
    Plugin, ProviderError, RegisterContext, Tool, ToolContext, ToolError, ToolUpdateSink,
};
use pi_provider_core::{
    Provider, ProviderCallContext, ProviderPlugin, ProviderRegisterContext, ProviderRequest,
    ProviderStream,
};
use serde::Serialize;
use serde_json::value::RawValue;

pub fn raw_json(input: &str) -> Arc<RawValue> {
    pi_core::json::parse_raw_value(input.as_bytes()).expect("test JSON must be valid")
}

pub fn raw_json_value(value: &impl Serialize) -> Arc<RawValue> {
    let encoded = serde_json::to_vec(value).expect("test value must serialize");
    pi_core::json::parse_raw_value(&encoded).expect("serialized test value must be valid JSON")
}

pub fn raw_json_member(
    input: &RawValue,
    name: &str,
) -> Result<Option<Arc<RawValue>>, serde_json::Error> {
    let mut object =
        serde_json::from_str::<std::collections::BTreeMap<String, Box<RawValue>>>(input.get())?;
    Ok(object.remove(name).map(Arc::from))
}

pub fn raw_json_wire_eq(left: &RawValue, right: &RawValue) -> bool {
    left.get() == right.get()
}

pub fn channel_provider_stream(
    rx: tokio::sync::mpsc::UnboundedReceiver<Result<StreamEvent, ProviderError>>,
) -> ProviderStream {
    Box::pin(stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    }))
}

pub trait RawValueExt {
    fn wire_eq(&self, other: &RawValue) -> bool;
    fn root_kind(&self) -> pi_core::json::JsonKind;
}

impl RawValueExt for RawValue {
    fn wire_eq(&self, other: &RawValue) -> bool {
        raw_json_wire_eq(self, other)
    }

    fn root_kind(&self) -> pi_core::json::JsonKind {
        pi_core::json::raw_value_kind(self)
    }
}

#[derive(Clone)]
pub enum ScriptedTurn {
    Text(String),
    TextWithUsage(String, Usage),
    ToolCalls(Vec<ToolCall>),
    ToolCallsWithUsage(Vec<ToolCall>, Usage),
    Deferred {
        handle_id: String,
        poll_after_ms: Option<u64>,
        expires_at: Option<i64>,
    },
    Events(Vec<StreamEvent>),
    Channel(
        Arc<
            Mutex<Option<tokio::sync::mpsc::UnboundedReceiver<Result<StreamEvent, ProviderError>>>>,
        >,
    ),
    Error(String),
    WaitForAbort,
}

impl std::fmt::Debug for ScriptedTurn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Text(t) => f.debug_tuple("Text").field(t).finish(),
            Self::TextWithUsage(t, u) => f.debug_tuple("TextWithUsage").field(t).field(u).finish(),
            Self::ToolCalls(c) => f.debug_tuple("ToolCalls").field(c).finish(),
            Self::ToolCallsWithUsage(c, u) => f
                .debug_tuple("ToolCallsWithUsage")
                .field(c)
                .field(u)
                .finish(),
            Self::Deferred {
                handle_id,
                poll_after_ms,
                expires_at,
            } => f
                .debug_struct("Deferred")
                .field("handle_id", handle_id)
                .field("poll_after_ms", poll_after_ms)
                .field("expires_at", expires_at)
                .finish(),
            Self::Events(e) => f.debug_tuple("Events").field(e).finish(),
            Self::Channel(_) => f.write_str("Channel(..)"),
            Self::Error(e) => f.debug_tuple("Error").field(e).finish(),
            Self::WaitForAbort => f.write_str("WaitForAbort"),
        }
    }
}

impl ScriptedTurn {
    pub fn channel(
        rx: tokio::sync::mpsc::UnboundedReceiver<Result<StreamEvent, ProviderError>>,
    ) -> Self {
        Self::Channel(Arc::new(Mutex::new(Some(rx))))
    }

    pub fn deferred(handle_id: impl Into<String>, poll_after_ms: Option<u64>) -> Self {
        Self::Deferred {
            handle_id: handle_id.into(),
            poll_after_ms,
            expires_at: None,
        }
    }

    pub fn deferred_with_expiry(
        handle_id: impl Into<String>,
        poll_after_ms: Option<u64>,
        expires_at: Option<i64>,
    ) -> Self {
        Self::Deferred {
            handle_id: handle_id.into(),
            poll_after_ms,
            expires_at,
        }
    }
}

pub struct ScriptedProvider {
    id: ProviderId,
    model: ModelId,
    turns: tokio::sync::Mutex<VecDeque<ScriptedTurn>>,
    deferred_polls: tokio::sync::Mutex<BTreeMap<String, VecDeque<ScriptedTurn>>>,
    deferred_fetches: AtomicUsize,
    cancelled_deferred: Mutex<Vec<String>>,
    requests: Mutex<Vec<ProviderRequest>>,
}

impl ScriptedProvider {
    pub fn new(
        id: ProviderId,
        model: ModelId,
        turns: impl IntoIterator<Item = ScriptedTurn>,
    ) -> Self {
        Self {
            id,
            model,
            turns: tokio::sync::Mutex::new(turns.into_iter().collect()),
            deferred_polls: tokio::sync::Mutex::new(BTreeMap::new()),
            deferred_fetches: AtomicUsize::new(0),
            cancelled_deferred: Mutex::new(Vec::new()),
            requests: Mutex::new(Vec::new()),
        }
    }

    pub fn with_deferred_polls(
        self,
        handle_id: impl Into<String>,
        polls: impl IntoIterator<Item = ScriptedTurn>,
    ) -> Self {
        self.deferred_polls
            .try_lock()
            .expect("uncontended ScriptedProvider builder")
            .insert(handle_id.into(), polls.into_iter().collect());
        self
    }

    pub fn deferred_fetch_count(&self) -> usize {
        self.deferred_fetches.load(Ordering::SeqCst)
    }

    pub fn cancelled_deferred_handles(&self) -> Vec<String> {
        self.cancelled_deferred
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub fn requests(&self) -> Vec<ProviderRequest> {
        self.requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn metadata(&self) -> ResponseMetadata {
        ResponseMetadata::new(self.id.clone(), self.model.clone(), "scripted", now_ms())
    }

    fn turn_to_stream(
        &self,
        turn: ScriptedTurn,
        signal: AbortSignal,
    ) -> Result<ProviderStream, ProviderError> {
        let events = match turn {
            ScriptedTurn::Text(text) => Self::text_events(self.metadata(), text, Usage::default()),
            ScriptedTurn::TextWithUsage(text, usage) => {
                Self::text_events(self.metadata(), text, usage)
            }
            ScriptedTurn::ToolCalls(calls) => {
                Self::tool_call_events(self.metadata(), calls, Usage::default())
            }
            ScriptedTurn::ToolCallsWithUsage(calls, usage) => {
                Self::tool_call_events(self.metadata(), calls, usage)
            }
            ScriptedTurn::Deferred {
                handle_id,
                poll_after_ms,
                expires_at,
            } => vec![
                StreamEvent::start(self.metadata()),
                StreamEvent::metadata(ResponseMetadataPatch {
                    deferred: Some(Box::new(DeferredHandle {
                        provider: self.id.clone(),
                        model_id: self.model.clone(),
                        api: "scripted".to_string(),
                        id: handle_id,
                        expires_at,
                        poll_after_ms,
                        data: None,
                    })),
                    ..Default::default()
                }),
                StreamEvent::done(StopReason::Deferred, Usage::default()),
            ],
            ScriptedTurn::Events(events) => events,
            ScriptedTurn::Channel(rx_slot) => {
                let rx = rx_slot
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take()
                    .expect("ScriptedTurn::Channel consumed once");
                return Ok(channel_provider_stream(rx));
            }
            ScriptedTurn::Error(message) => return Err(ProviderError::Failure(message)),
            ScriptedTurn::WaitForAbort => {
                return Ok(Box::pin(stream::once(async move {
                    signal.wait().await;
                    Err(ProviderError::Aborted)
                })));
            }
        };
        Ok(Box::pin(stream::iter(events.into_iter().map(Ok))))
    }

    fn text_events(metadata: ResponseMetadata, text: String, usage: Usage) -> Vec<StreamEvent> {
        vec![
            StreamEvent::start(metadata),
            StreamEvent::TextStart { content_index: 0 },
            StreamEvent::TextDelta {
                content_index: 0,
                delta: text,
            },
            StreamEvent::TextEnd {
                content_index: 0,
                text_signature: None,
            },
            StreamEvent::done(StopReason::Stop, usage),
        ]
    }

    fn tool_call_events(
        metadata: ResponseMetadata,
        calls: Vec<ToolCall>,
        usage: Usage,
    ) -> Vec<StreamEvent> {
        let mut events = vec![StreamEvent::start(metadata)];
        for (content_index, call) in calls.into_iter().enumerate() {
            let namespace = call.namespace.clone();
            events.push(StreamEvent::ToolCallStart {
                content_index,
                id: call.id,
                name: call.name,
            });
            if namespace.is_some() {
                events.push(StreamEvent::ContentMetadata {
                    content_index,
                    metadata: ContentMetadata::ToolCall { namespace },
                });
            }
            events.push(StreamEvent::ToolCallDelta {
                content_index,
                arguments_delta: call.arguments.get().to_owned(),
            });
            events.push(StreamEvent::ToolCallEnd {
                content_index,
                thought_signature: call.thought_signature,
            });
        }
        events.push(StreamEvent::done(StopReason::ToolUse, usage));
        events
    }
}

#[async_trait]
impl Provider for ScriptedProvider {
    fn id(&self) -> ProviderId {
        self.id.clone()
    }

    async fn stream(
        &self,
        request: ProviderRequest,
        _context: ProviderCallContext,
        signal: AbortSignal,
    ) -> Result<ProviderStream, ProviderError> {
        self.requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(request);
        let turn = self
            .turns
            .lock()
            .await
            .pop_front()
            .ok_or_else(|| ProviderError::Protocol("no scripted turn remains".to_string()))?;
        self.turn_to_stream(turn, signal)
    }

    fn supports_deferred(&self) -> bool {
        true
    }

    async fn fetch_deferred(
        &self,
        _model: &ModelSpec,
        handle: &DeferredHandle,
        _headers: BTreeMap<String, String>,
        _context: ProviderCallContext,
        signal: AbortSignal,
    ) -> Result<ProviderStream, ProviderError> {
        self.deferred_fetches.fetch_add(1, Ordering::SeqCst);
        let turn = self
            .deferred_polls
            .lock()
            .await
            .get_mut(&handle.id)
            .and_then(VecDeque::pop_front)
            .ok_or_else(|| {
                ProviderError::Protocol(format!(
                    "no scripted deferred poll turn remains for {}",
                    handle.id
                ))
            })?;
        self.turn_to_stream(turn, signal)
    }

    async fn cancel_deferred(
        &self,
        _model: &ModelSpec,
        handle: &DeferredHandle,
        _headers: BTreeMap<String, String>,
        _context: ProviderCallContext,
        _signal: AbortSignal,
    ) -> Result<(), ProviderError> {
        self.cancelled_deferred
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(handle.id.clone());
        Ok(())
    }
}

impl ScriptedProviderPlugin {
    pub fn from_provider(provider: Arc<ScriptedProvider>) -> Self {
        Self { provider }
    }
}

pub struct ScriptedProviderPlugin {
    provider: Arc<ScriptedProvider>,
}

impl ScriptedProviderPlugin {
    pub fn scripted(turns: impl IntoIterator<Item = ScriptedTurn>) -> Self {
        Self {
            provider: Arc::new(ScriptedProvider::new(
                ProviderId::new("scripted"),
                ModelId::new("test"),
                turns,
            )),
        }
    }

    pub fn provider(&self) -> Arc<ScriptedProvider> {
        Arc::clone(&self.provider)
    }
}

#[pi_provider_core::provider_plugin]
impl ProviderPlugin for ScriptedProviderPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("scripted-provider")
    }

    fn register(&self, context: &mut ProviderRegisterContext<'_>) -> pi_plugin::Result<()> {
        context.register_provider(self.provider.clone())
    }
}

#[derive(Clone)]
pub struct TestToolsPlugin {
    completions: Arc<Mutex<Vec<String>>>,
}

impl Default for TestToolsPlugin {
    fn default() -> Self {
        Self::new()
    }
}

impl TestToolsPlugin {
    pub fn new() -> Self {
        Self {
            completions: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn completions(&self) -> Vec<String> {
        self.completions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

#[pi_plugin::plugin]
impl Plugin for TestToolsPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("test-tools")
    }

    fn register(&self, context: &mut RegisterContext<'_>) -> pi_plugin::Result<()> {
        context.register_tool(Arc::new(EchoTool))?;
        context.register_tool(Arc::new(DelayTool {
            completions: Arc::clone(&self.completions),
            mode: ToolExecutionMode::Parallel,
            name: "delay",
        }))?;
        context.register_tool(Arc::new(DelayTool {
            completions: Arc::clone(&self.completions),
            mode: ToolExecutionMode::Sequential,
            name: "sequential_delay",
        }))?;
        context.register_tool(Arc::new(FailTool))?;
        context.register_tool(Arc::new(UpdateTool))?;
        context.register_tool(Arc::new(WaitForAbortTool))?;
        Ok(())
    }
}

struct EchoTool;

#[async_trait]
impl Tool for EchoTool {
    fn spec(&self) -> ToolSpec {
        test_tool_spec("echo", ToolExecutionMode::Parallel)
    }

    async fn execute(
        &self,
        context: ToolContext,
        _tool_call_id: ToolCallId,
        input: Arc<RawValue>,
        _updates: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        context.signal().check().map_err(|_| ToolError::Aborted)?;
        Ok(ToolResult::text(
            string_member(&input, "text")?.unwrap_or_default(),
        ))
    }
}

struct DelayTool {
    completions: Arc<Mutex<Vec<String>>>,
    mode: ToolExecutionMode,
    name: &'static str,
}

#[async_trait]
impl Tool for DelayTool {
    fn spec(&self) -> ToolSpec {
        test_tool_spec(self.name, self.mode)
    }

    async fn execute(
        &self,
        context: ToolContext,
        _tool_call_id: ToolCallId,
        input: Arc<RawValue>,
        _updates: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        let delay_ms = u64_member(&input, "delayMs")?.unwrap_or(0);
        tokio::select! {
            biased;
            () = context.signal().wait() => return Err(ToolError::Aborted),
            () = tokio::time::sleep(Duration::from_millis(delay_ms)) => {}
        }
        let value = string_member(&input, "value")?.unwrap_or_default();
        self.completions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(value.clone());
        Ok(ToolResult::text(value))
    }
}

struct FailTool;

#[async_trait]
impl Tool for FailTool {
    fn spec(&self) -> ToolSpec {
        test_tool_spec("fail", ToolExecutionMode::Parallel)
    }

    async fn execute(
        &self,
        _context: ToolContext,
        _tool_call_id: ToolCallId,
        _input: Arc<RawValue>,
        _updates: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        Err(ToolError::Execution("intentional failure".to_string()))
    }
}

struct UpdateTool;

#[async_trait]
impl Tool for UpdateTool {
    fn spec(&self) -> ToolSpec {
        test_tool_spec("update", ToolExecutionMode::Parallel)
    }

    async fn execute(
        &self,
        _context: ToolContext,
        _tool_call_id: ToolCallId,
        _input: Arc<RawValue>,
        updates: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        updates.send(pi_core::ToolUpdate {
            content: vec![pi_core::ContentBlock::Text(pi_core::TextContent::new(
                "partial",
            ))],
            details: None,
        })?;
        Ok(ToolResult::text("final"))
    }
}

struct WaitForAbortTool;

#[async_trait]
impl Tool for WaitForAbortTool {
    fn spec(&self) -> ToolSpec {
        test_tool_spec("wait_for_abort", ToolExecutionMode::Parallel)
    }

    async fn execute(
        &self,
        context: ToolContext,
        _tool_call_id: ToolCallId,
        _input: Arc<RawValue>,
        _updates: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        context.signal().wait().await;
        Err(ToolError::Aborted)
    }
}

fn test_tool_spec(name: &str, execution_mode: ToolExecutionMode) -> ToolSpec {
    ToolSpec {
        output_schema: None,
        constrained_sampling: None,
        name: name.to_string(),
        label: name.to_string(),
        description: format!("Test tool {name}"),
        parameters: pi_core::json::parse_raw_value(
            br#"{"type":"object","additionalProperties":true}"#,
        )
        .expect("static JSON is valid"),
        execution_mode,
        prompt_snippet: None,
        prompt_guidelines: Vec::new(),
    }
}

fn object_member(input: &RawValue, expected: &str) -> Result<Option<serde_json::Value>, ToolError> {
    let value: serde_json::Value = serde_json::from_str(input.get())
        .map_err(|error| ToolError::InvalidArguments(error.to_string()))?;
    Ok(value
        .as_object()
        .and_then(|object| object.get(expected))
        .cloned())
}

fn string_member(input: &RawValue, name: &str) -> Result<Option<String>, ToolError> {
    let Some(value) = object_member(input, name)? else {
        return Ok(None);
    };
    value
        .as_str()
        .map(|value| Some(value.to_owned()))
        .ok_or_else(|| ToolError::InvalidArguments(format!("{name} must be a string")))
}

fn u64_member(input: &RawValue, name: &str) -> Result<Option<u64>, ToolError> {
    object_member(input, name)?
        .map(|value| {
            value.as_u64().ok_or_else(|| {
                ToolError::InvalidArguments(format!("{name} must be an unsigned integer"))
            })
        })
        .transpose()
}
