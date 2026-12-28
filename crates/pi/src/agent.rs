use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};

use futures::Stream;
use pi_agent::{AgentLoopStop, SystemPrompt};
use pi_contract::{Plugin, Tool};
use pi_core::{
    AbortHandle, AbortSignal, AgentEvent, ContentBlock, Environment, Message, ModelSelection,
    ProviderId, StreamEvent, SuspendReason, ThinkingLevel, ToolCallId, Usage,
};
use pi_provider_core::ProviderPlugin;
use pi_session::{
    AgentSessionEvent, CreateSessionOptions, PromptOutcome, Session, SessionInput, SessionJournal,
    SessionOptions, SessionRepository,
};
use schemars::JsonSchema;
use serde::de::DeserializeOwned;
use tokio::sync::mpsc;

use crate::error::PiError;
use crate::harness::{AgentHarness, AgentHarnessBuilder};
use crate::tool::{IntoToolFactory, SharedToolFactory, ToolsetPlugin};

type ProviderRegistration = Box<dyn FnOnce(AgentHarnessBuilder) -> AgentHarnessBuilder + Send>;

/// Flexible model selection accepted by multi-provider [`crate::providers::Catalog::agent`]
/// and [`Agent::builder`]. Accepts `("anthropic", "claude-sonnet-4-5")`, `"anthropic/claude-sonnet-4-5"`,
/// or [`ModelSelection`].
pub trait IntoModelSelection {
    fn into_model_selection(self) -> Result<ModelSelection, PiError>;
}

impl IntoModelSelection for ModelSelection {
    fn into_model_selection(self) -> Result<ModelSelection, PiError> {
        Ok(self)
    }
}

impl<P: Into<ProviderId>, M: Into<pi_core::ModelId>> IntoModelSelection for (P, M) {
    fn into_model_selection(self) -> Result<ModelSelection, PiError> {
        Ok(ModelSelection::new(self.0, self.1))
    }
}

impl IntoModelSelection for &str {
    fn into_model_selection(self) -> Result<ModelSelection, PiError> {
        let (provider, model) = self
            .split_once('/')
            .filter(|(provider, model)| !provider.trim().is_empty() && !model.trim().is_empty())
            .ok_or_else(|| PiError::InvalidModelSelection(self.to_owned()))?;
        Ok(ModelSelection::new(provider.trim(), model.trim()))
    }
}

impl IntoModelSelection for String {
    fn into_model_selection(self) -> Result<ModelSelection, PiError> {
        self.as_str().into_model_selection()
    }
}

/// Rig-style fluent builder assembling a pure programmable [`Agent`].
pub struct AgentBuilder {
    model: ModelSelection,
    preamble: SystemPrompt,
    thinking_level: ThinkingLevel,
    max_tool_iterations: Option<usize>,
    active_tools: Option<Vec<String>>,
    session_options: SessionOptions,
    tools: Vec<SharedToolFactory>,
    #[cfg(feature = "skills")]
    skills: Vec<pi_plugin_skills::SkillInfo>,
    #[cfg(feature = "prompts")]
    prompt_templates: Vec<pi_plugin_prompts::PromptTemplate>,
    #[cfg(feature = "tool-images")]
    normalize_tool_images: bool,
    harness_transforms: Vec<ProviderRegistration>,
}

impl AgentBuilder {
    pub(crate) fn new(model: ModelSelection) -> Self {
        Self {
            model,
            preamble: SystemPrompt::Final(String::new()),
            thinking_level: ThinkingLevel::Off,
            max_tool_iterations: None,
            active_tools: None,
            session_options: SessionOptions::default(),
            tools: Vec::new(),
            #[cfg(feature = "skills")]
            skills: Vec::new(),
            #[cfg(feature = "prompts")]
            prompt_templates: Vec::new(),
            #[cfg(feature = "tool-images")]
            normalize_tool_images: true,
            harness_transforms: Vec::new(),
        }
    }

    pub(crate) fn with_harness_transform<F>(mut self, transform: F) -> Self
    where
        F: FnOnce(AgentHarnessBuilder) -> AgentHarnessBuilder + Send + 'static,
    {
        self.harness_transforms.push(Box::new(transform));
        self
    }

    /// Attaches generation-scoped domain environment metadata and typed extensions.
    pub fn env(self, env: Environment) -> Self {
        self.with_harness_transform(move |builder| builder.env(env))
    }

    /// Sets the agent's system prompt (preamble).
    pub fn preamble(mut self, preamble: impl Into<String>) -> Self {
        self.preamble = SystemPrompt::Final(preamble.into());
        self
    }

    /// Alias for [`Self::preamble`], accepting static or dynamic [`SystemPrompt`] factories.
    pub fn system_prompt(mut self, prompt: SystemPrompt) -> Self {
        self.preamble = prompt;
        self
    }

    /// Configures extended thinking effort for reasoning-capable models.
    pub fn thinking(mut self, level: ThinkingLevel) -> Self {
        self.thinking_level = level;
        self
    }

    /// Caps the maximum number of tool-calling turns per prompt (`None` = unlimited).
    pub fn max_tool_iterations(mut self, limit: Option<usize>) -> Self {
        self.max_tool_iterations = limit;
        self
    }

    /// Restricts the initially active tool names (`None` = all registered tools active).
    pub fn active_tools<I, S>(mut self, tools: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.active_tools = Some(tools.into_iter().map(Into::into).collect());
        self
    }

    ///Overrides advanced session options (compaction, retry policy, etc.).
    pub fn session_options(mut self, options: SessionOptions) -> Self {
        self.session_options = options;
        self
    }

    /// Attaches a [`SessionRepository`] to the underlying harness for persistent sessions.
    pub fn session_repository<R>(self, repository: R) -> Self
    where
        R: SessionRepository + 'static,
    {
        self.with_harness_transform(move |builder| builder.session_repository(repository))
    }

    /// Registers a `#[pi::tool]` item, [`crate::ToolFn`], or `Clone` [`Tool`] implementation.
    pub fn tool(mut self, tool: impl IntoToolFactory) -> Self {
        self.tools.push(tool.into_tool_factory());
        self
    }

    /// Registers a pre-built shared [`Tool`] instance across generations.
    pub fn shared_tool(mut self, tool: Arc<dyn Tool>) -> Self {
        self.tools.push(Arc::new(move || Arc::clone(&tool)));
        self
    }

    /// Registers a fallible or non-`Clone` [`Tool`] factory rebuilt per generation.
    pub fn tool_factory<F, T>(mut self, factory: F) -> Self
    where
        F: Fn() -> T + Send + Sync + 'static,
        T: Tool + 'static,
    {
        self.tools
            .push(Arc::new(move || Arc::new(factory()) as Arc<dyn Tool>));
        self
    }

    /// Registers a cloneable unified Agent/Session [`Plugin`] rebuilt for every generation.
    pub fn plugin<P>(self, plugin: P) -> Self
    where
        P: Plugin + Clone + 'static,
    {
        self.plugin_factory(move || plugin.clone())
    }

    /// Registers a unified Agent/Session [`Plugin`] factory.
    pub fn plugin_factory<F, P>(self, factory: F) -> Self
    where
        F: Fn() -> P + Send + Sync + 'static,
        P: Plugin + 'static,
    {
        self.with_harness_transform(move |builder| builder.plugin_factory(factory))
    }

    /// Registers a fallible unified Agent/Session [`Plugin`] factory.
    pub fn try_plugin<F, P, E>(self, factory: F) -> Self
    where
        F: Fn() -> Result<P, E> + Send + Sync + 'static,
        P: Plugin + 'static,
        E: fmt::Display,
    {
        self.with_harness_transform(move |builder| builder.try_plugin(factory))
    }

    /// Registers an additional [`ProviderPlugin`] factory onto the harness.
    pub fn provider<F, P>(self, factory: F) -> Self
    where
        F: Fn() -> P + Send + Sync + 'static,
        P: ProviderPlugin + 'static,
    {
        self.with_harness_transform(move |builder| builder.provider_factory(factory))
    }

    /// Registers a fallible [`ProviderPlugin`] factory onto the harness.
    pub fn try_provider<F, P, E>(self, factory: F) -> Self
    where
        F: Fn() -> Result<P, E> + Send + Sync + 'static,
        P: ProviderPlugin + 'static,
        E: fmt::Display,
    {
        self.with_harness_transform(move |builder| builder.try_provider(factory))
    }

    /// Attaches an in-memory [`pi_plugin_skills::SkillInfo`] (such as `Skill::inline(...)`).
    #[cfg(feature = "skills")]
    pub fn skill(mut self, skill: pi_plugin_skills::SkillInfo) -> Self {
        self.skills.push(skill);
        self
    }

    /// Attaches multiple in-memory [`pi_plugin_skills::SkillInfo`] definitions.
    #[cfg(feature = "skills")]
    pub fn skills<I>(mut self, skills: I) -> Self
    where
        I: IntoIterator<Item = pi_plugin_skills::SkillInfo>,
    {
        self.skills.extend(skills);
        self
    }

    /// Attaches an in-memory [`pi_plugin_prompts::PromptTemplate`].
    #[cfg(feature = "prompts")]
    pub fn prompt_template(mut self, template: pi_plugin_prompts::PromptTemplate) -> Self {
        self.prompt_templates.push(template);
        self
    }

    /// Enables built-in subagent orchestration tools (`spawn_agent`, `wait_agent`, etc.)
    /// backed by caller-supplied or default [`pi_plugin_subagents::SubagentRuntime`].
    #[cfg(feature = "subagents")]
    pub fn builtin_subagents(self) -> Self {
        let runtime = pi_plugin_subagents::SubagentRuntime::default();
        self.plugin_factory(move || pi_plugin_subagents::SubagentsPlugin::new(runtime.clone()))
    }

    /// Enables subagent orchestration with custom in-memory [`pi_plugin_subagents::SubagentProfile`]s.
    #[cfg(feature = "subagents")]
    pub fn subagents<I>(self, profiles: I) -> Self
    where
        I: IntoIterator<Item = pi_plugin_subagents::SubagentProfile>,
    {
        let runtime = pi_plugin_subagents::SubagentRuntime::default();
        let profiles: Vec<_> = profiles.into_iter().collect();
        self.try_plugin(move || {
            pi_plugin_subagents::SubagentsPlugin::from_profiles(runtime.clone(), profiles.clone())
        })
    }

    /// Controls automatic normalization of multimodal tool-result images (`true` by default).
    #[cfg(feature = "tool-images")]
    pub fn normalize_tool_images(mut self, enabled: bool) -> Self {
        self.normalize_tool_images = enabled;
        self
    }

    /// Finalizes the immutable [`Agent`] over a shared [`AgentHarness`].
    pub fn build(self) -> Agent {
        let mut builder = AgentHarness::builder(self.model, "")
            .system_prompt(self.preamble)
            .thinking_level(self.thinking_level)
            .session_options(self.session_options);
        if let Some(limit) = self.max_tool_iterations {
            builder = builder.max_tool_iterations(Some(limit));
        }
        if let Some(active) = self.active_tools {
            builder = builder.active_tools(active);
        }
        if !self.tools.is_empty() {
            let tools = self.tools;
            builder = builder.plugin_factory(move || ToolsetPlugin::new(tools.clone()));
        }
        #[cfg(feature = "skills")]
        if !self.skills.is_empty() {
            let skills = self.skills;
            builder = builder.plugin_factory(move || {
                pi_plugin_skills::SkillsPlugin::from_skills(skills.clone())
            });
        }
        #[cfg(feature = "prompts")]
        if !self.prompt_templates.is_empty() {
            let templates = self.prompt_templates;
            builder = builder.plugin_factory(move || {
                pi_plugin_prompts::PromptTemplatesPlugin::from_templates(templates.clone())
            });
        }
        #[cfg(feature = "tool-images")]
        if self.normalize_tool_images {
            builder = builder.plugin_factory(pi_media::plugin::ToolResultImageNormalizer::default);
        }
        for transform in self.harness_transforms {
            builder = transform(builder);
        }
        Agent {
            harness: builder.build(),
        }
    }
}

/// Programmable, domain-neutral AI agent supporting both stateless one-shot [`Self::prompt`]
/// calls and stateful/persisted [`Self::session`] conversations.
pub struct Agent {
    harness: AgentHarness,
}

impl Agent {
    /// Starts an [`AgentBuilder`] for custom or scripted [`ProviderPlugin`] setups.
    pub fn builder(model: impl IntoModelSelection) -> Result<AgentBuilder, PiError> {
        Ok(AgentBuilder::new(model.into_model_selection()?))
    }

    /// Executes a stateless one-shot prompt on a pathless ephemeral session and returns the
    /// assistant's response, closing the ephemeral session before returning.
    pub async fn prompt(&self, input: impl Into<SessionInput>) -> Result<PromptResponse, PiError> {
        let (_abort, signal) = AbortHandle::new();
        self.prompt_with_signal(input, signal).await
    }

    /// Executes a stateless one-shot prompt honoring a caller-owned [`AbortSignal`],
    /// guaranteeing ephemeral session closure on completion or cancellation.
    pub async fn prompt_with_signal(
        &self,
        input: impl Into<SessionInput>,
        signal: AbortSignal,
    ) -> Result<PromptResponse, PiError> {
        if signal.is_aborted() {
            return Err(PiError::Aborted);
        }
        let session = self
            .harness
            .sessions()
            .create_session(CreateSessionOptions::ephemeral())
            .await?;
        let run_result = run_prompt_on_session_with_signal(&session, input.into(), signal).await;
        let close_result = self.harness.sessions().close_session(&session).await;
        let response = run_result?;
        close_result?;
        Ok(response)
    }

    /// Streams incremental assistant deltas and tool events for a stateless one-shot prompt.
    ///
    /// Dropping [`PromptStream`] early immediately cancels the in-flight run and closes the
    /// ephemeral session asynchronously without leaking active sessions.
    pub async fn prompt_stream(
        &self,
        input: impl Into<SessionInput>,
    ) -> Result<PromptStream, PiError> {
        let session = self
            .harness
            .sessions()
            .create_session(CreateSessionOptions::ephemeral())
            .await?;
        Ok(spawn_prompt_stream(
            Some(self.harness.sessions().clone()),
            session,
            input.into(),
        ))
    }

    /// Executes a stateless prompt and validates/deserializes the final response against `T`'s
    /// [`JsonSchema`] and [`DeserializeOwned`] contract.
    pub async fn prompt_structured<T>(&self, input: impl Into<SessionInput>) -> Result<T, PiError>
    where
        T: DeserializeOwned + JsonSchema,
    {
        let (_abort, signal) = AbortHandle::new();
        self.prompt_structured_with_signal::<T>(input, signal).await
    }

    /// Executes a schema-validated structured prompt honoring a caller-owned [`AbortSignal`].
    pub async fn prompt_structured_with_signal<T>(
        &self,
        input: impl Into<SessionInput>,
        signal: AbortSignal,
    ) -> Result<T, PiError>
    where
        T: DeserializeOwned + JsonSchema,
    {
        let schema = schemars::schema_for!(T);
        let schema_value = serde_json::to_value(&schema)
            .map_err(|err| PiError::StructuredOutput(format!("invalid JSON schema: {err}")))?;
        let augmented = augment_input_with_schema(input.into(), &schema_value)?;
        let response = self.prompt_with_signal(augmented, signal).await?;
        parse_and_validate_structured_output::<T>(response.text(), &schema_value)
    }

    /// Configures and opens a multi-turn [`AgentSessionHandle`] (ephemeral in-memory by default,
    /// or backed by a custom async [`SessionJournal`] or configured [`SessionRepository`]).
    pub fn session(&self) -> SessionBuilder<'_> {
        SessionBuilder {
            agent: self,
            options: CreateSessionOptions::ephemeral(),
        }
    }

    /// Escape hatch to the underlying [`AgentHarness`] and [`crate::SessionManager`].
    pub fn harness(&self) -> &AgentHarness {
        &self.harness
    }

    /// Gracefully shuts down all active sessions managed by this agent.
    pub async fn shutdown(&self) -> Result<(), PiError> {
        self.harness.sessions().shutdown().await?;
        Ok(())
    }
}

/// Builder for opening a multi-turn or custom-persisted [`AgentSessionHandle`].
pub struct SessionBuilder<'a> {
    agent: &'a Agent,
    options: CreateSessionOptions,
}

impl<'a> SessionBuilder<'a> {
    /// Attaches a custom async [`SessionJournal`] (e.g. SQLite, Postgres, Redis, or S3).
    pub fn journal<J>(mut self, journal: J) -> Self
    where
        J: SessionJournal + 'static,
    {
        self.options = self.options.with_journal(Box::new(journal));
        self
    }

    /// Attaches a boxed async [`SessionJournal`].
    pub fn boxed_journal(mut self, journal: Box<dyn SessionJournal>) -> Self {
        self.options = self.options.with_journal(journal);
        self
    }

    /// Allocates persistence from the agent harness's configured [`SessionRepository`].
    pub fn repository(mut self) -> Self {
        self.options = self.options.persistent(true);
        self
    }

    pub fn session_id(mut self, id: impl Into<String>) -> Self {
        self.options = self.options.session_id(id.into());
        self
    }

    pub fn metadata(mut self, metadata: serde_json::Map<String, serde_json::Value>) -> Self {
        self.options = self.options.metadata(metadata);
        self
    }

    /// Attaches a session-local [`Plugin`] rebuilt across generation reloads.
    pub fn plugin<P>(self, plugin: P) -> Self
    where
        P: Plugin + Clone + 'static,
    {
        self.plugin_factory(move || plugin.clone())
    }

    /// Attaches a session-local [`Plugin`] factory rebuilt across generation reloads.
    pub fn plugin_factory<F, P>(mut self, factory: F) -> Self
    where
        F: Fn() -> P + Send + Sync + 'static,
        P: Plugin + 'static,
    {
        self.options.generation_overlay = std::mem::take(&mut self.options.generation_overlay)
            .with_plugin(move || Arc::new(factory()) as Arc<dyn Plugin>);
        self
    }

    pub async fn open(self) -> Result<AgentSessionHandle, PiError> {
        let session = self
            .agent
            .harness
            .sessions()
            .create_session(self.options)
            .await?;
        Ok(AgentSessionHandle { session })
    }
}

/// High-level handle to a live multi-turn [`Session`].
#[derive(Clone)]
pub struct AgentSessionHandle {
    session: Session,
}

impl AgentSessionHandle {
    pub fn id(&self) -> String {
        self.session.id()
    }

    pub async fn prompt(&self, input: impl Into<SessionInput>) -> Result<PromptResponse, PiError> {
        let (_abort, signal) = AbortHandle::new();
        self.prompt_with_signal(input, signal).await
    }

    pub async fn prompt_with_signal(
        &self,
        input: impl Into<SessionInput>,
        signal: AbortSignal,
    ) -> Result<PromptResponse, PiError> {
        run_prompt_on_session_with_signal(&self.session, input.into(), signal).await
    }

    pub fn prompt_stream(&self, input: impl Into<SessionInput>) -> PromptStream {
        spawn_prompt_stream(None, self.session.clone(), input.into())
    }

    pub async fn prompt_structured<T>(&self, input: impl Into<SessionInput>) -> Result<T, PiError>
    where
        T: DeserializeOwned + JsonSchema,
    {
        let schema = schemars::schema_for!(T);
        let schema_value = serde_json::to_value(&schema)
            .map_err(|err| PiError::StructuredOutput(format!("invalid JSON schema: {err}")))?;
        let augmented = augment_input_with_schema(input.into(), &schema_value)?;
        let response = self.prompt(augmented).await?;
        parse_and_validate_structured_output::<T>(response.text(), &schema_value)
    }

    pub async fn reload(&self) -> Result<(), PiError> {
        self.session.reload().await?;
        Ok(())
    }

    pub fn raw(&self) -> &Session {
        &self.session
    }
}

/// Ergonomic outcome returned by [`Agent::prompt`] and [`AgentSessionHandle::prompt`].
#[derive(Debug, Clone)]
pub struct PromptResponse {
    text: String,
    messages: Vec<Message>,
    usage: Usage,
}

impl PromptResponse {
    /// Concatenated text of the final assistant message in the turn.
    pub fn text(&self) -> &str {
        &self.text
    }

    /// Alias matching `rig`'s `response.output()` spelling.
    pub fn output(&self) -> &str {
        &self.text
    }

    /// Complete transcript messages snapshot after the turn completed.
    pub fn messages(&self) -> &[Message] {
        &self.messages
    }

    /// Aggregated token usage across assistant messages in the session snapshot.
    pub fn usage(&self) -> &Usage {
        &self.usage
    }
}

impl fmt::Display for PromptResponse {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.text)
    }
}

async fn run_prompt_on_session_with_signal(
    session: &Session,
    input: SessionInput,
    signal: AbortSignal,
) -> Result<PromptResponse, PiError> {
    if signal.is_aborted() {
        return Err(PiError::Aborted);
    }
    let outcome = tokio::select! {
        biased;
        () = signal.wait() => {
            session.abort();
            return Err(PiError::Aborted);
        }
        res = session.prompt(input) => res?,
    };
    if signal.is_aborted() {
        return Err(PiError::Aborted);
    }
    match outcome {
        PromptOutcome::Agent(agent_outcome) => match agent_outcome.stop {
            AgentLoopStop::Completed | AgentLoopStop::TerminatedByTools => {
                let text = agent_outcome
                    .new_messages
                    .iter()
                    .rev()
                    .find_map(|message| match message {
                        Message::Assistant(assistant) => {
                            Some(extract_assistant_text(&assistant.content))
                        }
                        _ => None,
                    })
                    .unwrap_or_default();
                let mut usage = Usage::default();
                for message in &agent_outcome.new_messages {
                    match message {
                        Message::Assistant(assistant) => {
                            usage.saturating_add_assign(&assistant.usage);
                        }
                        Message::ToolResult(tool_result) => {
                            if let Some(tool_usage) = &tool_result.usage {
                                usage.saturating_add_assign(tool_usage);
                            }
                        }
                        Message::System(_) | Message::User(_) | Message::Custom(_) => {}
                    }
                }
                let messages = (*session.snapshot().agent.messages).clone();
                Ok(PromptResponse {
                    text,
                    messages,
                    usage,
                })
            }
            AgentLoopStop::ProviderError => {
                let error_message = agent_outcome
                    .new_messages
                    .iter()
                    .rev()
                    .find_map(|message| match message {
                        Message::Assistant(assistant) => assistant.error_message.clone(),
                        _ => None,
                    })
                    .unwrap_or_else(|| "provider request failed".to_string());
                Err(PiError::ProviderFailure(error_message))
            }
            AgentLoopStop::Aborted => Err(PiError::Aborted),
            AgentLoopStop::MaxToolIterations => {
                let iterations = agent_outcome
                    .new_messages
                    .iter()
                    .filter(|message| {
                        matches!(
                            message,
                            Message::Assistant(assistant) if !assistant.tool_calls().is_empty()
                        )
                    })
                    .count()
                    .saturating_sub(1);
                Err(PiError::MaxToolIterations { iterations })
            }
            AgentLoopStop::Suspended => {
                let reason = agent_outcome
                    .suspend_reason
                    .unwrap_or_else(|| SuspendReason::awaiting_external("prompt suspended"));
                Err(PiError::Suspended(reason))
            }
        },
        PromptOutcome::Handled => {
            let messages = (*session.snapshot().agent.messages).clone();
            Ok(PromptResponse {
                text: String::new(),
                messages,
                usage: Usage::default(),
            })
        }
        PromptOutcome::Queued { kind, entry_id } => Err(PiError::Configuration(format!(
            "prompt was queued ({kind:?}, entry `{entry_id}`) on an active session instead of executing synchronously"
        ))),
        other => Err(PiError::Configuration(format!(
            "unexpected session prompt outcome: {other:?}"
        ))),
    }
}

fn extract_assistant_text(blocks: &[ContentBlock]) -> String {
    let mut parts = Vec::new();
    for block in blocks {
        if let ContentBlock::Text(text) = block
            && !text.text.is_empty()
        {
            parts.push(text.text.as_str());
        }
    }
    parts.join("\n")
}

/// Incremental event yielded by [`Agent::prompt_stream`] and [`AgentSessionHandle::prompt_stream`].
#[derive(Debug, Clone)]
pub enum PromptStreamEvent {
    TextDelta(String),
    ThinkingDelta(String),
    ToolStart {
        tool_call_id: ToolCallId,
        tool_name: String,
    },
    ToolEnd {
        tool_call_id: ToolCallId,
        tool_name: String,
        is_error: bool,
    },
    Done(PromptResponse),
}

/// Cancel-safe async [`Stream`] of [`PromptStreamEvent`]s.
pub struct PromptStream {
    rx: mpsc::Receiver<Result<PromptStreamEvent, PiError>>,
    cancel_on_drop: AbortHandle,
}

impl Stream for PromptStream {
    type Item = Result<PromptStreamEvent, PiError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

impl Drop for PromptStream {
    fn drop(&mut self) {
        self.cancel_on_drop.abort();
    }
}

const PROMPT_STREAM_HIGH_WATERMARK: usize = 256;

fn map_prompt_stream_event(session_event: AgentSessionEvent) -> Option<PromptStreamEvent> {
    let AgentSessionEvent::Agent(event) = session_event else {
        return None;
    };
    match *event {
        AgentEvent::MessageUpdate { update, .. } => match update.as_ref() {
            StreamEvent::TextDelta { delta, .. } if !delta.is_empty() => {
                Some(PromptStreamEvent::TextDelta(delta.clone()))
            }
            StreamEvent::ThinkingDelta { delta, .. } if !delta.is_empty() => {
                Some(PromptStreamEvent::ThinkingDelta(delta.clone()))
            }
            _ => None,
        },
        AgentEvent::ToolExecutionStart {
            tool_call_id,
            tool_name,
            ..
        } => Some(PromptStreamEvent::ToolStart {
            tool_call_id,
            tool_name,
        }),
        AgentEvent::ToolExecutionEnd {
            tool_call_id,
            tool_name,
            is_error,
            ..
        } => Some(PromptStreamEvent::ToolEnd {
            tool_call_id,
            tool_name,
            is_error,
        }),
        _ => None,
    }
}

fn spawn_prompt_stream(
    ephemeral_manager: Option<pi_session::SessionManager>,
    session: Session,
    input: SessionInput,
) -> PromptStream {
    let (tx, rx) = mpsc::channel(PROMPT_STREAM_HIGH_WATERMARK);
    let (cancel_on_drop, signal) = AbortHandle::new();
    let mut cursor = session.subscribe(pi_session::CursorDeliveryMode::LosslessBackpressured {
        high_watermark: PROMPT_STREAM_HIGH_WATERMARK,
    });

    tokio::spawn(async move {
        let result = {
            let mut prompt_fut = std::pin::pin!(run_prompt_on_session_with_signal(
                &session,
                input,
                signal.clone()
            ));
            let mut cursor_open = true;
            loop {
                tokio::select! {
                    biased;
                    update = cursor.recv(), if cursor_open => {
                        match update {
                            Some(pi_session::SessionStreamUpdate::Event(ev)) => {
                                if let pi_session::SessionStreamPayload::Event(ref payload) = ev.payload
                                    && let Some(mapped) = map_prompt_stream_event(payload.clone())
                                    && tx.send(Ok(mapped)).await.is_err()
                                {
                                    break Err(PiError::Aborted);
                                }
                            }
                            Some(pi_session::SessionStreamUpdate::Reset { .. }) => {}
                            None => {
                                cursor_open = false;
                            }
                        }
                    }
                    res = &mut prompt_fut => {
                        while let Some(update) = cursor.try_recv() {
                            if let pi_session::SessionStreamUpdate::Event(ev) = update
                                && let pi_session::SessionStreamPayload::Event(ref payload) = ev.payload
                                && let Some(mapped) = map_prompt_stream_event(payload.clone())
                                && tx.send(Ok(mapped)).await.is_err()
                            {
                                break;
                            }
                        }
                        break res;
                    }
                }
            }
        };
        if let Some(manager) = ephemeral_manager {
            let _ = manager.close_session(&session).await;
        }
        if !signal.is_aborted() {
            match result {
                Ok(response) => {
                    let _ = tx.send(Ok(PromptStreamEvent::Done(response))).await;
                }
                Err(err) => {
                    let _ = tx.send(Err(err)).await;
                }
            }
        }
    });

    PromptStream { rx, cancel_on_drop }
}

fn augment_input_with_schema(
    input: SessionInput,
    schema: &serde_json::Value,
) -> Result<SessionInput, PiError> {
    let schema_str = serde_json::to_string(schema)
        .map_err(|err| PiError::StructuredOutput(format!("failed to serialize schema: {err}")))?;
    let suffix = format!(
        "\n\nRespond ONLY with a valid JSON value conforming strictly to this JSON Schema:\n{schema_str}"
    );
    let augmented_text = format!("{}{suffix}", input.text());
    let images = input.images().to_vec();
    let mut next = SessionInput::new(augmented_text);
    if !images.is_empty() {
        next = next.with_images(images);
    }
    Ok(next)
}

fn parse_and_validate_structured_output<T: DeserializeOwned>(
    raw_text: &str,
    schema: &serde_json::Value,
) -> Result<T, PiError> {
    let candidate = strip_json_code_fence(raw_text.trim());
    let value: serde_json::Value = serde_json::from_str(candidate).map_err(|err| {
        PiError::StructuredOutput(format!(
            "assistant response is not valid JSON ({err}): {raw_text}"
        ))
    })?;
    validate_json_against_schema(&value, schema, schema, "$")?;
    serde_json::from_value::<T>(value).map_err(|err| {
        PiError::StructuredOutput(format!("JSON failed typed deserialization ({err})"))
    })
}

fn strip_json_code_fence(trimmed: &str) -> &str {
    if let Some(rest) = trimmed.strip_prefix("```") {
        let after_lang = rest.find('\n').map(|idx| &rest[idx + 1..]).unwrap_or(rest);
        if let Some(body) = after_lang.strip_suffix("```") {
            return body.trim();
        }
    }
    trimmed
}

fn validate_json_against_schema(
    value: &serde_json::Value,
    schema: &serde_json::Value,
    root_schema: &serde_json::Value,
    path: &str,
) -> Result<(), PiError> {
    if let Some(b) = schema.as_bool() {
        return if b {
            Ok(())
        } else {
            Err(PiError::StructuredOutput(format!(
                "schema `false` rejected value at `{path}`"
            )))
        };
    }
    let Some(obj) = schema.as_object() else {
        return Ok(());
    };
    if let Some(ref_path) = obj.get("$ref").and_then(serde_json::Value::as_str)
        && let Some(target) = resolve_schema_ref(root_schema, ref_path)
    {
        validate_json_against_schema(value, target, root_schema, path)?;
    }
    if let Some(enum_vals) = obj.get("enum").and_then(serde_json::Value::as_array)
        && !enum_vals.iter().any(|candidate| candidate == value)
    {
        return Err(PiError::StructuredOutput(format!(
            "value at `{path}` does not match schema `enum`"
        )));
    }
    if let Some(type_val) = obj.get("type") {
        let allowed_types: Vec<&str> = match type_val {
            serde_json::Value::String(s) => vec![s.as_str()],
            serde_json::Value::Array(arr) => {
                arr.iter().filter_map(serde_json::Value::as_str).collect()
            }
            _ => Vec::new(),
        };
        if !allowed_types.is_empty()
            && !allowed_types
                .iter()
                .any(|expected| json_value_matches_type(value, expected))
        {
            return Err(PiError::StructuredOutput(format!(
                "expected type {:?} at `{path}`, got {}",
                allowed_types, value
            )));
        }
    }
    if let Some(val_obj) = value.as_object() {
        if let Some(required) = obj.get("required").and_then(serde_json::Value::as_array) {
            for req in required.iter().filter_map(serde_json::Value::as_str) {
                if !val_obj.contains_key(req) {
                    return Err(PiError::StructuredOutput(format!(
                        "missing required property `{req}` at `{path}`"
                    )));
                }
            }
        }
        if let Some(props) = obj.get("properties").and_then(serde_json::Value::as_object) {
            for (prop_key, prop_val) in val_obj {
                if let Some(prop_schema) = props.get(prop_key) {
                    let child_path = format!("{path}.{prop_key}");
                    validate_json_against_schema(prop_val, prop_schema, root_schema, &child_path)?;
                }
            }
        }
    }
    if let Some(val_arr) = value.as_array()
        && let Some(items_schema) = obj.get("items")
    {
        for (idx, item) in val_arr.iter().enumerate() {
            let child_path = format!("{path}[{idx}]");
            validate_json_against_schema(item, items_schema, root_schema, &child_path)?;
        }
    }
    Ok(())
}

fn resolve_schema_ref<'a>(
    root: &'a serde_json::Value,
    ref_path: &str,
) -> Option<&'a serde_json::Value> {
    let pointer = ref_path.strip_prefix('#')?;
    root.pointer(pointer)
}

fn json_value_matches_type(value: &serde_json::Value, expected: &str) -> bool {
    match expected {
        "null" => value.is_null(),
        "boolean" => value.is_boolean(),
        "string" => value.is_string(),
        "array" => value.is_array(),
        "object" => value.is_object(),
        "integer" => value.is_i64() || value.is_u64(),
        "number" => value.is_number(),
        _ => true,
    }
}
