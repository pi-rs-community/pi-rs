use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use futures_core::Stream;
use serde_json::value::RawValue;

use crate::{
    AbortSignal, DeferredHandle, Message, ModelId, ModelSpec, ProviderId, ProviderPluginDriver,
    StreamEvent, ThinkingBudgets, ThinkingLevel, ToolSpec,
};

/// Request-local prompt-cache policy. An absent override preserves the provider default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheRetention {
    None,
    Short,
    Long,
}

#[derive(Debug, Clone)]
pub struct ProviderRequest {
    pub model: ModelId,
    /// Effective generation-local model metadata. Runtime callers populate
    /// this from the frozen catalog so protocol adapters can honor model
    /// compatibility settings without depending on catalog policy.
    pub model_spec: Option<ModelSpec>,
    pub system_prompt: String,
    pub messages: Vec<Message>,
    pub tools: Vec<ToolSpec>,
    pub thinking_level: ThinkingLevel,
    pub thinking_budgets: Option<ThinkingBudgets>,
    /// Optional output cap for standalone operations such as compaction.
    /// Providers that do not support a request-side cap may ignore it.
    pub max_output_tokens: Option<u64>,
    /// Overrides provider/environment prompt-cache retention for this request only.
    pub cache_retention: Option<CacheRetention>,
    /// Per-request headers contributed by routing layers such as models.json.
    /// Providers may ignore these when their protocol does not use HTTP.
    pub headers: BTreeMap<String, String>,
    /// Provider-specific request parameters. Concrete providers decide how
    /// these are represented on the wire.
    pub sampling_params: BTreeMap<String, Arc<RawValue>>,
    /// Routing identity, normally the persisted session affinity key. Standalone
    /// callers may supply a fresh identity without enabling prompt caching.
    pub session_id: Option<String>,
    /// Optional provider service tier (e.g. OpenAI `flex` / `priority` / `fast`).
    pub service_tier: Option<String>,
    /// Optional thinking display mode (e.g. Anthropic `summarized` / `omitted`).
    pub thinking_display: Option<String>,
    /// Optional end-user / routing metadata identifier (e.g. Anthropic `metadata.user_id`).
    pub metadata_user_id: Option<String>,
    /// Requests asynchronous background execution (`StopReason::Deferred` + `DeferredHandle`)
    /// when supported by the target provider.
    pub deferred: bool,
}

pub type ProviderStream =
    Pin<Box<dyn Stream<Item = Result<StreamEvent, ProviderError>> + Send + 'static>>;

/// Awaits the next item from a [`ProviderStream`] without requiring callers
/// to depend on `futures-core` or `futures` directly.
pub async fn next_provider_stream_event(
    stream: &mut ProviderStream,
) -> Option<Result<StreamEvent, ProviderError>> {
    std::future::poll_fn(|cx| Pin::new(&mut *stream).poll_next(cx)).await
}

/// Builds a [`ProviderStream`] backed by an in-memory iterator of stream events.
pub fn provider_stream_from_iter<I>(events: I) -> ProviderStream
where
    I: IntoIterator<Item = Result<StreamEvent, ProviderError>>,
    I::IntoIter: Send + Unpin + 'static,
{
    struct IterStream<T>(T);

    impl<T: Iterator<Item = Result<StreamEvent, ProviderError>> + Unpin> Stream for IterStream<T> {
        type Item = Result<StreamEvent, ProviderError>;

        fn poll_next(
            mut self: Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Self::Item>> {
            std::task::Poll::Ready(self.0.next())
        }
    }

    Box::pin(IterStream(events.into_iter()))
}

/// Generation-local execution capabilities passed separately from semantic
/// provider request data. Concrete providers invoke wire-level hooks at the
/// point where their final payload exists.
#[derive(Clone)]
pub struct ProviderCallContext {
    generation: u64,
    provider_id: ProviderId,
    model_id: ModelId,
    provider_plugins: Arc<ProviderPluginDriver>,
    disable_continuation: bool,
}

impl std::fmt::Debug for ProviderCallContext {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ProviderCallContext")
            .field("generation", &self.generation)
            .field("provider_id", &self.provider_id)
            .field("model_id", &self.model_id)
            .finish_non_exhaustive()
    }
}

impl ProviderCallContext {
    pub fn new(
        generation: u64,
        provider_id: ProviderId,
        model_id: ModelId,
        provider_plugins: Arc<ProviderPluginDriver>,
    ) -> Self {
        Self {
            generation,
            provider_id,
            model_id,
            provider_plugins,
            disable_continuation: false,
        }
    }

    pub fn with_disable_continuation(mut self, disable: bool) -> Self {
        self.disable_continuation = disable;
        self
    }

    pub fn disable_continuation(&self) -> bool {
        self.disable_continuation
    }

    pub fn without_plugins(provider_id: ProviderId, model_id: ModelId) -> Self {
        Self::new(
            0,
            provider_id,
            model_id,
            Arc::new(
                ProviderPluginDriver::new(Vec::new())
                    .expect("an empty provider plugin driver is always valid"),
            ),
        )
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn env(&self) -> &crate::Environment {
        self.provider_plugins.env()
    }

    pub fn provider_id(&self) -> &ProviderId {
        &self.provider_id
    }

    pub fn model_id(&self) -> &ModelId {
        &self.model_id
    }

    pub async fn before_provider_request(
        &self,
        signal: &AbortSignal,
        payload: Arc<RawValue>,
    ) -> Result<Arc<RawValue>, ProviderError> {
        self.provider_plugins
            .before_provider_request(
                self.generation,
                &self.provider_id,
                &self.model_id,
                signal,
                payload,
            )
            .await
            .map_err(|error| ProviderError::Failure(error.to_string()))
    }

    pub async fn before_provider_headers(
        &self,
        signal: &AbortSignal,
        headers: BTreeMap<String, String>,
    ) -> BTreeMap<String, String> {
        self.provider_plugins
            .before_provider_headers(
                self.generation,
                &self.provider_id,
                &self.model_id,
                signal,
                headers,
            )
            .await
    }

    pub async fn after_provider_response(
        &self,
        signal: &AbortSignal,
        status: u16,
        headers: BTreeMap<String, String>,
    ) {
        self.provider_plugins
            .after_provider_response(
                self.generation,
                &self.provider_id,
                &self.model_id,
                signal,
                status,
                headers,
            )
            .await;
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ProviderError {
    #[error("provider request aborted")]
    Aborted,
    #[error("provider protocol error: {0}")]
    Protocol(String),
    #[error("provider failed: {0}")]
    Failure(String),
}

impl ProviderError {
    /// Removes the Rust diagnostic prefix added by this type's `Display` so
    /// [`Provider::classify_error`] sees the provider's original text, keeping
    /// anchored status and exclusion rules meaningful.
    pub fn strip_display_prefix(text: &str) -> &str {
        text.strip_prefix("provider failed: ")
            .or_else(|| text.strip_prefix("provider protocol error: "))
            .unwrap_or(text)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProviderAvailability {
    Available,
    MissingCredentials,
}

impl ProviderAvailability {
    pub fn is_available(&self) -> bool {
        matches!(self, Self::Available)
    }
}

#[async_trait]
pub trait Provider: Send + Sync {
    fn id(&self) -> ProviderId;

    fn name(&self) -> String {
        self.id().to_string()
    }

    /// Credential-blind availability for the current immutable generation.
    /// Providers with request-time credential resolution should override this
    /// when they can determine configuration without resolving secret values.
    fn availability(&self) -> ProviderAvailability {
        ProviderAvailability::Available
    }

    /// Credential-blind availability for one typed catalog entry. Routing
    /// overlays can distinguish per-model credentials without exposing them.
    fn model_availability(&self, _model: &crate::AnyModelSpec) -> ProviderAvailability {
        self.availability()
    }

    /// Borrowed chat-model availability fast path avoiding `AnyModelSpec` cloning.
    fn chat_model_availability(&self, _model: &crate::ModelSpec) -> ProviderAvailability {
        self.availability()
    }

    /// Query-time authentication and credential-specific filtering. Registries stay
    /// immutable; implementations must not refresh OAuth or return credentials.
    /// The default supports static providers through their configured availability.
    async fn filter_available_models(
        &self,
        models: Vec<crate::AnyModelSpec>,
        signal: AbortSignal,
    ) -> Result<Vec<crate::AnyModelSpec>, ProviderError> {
        if signal.is_aborted() {
            return Err(ProviderError::Aborted);
        }
        Ok(models
            .into_iter()
            .filter(|model| self.model_availability(model).is_available())
            .collect())
    }

    async fn stream(
        &self,
        request: ProviderRequest,
        context: ProviderCallContext,
        signal: AbortSignal,
    ) -> Result<ProviderStream, ProviderError> {
        let _ = (request, context, signal);
        Err(ProviderError::Protocol(
            "provider does not support chat".into(),
        ))
    }

    /// Classifies this provider's failure text for Session recovery policy
    /// (context-overflow compaction and transient-error retry). The default
    /// applies Pi's provider-neutral tables; override to add vendor-specific
    /// signals, typically through [`crate::classify_provider_error_message_with`].
    /// Delegating wrappers must forward this hook to the provider they wrap.
    fn classify_error(&self, error: &str) -> crate::ProviderErrorClass {
        crate::classify_provider_error_message(error)
    }

    fn supports_deferred(&self) -> bool {
        false
    }

    async fn fetch_deferred(
        &self,
        model: &ModelSpec,
        handle: &DeferredHandle,
        headers: BTreeMap<String, String>,
        context: ProviderCallContext,
        signal: AbortSignal,
    ) -> Result<ProviderStream, ProviderError> {
        let _ = (model, handle, headers, context, signal);
        Err(ProviderError::Protocol(format!(
            "provider {} does not support deferred responses",
            self.id()
        )))
    }

    async fn cancel_deferred(
        &self,
        model: &ModelSpec,
        handle: &DeferredHandle,
        headers: BTreeMap<String, String>,
        context: ProviderCallContext,
        signal: AbortSignal,
    ) -> Result<(), ProviderError> {
        let _ = (model, handle, headers, context, signal);
        Ok(())
    }

    async fn classify(
        &self,
        model: crate::ClassifierModelSpec,
        request: crate::ClassifierContext,
        options: crate::ClassifierOptions,
        context: ProviderCallContext,
        signal: AbortSignal,
    ) -> Result<crate::ClassifierResult, ProviderError> {
        let _ = (model, request, options, context, signal);
        Err(ProviderError::Protocol(
            "provider does not support classification".into(),
        ))
    }

    async fn generate_images(
        &self,
        model: crate::ImageModelSpec,
        request: crate::ImagesContext,
        options: crate::ImagesOptions,
        context: ProviderCallContext,
        signal: AbortSignal,
    ) -> Result<crate::ImagesResult, ProviderError> {
        let _ = (model, request, options, context, signal);
        Err(ProviderError::Protocol(
            "provider does not support image generation".into(),
        ))
    }
}
