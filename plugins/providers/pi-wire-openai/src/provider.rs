use std::collections::BTreeMap;
use std::sync::Arc;

use async_stream::stream;
use async_trait::async_trait;
use futures::StreamExt;
use pi_contract::ProviderError;
use pi_core::time::unix_timestamp_ms as now_ms;
use pi_core::{AbortSignal, ProviderId, ResponseMetadata, StreamEvent};
use pi_provider_core::{
    HttpTransport, ReqwestTransport, SseDecoder, TransportError, insert_header,
    insert_openrouter_attribution_headers, is_openrouter_endpoint, post_json_with_provider_hooks,
    read_error_response,
};
use pi_provider_core::{
    Provider, ProviderAvailability, ProviderCallContext, ProviderRequest, ProviderStream,
};

use crate::config::{OpenAiCompatibleConfig, OpenAiConfig, validate_config};
use crate::request::{
    ResolvedOpenAiCompletionsCompat, affinity_headers_with_env, raw_payload_adapter,
    request_body_with_env,
};
use crate::stream::{ChunkState, consume_json_into};

const API_NAME: &str = "openai-completions";

pub struct OpenAiCompatibleProvider {
    config: OpenAiCompatibleConfig,
    transport: Arc<dyn HttpTransport>,
}

impl OpenAiCompatibleProvider {
    pub fn new(config: OpenAiCompatibleConfig) -> Result<Self, ProviderError> {
        Self::with_transport(config, Arc::new(ReqwestTransport::new()))
    }

    pub fn with_transport(
        config: OpenAiCompatibleConfig,
        transport: Arc<dyn HttpTransport>,
    ) -> Result<Self, ProviderError> {
        validate_config(&config)?;
        Ok(Self { config, transport })
    }

    pub(crate) fn endpoint(&self) -> String {
        completions_endpoint(&self.config.base_url)
    }

    fn headers(
        &self,
        request: &ProviderRequest,
        env: &pi_core::Environment,
        is_openrouter: bool,
    ) -> BTreeMap<String, String> {
        let mut headers = BTreeMap::new();
        insert_header(&mut headers, "Accept", "text/event-stream");
        insert_header(&mut headers, "Content-Type", "application/json");
        if let Some(key) = &self.config.api_key {
            insert_header(&mut headers, "Authorization", format!("Bearer {key}"));
        }
        for (name, value) in &self.config.headers {
            insert_header(&mut headers, name, value);
        }
        if is_openrouter {
            insert_openrouter_attribution_headers(&mut headers);
        }
        for (name, value) in affinity_headers_with_env(request, Some(env)) {
            insert_header(&mut headers, name, value);
        }
        for (name, value) in &request.headers {
            insert_header(&mut headers, name, value);
        }
        headers
    }
}

#[async_trait]
impl Provider for OpenAiCompatibleProvider {
    fn id(&self) -> ProviderId {
        self.config.provider_id.clone()
    }

    fn classify_error(&self, error: &str) -> pi_provider_core::ProviderErrorClass {
        crate::classify_openai_compatible_error(self.config.provider_id.as_str(), error)
    }

    fn availability(&self) -> ProviderAvailability {
        if self.config.api_key.is_some() {
            ProviderAvailability::Available
        } else {
            ProviderAvailability::MissingCredentials
        }
    }

    async fn stream(
        &self,
        request: ProviderRequest,
        context: ProviderCallContext,
        signal: AbortSignal,
    ) -> Result<ProviderStream, ProviderError> {
        let base_url = request
            .model_spec
            .as_ref()
            .and_then(|model| model.base_url.as_deref())
            .unwrap_or(&self.config.base_url);
        let effective_provider = request
            .model_spec
            .as_ref()
            .map_or(self.config.provider_id.as_str(), |spec| {
                spec.provider.as_str()
            });
        let is_openrouter = is_openrouter_endpoint(effective_provider, Some(base_url));
        let headers = self.headers(&request, context.env(), is_openrouter);
        let grammar_properties = pi_provider_core::grammar_tool_input_properties(
            &request.tools,
            ResolvedOpenAiCompletionsCompat::for_request(&request).supports_open_ai_grammar_tools,
        )
        .map_err(ProviderError::Protocol)?;
        let supports_finish_reason =
            ResolvedOpenAiCompletionsCompat::for_request(&request).supports_finish_reason;
        let endpoint = request
            .model_spec
            .as_ref()
            .and_then(|model| model.base_url.as_deref())
            .map(completions_endpoint)
            .unwrap_or_else(|| self.endpoint());
        let body = request_body_with_env(&request, Some(context.env()))?;
        let model_spec = request.model_spec.clone();
        let effective_provider_owned = effective_provider.to_string();
        let payload =
            raw_payload_adapter::build_request(serde_json::to_vec(&body).map_err(|error| {
                ProviderError::Failure(format!("failed to encode OpenAI request: {error}"))
            })?)?;
        let payload = context.before_provider_request(&signal, payload).await?;
        let response = post_json_with_provider_hooks(
            self.transport.as_ref(),
            &context,
            &endpoint,
            headers,
            &payload,
            signal.clone(),
        )
        .await
        .map_err(map_transport_error)?;
        if !(200..300).contains(&response.status) {
            let message = read_error_response(response)
                .await
                .map_err(map_transport_error)?;
            return Err(ProviderError::Failure(message));
        }
        if !response
            .content_type
            .as_deref()
            .is_some_and(|value| value.to_ascii_lowercase().contains("text/event-stream"))
        {
            return Err(ProviderError::Protocol(format!(
                "unexpected Content-Type {:?}; expected text/event-stream",
                response.content_type.as_deref().unwrap_or("<missing>")
            )));
        }

        let provider_id = self.config.provider_id.clone();
        let model = request.model;
        let mut body = response.body;
        let output = stream! {
            yield Ok(StreamEvent::start(ResponseMetadata::new(
                provider_id,
                model.clone(),
                API_NAME,
                now_ms(),
            )));
            let mut decoder = SseDecoder::new();
            let mut sse_events = Vec::new();
            let mut out_events = Vec::new();
            let mut state = ChunkState::for_model(supports_finish_reason, &model)
                .with_grammar(grammar_properties)
                .with_provider_context(&effective_provider_owned, is_openrouter, model_spec);
            loop {
                let next = tokio::select! {
                    _ = signal.wait() => {
                        yield Err(ProviderError::Aborted);
                        return;
                    }
                    next = body.next() => next,
                };
                match next {
                    Some(Ok(bytes)) => {
                        sse_events.clear();
                        if let Err(error) = decoder.push_into(&bytes, &mut sse_events) {
                            yield Err(map_transport_error(error));
                            return;
                        }
                        for event in sse_events.drain(..) {
                            if event.data == "[DONE]" {
                                match state.finish() {
                                    Ok(events) => for event in events { yield Ok(event); },
                                    Err(error) => yield Err(error),
                                }
                                return;
                            }
                            out_events.clear();
                            match consume_json_into(&mut state, &event.data, &mut out_events) {
                                Ok(()) => for event in out_events.drain(..) { yield Ok(event); },
                                Err(error) => { yield Err(error); return; }
                            }
                        }
                    }
                    Some(Err(error)) => {
                        yield Err(map_transport_error(error));
                        return;
                    }
                    None => {
                        match decoder.finish() {
                            Ok(Some(event)) if event.data != "[DONE]" => {
                                out_events.clear();
                                match consume_json_into(&mut state, &event.data, &mut out_events) {
                                    Ok(()) => for event in out_events.drain(..) { yield Ok(event); },
                                    Err(error) => { yield Err(error); return; }
                                }
                            }
                            Ok(_) => {}
                            Err(error) => {
                                yield Err(map_transport_error(error));
                                return;
                            }
                        }
                        match state.finish() {
                            Ok(events) => for event in events { yield Ok(event); },
                            Err(error) => yield Err(error),
                        }
                        return;
                    }
                }
            }
        };
        Ok(Box::pin(output))
    }
}

fn completions_endpoint(base: &str) -> String {
    let base = base.trim();
    let suffix_start = [base.find('?'), base.find('#')]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or(base.len());
    let (path, suffix) = base.split_at(suffix_start);
    let path = path.trim_end_matches('/');
    if path.ends_with("/chat/completions") {
        format!("{path}{suffix}")
    } else {
        format!("{path}/chat/completions{suffix}")
    }
}

pub struct OpenAiProvider {
    inner: crate::responses::OpenAiResponsesCompatibleProvider,
}

impl OpenAiProvider {
    pub fn new(config: OpenAiConfig) -> Result<Self, ProviderError> {
        Ok(Self {
            inner: crate::responses::OpenAiResponsesCompatibleProvider::new(
                config.compatible_config(),
            )?,
        })
    }

    pub fn with_transport(
        config: OpenAiConfig,
        transport: Arc<dyn HttpTransport>,
    ) -> Result<Self, ProviderError> {
        Ok(Self {
            inner: crate::responses::OpenAiResponsesCompatibleProvider::with_transport(
                config.compatible_config(),
                transport,
            )?,
        })
    }
}

#[async_trait]
impl Provider for OpenAiProvider {
    fn id(&self) -> ProviderId {
        ProviderId::new("openai")
    }

    fn availability(&self) -> ProviderAvailability {
        self.inner.availability()
    }

    fn classify_error(&self, error: &str) -> pi_provider_core::ProviderErrorClass {
        self.inner.classify_error(error)
    }

    async fn stream(
        &self,
        request: ProviderRequest,
        context: ProviderCallContext,
        signal: AbortSignal,
    ) -> Result<ProviderStream, ProviderError> {
        self.inner.stream(request, context, signal).await
    }

    fn supports_deferred(&self) -> bool {
        self.inner.supports_deferred()
    }

    async fn fetch_deferred(
        &self,
        model: &pi_core::ModelSpec,
        handle: &pi_core::DeferredHandle,
        headers: BTreeMap<String, String>,
        context: ProviderCallContext,
        signal: AbortSignal,
    ) -> Result<ProviderStream, ProviderError> {
        self.inner
            .fetch_deferred(model, handle, headers, context, signal)
            .await
    }

    async fn cancel_deferred(
        &self,
        model: &pi_core::ModelSpec,
        handle: &pi_core::DeferredHandle,
        headers: BTreeMap<String, String>,
        context: ProviderCallContext,
        signal: AbortSignal,
    ) -> Result<(), ProviderError> {
        self.inner
            .cancel_deferred(model, handle, headers, context, signal)
            .await
    }
}

fn map_transport_error(error: TransportError) -> ProviderError {
    error.into_provider_error()
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use pi_contract::PluginError;
    use pi_core::PluginId;
    use pi_provider_core::{
        AfterProviderResponseEvent, BeforeProviderHeadersEvent, BeforeProviderRequestEvent,
        ProviderPlugin, ProviderPluginContext, ProviderPluginDriver,
    };
    use pi_provider_core::{HttpResponse, TransportError};
    use serde_json::value::RawValue;
    use serde_json::{Value, json};

    use super::*;
    use pi_core::{ModelId, ThinkingLevel};

    fn raw(value: Value) -> Arc<RawValue> {
        pi_core::json::parse_raw_value(&serde_json::to_vec(&value).unwrap()).unwrap()
    }

    struct CapturingTransport {
        body: Mutex<Option<Value>>,
        headers: Mutex<Option<BTreeMap<String, String>>>,
    }

    struct ErrorTransport;

    #[async_trait]
    impl HttpTransport for ErrorTransport {
        async fn post_json(
            &self,
            _url: &str,
            _headers: &BTreeMap<String, String>,
            _body: &std::sync::Arc<serde_json::value::RawValue>,
            _signal: AbortSignal,
        ) -> Result<HttpResponse, TransportError> {
            let body = r#"{"error":{"message":"API key is invalid","type":"invalid_request_error","code":"invalid_api_key","unknown":"preserved"}}"#;
            Ok(HttpResponse {
                status: 401,
                content_type: Some("application/json".to_string()),
                headers: vec![("x-request-id".to_string(), "req_auth".to_string())],
                body: Box::pin(futures::stream::iter(vec![Ok(
                    pi_provider_core::Bytes::copy_from_slice(body.as_bytes()),
                )])),
            })
        }
    }

    #[async_trait]
    impl HttpTransport for CapturingTransport {
        async fn post_json(
            &self,
            _url: &str,
            headers: &BTreeMap<String, String>,
            body: &std::sync::Arc<serde_json::value::RawValue>,
            _signal: AbortSignal,
        ) -> Result<HttpResponse, TransportError> {
            *self
                .body
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) =
                Some(serde_json::from_slice(body.get().as_bytes()).unwrap());
            *self
                .headers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(headers.clone());
            Ok(HttpResponse {
                status: 200,
                content_type: Some("text/event-stream".to_string()),
                headers: vec![("x-response-id".to_string(), "response-1".to_string())],
                body: Box::pin(futures::stream::empty()),
            })
        }
    }

    struct PayloadPlugin {
        responses: Arc<Mutex<Vec<String>>>,
    }

    #[pi_provider_core::provider_plugin]
    impl ProviderPlugin for PayloadPlugin {
        fn id(&self) -> PluginId {
            PluginId::new("payload-hook")
        }

        async fn before_provider_request(
            &self,
            context: ProviderPluginContext,
            event: BeforeProviderRequestEvent,
        ) -> std::result::Result<Option<Arc<RawValue>>, PluginError> {
            assert_eq!(context.generation(), 3);
            assert_eq!(context.provider_id(), &ProviderId::new("custom"));
            assert_eq!(context.model_id(), &ModelId::new("model"));
            let mut payload: Value = serde_json::from_str(event.payload.get()).unwrap();
            payload["hooked"] = json!(true);
            Ok(Some(raw(payload)))
        }

        async fn before_provider_headers(
            &self,
            _context: ProviderPluginContext,
            event: BeforeProviderHeadersEvent,
        ) -> std::result::Result<Option<BTreeMap<String, Option<String>>>, PluginError> {
            assert_eq!(
                event.headers["Accept"].as_deref(),
                Some("text/event-stream")
            );
            assert_eq!(
                event.headers["Content-Type"].as_deref(),
                Some("application/json")
            );
            let mut headers = event.headers;
            headers.insert("X-Hooked".to_string(), Some("yes".to_string()));
            Ok(Some(headers))
        }

        async fn after_provider_response(
            &self,
            _context: ProviderPluginContext,
            event: AfterProviderResponseEvent,
        ) -> std::result::Result<(), PluginError> {
            self.responses.lock().unwrap().push(format!(
                "{}:{}",
                event.status, event.headers["x-response-id"]
            ));
            Ok(())
        }
    }

    #[test]
    fn endpoint_accepts_root_or_full_url() {
        let root = OpenAiCompatibleProvider::new(OpenAiCompatibleConfig::without_api_key(
            "http://localhost:11434/v1",
        ))
        .unwrap();
        assert_eq!(
            root.endpoint(),
            "http://localhost:11434/v1/chat/completions"
        );
        let full = OpenAiCompatibleProvider::new(OpenAiCompatibleConfig::without_api_key(
            "https://api.openai.com/v1/chat/completions",
        ))
        .unwrap();
        assert_eq!(
            full.endpoint(),
            "https://api.openai.com/v1/chat/completions"
        );

        let full_with_query = OpenAiCompatibleProvider::new(
            OpenAiCompatibleConfig::without_api_key(
                "https://gateway.example/openai/deployments/chat/completions?api-version=2024-02-01",
            ),
        )
        .unwrap();
        assert_eq!(
            full_with_query.endpoint(),
            "https://gateway.example/openai/deployments/chat/completions?api-version=2024-02-01"
        );
    }

    #[test]
    fn request_headers_override_static_credentials_case_insensitively() {
        let provider = OpenAiCompatibleProvider::new(
            OpenAiCompatibleConfig::new("https://example.test/v1", "static")
                .header("X-Static", "yes"),
        )
        .unwrap();
        let request = ProviderRequest {
            model: ModelId::new("model"),
            model_spec: None,
            system_prompt: String::new(),
            messages: Vec::new(),
            tools: Vec::new(),
            thinking_level: ThinkingLevel::Off,
            thinking_budgets: None,
            max_output_tokens: None,
            cache_retention: None,
            headers: BTreeMap::from([("authorization".to_string(), "Bearer request".to_string())]),
            sampling_params: BTreeMap::new(),
            session_id: None,
            service_tier: None,
            thinking_display: None,
            metadata_user_id: None,
            deferred: false,
        };
        let headers = provider.headers(&request, &pi_core::Environment::empty(), false);

        assert_eq!(headers["authorization"], "Bearer request");
        assert!(!headers.contains_key("Authorization"));
        assert_eq!(headers["X-Static"], "yes");
    }

    #[tokio::test]
    async fn request_hook_runs_after_serialization_and_before_transport() {
        let transport = Arc::new(CapturingTransport {
            body: Mutex::new(None),
            headers: Mutex::new(None),
        });
        let provider = OpenAiCompatibleProvider::with_transport(
            OpenAiCompatibleConfig::without_api_key("https://example.test/v1")
                .provider_id("custom"),
            transport.clone(),
        )
        .unwrap();
        let responses = Arc::new(Mutex::new(Vec::new()));
        let provider_plugins = Arc::new(
            ProviderPluginDriver::new(vec![Arc::new(PayloadPlugin {
                responses: Arc::clone(&responses),
            })])
            .unwrap(),
        );
        let call_context = ProviderCallContext::new(
            3,
            ProviderId::new("custom"),
            ModelId::new("model"),
            provider_plugins,
        );
        let request = ProviderRequest {
            model: ModelId::new("model"),
            model_spec: None,
            system_prompt: "system".to_string(),
            messages: Vec::new(),
            tools: Vec::new(),
            thinking_level: ThinkingLevel::Off,
            thinking_budgets: None,
            max_output_tokens: None,
            cache_retention: None,
            headers: BTreeMap::new(),
            sampling_params: BTreeMap::new(),
            session_id: None,
            service_tier: None,
            thinking_display: None,
            metadata_user_id: None,
            deferred: false,
        };
        let (_, signal) = pi_core::AbortHandle::new();

        let _stream = provider
            .stream(request, call_context, signal)
            .await
            .unwrap();

        let body = transport
            .body
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .unwrap();
        assert_eq!(body["model"], "model");
        assert_eq!(body["hooked"], true);
        let headers = transport
            .headers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .unwrap();
        assert_eq!(headers["Accept"], "text/event-stream");
        assert_eq!(headers["X-Hooked"], "yes");
        assert_eq!(*responses.lock().unwrap(), vec!["200:response-1"]);
    }

    #[tokio::test]
    async fn non_success_response_retains_provider_diagnostics() {
        let provider = OpenAiCompatibleProvider::with_transport(
            OpenAiCompatibleConfig::without_api_key("https://example.test/v1"),
            Arc::new(ErrorTransport),
        )
        .unwrap();
        let call_context = ProviderCallContext::new(
            1,
            ProviderId::new("openai-compatible"),
            ModelId::new("model"),
            Arc::new(ProviderPluginDriver::new(Vec::new()).unwrap()),
        );
        let request = ProviderRequest {
            model: ModelId::new("model"),
            model_spec: None,
            system_prompt: String::new(),
            messages: Vec::new(),
            tools: Vec::new(),
            thinking_level: ThinkingLevel::Off,
            thinking_budgets: None,
            max_output_tokens: None,
            cache_retention: None,
            headers: BTreeMap::new(),
            sampling_params: BTreeMap::new(),
            session_id: None,
            service_tier: None,
            thinking_display: None,
            metadata_user_id: None,
            deferred: false,
        };
        let (_, signal) = pi_core::AbortHandle::new();

        let result = provider.stream(request, call_context, signal).await;
        let Err(ProviderError::Failure(message)) = result else {
            panic!("provider unexpectedly accepted an HTTP 401 response");
        };

        assert_eq!(
            message,
            concat!(
                "HTTP 401 Unauthorized\n",
                r#"{"error":{"message":"API key is invalid","type":"invalid_request_error","code":"invalid_api_key","unknown":"preserved"}}"#
            )
        );
    }
}
